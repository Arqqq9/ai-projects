//! Bounds-checked reader for the public Chexx `sb-actual` FlatBuffer v3.
//! Only selected CS2 events are materialised; unknown schema fields are skipped.
use super::{Event, Market, Outcome};
use anyhow::{Context, Result, ensure};

struct Reader<'a>(&'a [u8]);
impl Reader<'_> {
    fn bytes<const N: usize>(&self, p: usize) -> Result<[u8; N]> {
        let end = p.checked_add(N).context("offset overflow")?;
        self.0
            .get(p..end)
            .context("truncated FlatBuffer")?
            .try_into()
            .map_err(Into::into)
    }
    fn u16(&self, p: usize) -> Result<u16> {
        Ok(u16::from_le_bytes(self.bytes(p)?))
    }
    fn u32(&self, p: usize) -> Result<u32> {
        Ok(u32::from_le_bytes(self.bytes(p)?))
    }
    fn relative(&self, p: usize) -> Result<usize> {
        let q = p
            .checked_add(self.u32(p)? as usize)
            .context("offset overflow")?;
        ensure!(q < self.0.len(), "invalid relative offset");
        Ok(q)
    }
    fn field(&self, p: usize, n: usize) -> Result<Option<usize>> {
        let delta = i32::from_le_bytes(self.bytes(p)?);
        let vt = p
            .checked_add_signed(-(delta as isize))
            .context("invalid vtable offset")?;
        let len = self.u16(vt)? as usize;
        let object_len = self.u16(vt + 2)? as usize;
        ensure!(
            len >= 4 && len.is_multiple_of(2) && object_len >= 4,
            "invalid vtable"
        );
        if n >= len {
            return Ok(None);
        }
        let off = self.u16(vt + n)? as usize;
        if off == 0 {
            return Ok(None);
        }
        ensure!(off < object_len, "field outside object");
        let end = p.checked_add(object_len).context("object overflow")?;
        ensure!(end <= self.0.len(), "truncated object");
        Ok(Some(p + off))
    }
    fn integer(&self, p: usize, n: usize, size: usize, default: u64) -> Result<u64> {
        let Some(f) = self.field(p, n)? else {
            return Ok(default);
        };
        match size {
            1 => Ok(self.bytes::<1>(f)?[0] as u64),
            4 => Ok(self.u32(f)? as u64),
            8 => Ok(u64::from_le_bytes(self.bytes(f)?)),
            _ => anyhow::bail!("unsupported integer size"),
        }
    }
    fn signed(&self, p: usize, n: usize, default: i8) -> Result<i8> {
        Ok(self.integer(p, n, 1, default as u8 as u64)? as u8 as i8)
    }
    fn text(&self, p: usize, n: usize) -> Result<String> {
        let Some(f) = self.field(p, n)? else {
            return Ok(String::new());
        };
        let q = self.relative(f)?;
        let len = self.u32(q)? as usize;
        ensure!(len <= 65536, "oversize string");
        let end = q
            .checked_add(4)
            .and_then(|q| q.checked_add(len))
            .context("string overflow")?;
        Ok(std::str::from_utf8(self.0.get(q + 4..end).context("truncated string")?)?.into())
    }
    fn vector(&self, p: usize, n: usize, limit: usize) -> Result<Vec<usize>> {
        let Some(f) = self.field(p, n)? else {
            return Ok(vec![]);
        };
        let q = self.relative(f)?;
        let len = self.u32(q)? as usize;
        ensure!(len <= limit, "vector limit exceeded");
        let end = q
            .checked_add(4)
            .and_then(|q| q.checked_add(len.checked_mul(4)?))
            .context("vector overflow")?;
        ensure!(end <= self.0.len(), "truncated vector");
        (0..len).map(|i| self.relative(q + 4 + i * 4)).collect()
    }
}
pub fn decode(bytes: &[u8], event_id: Option<u64>) -> Result<Vec<Event>> {
    ensure!(bytes.len() <= 32 * 1024 * 1024, "snapshot exceeds 32 MiB");
    let r = Reader(bytes);
    let root = r.relative(0)?;
    let mut events = vec![];
    for p in r.vector(root, 10, 100_000)? {
        if r.integer(p, 22, 4, 0)? != 102357 {
            continue;
        }
        let id = r.integer(p, 4, 4, 0)?;
        if event_id.is_some_and(|wanted| wanted != id) {
            continue;
        }
        let teams = r
            .vector(p, 32, 8)?
            .into_iter()
            .map(|c| r.text(c, 6))
            .collect::<Result<Vec<_>>>()?;
        if teams.len() != 2 {
            continue;
        }
        let mut markets = vec![];
        for m in r.vector(p, 34, 20_000)? {
            let mut outcomes = vec![];
            for o in r.vector(m, 18, 100)? {
                outcomes.push(Outcome {
                    id: r.integer(o, 4, 4, 0)?,
                    odds: r.integer(o, 6, 4, 0)? as f64 / 100.,
                    state: r.signed(o, 8, 1)?,
                    active: r.integer(o, 10, 1, 1)? != 0,
                });
            }
            markets.push(Market {
                id: r.integer(m, 4, 4, 0)?,
                specifiers: r.text(m, 6)?,
                status: r.signed(m, 8, 1)?,
                state: r.signed(m, 10, 1)?,
                timestamp: r.integer(m, 20, 8, 0)?,
                outcomes,
            });
        }
        events.push(Event {
            id,
            teams: [teams[0].clone(), teams[1].clone()],
            state: r.signed(p, 14, 1)?,
            status: r.signed(p, 16, 0)?,
            timestamp: r.integer(p, 28, 8, 0)?,
            markets,
        });
    }
    Ok(events)
}
