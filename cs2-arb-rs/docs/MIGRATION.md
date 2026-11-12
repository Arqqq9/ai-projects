# Архитектура и перенос

```mermaid
flowchart LR
    PARI[PARI HTTP / shared proxy scheduler] --> PW[watch: latest PARI snapshot]
    POLY[Poly WebSocket / HTTP] --> BOOK[Ordered local books]
    BOOK --> QW[watch: latest quotes]
    PW --> STRATEGY[Pure strategy + history]
    QW --> STRATEGY
    STRATEGY --> QUEUE[Bounded signal channel]
    QUEUE --> WORKER[One execution actor per match]
    QW --> WORKER
    WORKER --> WAL[Atomic journal + process lock]
    WORKER --> CLOB[CLOB v2 / status reconciliation]
    PW --> CSV[Buffered monitoring export]
```

## Соответствие модулей

| Python | Rust | Изменение |
|---|---|---|
| `main.py`, `run_matches.py` | `main.rs`, `config.rs`, `engine.rs` | Несколько Tokio-задач вместо процесса на матч; общий пул прокси |
| `pari_poly_stream.py`, `pari_poly_sessions.py` | `engine.rs`, `pari.rs`, `poly.rs` | Источники работают независимо, без executor на каждый poll |
| `odds/pari/api.py`, `proxy_pool.py` | `pari.rs` | Persistent clients, delta-state, периодический full refresh, async cooldown |
| `odds/poly/api.py`, `market_ws.py` | `poly.rs` | Строгая привязка обеих команд, WS snapshot/delta, TTL, reconnect, metadata refresh |
| `order_book.py` | `book.rs` | BTreeMap с целочисленной ценой, O(log n) обновления без полной сортировки |
| `engine.py` | `strategy.rs`, `execution.rs` | Чистая стратегия отдельно от actor сопровождения |
| `order_sizing.py` | `strategy.rs` | Decimal и делимость целых сумм вместо пошагового float-цикла |
| `poly_transactor.py` | `execution.rs`, `signing.rs` | Native async CLOB v2, EIP-712, ERC-1271, HMAC, восстановление |
| CSV watcher | `engine.rs` | Буферизация, ограниченная очередь, новая явная схема |

## Исправления поведения

Сохранены de-vig, скачок относительно recent peak, порог минимальной цены,
покупка ask + 0.02, GTC-цель ask × (1 + spike) − 0.01 и таймаутный выход bid −
0.01. Округление до центов использует ties-to-even, как Python. Golden-набор
содержит 600 событий с теми же решениями и численными допусками 1e-10.

Осознанные отличия: история сбрасывается при blocked/ошибке и при новой карте;
нет входов на старых/перекрещенных книгах и Gamma fallback; невозможно увеличить
stake до минимального числа shares; невозможно выставить продажу за 100 центов.
Свежая история продолжается при открытой позиции. Ордер считается исполненным
по `size_matched` и terminal-статусу, а не по `success` или `original_size`.
Отмена и частичные исполнения сверяются до нового выхода.

Исходный `matches.toml` читается напрямую. Пул одной proxy-конфигурации общий для
матчей; запреты по частоте не обходятся direct fallback. Интервал опроса считается
после завершения HTTP, чтобы не нагружать источник догоняющими запросами. Убраны
дополнительный sleep главного движка и двойной full-load на каждом пустом delta.

Офлайн графики, старые order-demo/bootstrap-скрипты и отдельные утилиты нечёткого
поиска рынков не входят в Rust runtime. Поиск рабочего рынка выполняется по
slug/event и строгому соответствию команд; учётные данные задаются извне.
Прежние исходники и файлы аккаунта в эту ветку не импортировались.

## Проверка и дальнейший rollout

1. `cargo test`, clippy, форматирование, release-сборка и офлайн replay.
2. Watch/dry-run на текущем матче с нужными прокси; проверить team mapping,
   timestamp, долю отброшенных по TTL сигналов, ошибки HTTP и задержки.
3. Сопоставить логи сигналов с Python на одной и той же входной записи. Сравнивать
   end-to-end p50/p95/p99 отдельно от CPU и времени сетевого round trip.
4. Проверить live-совместимость аккаунта/CLOB на ограниченном объёме отдельным
   решением оператора; не запускать одновременно Python и Rust для одного рынка.
5. Добавлять матчи после проверки fill/cancel/recovery; сохранять журналы между
   перезапусками. `main` исходного репозитория не требуется заменять для обзора PR.
