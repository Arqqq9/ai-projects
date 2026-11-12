//! CLOB v2 EIP-712 and ERC-1271 deposit-wallet signatures.
//! Protocol reference: Polymarket/py-clob-client-v2 (see docs/PROTOCOL.md).
use alloy_primitives::{Address, B256, U256, keccak256};
use alloy_signer::SignerSync;
use alloy_signer_local::PrivateKeySigner;
use alloy_sol_types::{SolStruct, SolValue, sol};
use anyhow::Result;
use base64::{
    Engine,
    engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD},
};
use hmac::{Hmac, Mac};
use sha2::Sha256;

sol! {
    #[derive(Debug)]
    struct Order {
        uint256 salt;
        address maker;
        address signer;
        uint256 tokenId;
        uint256 makerAmount;
        uint256 takerAmount;
        uint8 side;
        uint8 signatureType;
        uint256 timestamp;
        bytes32 metadata;
        bytes32 builder;
    }
}
pub const ORDER_TYPE: &str = "Order(uint256 salt,address maker,address signer,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,uint256 timestamp,bytes32 metadata,bytes32 builder)";
pub fn domain(chain: u64, exchange: Address) -> alloy_sol_types::Eip712Domain {
    alloy_sol_types::eip712_domain! {name:"Polymarket CTF Exchange",version:"2",chain_id:chain,verifying_contract:exchange,}
}
pub fn sign(
    order: &Order,
    key: &PrivateKeySigner,
    chain: u64,
    exchange: Address,
) -> Result<String> {
    let d = domain(chain, exchange);
    if order.signatureType != 3 {
        return Ok(format!(
            "0x{}",
            hex::encode(
                key.sign_hash_sync(&order.eip712_signing_hash(&d))?
                    .as_bytes()
            )
        ));
    }
    let contents = order.eip712_hash_struct();
    let type_hash = keccak256(format!(
        "TypedDataSign(Order contents,string name,string version,uint256 chainId,address verifyingContract,bytes32 salt){ORDER_TYPE}"
    ));
    let wrapped = keccak256(
        (
            type_hash,
            contents,
            keccak256("DepositWallet"),
            keccak256("1"),
            U256::from(chain),
            order.signer,
            B256::ZERO,
        )
            .abi_encode(),
    );
    let separator = d.separator();
    let mut encoded = Vec::from([0x19, 0x01]);
    encoded.extend_from_slice(separator.as_slice());
    encoded.extend_from_slice(wrapped.as_slice());
    let signature = key.sign_hash_sync(&keccak256(encoded))?;
    let mut bytes = signature.as_bytes().to_vec();
    bytes.extend_from_slice(separator.as_slice());
    bytes.extend_from_slice(contents.as_slice());
    bytes.extend_from_slice(ORDER_TYPE.as_bytes());
    bytes.extend_from_slice(&(ORDER_TYPE.len() as u16).to_be_bytes());
    Ok(format!("0x{}", hex::encode(bytes)))
}
pub fn hmac(
    secret: &str,
    timestamp: &str,
    method: &str,
    path: &str,
    body: &[u8],
) -> Result<String> {
    let key = URL_SAFE
        .decode(secret)
        .or_else(|_| URL_SAFE_NO_PAD.decode(secret))?;
    let mut mac = Hmac::<Sha256>::new_from_slice(&key)?;
    for p in [
        timestamp.as_bytes(),
        method.as_bytes(),
        path.as_bytes(),
        body,
    ] {
        mac.update(p);
    }
    Ok(URL_SAFE.encode(mac.finalize().into_bytes()))
}
