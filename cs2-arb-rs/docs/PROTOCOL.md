# CLOB v2 protocol provenance

Protocol inspected against the official
[Polymarket/py-clob-client-v2](https://github.com/Polymarket/py-clob-client-v2/tree/f11b2c090c7751fafc3a62fc62c39f0ae9037d51)
commit `f11b2c090c7751fafc3a62fc62c39f0ae9037d51`.

- EIP-712 domain: `Polymarket CTF Exchange`, version `2`, configured chain ID.
- Exchange v2: `0xE111180000d2663C0091e4f400237545B87B996B`.
- Neg-risk exchange v2: `0xe2222d279d744050d28e00520010520000310F59`.
- Order type: `Order(uint256 salt,address maker,address signer,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,uint256 timestamp,bytes32 metadata,bytes32 builder)`.
- `expiration` is a payload field, not part of the v2 order type. This engine uses
  `0`, with GTC or FOK only. Amounts use six decimal places; side is numeric in
  typed data and BUY/SELL in the JSON body.
- ERC-1271 uses the DepositWallet TypedDataSign wrapper, followed by app domain
  separator, contents hash, UTF-8 order type and two-byte type length.
- HMAC uses timestamp in seconds, HTTP method, exact request path and the exact
  serialized body bytes actually transmitted. Output is padded URL-safe base64.
- Authenticated paths: POST `/order`, GET `/data/order/{id}`, DELETE `/order`.
- Only explicit server version 2 is accepted. This is not a v1 or v3 adapter.

The ERC-1271 and HMAC fixtures are upstream public test vectors, including the
well-known Hardhat development key. That key is test data, not an account secret.
Source vector: `tests/order_utils/test_exchange_order_builder_v2.py` and
`tests/signing/test_hmac.py` at the commit above. The EOA test independently
recovers the signer from the resulting EIP-712 signature.

Python strategy reference functions were extracted without importing network or
credential modules from the supplied archive. Original `engine.py` SHA-256:
`bd3b4f45b6054a7da5a3513e75f69172b12dc124ffef193caed42eefd4c99f90`.
Regenerate parity fixtures with `python3 tests/reference/generate.py`.
The reference is test-only and is never executed by the Rust binary.
