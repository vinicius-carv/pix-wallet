# ADR 0010: BR Code format for charges

Status: accepted (slice 2)

## Context

A charge needs a payable text (the "copia e cola" string) and a QR image of it. The payer sends that text back
and payments must be able to tell a genuine code from a typo, a tampered amount or garbage, using only the
code itself and the stored charge.

## Options

- **An opaque token** (for example the charge id). Simple, but it shows nothing of the real format and cannot
  detect a damaged copy.
- **A signed JWT.** Tamper-proof, but not what a PIX QR looks like and too long to scan.
- **The public EMV MPM / BR Code layout**, with a simulated merchant account information field.

## Decision

The third. The code is an EMV merchant-presented-mode payload: a sequence of TLV fields, each an
`ID` of 2 digits, a `LEN` of 2 digits and a value of `LEN` characters. Fields used: `00` payload format
indicator (`01`), `01` initiation method (`11`, static), `26` merchant account information (nested TLV:
`00` GUI `br.gov.bcb.pix`, `25` the charge URL), `52` merchant category (`0000`), `53` currency (`986`,
BRL), `54` amount (decimal with a dot, two decimals), `58` country (`BR`), `59` merchant name, `60` city,
`62` additional data (`05` reference label `***`) and `63` the CRC. The CRC is CRC16/CCITT-FALSE (polynomial
`0x1021`, initial value `0xFFFF`, no reflection, no final xor) over the whole payload including the `6304`
prefix of field 63, written as 4 uppercase hex digits. Names are uppercased and stripped of accents and
unsupported characters; a name or city that ends up empty is replaced with `LOJISTA` or `SAO PAULO`, so every
code the service generates is parseable.

The charge URL in field `26/25` is `pix.pixwallet.local/c/<charge id>`. That is the only non-standard part:
the host does not exist and the code is **not registered with any PSP, with the Brazilian central bank's
directory or with any payment network**. No real banking app can pay it, and no real money is involved. It follows the
public layout so that the encoding, the CRC and the parsing are real and testable, not so that it
interoperates.

`BrCode#parse` is strict: the CRC is checked first, then the TLV structure (non-digit headers, `LEN` 00,
truncation, overrun, duplicate ids, field 63 not last), then the mandatory fields, the GUI, the URL and the
UUID, and the amount (`\d{1,12}\.\d{2}`, which caps it far above the maximum transfer). Anything else raises
`InvalidBrCodeException`, which becomes `400 INVALID_BR_CODE`. The charge service then compares the parsed
amount with the stored one; a code whose amount differs (even with a recomputed, valid CRC) is also
`INVALID_BR_CODE`. The QR image is a 300x300 PNG of the same text, generated with ZXing.

## Consequences

- A typo or a tampered digit is caught by the CRC before any database access. Tests: `BrCodeTest#rejectsTampering`,
  `BrCodeTest#roundTrip`, a seeded fuzz of the raw string (`BrCodeTest#fuzzOnlyThrowsInvalidBrCode`) and a fuzz
  of the TLV layer with a recomputed CRC (`BrCodeTest#fuzzTlvLayerWithValidCrc`).
- The CRC protects against accidents, not against a forger: anyone can compute it. The authority on the amount
  is the stored charge, which is why the amount is compared.
- Only static codes with a fixed amount are produced; there is no dynamic (`12`) code, no payload URL fetch
  and no `txid` beyond the charge id.
- Replacing the URL with a real PSP location later changes field `26/25` and the parser's URL rule, not the
  structure.
