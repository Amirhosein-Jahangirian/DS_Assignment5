# Data dictionary

**Source:** IBM Transactions for Anti Money Laundering, `HI-Small_Trans.csv` (synthetic data).
**License:** CDLA-Sharing-1.0 (https://github.com/IBM/AML-Data). Raw data is not redistributed in this repository.
**Owner:** Amirhossein Jahangirian (pipeline and data). **Consumers:** AML analysts, published layer only.

| Dataset | Content | Sensitivity | Read access | Retention (course policy) |
|---|---|---|---|---|
| deliveries, bronze, bronze_deliveries | Raw lines, checksum, row number, delivery time | Restricted | Pipeline user | Delete 30 days after grading |
| runs/*/silver, quarantine, gold | Typed rows, rejects, unmasked results | Restricted | Pipeline user | 30 days |
| published | Masked queue, evidence, bank summary, manifest | Internal | Analyst | 1 year |
| cases | Work started by analysts | Internal | Analyst | 1 year |

Retention is a stated policy; no job deletes data automatically.

## Silver columns

| Column | Type | Meaning |
|---|---|---|
| transaction_id | string | SHA-256 of file checksum and row number |
| file_sha256, row_number | string, bigint | Source row identity |
| delivery_time | timestamp | Simulated arrival |
| event_time, event_date | timestamp, string | Transaction time, UTC |
| from_bank, from_account, to_bank, to_account | string | Account identity is bank + account; leading zeros kept |
| amount_paid, amount_received | decimal(28,8) | Never converted between currencies |
| payment_currency, receiving_currency, payment_format | string | As in source |
| is_laundering | int | Label, for evaluation only |

## Published columns

`case_ref`: first 16 characters of transaction_id. `from_ref`, `to_ref`: keyed HMAC of bank and account
(`MASK_KEY`), stable across versions. `score`, `prior_24h`, `new_payees`, `incoming_sum`, `reason`: see rules.md.
