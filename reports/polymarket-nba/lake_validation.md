# Polymarket NBA Parquet lake validation

Generated at `2026-12-11T21:18:45.238072Z`.

- Revision: `a093af1820a6050f6d9c02f0282b56ca52b9acad`
- Price rows: `82904046`
- Trade rows: `10052314`
- Event rows still in PostgreSQL: `3673`
- Market rows still in PostgreSQL: `66056`
- Price files: `49` (750791805 bytes)
- Trade files: `48` (570878891 bytes)
- PostgreSQL price and trade tables: retained

## Timestamp audit

PostgreSQL `timestamp` and `timestamp_utc` were compared on every row. `timestamp` was also compared with `timestamp_ns` truncated to microseconds. Both differences are zero, so those extra timestamp columns are not stored in Parquet. `timestamp_utc` in Parquet is `timestamp[ns, UTC]` and preserves `timestamp_ns`.

- Price rows where `timestamp` differs from `timestamp_utc`: `0`
- Price rows where `timestamp` differs from `timestamp_ns` truncated to microseconds: `0`
- Price rows with sub-microsecond precision: `0`
- Trade rows where `timestamp` differs from `timestamp_utc`: `0`
- Trade rows where `timestamp` differs from `timestamp_ns` truncated to microseconds: `0`
- Trade rows with sub-microsecond precision: `0`

## Season counts

DuckDB read every season in one query, and the counts match PostgreSQL.

| Dataset | Season | Rows |
| --- | --- | ---: |
| prices | 2023-24 | 157718 |
| prices | 2024-25 | 13105814 |
| prices | 2025-26 | 69091363 |
| prices | 2026-27 | 515049 |
| prices | unknown | 34102 |
| trades | 2023-24 | 10952 |
| trades | 2024-25 | 2742965 |
| trades | 2025-26 | 7244104 |
| trades | 2026-27 | 49814 |
| trades | unknown | 4479 |

## Order book limitation

The Hugging Face Polymarket NBA price history stores a sampled price for the first outcome token at minute or hourly fidelity. It does not contain a complete historical bid/ask order book, market depth, or queue position. Predictive backtests that assume fills at these prices are not proof that orders could have been executed, and they must not be presented as executable trading profitability.

PostgreSQL price and trade tables were not dropped.
