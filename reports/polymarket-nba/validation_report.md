# Polymarket NBA import validation

Generated at `2026-12-10T23:27:52.580991Z`.

- Source: https://huggingface.co/datasets/epinnock/polymarket-nba
- Revision: `a093af1820a6050f6d9c02f0282b56ca52b9acad`
- License: `cc-by-4.0`
- Snapshot date: `2026-10-08`
- Totals match: `True`
- File counts match: `True`
- Checksum mismatches: `[]`
- Season and fidelity groups match: `True`
- Timestamp ranges match: `True`
- Null counts match: `True`
- Referential counts match: `True`
- Token consistency match: `True`
- Duplicate counts match: `True`
- Success: `True`

## Totals

| Group | Source rows | Database rows |
| --- | ---: | ---: |
| events | 3673 | 3673 |
| markets | 66056 | 66056 |
| prices | 82904046 | 82904046 |
| trades | 10052314 | 10052314 |

## File row counts

| File | Source rows | Database rows | Match |
| --- | ---: | ---: | --- |
| `data/events.parquet` | 3673 | 3673 | True |
| `data/markets.parquet` | 66056 | 66056 | True |
| `data/prices/prices-2023-24.parquet` | 157718 | 157718 | True |
| `data/prices/prices-2024-25.parquet` | 13105814 | 13105814 | True |
| `data/prices/prices-2025-26.parquet` | 69091363 | 69091363 | True |
| `data/prices/prices-2026-27.parquet` | 515049 | 515049 | True |
| `data/prices/prices-unknown.parquet` | 34102 | 34102 | True |
| `data/trades/trades-2023-24.parquet` | 10952 | 10952 | True |
| `data/trades/trades-2024-25.parquet` | 2742965 | 2742965 | True |
| `data/trades/trades-2025-26.parquet` | 7244104 | 7244104 | True |
| `data/trades/trades-2026-27.parquet` | 49814 | 49814 | True |
| `data/trades/trades-unknown.parquet` | 4479 | 4479 | True |

## Prices by season and fidelity

| Season | Fidelity | Source rows | Database rows |
| --- | --- | ---: | ---: |
| 2023-24 | hourly | 43728 | 43728 |
| 2023-24 | minute | 113990 | 113990 |
| 2024-25 | hourly | 2392374 | 2392374 |
| 2024-25 | minute | 10713440 | 10713440 |
| 2025-26 | hourly | 5711718 | 5711718 |
| 2025-26 | minute | 63379645 | 63379645 |
| 2026-27 | hourly | 158930 | 158930 |
| 2026-27 | minute | 356119 | 356119 |
| unknown | hourly | 34102 | 34102 |

## Trades by season

| Season | Source rows | Database rows |
| --- | ---: | ---: |
| 2023-24 | 10952 | 10952 |
| 2024-25 | 2742965 | 2742965 |
| 2025-26 | 7244104 | 7244104 |
| 2026-27 | 49814 | 49814 |
| unknown | 4479 | 4479 |

## Timestamp ranges

- Source prices: `2023-12-18 11:00:03-08:00` to `2026-10-08 05:59:24-07:00`
- Database prices: `2023-12-18T19:00:03Z` to `2026-10-08T12:59:24Z`
- Source trades: `2023-12-18 11:33:59-08:00` to `2026-10-08 06:07:44-07:00`
- Database trades: `2023-12-18T19:33:59Z` to `2026-10-08T13:07:44Z`

## Duplicates

- source_price_key_duplicate_groups: 0
- source_price_key_extra_rows: 0
- source_price_exact_duplicate_groups: 0
- source_price_exact_extra_rows: 0
- database_price_key_duplicate_groups: 0
- database_price_key_extra_rows: 0
- source_trade_hash_duplicate_groups: 0
- source_trade_hash_extra_rows: 0
- source_trade_exact_duplicate_groups: 0
- source_trade_exact_extra_rows: 0
- database_trade_hash_duplicate_groups: 0
- database_trade_hash_extra_rows: 0

## Null or empty identifiers

- database events_null_event_id: 0 (source 0)
- database markets_null_condition_id: 0 (source 0)
- database markets_empty_condition_id: 1 (source 1)
- database prices_null_condition_id: 0 (source 0)
- database prices_null_token_id: 0 (source 0)
- database prices_null_timestamp: 0 (source 0)
- database trades_null_transaction_hash: 0 (source 0)
- database trades_null_condition_id: 0 (source 0)
- database trades_null_token_id: 0 (source 0)
- database trades_null_timestamp: 0 (source 0)

## Referential checks

- source_prices_unknown_markets: 0
- database_prices_unknown_markets: 0
- source_trades_unknown_markets: 0
- database_trades_unknown_markets: 0
- source_markets_unknown_events: 0
- database_markets_unknown_events: 0

## Token consistency

```json
{
  "source_prices": {
    "price_rows": 82904046,
    "matches_first_token": 82904046,
    "matches_other_token": 0,
    "token_not_on_market": 0
  },
  "database_prices": {
    "price_rows": 82904046,
    "matches_first_token": 82904046,
    "matches_other_token": 0,
    "token_not_on_market": 0
  },
  "source_trades": {
    "trade_rows": 10052314,
    "token_in_market": 10052314,
    "token_not_on_market": 0,
    "token_matches_outcome_index": 10046681
  },
  "database_trades": {
    "trade_rows": 10052314,
    "token_in_market": 10052314,
    "token_not_on_market": 0,
    "token_matches_outcome_index": 10046681
  }
}
```

## Limitations preserved by the import

- Price history contains the first outcome token for each market. Opposite-token prices were not generated.
- Minute fidelity does not guarantee an observation for every minute. Missing timestamps were not filled.
- Trade history can be complete, capped, or absent. markets.trades_coverage preserves that status.
- transaction_hash is not used as a uniqueness constraint.
- One market has an empty condition_id and empty token_ids; the row was preserved.
