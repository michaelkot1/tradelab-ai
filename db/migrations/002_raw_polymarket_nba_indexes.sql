-- Query indexes for the large raw price and trade tables.
-- Applied after bulk load so the initial COPY is not slowed by secondary indexes.

CREATE INDEX IF NOT EXISTS polymarket_nba_prices_condition_time_idx
    ON raw.polymarket_nba_prices (condition_id, timestamp_utc);
CREATE INDEX IF NOT EXISTS polymarket_nba_prices_token_id_idx
    ON raw.polymarket_nba_prices (token_id);
CREATE INDEX IF NOT EXISTS polymarket_nba_prices_season_fidelity_idx
    ON raw.polymarket_nba_prices (source_season, fidelity);

CREATE INDEX IF NOT EXISTS polymarket_nba_trades_condition_time_idx
    ON raw.polymarket_nba_trades (condition_id, timestamp_utc);
CREATE INDEX IF NOT EXISTS polymarket_nba_trades_transaction_hash_idx
    ON raw.polymarket_nba_trades (transaction_hash);
CREATE INDEX IF NOT EXISTS polymarket_nba_trades_wallet_idx
    ON raw.polymarket_nba_trades (wallet);
CREATE INDEX IF NOT EXISTS polymarket_nba_trades_season_idx
    ON raw.polymarket_nba_trades (source_season);
