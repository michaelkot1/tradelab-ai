-- Prefer query.research.ResearchCatalog and docs/research/agent_usage.md.
-- NBA research examples. Open query.catalog.connect(), then query.attach_nba_views().
-- Connections are in-memory and read-only. These queries do not fill nulls,
-- cast identifiers, or turn game-clock seconds into UTC timestamps.
-- license_status approved is not permission for every use below.
-- research_approval stays blocked unless raw.dataset_research_status says otherwise.
-- temporal_eligibility on that view is the limit that still applies.

-- Team and player game history. pts and win are final results.
SELECT
    game_id,
    game_date,
    team_id,
    opp_team_id,
    home,
    win,
    pts,
    reb,
    ast
FROM nba_team_game_logs
WHERE season_end_year = 2025
ORDER BY game_date, game_id, team_id;

SELECT
    game_id,
    game_date,
    player_id,
    team_id,
    min AS minutes_played,
    pts,
    reb,
    ast
FROM nba_player_game_logs
WHERE player_id = '1629027'
ORDER BY game_date, game_id;

-- Historical injury report as of a prediction timestamp.
-- A missing player is not recorded as healthy.
-- published_at_utc is the report header, already a timestamptz. It is not re-zoned here.
SELECT
    injury.player_id,
    injury.team_id,
    injury.game_id,
    injury.status,
    injury.canonical_availability_status,
    injury.reason,
    injury.published_at_utc,
    schedule.scheduled_start_utc
FROM nba_injury_report AS injury
JOIN nba_schedule AS schedule
  ON schedule.game_id = injury.game_id
WHERE injury.published_at_utc < TIMESTAMPTZ '2025-12-25 17:00:00+00'
  AND injury.published_at_utc < schedule.scheduled_start_utc
  AND injury.game_id = '0022500001';

-- Play-by-play and rotations stay on the game clock.
-- Do not add time, in_time, or out_time to scheduled_start_utc.
SELECT
    game_id,
    action_id,
    action_number,
    period,
    time AS game_clock_elapsed_seconds,
    person_id,
    action_type,
    description
FROM nba_game_events
WHERE game_id = '0022400061'
ORDER BY action_number;

SELECT
    game_id,
    player_id,
    period,
    in_time,
    out_time,
    pts,
    plus_minus
FROM nba_game_rotations
WHERE game_id = '0022400061'
ORDER BY player_id, in_time;

-- Sportsbook comparison. close_* has no availability timestamp.
-- This is a retrospective comparison, not a pre-tip feature.
SELECT
    game_id,
    provider_id,
    provider,
    open_spread,
    close_spread,
    open_total,
    close_total,
    close_home_moneyline,
    close_away_moneyline
FROM nba_betting_lines
WHERE season_end_year = 2025
  AND provider_id = 'odds_api_consensus';

-- NBA to Polymarket crosswalk. High confidence means equal scheduled starts,
-- one event, and one game. It does not mean the game actually tipped at that instant.
SELECT
    polymarket_event_id,
    polymarket_slug,
    nba_game_id,
    nba_game_date,
    polymarket_game_start_time_utc,
    nba_scheduled_start_utc,
    start_time_delta_seconds,
    match_method,
    match_status
FROM pg.raw.nba_game_crosswalk
WHERE audit_id = 'overlap-2026-12-12'
  AND match_status = 'high_confidence';

-- Prior-game features without same-game look-ahead.
-- game_date is the Eastern calendar date. A same-date earlier tip is not used,
-- because the tables do not store a final-whistle time.
SELECT
    upcoming.game_id AS predicted_game_id,
    upcoming.game_date AS predicted_game_date,
    prior.game_id AS prior_game_id,
    prior.game_date AS prior_game_date,
    prior.player_id,
    prior.pts,
    prior.min AS minutes_played
FROM nba_schedule AS upcoming
JOIN nba_player_game_logs AS prior
  ON prior.player_id = '1629027'
 AND prior.game_date < upcoming.game_date
WHERE upcoming.game_id = '0022400061'
ORDER BY prior.game_date DESC
LIMIT 10;

-- License, quality, and temporal eligibility are separate.
SELECT
    dataset_name,
    license_status,
    data_quality_status,
    temporal_eligibility,
    research_approval
FROM pg.raw.dataset_research_status
WHERE dataset_name LIKE 'nba_%'
ORDER BY dataset_name;
