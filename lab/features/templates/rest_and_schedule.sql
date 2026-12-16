-- Rest and schedule density from each team's prior games only.
-- days_rest is the gap to the previous game. games_last_7d counts earlier games
-- in the seven days before the game date (the game date itself is excluded).
WITH logs AS (
    SELECT l.team_id, l.game_id, l.game_date,
           COALESCE(s.start_time, CAST(l.game_date AS TIMESTAMPTZ) + INTERVAL 1 DAY) AS start_ts
    FROM nba.team_game_logs AS l
    LEFT JOIN nba.schedule AS s ON s.game_id = l.game_id
),
rested AS (
    SELECT team_id, game_id,
           date_diff('day', lag(game_date) OVER (PARTITION BY team_id ORDER BY game_date, game_id), game_date) AS days_rest,
           lag(start_ts) OVER (PARTITION BY team_id ORDER BY game_date, game_id) AS prior_start,
           count(*) OVER (PARTITION BY team_id ORDER BY game_date RANGE BETWEEN INTERVAL 7 DAYS PRECEDING AND INTERVAL 1 DAYS PRECEDING) AS games_last_7d
    FROM logs
),
sides AS (
    SELECT x.nba_game_id, x.nba_home_team_id AS team_id, 'home' AS side
    FROM crosswalk.verified_games AS x WHERE $cohort_where
    UNION ALL
    SELECT x.nba_game_id, x.nba_away_team_id AS team_id, 'away' AS side
    FROM crosswalk.verified_games AS x WHERE $cohort_where
)
SELECT sd.nba_game_id, sd.side,
       r.days_rest, r.games_last_7d,
       r.prior_start + INTERVAL $allowance_hours HOUR AS source_max_ts
FROM sides AS sd
JOIN rested AS r ON r.team_id = sd.team_id AND r.game_id = sd.nba_game_id
ORDER BY sd.nba_game_id, sd.side
