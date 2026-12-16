-- Wins and games played earlier in the same season. The frame ends at 1 PRECEDING.
WITH logs AS (
    SELECT l.team_id, l.game_id, l.game_date, l.season,
           CASE WHEN l.win THEN 1 ELSE 0 END AS win_flag,
           COALESCE(s.start_time, CAST(l.game_date AS TIMESTAMPTZ) + INTERVAL 1 DAY) AS start_ts
    FROM nba.team_game_logs AS l
    LEFT JOIN nba.schedule AS s ON s.game_id = l.game_id
),
record AS (
    SELECT team_id, game_id,
           sum(win_flag) OVER (PARTITION BY team_id, season ORDER BY game_date, game_id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS std_wins,
           count(*) OVER (PARTITION BY team_id, season ORDER BY game_date, game_id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS std_games,
           max(start_ts) OVER (PARTITION BY team_id, season ORDER BY game_date, game_id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prior_max_start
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
       r.std_wins, r.std_games,
       r.prior_max_start + INTERVAL $allowance_hours HOUR AS source_max_ts
FROM sides AS sd
JOIN record AS r ON r.team_id = sd.team_id AND r.game_id = sd.nba_game_id
ORDER BY sd.nba_game_id, sd.side
