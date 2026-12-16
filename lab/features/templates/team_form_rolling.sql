-- Rolling form over each team's prior games. The frame ends at 1 PRECEDING, so the
-- current game's own statistics never enter its features.
-- source_max_ts: latest scheduled start among the prior games used, plus the
-- completion allowance. Must be earlier than the game's cutoff.
WITH logs AS (
    SELECT l.team_id, l.game_id, l.game_date, l.plus_minus, l.off_rating, l.def_rating,
           CASE WHEN l.win THEN 1.0 ELSE 0.0 END AS win_flag,
           COALESCE(s.start_time, CAST(l.game_date AS TIMESTAMPTZ) + INTERVAL 1 DAY) AS start_ts
    FROM nba.team_game_logs AS l
    LEFT JOIN nba.schedule AS s ON s.game_id = l.game_id
),
rolled AS (
    SELECT team_id, game_id,
           avg(plus_minus) OVER (PARTITION BY team_id ORDER BY game_date, game_id ROWS BETWEEN $window PRECEDING AND 1 PRECEDING) AS form_plus_minus,
           avg(off_rating) OVER (PARTITION BY team_id ORDER BY game_date, game_id ROWS BETWEEN $window PRECEDING AND 1 PRECEDING) AS form_off_rating,
           avg(def_rating) OVER (PARTITION BY team_id ORDER BY game_date, game_id ROWS BETWEEN $window PRECEDING AND 1 PRECEDING) AS form_def_rating,
           avg(win_flag) OVER (PARTITION BY team_id ORDER BY game_date, game_id ROWS BETWEEN $window PRECEDING AND 1 PRECEDING) AS form_win_rate,
           count(*) OVER (PARTITION BY team_id ORDER BY game_date, game_id ROWS BETWEEN $window PRECEDING AND 1 PRECEDING) AS form_games,
           max(start_ts) OVER (PARTITION BY team_id ORDER BY game_date, game_id ROWS BETWEEN $window PRECEDING AND 1 PRECEDING) AS prior_max_start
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
       r.form_plus_minus, r.form_off_rating, r.form_def_rating, r.form_win_rate, r.form_games,
       r.prior_max_start + INTERVAL $allowance_hours HOUR AS source_max_ts
FROM sides AS sd
JOIN rolled AS r ON r.team_id = sd.team_id AND r.game_id = sd.nba_game_id
ORDER BY sd.nba_game_id, sd.side
