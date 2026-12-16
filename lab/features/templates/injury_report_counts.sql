-- Availability counts from the latest injury report published strictly before the
-- cutoff. A team with no report before the cutoff gets injury_report_available = 0
-- and zero counts. Absence from a report is not evidence of health, which is why
-- the availability flag is a feature.
WITH sides AS (
    SELECT x.nba_game_id, x.nba_home_team_id AS team_id, 'home' AS side,
           x.nba_scheduled_start_utc - INTERVAL $offset_minutes MINUTE AS cutoff_utc
    FROM crosswalk.verified_games AS x WHERE $cohort_where
    UNION ALL
    SELECT x.nba_game_id, x.nba_away_team_id AS team_id, 'away' AS side,
           x.nba_scheduled_start_utc - INTERVAL $offset_minutes MINUTE AS cutoff_utc
    FROM crosswalk.verified_games AS x WHERE $cohort_where
),
latest AS (
    SELECT sd.nba_game_id, sd.team_id, sd.side, max(i.report_time) AS latest_report_time
    FROM sides AS sd
    LEFT JOIN nba.injury_report AS i
           ON i.game_id = sd.nba_game_id AND i.team_id = sd.team_id AND i.report_time < sd.cutoff_utc
    GROUP BY sd.nba_game_id, sd.team_id, sd.side
)
SELECT l.nba_game_id, l.side,
       count(i.player_id) FILTER (WHERE i.canonical_availability_status = 'OUT') AS n_out,
       count(i.player_id) FILTER (WHERE i.canonical_availability_status = 'DOUBTFUL') AS n_doubtful,
       count(i.player_id) FILTER (WHERE i.canonical_availability_status = 'QUESTIONABLE') AS n_questionable,
       CASE WHEN l.latest_report_time IS NULL THEN 0 ELSE 1 END AS injury_report_available,
       l.latest_report_time AS source_max_ts
FROM latest AS l
LEFT JOIN nba.injury_report AS i
       ON i.game_id = l.nba_game_id AND i.team_id = l.team_id AND i.report_time = l.latest_report_time
GROUP BY l.nba_game_id, l.side, l.latest_report_time
ORDER BY l.nba_game_id, l.side
