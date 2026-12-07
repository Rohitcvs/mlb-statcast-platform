-- Stream vs Gold: pitches per game and pitcher, for every game the stream has seen.
--   docker compose exec -T postgres psql -U statcast -d statcast < sql/analysis/stream_reconciliation.sql
-- Gold keeps automatic balls and strikes (as Savant does) but flags them; they were never thrown and the live feed
-- has no pitch event for them, so the stream can only ever match Gold's thrown pitches: NOT is_automatic_pitch.
-- The stream counts per baseball day (a suspended game has a row per day), so it is summed per game first.
WITH stream AS (
    SELECT game_pk, pitcher_id, sum(pitches) AS pitches
    FROM stream.pitcher_game_pitches
    WHERE game_pk > 0                                    -- -1 is reserved for hand-made demo events
    GROUP BY game_pk, pitcher_id
),
gold AS (
    SELECT game_pk, pitcher AS pitcher_id, count(*) AS pitches
    FROM gold.fact_pitch
    WHERE NOT is_automatic_pitch AND game_pk IN (SELECT game_pk FROM stream)
    GROUP BY game_pk, pitcher
)
SELECT
    game_pk,
    count(*)                                                    AS pitchers,
    sum(gold.pitches)                                           AS gold_pitches,
    sum(stream.pitches)                                         AS stream_pitches,
    count(*) FILTER (WHERE gold.pitches IS DISTINCT FROM stream.pitches) AS pitchers_differing
FROM gold FULL JOIN stream USING (game_pk, pitcher_id)
GROUP BY ROLLUP (game_pk)
ORDER BY game_pk NULLS LAST;
