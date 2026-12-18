# Dashboard: Streamlit on the marts

A five-page Streamlit app that shows what the pipeline produces: pitcher and hitter seasons, leaderboards, the
live velocity stream, and the pipeline's own health.

```sh
docker compose --profile dashboard up -d          # http://localhost:8501
```

| Page | Shows | Reads |
|---|---|---|
| Pitcher | Season line, arsenal (usage, velocity, spin, break, whiff%, CSW%), velocity by game, velocity-drop alerts | `marts.mart_pitcher_season`, `marts.mart_pitch_arsenal`, `marts.mart_pitcher_game_velocity`, `stream.velocity_alerts` |
| Hitter | PA, wOBA, xwOBA, K%, BB%, barrel%, hard-hit%, slash line; which numbers are validated against Savant (✓) | `marts.mart_hitter_season` |
| Leaderboards | Hitters, pitchers and individual pitches, sortable, with minimum PA / pitches filters | the three season marts |
| Live stream | Velocity windows and alerts from a replay, a pitcher's windows against his baseline, optional 10 s refresh | `stream.pitcher_velocity_windows`, `stream.velocity_alerts` |
| Data health | Last Airflow run, freshness, row counts by layer, quality checks not passing, links to Marquez and Grafana | `ops.pipeline_runs`, `ops.freshness`, `dq.latest` |

`?pitcher=<MLBAM id>` and `?hitter=<id>` in the URL select a player, so a view can be bookmarked.

## Design choices

**Why Streamlit.** The app is Python scripts with no front-end build: a page is a script that Streamlit reruns
top to bottom on every interaction, turning `st.dataframe`, `st.metric` and Altair charts into a web page. For an
internal analytics app on top of SQL tables that's the shortest path; the cost is that every click reruns the
script, which is why caching matters (below).

**Every number comes from a mart.** The app filters, sorts and joins names, but it never computes a metric. All
SQL lives in [dashboard/queries.py](../dashboard/queries.py), and every query selects mart columns as they are.
That's why Phase 9 added one mart: velocity by game needed per-game averages, and computing them from Gold in
the app would have put a metric definition outside dbt. `mart_pitcher_game_velocity` (one row per pitcher, game
and pitch type) is built, contract-checked and tested by dbt like the others, and a singular test
(`assert_game_velocity_reconciles`) proves its per-game pitch counts add up to `mart_pitch_arsenal` for every
pitcher and pitch type. Formatting ([dashboard/formats.py](../dashboard/formats.py)) only changes how a value is
printed (0.258 as 25.8%, a wOBA of 0.398 as .398); the dataframe underneath keeps the mart's value, so sorting a
column sorts the real number.

**Read-only, twice.** The app logs in as `dashboard_reader`
([scripts/postgres/create_databases.sql](../scripts/postgres/create_databases.sql)), which has
`pg_read_all_data` (SELECT on everything) and `default_transaction_read_only = on`. The app also sets the same
option on its own connection. Tested: `UPDATE ops.pipeline_runs ...` as that role fails with
"cannot execute UPDATE in a read-only transaction".

**Caching.** Two Streamlit caches with different jobs ([dashboard/db.py](../dashboard/db.py)):
- `st.cache_resource` holds one PostgreSQL connection per server process, shared by every browser session.
- `st.cache_data` holds query results, keyed by the SQL and its parameters, with a time-to-live that matches how
  often the data changes: marts 1 hour (rebuilt once a day), health 1 minute, stream 10 seconds. The data health
  page has a "Refresh now" button that clears its cache.

The leaderboard minimums are applied in SQL (`WHERE pa >= %s`), so each slider value is its own cache entry.

**Its own Compose profile.** The `dashboard` profile starts only the app (plus the one-shot that creates its
role), so it can run with or without Airflow and the observability stack. The image installs a fully pinned
lock of 36 packages (Streamlit 1.68.0, psycopg 3.3.10, pandas 3.1.2, Altair 6.4.0 and their dependencies), runs
as an unprivileged user, and has a health check on `/_stcore/health`.

**Pages in `views/`, not `pages/`.** Streamlit treats a `pages/` folder next to the main script as its older
auto-discovered multipage layout and then skips `app.py` (the navigation, titles and wide layout). The first
screenshots showed exactly that, so the folder is called `views/` and `st.navigation` in `app.py` lists the
pages explicitly.

## Verification (2026-12-17)

### 1. Spot-checks against the marts and Savant

The five pitchers and five hitters featured in [the Savant validation](savant-validation.md), rendered with
Streamlit's AppTest and compared value by value with the marts. The comparison covered the 7 headline metrics
per player and every cell of each pitcher's arsenal table: **266 values, 0 mismatches**.

| Pitcher | IP | BF | K% | BB% | FIP | Pitch types | Game-velocity points |
|---|---:|---:|---:|---:|---:|---:|---:|
| Paul Skenes | 174.1 | 712 | 28.1% | 6.9% | 3.70 | 7 | 185 |
| Zack Wheeler | 162.0 | 645 | 29.9% | 7.3% | 3.72 | 6 | 168 |
| Jacob deGrom | 162.2 | 668 | 30.1% | 6.9% | 3.48 | 5 | 148 |
| Yoshinobu Yamamoto | 185.0 | 708 | 25.7% | 5.9% | 3.70 | 6 | 168 |
| Chris Sale | 162.2 | 648 | 30.9% | 4.8% | 2.66 | 4 | 107 |

| Hitter | PA | wOBA | xwOBA | K% | BB% | Barrel% | Hard-hit% |
|---|---:|---:|---:|---:|---:|---:|---:|
| Shohei Ohtani | 618 | .376 | .397 | 24.6% | 13.1% | 16.4% | 52.7% |
| Juan Soto | 482 | .384 | .415 | 13.5% | 16.2% | 14.0% | 48.4% |
| Bobby Witt Jr. | 632 | .346 | .377 | 17.2% | 10.6% | 11.4% | 50.9% |
| Cal Raleigh | 530 | .295 | .311 | 30.9% | 13.6% | 14.1% | 39.9% |
| Vladimir Guerrero Jr. | 609 | .306 | .331 | 13.3% | 9.2% | 6.9% | 44.3% |

Against Savant (from [the validation](savant-validation.md); the 2026 season is final, so the marts haven't
changed since): the five pitchers' IP, K% and BB% match Savant exactly. The hitters' PA match exactly; their wOBA
is within .002 (Ohtani .376 vs .377, Soto .384 vs .385, Witt .346 vs .345, Raleigh .295 vs .297, Guerrero .306
vs .305) and their xwOBA within .004 (Soto .415 vs .411; the other four within .001). Barrel% and hard-hit%
aren't validated against Savant, and the hitter page says so.

### 2. Page load times, cold vs warm

Each measurement used a freshly started container, so every cache started empty.

| Page | DB time, uncached | Script, cold | Script, cached | Browser, cold | Browser, warm |
|---|---:|---:|---:|---:|---:|
| Pitcher | 11 ms | 1,042 ms | 80 ms | 4.24 s | 0.44 s |
| Hitter | 5 ms | 65 ms | 69 ms | 0.68 s | 0.48 s |
| Leaderboards | 7 ms | 141 ms | 125 ms | 0.53 s | 0.89 s |
| Live stream | 5 ms | 100 ms | 95 ms | 0.91 s | 0.53 s |
| Data health | 42 ms | 209 ms | 73 ms | 0.94 s | 0.38 s |

How each column was measured:
- **DB time:** every query the page runs, executed directly with no cache (median of 5).
- **Script:** AppTest runs of the page in a separate container: the first run, then the median of the next 5.
- **Browser:** headless Chromium (Playwright 1.66) from a URL until Streamlit reports the script finished and the
  page title is drawn: the first visit, then the median of 3 more.

What the numbers say:
- **The data is small.** The queries take 5–42 ms because the marts are a few thousand rows each. Caching saves
  the most on the data health page (`dq.latest` is a view over all check history).
- **The first visit pays a one-time cost.** The first page after startup costs about 1 s of script time to
  import pandas and Altair and open the connection. In the browser it takes about 4 s, which adds loading
  Streamlit's front end and drawing the first charts.
- **Warm page loads are mostly front end.** The remaining 0.4–0.9 s is Streamlit's front end: websocket
  messages, table and Vega chart rendering. Leaderboards is the slowest warm page because it draws three
  560-px tables.

### 3. Memory

The container has `mem_limit: 512m`.
- 54 MiB at idle after start.
- 154 MiB after all five pages were loaded four times each, with their results cached.
- The cgroup peak (`memory.peak`) was **173 MiB**.

### 4. Screenshots

![Pitcher page](dashboard/pitcher.png)
![Hitter page](dashboard/hitter.png)
![Leaderboards](dashboard/leaderboards.png)
![Live stream](dashboard/live.png)
![Data health](dashboard/health.png)

## Tests

[tests/test_dashboard.py](../tests/test_dashboard.py) uses Streamlit's AppTest, which runs a page script
headless and in-process, then reads the elements it drew (titles, metrics, dataframes, sliders). There are six
tests:
- The app's navigation loads.
- Each of the five pages renders without an exception.
- What each page shows equals the mart: the arsenal table cell by cell, the headline metrics, and leaderboard row
  counts as the minimum-PA and minimum-pitches sliders move.

CI runs them in the dbt job, against the one-day fixture database after `dbt build`, plus a few seeded stream and
ops rows ([tests/fixtures/dashboard_seed.sql](../tests/fixtures/dashboard_seed.sql)). They run in their own
virtualenv, so the dashboard's pins stay independent of dbt's. The docker job validates the `dashboard` Compose
profile and builds the image. Without `DASHBOARD_DATABASE_URL` set, the tests are skipped.
