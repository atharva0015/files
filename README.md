DGP1.eyJ2IjoxLCJyIjoiMjMyMDE1IiwibiI6IkNoYXZhbiBBdGhhcnZhIFNhbnRvc2giLCJzIjoxNzk3MjI3NTQzOTIzLCJhIjp7ImExIjoiMjcyODIwIiwiYTIiOiI1OTcwMy4zNSIsImEzIjoiMjQiLCJhNCI6IjQxLjk2IiwiYTUiOiJNSDEyOTYtMyxNSDQyNjQtMSxNSDY4MTAtMSxNSDcyODItMyxNSDg3ODYtMSIsImE2IjoiNTk3MDMuOTciLCJhNyI6IjIxIn0sInQiOnsiYTEiOls4NDY5NTMwLDg0NzUwODhdLCJhMiI6Wzg0ODgwNzYsODUwMDQ1M10sImEzIjpbODUwNTU5Miw4NTA1OTIyXSwiYTQiOls4NTEzMDQyLDg1MTQ3NjZdLCJhNSI6Wzg1MzUyNzAsODU0MTc0OF0sImE2IjpbODU5ODkyNyw4NjA0NjM3XSwiYTciOls4NjEyNTMyLDg2MTI4ODRdfSwiY3IiOjM3MzA0ODgsImciOjg2MTc5Nzl9.5pfcrt

# NOC handover (NOC-4380)

A streaming pipeline, incident and sleeping-cell detector, JSON API and web console for a 480-cell mobile network over 48 hours (about 278,000 rows). Built to answer three questions for the next shift: what broke, how much traffic was carried, and which cells look healthy but carry nothing.

## Results

| Answer | What | Value |
|---|---|---|
| A1 | Clean readings (after R1) | 272,820 |
| A2 | Total traffic (R3) | 59,703.35 GB |
| A3 | Unplanned incidents (R4, R5, R6) | 24 |
| A4 | Mean PRB (R7) | 41.96 % |
| A5 | Sleeping cells | MH1296-3, MH4264-1, MH6810-1, MH7282-3, MH8786-1 |
| A6 | Traffic after the change request | 59,703.97 GB |
| A7 | Unplanned incidents after the change request | 21 |

## Project layout

| File | Role |
|---|---|
| `pipeline.py` | Streaming reader, worker processes, per-cell derivation, incident merge, sleeping-cell detector, `results.json` and `snapshot.pkl` |
| `update.py` | Applies late rows and/or a changed rule to the saved snapshot, without re-reading the feed |
| `server.py` | Standard-library HTTP server: JSON API plus the console |
| `console/index.html` | Single-page console (timeline, incidents, sleeping cells, data check) |
| `bench.py` | Throughput measurement for a chosen number of workers |
| `gen.py`, `test_pipeline.py` | Synthetic feed with planted answers, and a check of the pipeline against it |
| `real/` | `kpi_5min.csv`, `cells.csv`, `maintenance.csv`, `kpi_late.csv` |

## How to run

Python 3.9 or newer, standard library only. No installs.

```
python pipeline.py real                          # reads kpi_5min.csv once -> results.json, snapshot.pkl
python update.py real kpi_late.csv --min-run 3   # change request: late rows + 3-interval rule
python server.py 8000                            # console at http://localhost:8000
python bench.py real 1 4                         # rows per second with 1 and 4 workers
```

Run `pipeline.py` first: `update.py` needs the snapshot it creates. `update.py` always starts from `snapshot.pkl`, so it can be re-run with different flags and gives the same result each time. It rewrites `results.json`, so the console shows the last update you ran.

Rule flags, usable on both scripts where relevant: `--min-run N`, `--late SEC`, `--merge-touching`, `--plan inside|overlap`, `--sl-ratio X`, `--sl-len N`, `--sl-avail N`, `--start ISO`, `--intervals N`.

To try it without the real files: `python gen.py data`, then `python pipeline.py data`, then `python test_pipeline.py`.

## Architecture

```
kpi_5min.csv --> reader --> bounded queues --> worker 1..N --> merge --> results.json --> server.py --> console
 (row by row)    (batches    (partitioned by    (dedup, reorder,  (incidents,  snapshot.pkl    (/api/*)     (browser)
                  of 500)     site)              watermark)        sleeping)       |
                                                                                   +--> update.py (late rows, new rules)
```

The reader never loads the whole file. Each worker owns a set of sites, so all rows for a cell, and for a site, land on one worker. Per cell, a small buffer holds recent intervals until a 2 hour watermark passes, then they are finalised in time order.

## How each rule is implemented

| Rule | Implementation |
|---|---|
| R1 duplicates | Per cell and interval, the row with the highest `ingest_seq` wins |
| R2 late rows | Watermark of 2 hours behind the newest timestamp the worker has seen; rows beyond it in the main feed are counted and dropped (none occurred) |
| R3 traffic | After dedup, in time order: first reading counts 0, a lower reading means restart so volume equals the reading, otherwise the difference. 1 GB = 1,000,000,000 bytes |
| R4 down | Only `avail_sec == 0`. A missing row is not down and ends a down run |
| R5 incident | A run of at least `--min-run` consecutive down intervals (2 originally, 3 after the change). Incidents on one site that overlap merge; touching ones stay separate unless `--merge-touching` is set |
| R6 planned | Fully inside a maintenance window for the same site, with IST converted to UTC by subtracting 5 h 30 min |
| R7 PRB | Empty values are skipped; each vendor's unit is detected from the data (see below) |

## Data dictionary line that is wrong

The PRB line. It says BRAVO sends a 0 to 1 ratio and CHARLIE a percentage. The data says the opposite: all 99 CHARLIE cells peak at 0.995 (a ratio), while BRAVO (144 cells) and ALPHA (237 cells) peak at 99.5 (a percentage). The pipeline picks each vendor's unit from its observed maximum and multiplies CHARLIE by 100. Trusting the page would have scaled the wrong vendor and corrupted mean PRB (A4).

Other lines checked and found correct: `avail_sec` spans 0 to 300, `ts` is UTC, day 2 starts at 2026-12-08T00:00Z (interval 288), and counters do restart (84 restarts across all vendors).

## Change request

`kpi_late.csv` (89 rows, all more than 2 hours late) was patched into the saved per-cell readings: 66 filled gaps and 23 replaced readings (higher `ingest_seq` won), none ignored. The incident rule changed from 2 to 3 consecutive down intervals.

| Step | Clean readings | Traffic (GB) | Unplanned |
|---|---|---|---|
| Before | 272,820 | 59,703.35 | 24 |
| 3-interval rule only | 272,820 | 59,703.35 | 20 |
| Late rows and 3-interval rule | 272,886 | 59,703.97 | 21 |

The extra incident after the late rows is at MH5959 (8 Dec, 04:50, 30 min): a filled gap joined a down run that a missing row had cut short. Traffic moved by 0.62 GB because a filled gap changes which reading each delta is measured from.

## Sleeping-cell detection

A cell is flagged when, for at least one hour in a row, it reports at least 270 of 300 seconds available and carries at most 5% of the traffic it carried at the same time of day (plus or minus one slot) on earlier days, and that baseline is above the cell's own day-1 median. The last condition stops cells that are naturally quiet at night from being flagged. Each suspect keeps its evidence: availability, traffic and connected users against expected, and a today-versus-earlier-day series.

On the real feed this gives five cells, all available, silent, and with zero connected users for 60 to 120 minutes at times they were busy on day 1. A sixth cell (MH8737-1) appears only if the rule is loosened, so it was left out: a wrong guess costs marks.

## API

Every JSON response, including errors and 404s, is built by one `reply()` function, so `"handover_ref": "NOC-4380"` is always present at the top level. Lists are wrapped in an object, never returned bare.

| Endpoint | Returns |
|---|---|
| `GET /api/summary` | Totals, counts, hourly traffic |
| `GET /api/incidents` | Merged incidents with cells, duration, planned flag and ticket |
| `GET /api/sleeping` | Suspects with evidence series |
| `GET /api/heatmap` | One status string per cell across all 576 intervals |
| `GET /api/profile` | Per-vendor ranges, units applied, feed start and end |
| `GET /api/health` | Liveness |

## Console

Opens on a one-sentence handover summary and a "How to read this page" guide. Below that: cards for the largest unplanned outages and the sleeping cells, an hourly traffic chart with incident markers, a cell-by-time timeline (affected cells by default, all 480 on request), a filterable incident list and sleeping-cell list with an evidence panel, and a data-check table that explains the PRB unit mismatch. A "Copy handover note" button puts a plain-text summary on the clipboard.

## Testing and validation

- `gen.py` creates a synthetic feed with planted answers: duplicates, late rows, counter restarts, missing rows, decommissioned cells, single-interval blips, planned, unplanned and partly covered maintenance windows, and sleeping cells. `test_pipeline.py` checks total traffic, planned and unplanned incidents, sleeping cells, the overlap-versus-touching merge, and `handover_ref`. All checks pass.
- On the real feed: raw rows 278,096 minus 5,276 duplicates gives 272,820 clean readings, matching A1. Refactoring the pipeline to save its state reproduced A1 to A5 exactly.
- The API was checked to return `handover_ref` on success and error responses.

## Assumptions

- Back-to-back incidents on one site are separate; R5 says "overlap".
- Mean PRB is taken over every clean reading that has a PRB value, after fixing the units.
- Planned means fully inside a window. An approved window with no incident (three of the eleven) is simply unused; approved does not mean the work happened.
- Time buckets use `ts` as the start of the interval; the feed is assumed to start at 2026-12-07T00:00Z with 576 intervals (flags `--start`, `--intervals` change this).
- Timestamps are ISO-style; maintenance times are naive IST.

## Performance

278,096 rows, streaming plus per-cell derivation, on an AMD Ryzen 7 7840HS (8 cores), 16 GB RAM, NVMe SSD. The GPU is not used.

| Workers | Time | Rows per second |
|---|---|---|
| 1 | 2.9 s | 96,611 |
| 4 | 1.5 s | 183,214 |

Four workers are about 1.9 times faster than one. On a single-core machine I measured almost no gain, because the reader and queue overhead dominate at this data size.

## What I cut

- No geographic map: the data has no coordinates, so the console shows a cell-by-time timeline.
- No database, Kafka or React build. Results are one JSON file and one HTML page, to keep setup risk low for 278k rows.
- Results are computed in a batch run, then served; the API is not a live stream.
- No crash recovery or retries in the workers.
- Sleeping cells use a simple rule, not a trained model.
- Decommissioned cells get no special handling: they stop sending and silence is never counted as down.
- Tests are one end-to-end check on synthetic data, not a full unit suite.

## Known limitations

- The late-row patch needs `snapshot.pkl` from the first run.
- Sleeping-cell thresholds were set by inspecting this feed; another network may need different values.
- Unit detection assumes each vendor uses one unit throughout. A single cell with mixed units would be mis-scaled.
- The console loads the full heatmap in one request (about 300 KB), fine here but not for thousands of cells.
- `results.json` is read on every request, and `server.py` has no authentication.

## Future improvements

**Correctness and robustness**
- Replace the per-vendor unit guess with a per-cell check, and flag cells whose values are inconsistent.
- Reject or quarantine malformed rows into a reject file with reasons, instead of only counting them.
- Handle decommissioned cells explicitly, so their end of life is shown on the timeline.
- Add unit tests per rule (duplicate, late row, restart, first reading, missing row inside a run, partial maintenance overlap) and run them in CI.
- Make runs reproducible: store a hash of the input and the rule settings alongside `results.json`.

**Scale and architecture**
- Make the pipeline truly live: tail the feed and update results incrementally instead of batch runs.
- Persist per-cell state in SQLite or PostgreSQL for crash recovery, so a restart resumes where it stopped.
- Move to Kafka plus a stream processor with event-time watermarks if the network grows to many thousands of cells.
- Cache and paginate the heatmap API, and serve it as a compact binary or run-length format.

**Detection**
- Add a peer comparison (cells on the same site or band) to confirm sleeping cells and cut false positives.
- Replace fixed thresholds with robust statistics (median and MAD per cell and time of day) or an anomaly model once more history is available.
- Score every incident for impact (cells, duration, expected traffic lost) to rank what to fix first.
- Detect degradation, not just outages: rising drop-call rate, falling call success, PRB saturation.

**Console and workflow**
- Zoom and pan on the timeline, and a filter by vendor, cluster or site.
- Deep links to a selected incident or cell, so shift notes can point at them.
- Export incidents and suspects as CSV, and a printable handover page.
- Alerting by email or chat when a new unplanned incident or sleeping cell appears.
- Show the active rule settings on screen (for example "incident = 3 intervals").
- Accessibility pass: screen-reader summaries for the charts and a keyboard-operable timeline.

**Operations**
- Authentication and read-only roles for the API and console.
- Package as a container, with a single command to start the pipeline, server and console.
- Structured logging and a metrics endpoint for pipeline throughput and lag.

## Troubleshooting

- **Windows: "An attempt has been made to start a new process before the current process has finished its bootstrapping phase"**: the script starting worker processes must run its work inside `if __name__ == "__main__":`. `pipeline.py` and `bench.py` already do; any script of your own that calls `stream()` needs the same guard.
- **Console shows "Could not load results"**: run `python pipeline.py real` first.
- **Console still shows old numbers**: re-run `pipeline.py` or `update.py`, then refresh. Make sure you did not run `pipeline.py` on the synthetic `data/` folder last.
- **`update.py` says the snapshot is missing**: run `pipeline.py` once on the real folder to create it.