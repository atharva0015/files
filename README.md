DGP1.eyJ2IjoxLCJyIjoiMjMyMDE1IiwibiI6IkNoYXZhbiBBdGhhcnZhIFNhbnRvc2giLCJzIjoxNzk3MjI3NTQzOTIzLCJhIjp7ImExIjoiMjcyODIwIiwiYTIiOiI1OTcwMy4zNSIsImEzIjoiMjQiLCJhNCI6IjQxLjk2IiwiYTUiOiJNSDEyOTYtMyxNSDQyNjQtMSxNSDY4MTAtMSxNSDcyODItMyxNSDg3ODYtMSIsImE2IjoiNTk3MDMuOTciLCJhNyI6IjIxIn0sInQiOnsiYTEiOls4NDY5NTMwLDg0NzUwODhdLCJhMiI6Wzg0ODgwNzYsODUwMDQ1M10sImEzIjpbODUwNTU5Miw4NTA1OTIyXSwiYTQiOls4NTEzMDQyLDg1MTQ3NjZdLCJhNSI6Wzg1MzUyNzAsODU0MTc0OF0sImE2IjpbODU5ODkyNyw4NjA0NjM3XSwiYTciOls4NjEyNTMyLDg2MTI4ODRdfSwiY3IiOjM3MzA0ODgsImciOjg2MTc5Nzl9.5pfcrt

# NOC handover (NOC-4380)

Streaming pipeline, incident and sleeping-cell detection, API and console for the 480-cell, 48-hour feed.

## How to run
```
python pipeline.py real              # reads real/kpi_5min.csv once, writes results.json and snapshot.pkl
python update.py real kpi_late.csv --min-run 3   # change request: patches the snapshot, no re-read of the feed
python server.py 8000                # console at http://localhost:8000
python bench.py real 1 4             # rows per second with 1 and 4 workers
```
`real/` holds `kpi_5min.csv`, `cells.csv`, `maintenance.csv` (and `kpi_late.csv`). Python 3.9+, standard library only.
Rule flags: `--min-run N --late SEC --merge-touching --plan inside|overlap --sl-ratio X --sl-len N --sl-avail N`.
`gen.py` + `test_pipeline.py` build a synthetic feed with planted answers and check the pipeline against it.

## How it works
Reader streams the CSV one row at a time into bounded queues. Workers (partitioned by site) hold a small per-cell buffer: R1 highest `ingest_seq` wins, a 2 hour watermark (R2) finalises each interval. Per cell, in time order: traffic (R3), down runs of at least `min-run` consecutive intervals where a missing row breaks the run (R4, R5). Incidents are merged per site on true overlap only (touching intervals stay separate), and are planned only when fully inside an approved window converted from IST to UTC (R6). PRB skips empties (R7).
Every API response, including errors, goes through one `reply()` function, so `handover_ref: "NOC-4380"` is always present.

## Dictionary line that is wrong
The PRB line. It says BRAVO sends a 0 to 1 ratio and CHARLIE a percentage. The data says the opposite: all 99 CHARLIE cells peak at 0.995 (ratio); BRAVO (144 cells) and ALPHA (237 cells) peak at 99.5 (percent). The pipeline picks each vendor's unit from its observed maximum and scales CHARLIE by 100. Trusting the page would have scaled the wrong vendor and corrupted the mean PRB. The other lines held: `avail_sec` spans 0 to 300, `ts` is UTC, day 2 starts at 2026-12-08T00:00Z (interval 288), and counters restart (84 times).

## Change request
`kpi_late.csv` (89 rows, all more than 2 hours late) was patched into the saved per-cell readings: 66 filled gaps, 23 replaced readings (higher `ingest_seq` won), none ignored. The incident rule changed from 2 to 3 consecutive down intervals. Effect: unplanned incidents 24 -> 20 (rule alone) -> 21 (rule plus late rows, because a filled gap joined a run at MH5959); traffic 59,703.35 -> 59,703.97 GB. Because the feed is never re-read, a later rule change takes seconds.

## What I cut
- No geographic map: the data has no coordinates, so the console shows a cell-by-time timeline instead.
- No database, Kafka or React build: results are one JSON file and a single HTML page, to keep setup risk low for 278k rows.
- Results are computed in a batch run and then served; the API is not a live stream.
- No crash recovery or retries in the workers, and the late-row patch needs `snapshot.pkl` from the first run.
- Sleeping cells use a simple rule (available, at most 5% of the same time on earlier days, for at least an hour), not a trained model. Thresholds were checked on the real feed, and one borderline cell (MH8737-1) appears only if the rule is loosened, so it is left out.
- Decommissioned cells get no special handling: they stop sending, and silence is never counted as down.
- Tests are one end-to-end check on synthetic data with planted answers, not a full unit suite.

## Throughput
278,096 rows

| Workers | Time  | Rows per second |
| 1       | 2.9 s | 96,611          |
| 4       | 1.5 s | 183,214         |

That machine has a AMD Ryzen 7 7840HS (8 cores), Nvidia RTX 4060 8GB VRAM Laptop GPU, 16 GB RAM and 1 TB nvme SSD.
