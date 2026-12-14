"""Apply late rows and/or a changed rule to the saved snapshot. No re-read of kpi_5min.csv.
python update.py real kpi_late.csv --min-run 3"""
import argparse, csv, json, pickle
import pipeline as P
ap = argparse.ArgumentParser(); ap.add_argument("data"); ap.add_argument("late", nargs="?")
ap.add_argument("--min-run", type=int, default=2); ap.add_argument("--start", default="2026-12-07T00:00:00Z")
ap.add_argument("--intervals", type=int, default=576); ap.add_argument("--merge-touching", action="store_true")
ap.add_argument("--plan", default="inside"); a = ap.parse_args()
n, t0 = a.intervals, P.pts(a.start); res, meta = pickle.load(open("snapshot.pkl", "rb"))
cfg = dict(min_run=a.min_run, late=7200, touch=a.merge_touching, plan=a.plan, sl_ratio=.05, sl_len=12, sl_avail=270)
cells, maint = P.load_cells(f"{a.data}/cells.csv"), P.load_maint(f"{a.data}/maintenance.csv")
def run(res, mr):
    r = {c: P.derive(s["raw"], n, mr) for c, s in res.items()}; return r, P.analyze(r, meta, cells, maint, t0, n, dict(cfg, min_run=mr))
def line(tag, o): S = o["summary"]; print(f"{tag:34s} clean={S['clean_readings']} GB={S['total_gb']:.2f} unplanned={S['incidents_unplanned']} planned={S['incidents_planned']} prb={S['mean_prb_pct']:.2f} sleepers={S['sleeping_suspects']}")
_, o = run(res, 2); line("before (old rule, no late rows)", o)
_, o = run(res, a.min_run); line(f"rule only (min-run {a.min_run})", o)
st = dict(filled=0, replaced=0, ignored=0, new_cells=0)
if a.late:
    with open(f"{a.data}/{a.late}", newline="") as fh:
        for d in csv.DictReader(fh):
            r = P.parse(d)
            if r is None: continue
            seq, ts, c = r[0], r[1], r[2]; i = (ts - t0) // P.STEP
            if c not in res or not 0 <= i < n: st["new_cells"] += 1; continue
            raw = res[c]["raw"]
            if raw[i] is None: st["filled"] += 1
            elif seq > raw[i][0]: st["replaced"] += 1
            else: st["ignored"] += 1; continue                       # R1: highest ingest_seq wins
            raw[i] = (seq, r[3], r[4], r[5], r[6])
res, o = run(res, a.min_run); o["summary"].update(late=st); line("AFTER both changes", o)
print("late rows:", st)
json.dump(o, open("results.json", "w")); pickle.dump((res, meta), open("snapshot_after.pkl", "wb"))
S = o["summary"]
print(f"\nA6 total traffic GB   : {S['total_gb']:.2f}\nA7 unplanned incidents: {S['incidents_unplanned']}")
print("sleepers:", ",".join(sorted({x['cell_id'] for x in o['sleeping']})))
