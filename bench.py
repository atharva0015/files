"""Throughput: python bench.py real [workers ...]   (times streaming + per-cell derivation of kpi_5min.csv)"""
import sys, time, multiprocessing as mp
import pipeline as P

def main():
    d = sys.argv[1] if len(sys.argv) > 1 else "real"; ws = [int(x) for x in sys.argv[2:]] or [1, 4]
    cfg = dict(min_run=2, late=7200)
    for w in ws:
        t = time.time(); res, meta = P.stream(f"{d}/kpi_5min.csv", P.pts("2026-12-07T00:00:00Z"), 576, w, cfg); dt = time.time() - t
        print(f"workers={w}: {meta['rows']} rows in {dt:.1f}s = {meta['rows']/dt:,.0f} rows/s", flush=True)

if __name__ == "__main__":      # required on Windows: workers re-import this file
    mp.freeze_support(); main()