"""Streaming pipeline. Reader -> bounded queues -> N workers (partitioned by site) -> merge -> results.json.
Config via CLI or env: python pipeline.py DATA_DIR [--start 2026-12-07T00:00:00Z] [--intervals 576] [--workers 4]"""
import argparse, csv, json, pickle, zlib, multiprocessing as mp
from datetime import datetime, timezone
from statistics import median
REF, STEP, LATE, SLOTS = "NOC-4380", 300, 7200, 288

def pts(s):
    d = datetime.fromisoformat(s.strip().replace("Z", "+00:00").replace(" ", "T"))
    return int((d if d.tzinfo else d.replace(tzinfo=timezone.utc)).timestamp())
iso = lambda t: datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
def fnum(x):
    try: return float(x) if x not in ("", None) else None
    except ValueError: return None
def site_of(c): return c.rsplit("-", 1)[0]

def derive(raw, n, min_run):
    """All per-cell outputs from the winning raw readings (time order). raw[i] = (seq, bytes, prb, rrc, avail) or None."""
    s = dict(raw=raw, vol=[0.0] * n, av=[-1] * n, rrc=[0.0] * n, runs=[], ps=0.0, pn=0, pmin=None, pmax=None,
             resets=0, rows=0, avmin=None, avmax=None); run = None; last = None
    def close():
        nonlocal run
        if run and run[1] - run[0] + 1 >= min_run: s["runs"].append(tuple(run))   # R5
        run = None
    for i, x in enumerate(raw):
        if x is None: close(); continue                              # a missing row breaks the run (R4)
        _, b, p, r, a = x; s["rows"] += 1
        if a is not None:
            s["av"][i] = int(a); s["avmin"] = a if s["avmin"] is None else min(s["avmin"], a)
            s["avmax"] = a if s["avmax"] is None else max(s["avmax"], a)
        if a == 0:
            if run: run[1] = i
            else: run = [i, i]
        else: close()
        if b is not None:                                            # R3
            if last is None: v = 0
            elif b < last: v = b; s["resets"] += 1
            else: v = b - last
            last = b; s["vol"][i] = v
        if r is not None: s["rrc"][i] = r
        if p is not None:                                            # R7: empties skipped
            s["ps"] += p; s["pn"] += 1
            s["pmin"] = p if s["pmin"] is None else min(s["pmin"], p)
            s["pmax"] = p if s["pmax"] is None else max(s["pmax"], p)
    close(); return s

def worker(q, out, t0, n, cfg):
    C = {}; mx = 0; st = dict(dup=0, too_late=0)
    def cell(c):
        if c not in C: C[c] = dict(buf={}, fin=-1, raw=[None] * n)
        return C[c]
    def sweep(all_=False):
        for s in C.values():
            for k in sorted(k for k in s["buf"] if all_ or k < mx - cfg["late"]):   # R2 watermark
                seq, row = s["buf"].pop(k); s["fin"] = k; i = (k - t0) // STEP
                if 0 <= i < n: s["raw"][i] = (seq, row[3], row[4], row[5], row[6])
    while True:
        batch = q.get()
        if batch is None: break
        for row in batch:
            seq, ts, c = row[0], row[1], row[2]; s = cell(c)
            if ts <= s["fin"]: st["too_late"] += 1; continue
            mx = max(mx, ts); o = s["buf"].get(ts)
            if o: st["dup"] += 1
            if o is None or o[0] < seq: s["buf"][ts] = (seq, row)   # R1: highest ingest_seq wins
        sweep()
    sweep(True)
    out.put(({c: derive(s["raw"], n, cfg["min_run"]) for c, s in C.items()}, st))

def parse(d):
    try: return (int(d["ingest_seq"]), pts(d["ts"]), d["cell_id"].strip(), fnum(d["dl_bytes_total"]),
                 fnum(d["prb_util"]), fnum(d["rrc_conn"]), fnum(d["avail_sec"]))
    except (KeyError, ValueError, TypeError): return None

def stream(path, t0, n, W, cfg):
    qs = [mp.Queue(maxsize=32) for _ in range(W)]; out = mp.Queue()
    ps = [mp.Process(target=worker, args=(q, out, t0, n, cfg)) for q in qs]
    for p in ps: p.start()
    bufs = [[] for _ in range(W)]; meta = dict(rows=0, bad=0, tmin=None, tmax=None)
    with open(path, newline="") as fh:                              # one row at a time, never the whole file
        for d in csv.DictReader(fh):
            r = parse(d)
            if r is None: meta["bad"] += 1; continue
            meta["rows"] += 1; meta["tmin"] = r[1] if meta["tmin"] is None else min(meta["tmin"], r[1])
            meta["tmax"] = r[1] if meta["tmax"] is None else max(meta["tmax"], r[1])
            w = zlib.crc32(site_of(r[2]).encode()) % W; bufs[w].append(r)
            if len(bufs[w]) >= 500: qs[w].put(bufs[w]); bufs[w] = []
    for w in range(W):
        if bufs[w]: qs[w].put(bufs[w])
        qs[w].put(None)
    res = {}; dup = late = 0
    for _ in ps:
        C, st = out.get(); res.update(C); dup += st["dup"]; late += st["too_late"]
    for p in ps: p.join()
    meta.update(dup_replaced=dup, too_late_dropped=late); return res, meta

def merge(iv, touch=False):
    """Overlap-only merge by default; touch=True also joins back-to-back. iv: [(start,end,cell)], end exclusive."""
    out = []
    for s, e, c in sorted(iv):
        if out and (s < out[-1][1] or (touch and s == out[-1][1])): out[-1][1] = max(out[-1][1], e); out[-1][2].add(c)
        else: out.append([s, e, {c}])
    return out

def sleeping(cid, s, n, meta, cfg):
    v, av, rr = s["vol"], s["av"], s["rrc"]; days = n // SLOTS
    if days < 2: return []
    ref = median(v[:SLOTS]) or 1; flag = [False] * n; bv = [0.0] * n; br = [0.0] * n
    for i in range(SLOTS, n):
        k, d = i % SLOTS, i // SLOTS
        idx = [dd * SLOTS + (k + o) % SLOTS for dd in range(d) for o in (-1, 0, 1)]
        bv[i] = sum(v[j] for j in idx) / len(idx); br[i] = sum(rr[j] for j in idx) / len(idx)
        flag[i] = av[i] >= cfg["sl_avail"] and bv[i] >= ref and v[i] <= cfg["sl_ratio"] * bv[i]   # up, normally busy, now silent
    out = []; i = SLOTS
    while i < n:
        if not flag[i]: i += 1; continue
        j = i
        while j < n and flag[j]: j += 1
        if j - i >= cfg["sl_len"]:                                             # sustained >= 1 hour
            act, exp = sum(v[i:j]), sum(bv[i:j])
            out.append(dict(cell_id=cid, site_id=site_of(cid), vendor=meta.get(cid, {}).get("vendor"),
                start=i, end=j, duration_min=(j - i) * 5, actual_gb=round(act / 1e9, 3), expected_gb=round(exp / 1e9, 3),
                avail_mean=round(sum(av[i:j]) / (j - i), 1), rrc_actual=round(sum(rr[i:j]) / (j - i), 1),
                rrc_expected=round(sum(br[i:j]) / (j - i), 1), confidence=round(min(1, 1 - act / exp) * min(1, (j - i) / 24), 2),
                day_mb=[round(x / 1e6, 1) for x in v[(i // SLOTS) * SLOTS:(i // SLOTS + 1) * SLOTS]],
                prev_mb=[round(x / 1e6, 1) for x in v[(i // SLOTS - 1) * SLOTS:(i // SLOTS) * SLOTS]]))
        i = j
    return out

def analyze(res, meta_run, cells, maint, t0, n, cfg):
    inc = []; by_site = {}
    for c, s in res.items():
        for a, b in s["runs"]: by_site.setdefault(site_of(c), []).append((t0 + a * STEP, t0 + (b + 1) * STEP, c))
    for site, iv in by_site.items():
        for a, b, cs in merge(iv, cfg["touch"]):
            w = [m for m in maint.get(site, []) if (m[0] <= a and b <= m[1] if cfg["plan"] == "inside" else m[0] < b and a < m[1])]   # R6
            inc.append(dict(site_id=site, start=iso(a), end=iso(b), duration_min=(b - a) // 60, cells=sorted(cs),
                            planned=bool(w), ticket=w[0][2] if w else None, _a=a, _b=b))
    inc.sort(key=lambda x: x["start"])
    sus = [x for c, s in res.items() for x in sleeping(c, s, n, cells, cfg)]
    sus.sort(key=lambda x: -x["confidence"])
    order = sorted(res, key=lambda c: (site_of(c), c)); rows = []
    for c in order:
        row = ["0" if a < 0 else ("2" if a == 0 else "1") for a in res[c]["av"]]
        for x in inc:
            if x["planned"] and x["site_id"] == site_of(c):
                for i in range((x["_a"] - t0) // STEP, (x["_b"] - t0) // STEP):
                    if row[i] == "2": row[i] = "3"
        for x in sus:
            if x["cell_id"] == c:
                for i in range(x["start"], x["end"]): row[i] = "4"
        rows.append("".join(row))
    vend = {}                                                       # profile + PRB unit detection (data wins)
    for c, s in res.items():
        v = vend.setdefault(cells.get(c, {}).get("vendor", "?"), dict(pmin=None, pmax=None, ps=0, pn=0, avmax=0, avmin=1e9, resets=0, cells=0))
        v["cells"] += 1; v["ps"] += s["ps"]; v["pn"] += s["pn"]; v["resets"] += s["resets"]
        if s["pmax"] is not None:
            v["pmax"] = s["pmax"] if v["pmax"] is None else max(v["pmax"], s["pmax"])
            v["pmin"] = s["pmin"] if v["pmin"] is None else min(v["pmin"], s["pmin"])
        if s["avmax"] is not None: v["avmax"] = max(v["avmax"], s["avmax"]); v["avmin"] = min(v["avmin"], s["avmin"])
    prof = {}; prb_num = 0.0; prb_den = 0
    for k, v in vend.items():
        scale = 100 if v["pmax"] is not None and 0 < v["pmax"] <= 1.0 else 1
        prb_num += v["ps"] * scale; prb_den += v["pn"]
        prof[k] = dict(cells=v["cells"], prb_raw_min=v["pmin"], prb_raw_max=v["pmax"], prb_scale_applied=scale,
                       prb_avg_pct=round(v["ps"] * scale / v["pn"], 2) if v["pn"] else None,
                       avail_min=v["avmin"], avail_max=v["avmax"], counter_resets=v["resets"])
    vol = [0.0] * (n // 12 + 1)
    for s in res.values():
        for i, x in enumerate(s["vol"]): vol[i // 12] += x
    tot = sum(sum(s["vol"]) for s in res.values()) / 1e9
    pub = [{k: v for k, v in x.items() if k[0] != "_"} for x in inc]
    return dict(handover_ref=REF, summary=dict(total_gb=round(tot, 3), cells_seen=len(res), incidents_unplanned=sum(not x["planned"] for x in pub),
        incidents_planned=sum(x["planned"] for x in pub), sleeping_suspects=len(sus), clean_readings=sum(s["rows"] for s in res.values()),
        mean_prb_pct=round(prb_num / prb_den, 2) if prb_den else None, **meta_run),
        profile=dict(vendors=prof, first_ts=iso(meta_run["tmin"]), last_ts=iso(meta_run["tmax"]),
                     intervals_expected=n, day2_start_ts=iso(t0 + SLOTS * STEP)),
        incidents=pub, sleeping=sus, hourly_gb=[round(x / 1e9, 3) for x in vol],
        heatmap=dict(cells=order, rows=rows, t0=iso(t0), step=STEP))

def load_cells(p):
    with open(p, newline="") as fh: return {r["cell_id"]: r for r in csv.DictReader(fh)}
def load_maint(p):
    m = {}
    with open(p, newline="") as fh:
        for r in csv.DictReader(fh):                                # IST -> UTC
            m.setdefault(r["site_id"], []).append((pts(r["start_ist"]) - 19800, pts(r["end_ist"]) - 19800, r["ticket"]))
    return m

if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("data", nargs="?", default="data")
    ap.add_argument("--start", default="2026-12-07T00:00:00Z"); ap.add_argument("--intervals", type=int, default=576)
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--min-run", type=int, default=2, help="R5: consecutive down intervals that make an incident")
    ap.add_argument("--late", type=int, default=LATE, help="R2: max lateness, seconds")
    ap.add_argument("--merge-touching", action="store_true", help="R5: also merge back-to-back incidents")
    ap.add_argument("--plan", choices=["inside", "overlap"], default="inside", help="R6: planned = fully inside / any overlap")
    ap.add_argument("--sl-ratio", type=float, default=.05); ap.add_argument("--sl-len", type=int, default=12)
    ap.add_argument("--sl-avail", type=int, default=270); a = ap.parse_args()
    cfg = dict(min_run=a.min_run, late=a.late, touch=a.merge_touching, plan=a.plan, sl_ratio=a.sl_ratio, sl_len=a.sl_len, sl_avail=a.sl_avail)
    t0 = pts(a.start); res, meta = stream(f"{a.data}/kpi_5min.csv", t0, a.intervals, a.workers, cfg)
    out = analyze(res, meta, load_cells(f"{a.data}/cells.csv"), load_maint(f"{a.data}/maintenance.csv"), t0, a.intervals, cfg)
    pickle.dump((res, meta), open("snapshot.pkl", "wb"))        # per-cell state: later changes patch this, no re-read
    json.dump(out, open("results.json", "w")); S = out["summary"]
    print(f"config: {cfg}\nA1 clean readings    : {S['clean_readings']}\nA2 total traffic GB  : {S['total_gb']:.2f}"
          f"\nA3 unplanned incidents: {S['incidents_unplanned']}\nA4 mean PRB %        : {S['mean_prb_pct']:.2f}"
          f"\nA5 sleeping cells    : {','.join(sorted({x['cell_id'] for x in out['sleeping']}))}"
          f"\n(A6/A7: rerun with the changed rule flags; planned={S['incidents_planned']})")
