"""Synthetic feed generator: same schema as the real files, with planted ground truth."""
import csv, json, math, os, random, sys
from datetime import datetime, timedelta, timezone
random.seed(4380)
T0 = datetime(2026, 12, 7, tzinfo=timezone.utc); N = 576; S = 300
out = sys.argv[1] if len(sys.argv) > 1 else "data"; os.makedirs(out, exist_ok=True)
iso = lambda t: t.strftime("%Y-%m-%dT%H:%M:%SZ")
ist = lambda t: (t + timedelta(hours=5, minutes=30)).strftime("%Y-%m-%d %H:%M:%S")
at = lambda i: T0 + timedelta(seconds=S * i)
sites = [f"MH{4000+i}" for i in range(160)]; vend = ["ALPHA", "BRAVO", "CHARLIE"]
cells = [dict(cell_id=f"{s}-{k}", site_id=s, cluster=f"CL{i%8}", vendor=vend[i % 3],
              band_mhz=random.choice([700, 1800, 2100, 2300]), status="active", decommissioned_at="")
         for i, s in enumerate(sites) for k in (1, 2, 3)]
vendor = {c["cell_id"]: c["vendor"] for c in cells}
pool = sites[:]; random.shuffle(pool)
# ground-truth scenarios -------------------------------------------------
down = {}; truth = dict(unplanned=[], planned=[], sleeping=[]); maint = []
def scenario(site, planned, partial=False):
    s = random.randint(30, 500); L = random.randint(4, 9)
    a = (s, s + L); b = (s + 2, s + L + 3)           # two overlapping cells -> one incident
    for cid, (x, y) in ((f"{site}-1", a), (f"{site}-2", b)):
        down.setdefault(cid, set()).update(range(x, y))
    st, en = s, s + L + 3
    if planned or partial:
        ws = st - 2 + (4 if partial else 0)
        maint.append(dict(ticket=f"CHG{len(maint)+1000}", site_id=site, activity="antenna swap",
                          start_ist=ist(at(ws)), end_ist=ist(at(en + 2))))
    truth["planned" if planned else "unplanned"].append(dict(site=site, start=iso(at(st)), end=iso(at(en))))
for k in range(6): scenario(pool.pop(), True)
for k in range(5): scenario(pool.pop(), False)
for k in range(2): scenario(pool.pop(), False, partial=True)       # window only partly covers it
for site in pool[:25]:                                             # lone single-interval blips: NOT incidents
    down.setdefault(f"{site}-3", set()).add(random.randint(10, 560))
sleepers = {}
for site in pool[25:31]:
    cid = f"{site}-2"; s = 288 + random.randint(115, 140); sleepers[cid] = range(s, s + 36)
    truth["sleeping"].append(cid)
decom = {}
for site in pool[31:36]:
    cid = f"{site}-1"; decom[cid] = 150 + random.randint(0, 100)
    for c in cells:
        if c["cell_id"] == cid: c.update(status="decommissioned", decommissioned_at=iso(at(decom[cid])))
resets = {c["cell_id"]: random.randint(40, 500) for c in random.sample(cells, 20)}
# rows -----------------------------------------------------------------
rows = []; total = 0.0
for c in cells:
    cid = c["cell_id"]; base = random.uniform(40e6, 300e6); fac = random.uniform(.7, 1.3)
    ctr = random.randint(10**9, 10**12); last = decom.get(cid, N) - 1
    for i in range(N):
        h = (i % 288) / 12
        f = .15 + .85 * max(0, math.sin(math.pi * (h - 5) / 17))
        inc = base * f * random.uniform(.8, 1.2); idle = i in down.get(cid, ()) or i in sleepers.get(cid, ())
        if idle: inc = 0
        if resets.get(cid) == i and inc > 0: ctr = inc
        else: ctr += inc
        if i > last: break
        if i >= 1: total += inc
        miss = (i > 0 and i < last and not idle and random.random() < .005
                and resets.get(cid) not in (i, i + 1))
        if miss: continue
        av = 0 if i in down.get(cid, ()) else (300 if random.random() > .03 else random.randint(280, 299))
        prb = 0.4 if cid in sleepers and i in sleepers[cid] else min(95, 90 * f * fac)
        prb = "" if random.random() < .01 else (round(prb / 100, 4) if c["vendor"] == "BRAVO" else round(prb, 2))
        rrc = 0 if (idle) else round(5 + 80 * f * fac, 1)
        ts = at(i); delay = S + random.random() * 20
        if random.random() < .1: delay = random.uniform(S, 7100)
        r = [delay + ts.timestamp(), iso(ts), cid, int(ctr), prb, rrc, random.randint(0, 3), random.randint(50, 400), av]
        if random.random() < .015:                                  # stale duplicate arrives first
            rows.append([r[0] - 2, iso(ts), cid, max(0, int(ctr) - random.randint(1, 10**6))] + r[4:])
        rows.append(r)
rows.sort(key=lambda r: r[0])
with open(f"{out}/kpi_5min.csv", "w", newline="") as fh:
    w = csv.writer(fh); w.writerow("ingest_seq ts cell_id dl_bytes_total prb_util rrc_conn drop_calls call_attempts avail_sec".split())
    for n, r in enumerate(rows, 1): w.writerow([n] + r[1:])
for name, data in (("cells", cells), ("maintenance", maint)):
    with open(f"{out}/{name}.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, data[0].keys()); w.writeheader(); w.writerows(data)
truth.update(total_gb=total / 1e9, rows=len(rows)); json.dump(truth, open(f"{out}/truth.json", "w"), indent=1)
print("rows", len(rows), "total_gb", round(total / 1e9, 3))
