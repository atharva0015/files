"""python test_pipeline.py  (after gen.py + pipeline.py). Checks results against planted truth."""
import json
from pipeline import merge
assert [(a, b) for a, b, _ in merge([(0, 10, 'a'), (10, 20, 'b')], True)] == [(0, 20)]
R = json.load(open("results.json")); T = json.load(open("data/truth.json")); ok = True
def check(name, cond, info=""):
    global ok; ok &= bool(cond); print("PASS" if cond else "FAIL", name, info)
check("merge: overlap joins, touching does not", [(a, b) for a, b, _ in merge([(0, 10, "a"), (5, 15, "b"), (15, 20, "c")])] == [(0, 15), (15, 20)])
check("total GB", abs(R["summary"]["total_gb"] - T["total_gb"]) < 5e-4, f'{R["summary"]["total_gb"]} vs {T["total_gb"]:.3f}')
key = lambda L: sorted((x["site_id" if "site_id" in x else "site"], x["start"], x["end"]) for x in L)
check("unplanned incidents", key([x for x in R["incidents"] if not x["planned"]]) == key(T["unplanned"]))
check("planned incidents", key([x for x in R["incidents"] if x["planned"]]) == key(T["planned"]))
check("sleeping cells", sorted({x["cell_id"] for x in R["sleeping"]}) == sorted(T["sleeping"]))
check("handover_ref in file", R["handover_ref"] == "NOC-4380")
print("ALL PASS" if ok else "SOME FAILED")
