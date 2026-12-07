"""Compare two frame digest logs per minute and report differences."""
from __future__ import annotations
import json, sys
from pathlib import Path

def load(path):
    rows=[]
    for line in Path(path).read_text().splitlines():
        line=line.strip()
        if not line: continue
        try: rows.append(json.loads(line))
        except Exception: pass
    return rows

def main(argv=None):
    argv = argv or sys.argv[1:]
    if len(argv) < 2:
        print("usage: compare_frames.py <log_a> <log_b>")
        raise SystemExit(2)
    a=load(argv[0]); b=load(argv[1])
    # index by (symbol, minute bucket)
    def key(r): return (r.get("symbol"), int(float(r.get("ts",0))//60*60))
    ma={key(r):r for r in a}
    mb={key(r):r for r in b}
    common=sorted(set(ma)&set(mb))
    diffs=[]
    for k in common:
        if ma[k].get("digest") != mb[k].get("digest"):
            diffs.append({"key":k, "a":ma[k].get("digest"), "b":mb[k].get("digest")})
    print(json.dumps({"a_rows":len(a),"b_rows":len(b),"common":len(common),"differences":len(diffs),"sample":diffs[:10]}, indent=2))

if __name__ == "__main__":
    main()
