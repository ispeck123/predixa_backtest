#!/usr/bin/env python3
"""
PREDIXA result-DB summariser.  Reads a run's RESULT_DATABASE.sqlite and writes a
small JSON (<1MB) with everything needed to assess the run — so the full multi-
hundred-MB DB never has to be uploaded.

Usage:   python3 predixa_result_summary.py RESULT_DATABASE.sqlite  [OUT.json]
Default out: RESULT_SUMMARY.json  (upload this one small file)
Stdlib only (sqlite3). Schema-adaptive: detects tables/columns by content, and
 each section is guarded so a schema difference degrades gracefully instead of crashing.
"""
import sqlite3, json, sys, statistics as st, math

DB  = sys.argv[1]
OUT = sys.argv[2] if len(sys.argv)>2 else "RESULT_SUMMARY.json"
con = sqlite3.connect(DB); cur = con.cursor()
def cols(t):
    try: return [c[1] for c in cur.execute(f"PRAGMA table_info('{t}')")]
    except: return []
def has(t,c): return c in cols(t)
tables=[r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'")]
def find(req):
    for t in tables:
        cs=cols(t)
        if all(c in cs for c in req): return t
    return None

out={"db":DB, "tables":{t: cur.execute(f"SELECT COUNT(*) FROM '{t}'").fetchone()[0] for t in tables}}
try:
    rt=find(["status","task_count","completed_count"]) or find(["status","task_count"])
    r=cur.execute(f"SELECT * FROM '{rt}' LIMIT 1").fetchone(); cmap=cols(rt)
    d=dict(zip(cmap,r))
    out["run"]={k:d.get(k) for k in ("git_commit","status","task_count","completed_count","failed_count","engine_version","historical_start","historical_end") if k in d}
except Exception as e: out["run_error"]=str(e)
SET=find(["setup_score","setup_id"])
TR=find(["realized_r","outcome","setup_id"]) or find(["realized_r","outcome"])
REG=find(["X_regime","scan_id"])
out["detected"]={"setups":SET,"trades":TR,"regime":REG}
try:
    tot=cur.execute(f"SELECT COUNT(*) FROM '{SET}'").fetchone()[0]
    nn=cur.execute(f"SELECT COUNT(*) FROM '{SET}' WHERE setup_score IS NOT NULL").fetchone()[0]
    bystat=dict(cur.execute(f"SELECT COALESCE(score_status,'(null)'),COUNT(*) FROM '{SET}' GROUP BY score_status").fetchall()) if has(SET,"score_status") else {}
    out["scoring"]={"setups":tot,"scored_nonnull":nn,"coverage":round(nn/tot,4) if tot else None,"by_status":bystat}
except Exception as e: out["scoring_error"]=str(e)
def perf_rows(rows):
    res=[(rr,o) for rr,o in rows if o in ('WIN','LOSS')]
    w=sum(1 for rr,o in res if o=='WIN'); n=len(res); s=sum(rr for rr,o in res)
    gp=sum(rr for rr,o in res if o=='WIN'); gl=sum(rr for rr,o in res if o=='LOSS')
    return {"n":n,"win_pct":round(w/n*100,2) if n else None,"mean_R":round(s/n,4) if n else None,"PF":round(gp/abs(gl),3) if gl else None,"sum_R":round(s,1)}
try:
    allr=cur.execute(f"SELECT realized_r,outcome FROM '{TR}'").fetchall()
    out["outcomes"]=dict(cur.execute(f"SELECT outcome,COUNT(*) FROM '{TR}' GROUP BY outcome").fetchall())
    out["performance"]={"ALL":perf_rows(allr)}
    if has(TR,"side"):
        for side in ("BUY","SELL"):
            rr=cur.execute(f"SELECT realized_r,outcome FROM '{TR}' WHERE side=?",(side,)).fetchall()
            out["performance"][side]=perf_rows(rr)
except Exception as e: out["performance_error"]=str(e)
try:
    j=cur.execute(f"SELECT t.realized_r,t.outcome,s.setup_score FROM '{TR}' t JOIN '{SET}' s ON t.setup_id=s.setup_id WHERE t.outcome IN ('WIN','LOSS') AND s.setup_score IS NOT NULL").fetchall()
    j.sort(key=lambda x:x[2]); n=len(j); dec=[]
    for i in range(10):
        c=j[i*n//10:(i+1)*n//10]
        if not c: continue
        rr=[x[0] for x in c]; wins=sum(1 for x in c if x[1]=='WIN')
        dec.append({"decile":i+1,"n":len(c),"score_lo":round(min(x[2] for x in c),1),"score_hi":round(max(x[2] for x in c),1),"win_pct":round(wins/len(c)*100,1),"mean_R":round(st.mean(rr),4)})
    xs=[x[2] for x in j]; ys=[x[0] for x in j]; mx=st.mean(xs); my=st.mean(ys)
    cov=sum((x-mx)*(y-my) for x,y in zip(xs,ys)); sx=math.sqrt(sum((x-mx)**2 for x in xs)); sy=math.sqrt(sum((y-my)**2 for y in ys))
    out["score_decile"]={"n":n,"pearson_score_vs_R":round(cov/(sx*sy),4) if sx and sy else None,"deciles":dec}
except Exception as e: out["score_decile_error"]=str(e)
try:
    if REG:
        rows=cur.execute(f"SELECT rs.X_regime,t.side,t.realized_r,t.outcome FROM '{TR}' t JOIN '{REG}' rs ON t.scan_id=rs.scan_id WHERE t.outcome IN ('WIN','LOSS')").fetchall()
        byx={}; bysx={}
        for x,side,rr,o in rows:
            byx.setdefault(x,[]).append((rr,o)); bysx.setdefault(f"{side}/{x}",[]).append((rr,o))
        out["by_X_regime"]={k:perf_rows(v) for k,v in sorted(byx.items())}
        out["by_side_X_regime"]={k:perf_rows(v) for k,v in sorted(bysx.items())}
except Exception as e: out["regime_error"]=str(e)
try:
    rows=cur.execute(f"SELECT s.rr,t.realized_r,t.outcome FROM '{TR}' t JOIN '{SET}' s ON t.setup_id=s.setup_id WHERE t.outcome IN ('WIN','LOSS') AND s.rr IS NOT NULL").fetchall()
    def band(rr): return "2.0-2.49" if rr<2.5 else "2.5-2.99" if rr<3.0 else "3.0-3.99" if rr<4.0 else "4.0+"
    bb={}
    for rr,r,o in rows: bb.setdefault(band(rr),[]).append((r,o))
    out["by_RR_band"]={k:perf_rows(v) for k,v in sorted(bb.items())}
except Exception as e: out["rr_error"]=str(e)
try:
    wins=cur.execute(f"SELECT realized_r,mfe_r FROM '{TR}' WHERE outcome='WIN' AND mfe_r IS NOT NULL").fetchall()
    gaps=[m-r for r,m in wins]
    out["mfe_gap"]={"wins":len(wins),"mean_realized_R":round(st.mean([r for r,m in wins]),3),"mean_MFE_R":round(st.mean([m for r,m in wins]),3),"mean_foregone_R":round(st.mean(gaps),3),"median_foregone_R":round(st.median(gaps),3),"pct_2x_runners":round(sum(1 for r,m in wins if m>=2*r)/len(wins)*100,1)}
except Exception as e: out["mfe_error"]=str(e)
try:
    if "errors" in tables:
        out["failures"]={"error_rows":out["tables"].get("errors",0),"by_type":dict(cur.execute("SELECT exception_type,COUNT(*) FROM errors GROUP BY exception_type").fetchall())}
except Exception as e: out["failures_error"]=str(e)
json.dump(out,open(OUT,"w"),indent=1,default=str)
import os
print(f"wrote {OUT}  ({os.path.getsize(OUT)} bytes)")
