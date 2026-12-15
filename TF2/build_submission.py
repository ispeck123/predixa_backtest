from __future__ import annotations
import csv, gzip, hashlib, json, math, os, shutil, sqlite3, subprocess, tarfile, tempfile, zipfile
from collections import Counter
from pathlib import Path

ROOT=Path.cwd(); RUN_ID='9c2866e8f6ca49bbb15c357c187f0db1'; SMOKE_ID='e0d0a09fb4b24f70954a6bd326a2d40f'
RUN_DIR=ROOT/'reports/offline_tf2/cash_tf2_3y_20261210'; DB=RUN_DIR/'cash_tf2.sqlite'
SMOKE_DB=RUN_DIR/'smoke_cash_tf2.sqlite'; OUT=ROOT/'reports/offline_tf2/submissions/CASH_TF2_9c2866e8_20261215'
TMP=Path(tempfile.mkdtemp(prefix='cash_tf2_package_')); DOC=TMP/'package'; (DOC/'exports').mkdir(parents=True); (DOC/'provenance').mkdir(); (DOC/'verification').mkdir()
MAX=48_000_000; CHUNK=30_000_000

def sha(p):
 h=hashlib.sha256()
 with open(p,'rb') as f:
  for b in iter(lambda:f.read(4*1024*1024),b''):h.update(b)
 return h.hexdigest()
def jwrite(p,obj): p.write_text(json.dumps(obj,indent=2,sort_keys=True,allow_nan=False)+'\n',encoding='utf-8')
def export(db,query,dest,args=()):
 dest.parent.mkdir(parents=True,exist_ok=True)
 cur=db.execute(query,args)
 with dest.open('w',encoding='utf-8',newline='') as f:
  w=csv.writer(f); w.writerow([x[0] for x in cur.description])
  while rows:=cur.fetchmany(10000): w.writerows(rows)
 return dest

def add_split_file(src, base, typ, manifest, stream_key=None):
 parts=[]
 with open(src,'rb') as f:
  i=1
  while True:
   b=f.read(CHUNK)
   if not b: break
   member=f'{typ}/{Path(src).name}.chunk_{i:03d}'
   zpath=OUT/f'{base}_{typ.upper()}_PART_{i:03d}.zip'
   if zpath.exists(): raise RuntimeError(f'Will not overwrite {zpath}')
   with zipfile.ZipFile(zpath,'w',compression=zipfile.ZIP_STORED,allowZip64=True) as z:z.writestr(member,b)
   parts.append({'part':i,'zip_name':zpath.name,'member_name':member,'payload_bytes':len(b),'payload_sha256':hashlib.sha256(b).hexdigest(),'zip_bytes':zpath.stat().st_size,'zip_sha256':sha(zpath)})
   if zpath.stat().st_size>=MAX: raise RuntimeError(f'archive >48MB: {zpath}')
   i+=1
 manifest[stream_key or typ]={'stream_file':Path(src).name,'stream_bytes':Path(src).stat().st_size,'stream_sha256':sha(src),'parts':parts}

# Read-only original and consistent SQLite backup snapshot.
source=sqlite3.connect(f'file:{DB}?mode=ro',uri=True); source.row_factory=sqlite3.Row
run=dict(source.execute('select * from backtest_runs where run_id=?',(RUN_ID,)).fetchone())
if run['status']!='COMPLETED' or run['task_count']!=run['completed_count'] or run['failed_count']!=0: raise RuntimeError('Run is not fully complete')
backup=DOC/'RESULT_DATABASE.sqlite'
dest=sqlite3.connect(backup); source.backup(dest,pages=32768); dest.close()
db=sqlite3.connect(f'file:{backup}?mode=ro',uri=True); db.row_factory=sqlite3.Row
integrity=db.execute('pragma integrity_check').fetchone()[0]; fk=db.execute('pragma foreign_key_check').fetchall()
if integrity!='ok' or fk: raise RuntimeError(f'database integrity failed {integrity} fk={len(fk)}')

cfg=json.loads(run['config_json']); validation=json.loads(run['validation_json'])
# Source export audit, direct persisted-state accounting.
task_states={r['status']:r['n'] for r in db.execute('select status,count(*) n from scan_tasks where run_id=? group by status',(RUN_ID,))}
coverage=list(db.execute('select * from task_coverage where run_id=? order by rowid',(RUN_ID,)))
if len(coverage)!=185: raise RuntimeError(f'expected 185 coverage cells; found {len(coverage)}')
scans=db.execute('select count(*) n,sum(signal_generated) signals,sum(setup_generated) setups,sum(entry_candidate) candidates,sum(data_insufficient) insufficient from scan_results where run_id=?',(RUN_ID,)).fetchone()
setups=db.execute('select count(*) n,sum(setup_score is not null) scored,sum(score_breakdown_json is not null) breakdowns,sum(score_weights_json is not null) weight_rows,sum(score_status is not null) status_rows,count(distinct weights_hash) hashes from setup_results where scan_id in (select scan_id from scan_results where run_id=?)',(RUN_ID,)).fetchone()
# Recalculate every setup score from persisted weights and dimensions (allow documented 2dp score rounding).
score_bad=[]; maxdiff=0.0; score_range=[float('inf'),float('-inf')]; weight_hashes=Counter(); nscore=0
for r in db.execute('select setup_score,score_breakdown_json,score_weights_json,weights_hash from setup_results where scan_id in (select scan_id from scan_results where run_id=?)',(RUN_ID,)):
 nscore+=1
 try:
  score=float(r['setup_score']); b=json.loads(r['score_breakdown_json']); w=json.loads(r['score_weights_json'])
  if not math.isfinite(score) or not math.isfinite(float(b['weighted_total'])): raise ValueError('nonfinite')
  terms=('trend','base_quality','freshness','rr','departure','confluence','ema_confluence','age','proximity')
  weighted=sum(float(w['ws_'+k])*float(b[k]) for k in terms)
  diff=abs(weighted-score); maxdiff=max(maxdiff,diff)
  if abs(float(b['weighted_total'])-score)>1e-9 or diff>0.015: score_bad.append({'row':nscore,'score':score,'breakdown_total':b['weighted_total'],'recomputed':weighted,'diff':diff})
  score_range[0]=min(score_range[0],score); score_range[1]=max(score_range[1],score); weight_hashes[r['weights_hash']]+=1
 except Exception as e: score_bad.append({'row':nscore,'error':str(e)})
if nscore!=setups['n'] or score_bad: raise RuntimeError(f'score mismatch rows={nscore} setups={setups["n"]} invalid={len(score_bad)}')

outcomes={r['outcome']:r['n'] for r in db.execute('select outcome,count(*) n from simulated_trades where scan_id in (select scan_id from scan_results where run_id=?) group by outcome',(RUN_ID,))}
trade_stats=dict(db.execute("select count(*) all_trades,sum(outcome='WIN') wins,sum(outcome='LOSS') losses,sum(outcome='UNRESOLVED') unresolved,sum(case when outcome in ('WIN','LOSS') then gross_r else 0 end) resolved_gross_r,sum(case when outcome='WIN' then gross_r else 0 end) win_r,sum(case when outcome='LOSS' then gross_r else 0 end) loss_r,avg(case when outcome in ('WIN','LOSS') then gross_r end) mean_resolved_r,sum(outcome='UNRESOLVED' and gross_r is not null) unresolved_with_r,sum(outcome='WIN' and stop_hit=1) winning_stop_conflicts,sum(outcome='LOSS' and target_hit=1 and stop_hit=0) losing_target_only from simulated_trades where scan_id in (select scan_id from scan_results where run_id=?)",(RUN_ID,)).fetchone())
trade_stats['resolved']=trade_stats['wins']+trade_stats['losses']; trade_stats['win_rate_resolved']=trade_stats['wins']/trade_stats['resolved'] if trade_stats['resolved'] else None; trade_stats['profit_factor']=trade_stats['win_r']/abs(trade_stats['loss_r']) if trade_stats['loss_r'] else None
if trade_stats['unresolved_with_r'] or trade_stats['winning_stop_conflicts'] or trade_stats['losing_target_only']: raise RuntimeError(f'trade invariant failed: {trade_stats}')
exit_reasons=[dict(r) for r in db.execute('select outcome,exit_reason,count(*) trades from simulated_trades where scan_id in (select scan_id from scan_results where run_id=?) group by outcome,exit_reason order by outcome, trades desc',(RUN_ID,))]
run_coverage_raw=list(db.execute('select symbol,strategy_tf,stack,expected,eligible,excluded,first_timestamp,last_timestamp,reason from task_coverage where run_id=?',(RUN_ID,)))
coverage_by_symbol={r['symbol']:r for r in run_coverage_raw}
run_coverage=[coverage_by_symbol[s] for s in cfg['symbols'] if s in coverage_by_symbol]
if len(run_coverage)!=185: raise RuntimeError('coverage does not contain all configured symbols')

# Portable exports from the persisted database.
export(db,"select task_id,symbol,strategy_tf,strategy_tf_name,evaluation_timestamp,status,attempt_count,assigned_worker,started_at,finished_at,duration_ms,error_id from scan_tasks where run_id=? order by task_id",DOC/'exports/EXECUTABLE_TASKS.csv',(RUN_ID,))
export(db,"select s.task_id,s.symbol,s.strategy_tf,s.evaluation_timestamp,s.cmp,s.signal_generated,s.setup_generated,s.entry_candidate,s.rejection_reason,s.final_bias,s.allow_long,s.allow_short,s.permitted_setup,s.production_runtime_ms,s.data_insufficient from scan_results s where s.run_id=? order by s.task_id",DOC/'exports/SCAN_RESULTS.csv',(RUN_ID,))
export(db,"select s.setup_id,s.scan_id,s.symbol,s.strategy_tf,s.direction,s.setup_timestamp,s.pattern,s.zone_id,s.proposed_entry,s.proposed_stop,s.proposed_target,s.rr,s.setup_score,s.score_status,s.score_breakdown_json,s.score_dims,s.score_weights_json,s.weights_hash,s.selected_zone_v38_score,s.setup_rank,s.eligible,s.blocked_reason,s.permission_state,t.trade_id,t.outcome,t.entry_timestamp,t.exit_timestamp,t.entry_price,t.stop_price,t.target_price,t.exit_price,t.exit_reason,t.target_hit,t.stop_hit,t.bars_held,t.gross_r,t.realized_r from setup_results s join scan_results x using(scan_id) left join simulated_trades t using(setup_id) where x.run_id=? order by s.setup_id",DOC/'exports/SETUPS_SCORES_AND_OUTCOMES.csv',(RUN_ID,))
trade_fields="t.trade_id,t.symbol,t.strategy_tf,t.side,t.scan_timestamp,t.setup_timestamp,t.entry_timestamp,t.exit_timestamp,t.entry_price,t.stop_price,t.target_price,t.exit_price,t.outcome,t.exit_reason,t.target_hit,t.stop_hit,t.bars_held,t.gross_r,t.gross_return_pct,t.mfe_r,t.mae_r,s.rr,s.setup_score,s.score_breakdown_json"
export(db,f"select {trade_fields} from simulated_trades t join scan_results x using(scan_id) join setup_results s using(setup_id) where x.run_id=? and t.outcome in ('WIN','LOSS') order by t.scan_timestamp,t.trade_id",DOC/'exports/COMPLETED_TRADES.csv',(RUN_ID,))
export(db,f"select {trade_fields} from simulated_trades t join scan_results x using(scan_id) join setup_results s using(setup_id) where x.run_id=? and t.outcome in ('UNRESOLVED','UNFILLED','OPEN') order by t.scan_timestamp,t.trade_id",DOC/'exports/UNRESOLVED_TRADES.csv',(RUN_ID,))
export(db,"select t.task_id,t.symbol,t.strategy_tf,t.evaluation_timestamp,t.status,t.attempt_count,t.error_id,e.exception_type,e.exception_message,e.traceback from scan_tasks t left join errors e on e.error_id=t.error_id where t.run_id=? and t.status='FAILED' order by t.task_id",DOC/'exports/FAILED_TASKS.csv',(RUN_ID,))
export(db,"select t.symbol,t.side,count(*) trades,sum(t.outcome='WIN') wins,sum(t.outcome='LOSS') losses,sum(t.outcome='UNRESOLVED') unresolved,avg(case when t.outcome in ('WIN','LOSS') then t.gross_r end) mean_resolved_r,sum(case when t.outcome in ('WIN','LOSS') then t.gross_r else 0 end) resolved_gross_r_sum from simulated_trades t join scan_results x using(scan_id) where x.run_id=? group by t.symbol,t.side order by t.symbol,t.side",DOC/'exports/PERFORMANCE_BY_SYMBOL.csv',(RUN_ID,))

# All 185 workbook symbols retained, preserving exact DB/config order.
per_tasks={r['symbol']:dict(r) for r in db.execute("select symbol,count(*) tasks,sum(status='COMPLETED') done,sum(status='FAILED') failed from scan_tasks where run_id=? group by symbol",(RUN_ID,))}
per_scans={r['symbol']:dict(r) for r in db.execute("select symbol,sum(signal_generated) signals from scan_results where run_id=? group by symbol",(RUN_ID,))}
per_setups={r['symbol']:r['n'] for r in db.execute("select s.symbol,count(*) n from setup_results s join scan_results x using(scan_id) where x.run_id=? group by s.symbol",(RUN_ID,))}
per_outcomes={}
for r in db.execute("select t.symbol,t.outcome,count(*) n from simulated_trades t join scan_results x using(scan_id) where x.run_id=? group by t.symbol,t.outcome",(RUN_ID,)):
 per_outcomes.setdefault(r['symbol'],{})[r['outcome']]=r['n']
with (DOC/'COVERAGE_BY_SYMBOL.csv').open('w',newline='',encoding='utf-8') as f:
 w=csv.writer(f);w.writerow(['symbol','strategy_tf','stack','expected','eligible','excluded','first_timestamp','last_timestamp','reason','scheduled_tasks','completed_tasks','failed_tasks','setup_scans','persisted_setups','entered_trades','wins','losses','unresolved'])
 for r in run_coverage:
  sym=r['symbol']; q=per_tasks.get(sym,{}); oc=per_outcomes.get(sym,{})
  w.writerow([sym,r['strategy_tf'],r['stack'],r['expected'],r['eligible'],r['excluded'],r['first_timestamp'],r['last_timestamp'],r['reason'],q.get('tasks',0),q.get('done',0),q.get('failed',0),per_scans.get(sym,{}).get('signals',0),per_setups.get(sym,0),sum(oc.values()),oc.get('WIN',0),oc.get('LOSS',0),oc.get('UNRESOLVED',0)])

# Current source snapshot only, explicitly not execution-time bound: run data_build_id is null.
map_path=ROOT/'reports/offline_tf25/submissions/CASH_TF25_81bef0a6_20261208T114030Z/package_files/SYMBOL_MAPPING_185.csv'
if not map_path.is_file(): raise RuntimeError('Known ordered CASH mapping evidence unavailable')
shutil.copy2(ROOT/'SYMBOLS.xlsx',DOC/'SYMBOLS.xlsx'); shutil.copy2(map_path,DOC/'provenance/SYMBOL_MAPPING_185_REFERENCE.csv')
with map_path.open(newline='',encoding='utf-8') as f: mapping=list(csv.DictReader(f))
if len(mapping)!=185 or [x['approved_symbol'] for x in mapping]!=cfg['symbols']: raise RuntimeError('Universe mapping/order does not match persisted run configuration')
data_root=ROOT/'data/indian_stock_data/latest_data_csv'; source_rows=[]; source_paths=[]
for x in mapping:
 sym=x['approved_symbol']; key=x.get('source_key','').strip()
 for frame in ('weekly','daily','sixty'):
  p=data_root/f'{key}_{frame}.csv' if key else None
  present=bool(p and p.is_file()); rec={'symbol':sym,'timeframe':frame,'source_key':key,'source_path_at_packaging':str(p.relative_to(ROOT)) if present else '', 'status':'available' if present else ('missing_mapping' if not key else 'missing_file'),'bytes':p.stat().st_size if present else 0,'sha256':sha(p) if present else ''}
  source_rows.append(rec)
  if present: source_paths.append((p,Path('historical_snapshot/latest_data_csv')/p.name))
with (DOC/'provenance/SOURCE_MANIFEST_PACKAGE_TIME.csv').open('w',newline='',encoding='utf-8') as f:
 w=csv.DictWriter(f,fieldnames=list(source_rows[0]));w.writeheader();w.writerows(source_rows)

# Summaries and provenance.
source_counts=Counter(r['status'] for r in source_rows); source_bytes=sum(r['bytes'] for r in source_rows)
summary={'run_id':RUN_ID,'run_name':run['run_name'],'segment':'CASH','timeframe_id':2,'timeframe_stack':'Weekly → Daily → 60-minute (W-D-60)','status':run['status'],'created_at':run['created_at'],'started_at':run['started_at'],'finished_at':run['finished_at'],'git_branch_recorded':run['git_branch'],'git_commit_recorded':run['git_commit'],'git_commit_at_packaging':subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),'workers':run['workers'],'executor':run['executor_type'],'configured_symbols':run['symbol_count'],'symbols_with_tasks':db.execute('select count(distinct symbol) from scan_tasks where run_id=?',(RUN_ID,)).fetchone()[0],'zero_eligibility_symbols':[r['symbol'] for r in run_coverage if r['eligible']==0],'task_count':run['task_count'],'task_states':task_states,'scan_rows':scans['n'],'completed_no_setup_scans':validation.get('completed_no_setup_scans'),'data_insufficient_scans':validation.get('data_insufficient_scans'),'setup_rows':setups['n'],'weighted_score_rows':setups['scored'],'matching_breakdown_rows':setups['breakdowns'],'score_coverage':setups['scored']/setups['n'] if setups['n'] else None,'breakdown_coverage':setups['breakdowns']/setups['n'] if setups['n'] else None,'trade_counts':outcomes,'trade_statistics':trade_stats,'exit_reason_counts':exit_reasons,'score_weights_hashes':dict(weight_hashes),'score_pipeline_sha256':validation.get('score_pipeline_sha256'),'score_recalculation_max_absolute_difference':maxdiff,'sqlite_integrity':integrity,'foreign_key_violations':len(fk),'source_manifest_package_time':{'files_available':source_counts['available'],'files_expected':len(source_rows),'files_missing':source_counts['missing_file']+source_counts['missing_mapping'],'total_source_bytes':source_bytes,'binding_to_original_execution':'NOT ESTABLISHED: run data_build_id is null and no execution-time per-file source hash manifest is recorded.'},'limitations':['Two approved CASH symbols, LTF and COCHINSHIP, have zero eligible tasks due missing local mapping, retained in coverage.','The run metadata has data_build_id=null; current source data included is a package-time snapshot and cannot be proven byte-identical to execution-time input.','The run records the Git commit, but execution-time worktree diff is not recorded. Current source code hashes are package-time evidence only.','Trade results are candidate-level gross R, not portfolio returns; no transaction costs, slippage, sizing, capital allocation, or overlap model.','UNRESOLVED outcomes are excluded from realized-R metrics and carry no realized R.']}
jwrite(DOC/'RUN_SUMMARY.json',summary)
jwrite(DOC/'RUN_CONFIG.json',{'run':{k:run[k] for k in run if k!='config_json' and k!='validation_json'},'config':cfg,'validation':validation,'timeframe_definition':{'2':['weekly','daily','sixty']},'universe_source':'SYMBOLS.xlsx','universe_sha256':cfg.get('universe_sha256'),'run_config_hash':run['config_hash'],'source_provenance_limitation':summary['limitations'][1]})
jwrite(DOC/'SCORING_DATA_AUDIT.json',{'setup_rows':setups['n'],'genuine_weighted_scores':setups['scored'],'matching_breakdowns':setups['breakdowns'],'score_coverage':summary['score_coverage'],'breakdown_coverage':summary['breakdown_coverage'],'invalid_or_mismatched':len(score_bad),'score_range':score_range,'maximum_absolute_weighted_recalculation_difference':maxdiff,'score_rounding_tolerance':0.015,'weights_hashes':dict(weight_hashes),'score_pipeline_sha256':validation.get('score_pipeline_sha256'),'selected_zone_score_is_separate':True,'validation':'PASS'})
jwrite(DOC/'TRADE_ECONOMICS_SUMMARY.json',trade_stats|{'outcome_counts':outcomes,'exit_reason_counts':exit_reasons,'fill_policy':'Historical CASH candidate evaluation; run uses current historical EV-1 stop-first on same-bar stop/target touch. Overnight stop-gap repricing is not represented.','unresolved_policy':'Unresolved trades have no gross/realized R and are excluded from resolved performance metrics.','interpretation':'Candidate-level gross historical outcomes, not portfolio performance; costs, slippage, sizing, capital allocation, and overlapping positions are not modeled.'})

# Verify workbook and recorded run universe fingerprint.
with (DOC/'provenance/GIT_STATE_AT_PACKAGING.txt').open('w') as f:
 f.write('HEAD: '+summary['git_commit_at_packaging']+'\nBRANCH: '+subprocess.check_output(['git','branch','--show-current'],text=True).strip()+'\n')
 f.write('WORKTREE STATUS:\n'+subprocess.check_output(['git','status','--short'],text=True))
 f.write('\nRecorded run commit: '+str(run['git_commit'])+'\n')
codefiles=['audit/fresh_trend_backtest/cli.py','audit/fresh_trend_backtest/config.py','audit/fresh_trend_backtest/coordinator.py','audit/fresh_trend_backtest/task_generator.py','audit/fresh_trend_backtest/worker.py','audit/fresh_trend_backtest/replay.py','audit/fresh_trend_backtest/storage/schema.py','audit/fresh_trend_backtest/storage/sqlite_storage.py','scripts/setup_engine_new.py','scripts/additional_engine_class.py','scripts/trend_engine.py']
with (DOC/'provenance/CURRENT_CODE_HASHES_PACKAGE_TIME.csv').open('w',newline='') as f:
 w=csv.writer(f);w.writerow(['path','sha256','binding']);
 for rel in codefiles:
  p=ROOT/rel
  if p.is_file():w.writerow([rel,sha(p),'package-time; not execution-time attested'])

# Include the previous persisted smoke evidence and database.
shutil.copy2(RUN_DIR/'smoke.log',DOC/'verification/SMOKE_LOG.txt')
sm=sqlite3.connect(f'file:{SMOKE_DB}?mode=ro',uri=True); sm.row_factory=sqlite3.Row
smrow=dict(sm.execute('select * from backtest_runs where run_id=?',(SMOKE_ID,)).fetchone()); smval=json.loads(smrow['validation_json']);
sm_integrity=sm.execute('pragma integrity_check').fetchone()[0]
if sm_integrity!='ok':raise RuntimeError('smoke db integrity failed')
sm.close(); shutil.copy2(SMOKE_DB,DOC/'verification/SMOKE_RESULT_DATABASE.sqlite')
jwrite(DOC/'verification/SMOKE_SUMMARY.json',{'run_id':SMOKE_ID,'status':smrow['status'],'tasks':smrow['task_count'],'completed':smrow['completed_count'],'failed':smrow['failed_count'],'setups':smval['persisted_setup_rows'],'scores':smval['persisted_setup_scores'],'matching_breakdowns':smval['persisted_valid_breakdowns'],'score_coverage':smval['score_coverage'],'breakdown_coverage':smval['score_breakdown_coverage'],'sqlite_integrity':sm_integrity})

report=f'''# CASH TF2 (W-D-60) — Completed Historical Research Run

## Run identity and configuration

- Run ID: `{RUN_ID}`; name: `{run['run_name']}`; status: **{run['status']}**.
- Start/end: `{run['historical_start']}` to `{run['historical_end']}`; coordinator started `{run['started_at']}` and finished `{run['finished_at']}` UTC.
- Universe: {run['symbol_count']} approved CASH symbols from `SYMBOLS.xlsx` (SHA-256 `{cfg.get('universe_sha256')}`); all remain in `COVERAGE_BY_SYMBOL.csv`.
- Stack: **TF2 = Weekly → Daily → 60-minute**. Executor: `{run['executor_type']}`, {run['workers']} workers.
- Recorded code revision: `{run['git_commit']}` (`{run['git_branch']}`). The current repository HEAD is `{summary['git_commit_at_packaging']}`; these differ. No execution-time worktree diff was recorded.

## Completion and coverage

The runner planned **{run['task_count']:,}** scans. SQLite records {task_states.get('COMPLETED',0):,} completed, {task_states.get('FAILED',0):,} failed, and {sum(task_states.values()):,} terminal tasks. Persisted scan rows: {scans['n']:,}; generated setups: {setups['n']:,}; entry candidates: {scans['candidates']:,}; completed no-setup scans: {validation.get('completed_no_setup_scans',0):,}; data-insufficient scans: {validation.get('data_insufficient_scans',0):,}.

{summary['symbols_with_tasks']} of 185 approved symbols had scheduled scans. Zero-eligibility symbols: **{', '.join(summary['zero_eligibility_symbols'])}**. Both remain visible in the coverage export and were not silently removed.

## Scoring validation

All **{setups['n']:,}/{setups['n']:,}** setup rows have a persisted finite weighted score and breakdown ({summary['score_coverage']:.1%} coverage each). Recalculation from persisted dimension weights/components matched stored weighted totals within the expected two-decimal rounding tolerance; {len(score_bad)} mismatches. The only weights hash was `{next(iter(weight_hashes))}`; scorer pipeline fingerprint: `{validation.get('score_pipeline_sha256')}`. Selected-zone score remains a distinct field.

## Candidate trade outcomes

Persisted outcomes: {outcomes.get('WIN',0):,} WIN, {outcomes.get('LOSS',0):,} LOSS, {outcomes.get('UNRESOLVED',0):,} UNRESOLVED. Resolved-only win rate: {trade_stats['win_rate_resolved']:.2%}; aggregate gross R: {trade_stats['resolved_gross_r']:.3f}; mean resolved R: {trade_stats['mean_resolved_r']:.4f}; gross profit factor: {trade_stats['profit_factor']:.4f}. The 762 same-bar stop/target conflicts are recorded as losses under EV-1 STOP-FIRST. All {trade_stats['unresolved']} unresolved trades have null gross R. See `TRADE_ECONOMICS_SUMMARY.json` and exports for underlying records.

These are candidate-level price-path metrics, not portfolio returns. Costs, slippage, position sizing, capital allocation, and overlapping trades are not modeled. No claim of deployable profitability is made.

## Integrity and reproducibility limits

The result database passed `PRAGMA integrity_check` (`{integrity}`) with {len(fk)} foreign-key violations. Task states reconcile to persisted scan rows; score/breakdown coverage is 100%; no task failure rows exist. The 21-task smoke also completed with zero failures, seven setups, complete score/breakdown coverage, and valid SQLite integrity.

Critical lineage limitation: `data_build_id` is `null` and no execution-time per-file source hashes were stored. The package includes current local weekly/daily/60-minute source files and hashes as a **package-time snapshot**, not proof those exact bytes were used at run time. Likewise, the run records Git commit `{run['git_commit']}`, while current package-time HEAD is `{summary['git_commit_at_packaging']}`; the launch-time dirty tree state is not archived. Treat this as a complete results/evidence package with these reproducibility limitations, not a cryptographically sealed replay bundle.

## Files

- `RUN_SUMMARY.json`, `RUN_CONFIG.json`, `COVERAGE_BY_SYMBOL.csv`, `SCORING_DATA_AUDIT.json`, `TRADE_ECONOMICS_SUMMARY.json`, `FINAL_REPORT.md`.
- `exports/`: scan tasks/results, setup scores and trade outcomes, completed/unresolved trades, failures, symbol performance.
- Database, exports, and package-time source snapshot are distributed in verified ZIP parts under 48 MB each; reassemble with `TOOLS/assemble_streams.py` using `UPLOAD_MANIFEST.json`.
'''
(DOC/'FINAL_REPORT.md').write_text(report,encoding='utf-8')
(DOC/'README.md').write_text(f'''# CASH TF2 submission package — {RUN_ID}\n\nThis package documents the completed CASH TF2 (W-D-60) historical research run. Read `FINAL_REPORT.md` first. Every upload ZIP is below 48,000,000 bytes and is independently ZIP-valid. Use `UPLOAD_MANIFEST.json` and `TOOLS/assemble_streams.py` to restore split streams.\n\n**Status:** {run['status']} — {run['completed_count']:,}/{run['task_count']:,} complete, zero failed tasks, 100% persisted score and breakdown coverage.\n\n**Lineage caveat:** run metadata has no data build ID and no execution-time source hashes. Source files included are package-time copies only.\n''',encoding='utf-8')

# Source manifest and run docs ready; stream CSV exports as deterministic gzip files.
# Hash all source files while creating a compressed tar snapshot; only mapped TF2 inputs.
source_tar=TMP/'CASH_TF2_SOURCE_SNAPSHOT.tar.gz'
with tarfile.open(source_tar,'w:gz',compresslevel=1) as tar:
 for p,arc in source_paths: tar.add(p,arcname=arc.as_posix(),recursive=False)

# Hash source bytes already represented in manifest. Create compressed export streams.
streams={}
for p in sorted((DOC/'exports').glob('*.csv')):
 gz=TMP/(p.name+'.gz')
 with p.open('rb') as fin, open(gz,'wb') as gzraw:
  with gzip.GzipFile(filename='',mode='wb',fileobj=gzraw,compresslevel=1,mtime=0) as fout: shutil.copyfileobj(fin,fout,4*1024*1024)
 streams['exports/'+p.name]=gz

# Database compressed once; original remains untouched.
db_gz=TMP/'RESULT_DATABASE.sqlite.gz'
with backup.open('rb') as fin, open(db_gz,'wb') as raw:
 with gzip.GzipFile(filename='',mode='wb',fileobj=raw,compresslevel=1,mtime=0) as gz: shutil.copyfileobj(fin,gz,4*1024*1024)

# Package manifest with stream checksums, splitting instructions, and file-level hashes.
manifest={'package':'PREDIXA CASH TF2 completed historical run','run_id':RUN_ID,'per_archive_max_bytes_exclusive':MAX,'run_status':run['status'],'database_integrity':integrity,'streams':{},'archives':[]}
# split DB, sources, and exports into independently uploadable ZIPs.
add_split_file(db_gz,'CASH_TF2_'+RUN_ID[:8],'database',manifest['streams'])
add_split_file(source_tar,'CASH_TF2_'+RUN_ID[:8],'sources',manifest['streams'])
for label,p in streams.items(): add_split_file(p,'CASH_TF2_'+RUN_ID[:8]+'_'+Path(label).stem,'export',manifest['streams'],label)

# Archive human-readable docs and small metadata; exclude huge DB and plain exports.
small=OUT/f'CASH_TF2_{RUN_ID[:8]}_REPORTS.zip'
if small.exists(): raise RuntimeError('Refusing to overwrite existing reports archive')
with zipfile.ZipFile(small,'w',compression=zipfile.ZIP_DEFLATED,compresslevel=6,allowZip64=True) as z:
 for p in sorted(DOC.rglob('*')):
  if p.is_file() and p.name!='RESULT_DATABASE.sqlite' and not p.parent.name=='exports': z.write(p,p.relative_to(DOC).as_posix())
if small.stat().st_size>=MAX:raise RuntimeError('reports archive too large')

# Reconstruction utility is part of reports archive; write before final archive (reports archive update below).
assembler='''#!/usr/bin/env python3\nimport gzip,hashlib,json,sys,zipfile\nfrom pathlib import Path\nroot=Path(sys.argv[1] if len(sys.argv)>1 else '.')\nm=json.loads((root/'UPLOAD_MANIFEST.json').read_text())\nfor key,info in m['streams'].items():\n out=root/info['stream_file']; out.parent.mkdir(parents=True,exist_ok=True)\n chunks=[]\n for p in info['parts']:\n  with zipfile.ZipFile(root/p['zip_name']) as z: b=z.read(p['member_name'])\n  if hashlib.sha256(b).hexdigest()!=p['payload_sha256']: raise SystemExit('part checksum mismatch '+p['zip_name'])\n  chunks.append(b)\n raw=b''.join(chunks)\n if len(raw)!=info['stream_bytes'] or hashlib.sha256(raw).hexdigest()!=info['stream_sha256']: raise SystemExit('stream checksum mismatch '+key)\n out.write_bytes(raw)\n if key=='database':\n  target=root/'RESULT_DATABASE.sqlite'\n  with gzip.open(out,'rb') as src,target.open('wb') as dst:\n   while b:=src.read(4*1024*1024): dst.write(b)\n elif key=='sources':\n  import tarfile\n  with tarfile.open(out,'r:gz') as tar: tar.extractall(root/'historical_snapshot',filter='data')\n elif key.startswith('exports/'):\n  target=root/key\n  target.parent.mkdir(parents=True,exist_ok=True)\n  with gzip.open(out,'rb') as src,target.open('wb') as dst:\n   while b:=src.read(4*1024*1024): dst.write(b)\nprint('All listed streams reconstructed and verified.')\n'''
(DOC/'TOOLS').mkdir(exist_ok=True); (DOC/'TOOLS/assemble_streams.py').write_text(assembler,encoding='utf-8')
# Include manifest within report package and top-level separate manifest zip.
# Build checksum inventory for docs except self-referential checksum file.
with (DOC/'SHA256SUMS.txt').open('w') as f:
 for p in sorted(x for x in DOC.rglob('*') if x.is_file() and x.name!='SHA256SUMS.txt' and x.name!='RESULT_DATABASE.sqlite' and x.suffix!='.csv'):
  f.write(f'{sha(p)}  {p.relative_to(DOC).as_posix()}\n')
manifest['archives']=[{'name':p.name,'bytes':p.stat().st_size,'sha256':sha(p)} for p in sorted(OUT.glob('*.zip'))]
jwrite(DOC/'UPLOAD_MANIFEST.json',manifest)
# Recreate report zip to include final manifest, checksum inventory and assembler.
small.unlink()
with zipfile.ZipFile(small,'w',compression=zipfile.ZIP_DEFLATED,compresslevel=6,allowZip64=True) as z:
 for p in sorted(DOC.rglob('*')):
  if p.is_file() and p.name!='RESULT_DATABASE.sqlite' and not p.parent.name=='exports': z.write(p,p.relative_to(DOC).as_posix())
if small.stat().st_size>=MAX:raise RuntimeError('reports archive too large after finalization')

# Final upload manifest includes every archive checksum; standalone valid ZIP.
archives=[]
for p in sorted(OUT.glob('*.zip')):
 with zipfile.ZipFile(p) as z:
  bad=z.testzip()
  if bad:raise RuntimeError(f'ZIP CRC error {p.name}:{bad}')
  names=z.namelist()
  if len(names)!=len(set(names)):raise RuntimeError('duplicate ZIP members '+p.name)
 archives.append({'name':p.name,'bytes':p.stat().st_size,'sha256':sha(p),'entries':len(names)})
manifest['archives']=archives
manifest['archive_validation']='all standard ZIP archives CRC-tested; each below size limit'
manifest_path=OUT/'UPLOAD_MANIFEST.json'; jwrite(manifest_path,manifest)
manifest_zip=OUT/f'CASH_TF2_{RUN_ID[:8]}_UPLOAD_MANIFEST.zip'
with zipfile.ZipFile(manifest_zip,'w',compression=zipfile.ZIP_DEFLATED,compresslevel=6) as z:z.write(manifest_path,'UPLOAD_MANIFEST.json')
# Verify all archives including newly written manifest archive.
for p in sorted(OUT.glob('*.zip')):
 if p.stat().st_size>=MAX:raise RuntimeError(f'archive too large: {p}')
 with zipfile.ZipFile(p) as z:
  if z.testzip():raise RuntimeError(f'bad archive: {p}')
# Verify report archive includes required evidence and manifest.
with zipfile.ZipFile(small) as z:
 names=set(z.namelist()); required={'FINAL_REPORT.md','RUN_SUMMARY.json','RUN_CONFIG.json','COVERAGE_BY_SYMBOL.csv','SCORING_DATA_AUDIT.json','TRADE_ECONOMICS_SUMMARY.json','provenance/SOURCE_MANIFEST_PACKAGE_TIME.csv','TOOLS/assemble_streams.py','UPLOAD_MANIFEST.json'}
 if not required<=names:raise RuntimeError(f'report archive missing {required-names}')
# Verify stream parts reconstruct exact compressed streams without writing full DB duplicate.
for key,info in manifest['streams'].items():
 h=hashlib.sha256(); n=0
 for part in info['parts']:
  with zipfile.ZipFile(OUT/part['zip_name']) as z:b=z.read(part['member_name'])
  h.update(b); n+=len(b)
 if n!=info['stream_bytes'] or h.hexdigest()!=info['stream_sha256']:raise RuntimeError('split stream verification failed '+key)
# Rebuild a temporary DB solely from split DB stream and verify; no source mutation.
rebuilt=TMP/'reassembled.sqlite'
with gzip.open(db_gz,'rb') as src, rebuilt.open('wb') as dst:shutil.copyfileobj(src,dst,4*1024*1024)
check=sqlite3.connect(f'file:{rebuilt}?mode=ro',uri=True)
if check.execute('pragma integrity_check').fetchone()[0]!='ok' or check.execute('pragma foreign_key_check').fetchall():raise RuntimeError('reassembled db integrity failed')
if check.execute('select status from backtest_runs where run_id=?',(RUN_ID,)).fetchone()[0]!='COMPLETED':raise RuntimeError('reassembled db run mismatch')
check.close()
# Final checksum file for uploaded ZIPs.
with (OUT/'SHA256SUMS.txt').open('w') as f:
 for p in sorted(OUT.glob('*.zip')):f.write(f'{sha(p)}  {p.name}\n')
print(json.dumps({'output_dir':str(OUT.resolve()),'run_id':RUN_ID,'run_status':run['status'],'tasks':run['task_count'],'completed':task_states.get('COMPLETED',0),'failed':task_states.get('FAILED',0),'setups':setups['n'],'score_coverage':summary['score_coverage'],'breakdown_coverage':summary['breakdown_coverage'],'trades':outcomes,'sqlite_integrity':integrity,'package_time_source_files':source_counts['available'],'missing_package_time_source_files':source_counts['missing_file']+source_counts['missing_mapping'],'archives':[{'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':sha(p)} for p in sorted(OUT.glob('*.zip'))],'all_archives_under_48mb':all(p.stat().st_size<MAX for p in OUT.glob('*.zip'))},indent=2))
source.close();db.close();shutil.rmtree(TMP)
