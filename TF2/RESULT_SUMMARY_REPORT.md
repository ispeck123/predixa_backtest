# CASH TF2 — Supplementary SQLite Result Summary

Run ID: `d91b120f6f31a719dbb11bcdfcdac24dd79dc22a` is the recorded code revision. Backtest run: `9c2866e8f6ca49bbb15c357c187f0db1`.

## Execution and integrity

Status **COMPLETED**. 933,418/933,418 tasks completed; 0 failed. The script detected `setup_results`, `simulated_trades`, and `regime_snapshots`. It counted 272,633 setups, 97,311 candidate trades, 185 coverage rows, 20 worker metrics, and zero error rows.

All 272,633 setups have a non-null persisted score (100.0%); all are marked `COMPUTED`. The earlier independent audit also verified 100% score-breakdown coverage and recomputed weighted score totals within rounding tolerance. Score status counts: `{"COMPUTED": 272633}`.

## Resolved candidate trade performance

There were 81,194 resolved candidate trades: 20,616 wins and 60,578 losses. Resolved-only win rate was **25.39%**, average **0.0807 R**, aggregate **6551.1 R**, and gross profit factor **1.108**. BUY figures equal ALL; no SELL trades were recorded.

An additional 16,117 trades are UNRESOLVED and excluded from these performance measures. The result DB records their causes as 9,234 at end of available source history, 6,767 missing resolution candles, and 116 invalid OHLC resolution candles. No unresolved trade has realized R. These figures are candidate-level historical R results; they do not model costs, slippage, sizing, concurrent capital use, or portfolio overlap.

## Exploratory score, regime, and RR breakdowns

The Pearson correlation between setup score and realized R over the 81,194 resolved trades was **0.0096** (near zero). Score-decile mean R is not monotonic: decile 1 0.0306 R, decile 8 -0.0491 R, and decile 10 0.2566 R. This is descriptive only; it does not establish score causality, calibration, or out-of-sample performance.

| X regime | Resolved trades | Win rate | Mean R | Aggregate R | Profit factor |
|---|---:|---:|---:|---:|---:|
| DN | 31,418 | 23.96% | 0.0210 | 658.5 | 1.028 |
| SW | 24,006 | 26.82% | 0.1245 | 2988.0 | 1.170 |
| UP | 25,770 | 25.80% | 0.1127 | 2904.6 | 1.152 |

| Setup RR band | Resolved trades | Win rate | Mean R | Aggregate R | Profit factor |
|---|---:|---:|---:|---:|---:|
| 2.0-2.49 | 18,653 | 31.39% | 0.0295 | 549.7 | 1.043 |
| 2.5-2.99 | 18,240 | 27.69% | 0.0328 | 598.6 | 1.045 |
| 3.0-3.99 | 23,086 | 23.81% | 0.0486 | 1121.6 | 1.064 |
| 4.0+ | 21,215 | 19.86% | 0.2018 | 4281.3 | 1.252 |

## MFE diagnostic

Among 20,616 winners, mean realized R was 3.256, mean MFE was 3.832, and mean/median MFE-minus-realized gap was 0.576/0.289 R. The supplied script’s `pct_2x_runners` measure was 1.5%. This is a winner-only descriptive statistic and should not be read as an exit-policy recommendation.

## Interpretation and lineage

These summaries aggregate independent historical candidate trades and do not model a portfolio. Score-decile and regime slices are exploratory and may be affected by overlapping candidates and shared market periods. The run records 0 failed tasks and 100% score coverage, but source-build lineage is not cryptographically sealed: `data_build_id` was null, and the package-time source hashes cannot prove the same bytes were used at execution. The run’s recorded Git revision is retained in `RUN_CONFIG.json`; the execution-time working-tree diff and full coordinator log were not archived.

The exact user-provided summarizer output is `RESULT_SUMMARY.json`; the script is included as `predixa_result_summary.py`. The summary JSON is 4,080 bytes.
