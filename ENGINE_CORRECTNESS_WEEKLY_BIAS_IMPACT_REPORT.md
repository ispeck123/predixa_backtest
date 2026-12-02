# Engine Correctness Report: Weekly and Intermediate-Candle Look-Ahead Impact

**Scope:** NSEFO Phase-A E-A-X setup generation, current repository implementation  
**Purpose:** Explain the confirmed future-information paths, their downstream trend/zone impact, and timeframe suitability.  
**Disposition:** Verification only. No application code, strategy, data, or database was changed; no replay/backtest was launched.

## Executive summary

The current standard setup-generation path loads the configured E, A, and X CSV series through `load_preprocess_data` at the requested historical timestamp. For weekly CSVs, the filter excludes rows at or after the current Monday boundary. The authorized continuous-futures weekly files use a Sunday date label for a completed *week-shaped* row. On a Monday evaluation that Sunday-labeled row passes the cutoff, even though its OHLC contains the rest of that week's daily data. This exposes future weekly information in any configured weekly role.

The impact is direct at the input boundary and potentially consequential downstream: weekly E or A candles feed trend classification, higher-timeframe zones, veto context, and the E/A regime hierarchy. They can affect long/short permissions, reversal-only requirements, zone proximity/obstruction, setup qualification, and scores. The audit has demonstrated the future OHLC is present in the strategy inputs. It has **not** measured how many historical signals, trades, or P&L values change; full non-empty `process_setup_fc` decision-invariance tests remain unverified.

Separate from weekly leakage, TF3 and TF5 have confirmed unfinished intraday A-candle exposure: the final 75m/125m OHLC is loaded at X evaluations before that A candle closes. The configured X candles at tested boundaries are causally available. This means no complete approved TF configuration is currently free of all confirmed look-ahead paths:

| TF | E-A-X | Finding |
|---|---|---|
| TF1 | M-W-D | Weekly A leakage |
| TF2 | W-D-60 | Weekly E leakage |
| TF3 | D-75-15* | Unfinished 75m A leakage |
| TF4 | W-D-125 | Weekly E leakage |
| TF5 | D-125-25 | Unfinished 125m A leakage |
| TF25 | W-D-75 | Weekly E leakage |

\* The authoritative configured stack includes an additional `sixty` interval (`D-75-60-15`); the setup engine takes the first, second, and last intervals as E, A, X. The 60m element does not fill one of those roles in this path.

**Answer for engine correctness:** none of the six full configurations can presently be described as usable “without worrying about this” (look-ahead risk). TF1/TF2/TF4/TF25 avoid the *unfinished intraday A* issue identified in TF3/TF5, but they retain weekly leakage. TF3/TF5 use daily E and therefore avoid the weekly-role path, but each has its own unfinished intraday A leakage. Do not treat a subset as approved for execution based on this report.

## What is actually aggregated, and what happens at a past timestamp

There are two distinct loader paths:

1. **Setup-generation path:** `SDEnginePipeline.get_candle_series_data` and `get_cmp` call `load_preprocess_data` (`scripts/setup_engine_new.py:236-253`). This loader reads the selected CSV and filters it; it does not dynamically aggregate daily candles into weekly candles. For ordinary historical files without `wo1_available_at`, it retains timestamp rows earlier than `_start_of_current_period` (`scripts/models.py:840-876`). Thus weekly setup input is the stored weekly CSV row, not a newly rebuilt partial weekly candle.
2. **Chart helper:** `load_preprocess_chart_data` has explicit weekly/monthly-from-daily reconstruction (`scripts/models.py:878-916`, `aggregate_from_daily` at `:965+`). It filters daily rows by their stored timestamp `<= last_d_time` and aggregates them into the current week/month. A daily row can be stamped at the session's opening label while carrying that day's final OHLC. At an intraday historical timestamp, this helper can therefore pull in the current day's later high/low/close. This helper is a separate path and was not found on the identified `process_setup_fc` setup-generation path; its use elsewhere should be reviewed separately before relying on historical chart output.

The daily strategy path likewise reads the stored daily CSV and applies the daily cutoff. It does **not** aggregate minute/intraday rows into daily candles at evaluation time. The cutoff is date/session based: after market open the current date is treated as the active daily period and excluded (`scripts/models.py:780-784`). For a past intraday time on a trading date, this generally excludes that date's stored daily final OHLC from the standard strategy loader. The separate chart helper's daily branch is a pass-through (`:917-918`), so it does not provide an intraday partial daily reconstruction.

Consequently, the confirmed weekly defect is not that the setup loader re-aggregates the current week incorrectly at runtime. It is that a stored Sunday-labeled weekly row already contains later weekdays' final OHLC and is considered historical before those later weekdays have occurred.

## Reproducible evidence

Focused test command:

```text
PYTHONPATH=. python tests/test_nsefo_wo2_tfwise_eax.py -v
```

**Actual result:** 6 tests passed, 0 failed, 0 skipped. The tests exercise the `SDEnginePipeline` candle-series and CMP loader methods, the configured weekly role paths, and bounded source fixtures. They establish input availability, not complete non-empty setup-decision invariance.

The source-backed NIFTY continuous futures sample used by the test:

- Evaluation: Monday `2026-02-02 09:15`.
- Selected weekly row label: Sunday `2026-02-01 05:30`.
- That weekly row is retained by the strategy loader, whose weekly cutoff is Monday `2026-02-02 00:00`.
- Weekly row OHLC: O `25521.1`, H `26440.0`, L `24814.0`, C `25891.9`.
- The same high `26440.0` occurs in the later daily row for Tuesday `2026-02-03`; it was not available at the Monday evaluation.

This demonstrates future price information in an actual authorized source file and in the actual strategy loader output. It does not prove every symbol's weekly file has the same exact defect/value; the code path is common, and the source-wide symbol audit is not repeated here.

Intraday A fixtures passed as *reproduction of the defect*:

- TF3: at a valid 15m X decision boundary `10:00`, the 75m A bar opened `09:15`, remains incomplete until `10:30`, and its final OHLC is already included by the loader.
- TF5: at a valid 25m X decision boundary `13:00`, the 125m A bar opened `11:20`, remains incomplete until `13:25`, and its final OHLC is already included by the loader.

The 75m and 125m intervals are also used as X in TF25 and TF4, respectively. At the tested configured X close-label boundaries (`10:30` for 75m and `11:20` for the preceding 125m X candle), the completed X bar is available at the evaluation label. Those X tests do not cure the separate weekly E or intraday A defects in the full configurations.

WO-1 integrity regression command:

```text
PYTHONPATH=. python tests/test_nsefo_recovery_integrity.py -v
```

**Actual result:** 20 tests passed, 0 failed, 0 skipped. This confirms the execution-integrity regression gate remains intact; it does not validate candle causality.

## How the leakage propagates into trend and zone bias

### Trend context and trade direction

`SDEnginePipeline.run` loads E/A/X CandleSeries and current X close (`scripts/setup_engine_new.py:360-372`). The same run then invokes trend-zone processing for E and A and detects X zones (`:413-417`). `TrendCalculator.calculate_full_context` loads/derives E, A, and X data and calculates regimes in hierarchy: E first; A with E as higher-timeframe reference; X with A as higher-timeframe reference (`scripts/trend_engine.py:1643-1664`, `:1698-1727`). Execution permissions and HTF veto are then derived from E/A regimes (`:1730-1735`).

An unavailable weekly close can change any close-dependent E/A classification. Unavailable weekly high/low can alter range/volatility inputs and zone geometry. If the affected weekly frame is E (TF2, TF4, TF25), its contaminated regime is passed into A trend calculation and can cascade to X via A. If it is A (TF1), the contaminated A regime is passed to X and used in execution permission/veto logic. Direction permission or pattern constraints can therefore be different from what the engine could have known at that timestamp.

This is a causal consequence of the verified dependency graph, not a measured assertion that a particular historical trade flipped long-to-short or was added/removed. Quantifying those outcomes requires bounded meaningful end-to-end decision-invariance fixtures or an approved, controlled evaluation; a full replay was not run.

### Zone geometry, selection and setup qualification

Trend-zone detection for E and A consumes the respective candle series (`scripts/setup_engine_new.py:413-416`). Those zones are filtered, checked for violation, reduced to nearest zones, and used in higher-timeframe overhead/below and CMP-inside-zone checks (`:482-501`, `:546-565`). X setup zones are subsequently qualified using the E/A zones: nesting classification and structural-parent selection use both (`:675-700`), while obstruction and entry-path tests query E/A zones (`:708-726`). Gap-zone scoring is also aligned against the E regime (`:662-670`), and the setup extractor consumes the trend context and A zones (`:950-965`).

For a contaminated weekly bar, future high/low can make a weekly demand/supply boundary appear earlier, shift its proximal/distal values, affect invalidation and “nearest” selection, change whether price is considered inside/overhead/below a zone, and change obstruction/nesting. A future close can affect CMP-like or trend classification inputs when it is selected as the latest weekly close. In TF3/TF5, the same kinds of effects apply to the unfinished 75m/125m A bar. These can alter eligibility, setup side, stop/target context, score, or rejection reason.

Exact output deltas in trend regime, zone inventory, score, or trade entries were **not** computed. They remain to be quantified; do not report speculative changes as observed backtest outcomes.

### Entry versus later trade resolution

The inspected worker flow calls `process_setup_fc` to decide setups before the later forward-bar trade-resolution stage. Resolution data is therefore downstream in this path and is not evidence that it caused the entry signal leakage described above. This report concerns information entering the strategy's E/A/X setup decision. It does not re-audit EV-1 or the outcome-resolution policy.

## Timeframe-by-timeframe engine correctness conclusion

| TF | E candle | A candle | X candle / CMP | Bias impact | Verdict |
|---|---|---|---|---|---|
| TF1 M-W-D | Monthly causal in checked path | Weekly row contains OHLC from after Monday evaluation | Daily X/CMP passed the tested availability checks | A trend/zone data can leak into X regime, permissions, vetoes, and setup qualification | **Confirmed look-ahead: weekly A** |
| TF2 W-D-60 | Weekly row contains future within-week OHLC | Daily causal in checked path | 60m X causal at tested close-label boundary; CMP from latest selected X close | E trend and E zones flow into A/X context and HTF filters | **Confirmed look-ahead: weekly E** |
| TF3 D-75-60-15 | Daily causal in checked path | Final 75m OHLC appears before 75m close at multiple 15m evaluations | 15m X causal at tested close boundary | A trend/zones can be based on later same-session prices | **Confirmed look-ahead: 75m A** |
| TF4 W-D-125 | Weekly row contains future within-week OHLC | Daily causal in checked path | 125m X causal at tested close-label boundary | E trend/zones affect A/X context despite causal X | **Confirmed look-ahead: weekly E** |
| TF5 D-125-25 | Daily causal in checked path | Final 125m OHLC appears at 13:00 before 13:25 close | 25m X causal at tested close boundary | A trend/zones can contain post-decision same-session prices | **Confirmed look-ahead: 125m A** |
| TF25 W-D-75 | Weekly row contains future within-week OHLC | Daily causal in checked path | 75m X causal at tested close-label boundary | E trend/zones affect A/X context despite causal X | **Confirmed look-ahead: weekly E** |

**“Can a TF be used without worrying?”** No complete TF combination in the approved six is currently clear of the confirmed input leakages. Four combinations avoid the intraday-A subclass but have weekly leakage; the other two have intraday-A leakage. Passing the X availability check is a component-level result, not a clean configuration verdict. None of the configurations should be authorized as a reduced-scope study on this evidence alone.

## Evidence limits and actions for engine correctness review

- The direct future-data exposure is confirmed by executed tests. It is sufficient to fail look-ahead validity for affected configured roles.
- Full `process_setup_fc` tests with meaningful, non-empty zones/setups and original-vs-truncated/future-mutated decision comparisons remain **UNVERIFIED** for all six TFs. The tested input evidence does not quantify downstream decision/trade differences.
- Holiday-shortened and special-session E/A/X availability remains **UNVERIFIED**.
- No trade-count, performance, hit-rate, or P&L impact estimate is claimed.
- No application correction is proposed or applied here; owner review should decide the intended candle availability semantics and then separately validate any correction.
- Preserve all six cells per symbol in the approved matrix. This report is not approval to remove configurations, reduce universe, or launch replay.

## Relevant implementation locations

- Timeframe definitions: `audit/nsefo_futures_backtest/preflight.py:16-23`.
- E/A/X paths and strategy loaders: `scripts/setup_engine_new.py:224-253`, `:360-372`.
- E/A/X zone detection and trend-context inputs: `scripts/setup_engine_new.py:407-417`, `:482-565`.
- E/A use in setup qualification/scoring: `scripts/setup_engine_new.py:634-726`, `:950-965`.
- Standard loader and weekly/daily cutoffs: `scripts/models.py:765-808`, `:840-876`.
- Separate chart helper weekly/monthly aggregation from daily: `scripts/models.py:878-918`, `:965+`.
- Regime cascade and permissions: `scripts/trend_engine.py:1643-1678`, `:1698-1735`.
- Executed timeframe test: `tests/test_nsefo_wo2_tfwise_eax.py`.

