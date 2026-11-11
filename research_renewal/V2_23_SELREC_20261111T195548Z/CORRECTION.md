# Correction for V2_23_SELREC_20261111T195548Z

## The bug
The eval rows of the selected models (`SEL_DA`, `SEL_level_DA`, `SEL_online_DA`, `SEL_ID`, `SEL_level_ID`, `SEL_online_ID`) kept
the `run_id` of their source run (NB19, NB21, NB21b…). Two functions then grouped by that `run_id`:
- `series_metrics` groups by `run_id`. A series whose origins came from several source runs, as in `SEL_online`, was split into
  several partial rows.
- `level_metrics` also groups by `run_id`. Every level containing models from several runs therefore produced one level mean per
  run, and the tables averaged those means.

## Affected outputs
In `tables/` and `figures/`, only the `SEL_*` columns and rows are wrong:
- `dayahead_*` and `intraday_*`, `wmase_m5_dayahead.csv` and `eval_level_wide.csv`;
- G1, at the `SEL_DA` point;
- in `STORE/eval_series.parquet` and `STORE/eval_level.parquet`, the rows of these six models.

Two examples of the wrong values:
- `SEL_DA` L4 EVAL is reported as 1.4931; the correct value is **0.9302**.
- `SEL_online_DA` L0 SEL is reported as 0.9983; the correct value is **0.7103**.

## Not affected
The sufficient statistics (`sae`, `n`, …) were correct, and the following do not depend on the bug:
- the per-series selection (`selection.parquet`);
- reconciliation and all `RB_*` rows, including the final system choice;
- the H2/H3/F1/F2/F3 tests;
- intervals and coverage.

The automatic check `RB_SEL_BASE_MATCHES_SEL_DA` compares pooled sums and did not catch the bug.

## Corrected values
`correction/recompute_sel_tables.py` re-pools `eval_series` per series, ignoring `run_id`, then recomputes the level tables for the
six models. The output files are:
- `correction/*_corrected.csv`;
- `correction/G1_dayahead_by_level_corrected.png`.

After the correction, `SEL_DA` equals `RB_SEL/base` at every level, as it should.

## Builder fix
`build_select_reconcile_notebook.py` now:
- sets `run_id` to NB23's own run id for `sel_ev`;
- adds the check `SERIES_ROWS_UNIQUE`, which requires one row per (horizon, model, reconciler, window, bucket, series) in
  `eval_series`.
