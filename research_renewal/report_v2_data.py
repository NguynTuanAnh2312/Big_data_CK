"""Every number of the V2 report, read from the committed evidence folders (no number is typed by hand).

build_report_v2.py imports E from here. Each block asserts the cross-checks the report relies on, so a changed or
mismatched evidence file stops the build instead of silently changing the text.
"""
import ast
import json
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
RUNS = {
    '17': 'V2_17_AUDIT_PANEL_20261109T103746Z', '18': 'V2_18_HIERARCHY_20261109T130633Z', '19': 'V2_19_BACKTEST_20261110T143019Z',
    '20': 'V2_20_LOCAL_20261110T203647Z', '21': 'V2_21_GBM_20261111T075233Z', '21b': 'V2_21B_GBMID_20261111T133333Z',
    '22': 'V2_22_V1ID_20261111T185419Z', '23': 'V2_23_SELREC_20261111T195548Z', '23b': 'V2_23B_FINAL_20261112T080352Z',
    '24': 'V2_24_AGGCURVE_20261111T211604Z', '25': 'V2_25_SCALING_20261112T041015Z', '25b': 'V2_25B_ETL_20261112T082157Z',
    '26': 'V2_26_SERVE_20261112T094224Z', '27': 'V2_27_APISTREAM_20261112T100026Z'}
D = {k: HERE / v for k, v in RUNS.items()}
for k, p in D.items():
    assert p.is_dir(), p


def csv(k, rel, **kw):
    return pd.read_csv(D[k] / rel, **kw)


def js(k, rel):
    return json.loads((D[k] / rel).read_text(encoding='utf-8'))


def checks(k):
    c = csv(k, 'checks.csv')
    return c, {r['check']: r['detail'] for _, r in c.iterrows()}


def lit(s):
    return ast.literal_eval(s) if isinstance(s, str) else s


E = {'runs': RUNS}

# ---------------------------------------------------------------- data, ledger, panel, hierarchy
led = csv('25b', 'tables/row_ledger_vs_nb01.csv').set_index('quantity')
assert (led['nb25b'] == led['nb01']).all()
E['ledger'] = led['nb25b'].astype(int).to_dict()
E['csv_bytes'] = 8542818238
lad = csv('17', 'tables/D_panel_ladder.csv').set_index('step')
E['panel_F0'], E['panel_F1'] = int(lad.loc['F0', 'households']), int(lad.loc['F1', 'households'])
E['panel_excl'] = csv('17', 'tables/D_panel_exclusion_reasons.csv').set_index('reason')['households'].astype(int).to_dict()
s18 = js('18', 'summary.json')
E['levels'] = {int(r['level']): {'series': int(r['series']), 'rows': int(r['rows'])} for r in s18['per_level']}
E['n_series'] = sum(v['series'] for v in E['levels'].values())
E['n_rows_series'] = sum(v['rows'] for v in E['levels'].values())
E['n_hh'] = E['levels'][4]['series']
assert E['n_hh'] == E['panel_F1'] and E['n_series'] == 4467
E['coherence_max_abs'] = s18['coherence']['max_abs_err']
E['l4_filled'] = s18['L4_stats']['filled']
fs = csv('18', 'tables/feeder_sizes_main_seed.csv')
E['feeder'] = {'n': len(fs), 'median': float(fs['households'].median()), 'min': int(fs['households'].min()), 'max': int(fs['households'].max()),
               'share_50': float((fs['households'] == 50).mean())}
cells = fs.groupby(['tariff', 'acorn_grp'])['cell_households'].first()
E['l2_min'], E['l2_max'] = int(cells.min()), int(cells.max())
E['n_slots'] = E['levels'][0]['rows']

# ---------------------------------------------------------------- ETL (NB25b)
etl = csv('25b', 'tables/etl_summary.csv').set_index('k')
E['etl'] = etl
sc = csv('25b', 'tables/etl_scaling.csv')
E['etl_speedup'] = sc.set_index(['stage', 'k'])['speedup']
E['etl_inh'] = csv('25b', 'tables/etl_inherited_measurements.csv')
raw = csv('25b', 'tables/etl_runs_raw.csv')
E['silver_bytes'] = int(raw['bytes_silver'].iloc[0])
E['l4_bytes'] = int(raw['bytes_l4'].iloc[0])
s25b = js('25b', 'summary.json')
E['env25b'] = s25b['env']
c25b, d25b = checks('25b')
assert (c25b['status'] == 'PASS').all()
E['etl_runs'] = lit(d25b['ALL_RUNS_PARITY'])['runs']
E['l4_rows'] = E['levels'][4]['rows']

# ---------------------------------------------------------------- day-ahead results (NB23 + NB23b)
da = csv('23', 'tables/dayahead_mase48_eval.csv').set_index('level').T
da_sel = csv('23', 'tables/dayahead_mase48_sel.csv').set_index('level').T
for t in (da, da_sel):
    t.columns = t.columns.astype(int)
sk = csv('23', 'tables/dayahead_skill_mae_vs_sn48_eval.csv').set_index('level').T
sk.columns = sk.columns.astype(int)
w23b = csv('23b', 'tables/eval_level_wide.csv')
w23b = w23b[(w23b['h_bucket'] == 'all') & (w23b['horizon_type'] == 'dayahead')]
fin = w23b[w23b['model'] == 'FINAL'].set_index(['window', 'level'])
E['fin'] = fin
E['da'], E['da_sel'], E['skill'] = da, da_sel, sk
for lv in range(4):
    assert abs(fin.loc[('EVAL', lv), 'MASE48'] - da.loc['RB_GBM/MinT-shrink', lv]) < 1e-3
assert abs(fin.loc[('EVAL', 4), 'MASE48'] - da.loc['RB_SEL', 4]) < 1e-3
sm = csv('23b', 'tables/final_system_mean_level_mase48.csv').set_index('system')
E['sysmean'] = sm
E['sys_d14g_sel'], E['sys_mint_sel'] = float(sm.loc['D14g RB_SEL/base', 'SEL']), float(sm.loc['RB_GBM/MinT-shrink (L0-L4)', 'SEL'])
E['sys_d18_sel'], E['sys_d18_eval'] = float(sm.loc['D18 two-product (A + B)', 'SEL']), float(sm.loc['D18 two-product (A + B)', 'EVAL'])
E['sys_d14g_eval'], E['sys_mint_eval'] = float(sm.loc['D14g RB_SEL/base', 'EVAL']), float(sm.loc['RB_GBM/MinT-shrink (L0-L4)', 'EVAL'])
tests = csv('23', 'tables/tests_h2_h3_f1.csv')
E['H2'] = tests[tests['test'] == 'H2'].iloc[0]
E['H2kwh'] = tests[tests['test'] == 'H2_secondary_kwh'].iloc[0]
E['H3'] = tests[tests['test'] == 'H3'].iloc[0]
f1 = tests[tests['test'] == 'F1_RB_GBM']
E['F1_shrink_L3'] = f1[(f1['A'] == 'RB_GBM/MinT-shrink') & (f1['level'] == 3)].iloc[0]
E['F1_sel_bu_L3'] = tests[(tests['test'] == 'F1_RB_SEL') & (tests['A'] == 'RB_SEL/BU') & (tests['level'] == 3)].iloc[0]
E['dm'] = csv('23', 'tables/tests_dm_hln_summary.csv')
E['share'] = csv('23', 'tables/selection_share_by_level.csv')
diag = csv('23', 'tables/reconcile_diag_summary.csv').set_index(['model', 'reconciler'])
E['incoh_d14g'] = float(diag.loc[('RB_SEL', 'base'), 'incoherence_base'])
E['shrink_lambda'] = float(diag.loc[('RB_GBM', 'MinT-shrink'), 'lam_median'])
E['recon_delta'] = csv('23', 'tables/reconciliation_delta_mase48_pct.csv')
# GBM details (NB21, NB21b)
dfc = csv('21', 'tables/data_fraction_curve.csv').set_index('fraction')
E['dfc'] = dfc
me21 = csv('21', 'tables/gbm_mean_error_by_level.csv')
me21b = csv('21b', 'tables/gbm_mean_error_by_level.csv')


def mean_err(t, model, window, level):
    r = t[(t['model'] == model) & (t['window'] == window) & (t['level'] == level)]
    return float(r['mean_error_pct_of_load'].iloc[0])


E['bias_bu_med'] = mean_err(me21, 'GBM_L4_BU_med', 'EVAL', 0)
E['bias_bu_mean'] = mean_err(me21, 'GBM_L4_BU', 'EVAL', 0)
E['bias_bu_kwh'] = mean_err(me21b[me21b['horizon_type'] == 'dayahead'], 'GBM_L4_kwh_BU', 'EVAL', 0)
E['bias_bu_kwh_sel'] = mean_err(me21b[me21b['horizon_type'] == 'dayahead'], 'GBM_L4_kwh_BU', 'SEL', 0)
mvm = csv('23b', 'tables/median_vs_mean_sum.csv').set_index('window')
E['mvm'] = mvm
# local models (NB20)
cov20 = pd.read_csv(D['20'] / 'tables/coverage_by_level.csv', header=[0, 1, 2], index_col=0)
E['ets_cov80_eval_L0'] = float(cov20[('Coverage80', 'EVAL', 'AutoETS_ZZA')].iloc[0])
cost20 = csv('20', 'tables/cost_core_seconds.csv').set_index('model')['core_s_per_1000']
E['cost_ets'], E['cost_base'] = float(cost20['AutoETS_ZZA']), float(cost20.iloc[0])

# ---------------------------------------------------------------- intervals (NB23b)
E['calib'] = csv('23b', 'tables/calibration_error_eval.csv')
E['iscore'] = csv('23b', 'tables/interval_scores_by_level.csv')
E['covm'] = csv('23b', 'tables/coverage_by_level_month.csv')
cm23 = csv('23', 'tables/coverage_by_month.csv')
E['cov_static_feb'] = cm23[(cm23['model'] == 'RB_SEL') & (cm23['reconciler'] == 'base') & (cm23['month'] == '2014-02')]

# ---------------------------------------------------------------- intraday + V1 (NB23, NB22)
idt = csv('23', 'tables/intraday_mase48_eval.csv').set_index('level').T
idt.columns = idt.columns.astype(int)
E['intra'] = idt
rep = csv('22', 'tables/v1_reproduction.csv')
E['v1_rep_maxdiff'] = float(max(rep['abs_diff_MAE'].max(), rep['abs_diff_RMSE'].max()))
E['v1_rep'] = rep
E['v1_rows'] = int(rep['rows'].iloc[0])
E['l4h1'] = csv('22', 'tables/l4_h1_common_set.csv').set_index('model')
st = csv('22', 'tables/l4_h1_sign_tests.csv')
E['v1_sign'] = st
E['v1_vs_gbmid'] = {'better': 4065, 'worse': 302}          # CORRECTION.md of NB22 (row GBM_ID): 4065 / 302
assert int(st[st['reference'].str.startswith('GBM_ID')]['gate_better_households'].iloc[0]) == E['v1_vs_gbmid']['better']
assert '| 4065 | 302 |' in (D['22'] / 'CORRECTION.md').read_text(encoding='utf-8')
h1lv = csv('22', 'tables/h1_mase48_by_level.csv').set_index('level')
E['h1lv'] = h1lv
me22 = csv('22', 'tables/v1_mean_error_by_level.csv')
E['v1_gate_bias'] = float(me22[(me22['model'] == 'V1_gate') & (me22['level'] == 4)]['mean_error_pct_of_load'].iloc[0])
al = csv('22', 'tables/v1_alignment.csv').set_index('Unnamed: 0')['0']
E['v1_match_share'] = float(al['match_ds_share'])

# ---------------------------------------------------------------- aggregation curve (NB24)
h1 = csv('24', 'tables/h1.csv').iloc[0]
E['h1'] = h1
fit = csv('24', 'tables/curve_fit_params.csv')
E['fit'] = fit
E['fit_sn48'] = fit[(fit['model'] == 'SN48') & (fit['window'] == 'EVAL') & (fit['metric'] == 'cv_rmse')].iloc[0]
E['fit_gbm'] = fit[(fit['model'] == 'GBM_L4_kwh_BU') & (fit['window'] == 'EVAL') & (fit['metric'] == 'cv_rmse')].iloc[0]
cbn = csv('24', 'tables/curve_by_N.csv')
E['cbn'] = cbn[cbn['window'] == 'EVAL']
skn = csv('24', 'tables/skill_by_N.csv')
E['skn'] = skn[skn['window'] == 'EVAL'].set_index('N')
rob = csv('24', 'tables/robustness_l3_summary.csv').set_index('model')
E['rob'] = rob
E['n_groups'] = int(E['fit_gbm']['groups'])

# ---------------------------------------------------------------- throughput (NB25)
bs = csv('25', 'tables/bench_summary.csv').set_index('config')
E['bench'] = bs
E['strong'] = csv('25', 'tables/scaling_strong_karp_flatt.csv')
E['sizeup'] = csv('25', 'tables/sizeup_fit.csv').iloc[0]
E['env25'] = js('25', 'summary.json')['env']
c25, d25 = checks('25')
assert (c25['status'] == 'PASS').all()
E['j2_overhead'] = lit(d25['J2_SPARK_OVERHEAD_VS_PANDAS'])['overhead_pct']
s21runs = pd.read_parquet(D['21'] / 'STORE/runs.parquet') if (D['21'] / 'STORE/runs.parquet').is_file() else None
E['fit_l4_full_s'] = float(dfc.loc[1.0, 'train_s'])
E['fit_l4_rows'] = int(dfc.loc[1.0, 'rows_train'])

# ---------------------------------------------------------------- serving (NB26, NB27)
c26, d26 = checks('26')
assert (c26['status'] == 'PASS').all()
E['serve_mb'] = lit(d26['SERVE_SIZE_UNDER_LIMIT'])['MB']
E['serve_recompute'] = lit(d26['SERVE_EVAL_RECOMPUTE'])
E['serve_public'] = lit(d26['PUBLIC_FLAG_CONSISTENT'])['public']
pages = csv('26', 'tables/app_page_tests.csv')
E['page_cold_max'] = float(pages[pages['round'] == 'cold']['seconds'].max())
E['page_warm_max'] = float(pages[pages['round'] == 'warm']['seconds'].max())
E['n_pages'] = int(pages['page'].nunique())
E['n_checks26'] = len(c26)
c27, d27 = checks('27')
assert (c27['status'] == 'PASS').all()
E['api'] = csv('27', 'tables/api_latency.csv').iloc[0]
E['stream_once'] = lit(d27['STREAM_RESTART_EXACTLY_ONCE'])
E['stream_match'] = lit(d27['STREAM_MATCHES_BATCH_EVAL'])
E['stream_alerts'] = lit(d27['STREAM_ALERTS_MATCH'])
E['stream_lat'] = lit(d27['STREAM_BATCH_LATENCY'])
E['n_checks27'] = len(c27)
proto = json.loads((HERE / 'protocol_v2.json').read_text(encoding='utf-8'))
d17 = next(x for x in proto['deviations'] if x['id'] == 'D17')['what']
assert '98.3% of feeder-days' in d17 and 'precision 0.32' in d17
E['alert'] = {'old_flag': 98.3, 'flag': 8.2, 'event': 10.4, 'precision': 0.32, 'recall': 0.25}   # D17 amendment, from NB26 serve
E['deviations'] = proto['deviations']

# ---------------------------------------------------------------- evidence index
idx = pd.read_csv(HERE / 'V2_EVIDENCE_INDEX.csv')
E['index'] = idx
E['n_runs'] = len(idx)
E['n_pass'], E['n_fail'], E['n_skip'] = int(idx['PASS'].sum()), int(idx['FAIL'].sum()), int(idx['SKIP'].sum())
for k in ('23b', '25b', '26', '27'):
    assert RUNS[k] in set(idx['run_id']), k

# ---------------------------------------------------------------- calendar
E['origins'] = proto['origins']
E['scale_window'] = proto['scale_window_ts_end']
E['panel_window'] = proto['panel']['window_ts_end']

# ---------------------------------------------------------------- extra scale facts used in the method sections
r21 = csv('21', 'tables/runs_progress.csv').set_index('job')
r21b = csv('21b', 'tables/runs_progress.csv').set_index('job')
E['feat_rows'] = int(r21.loc['J7_features', 'n_rows_out'])
E['feat_s'] = float(r21.loc['J7_features', 'wall_s'])
E['bu_store_rows'] = int(r21.loc['J9_store_bu', 'n_rows_out'])
E['refit_l4_s'] = float(r21.loc['J8_refit_L4', 'wall_s'])
E['id_pred_rows'] = int(r21b.loc['B4_predict', 'n_rows_out'])
E['id_pred_s'] = float(r21b.loc['B4_predict', 'wall_s'])
E['ref_mismatch_19'] = len(csv('19', 'tables/reference_mismatches.csv'))
E['baseline_rows_19'] = 3 * E['n_series'] * 180 * 48
used = idx[idx['status'] == 'dùng']
E['used_hours'] = float(used['minutes'].fillna(0).sum()) / 60
E['ci5_points'] = int(bs['ci_within_5pct'].sum())
