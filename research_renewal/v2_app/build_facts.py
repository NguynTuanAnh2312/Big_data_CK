"""Build serve/facts.json: the project-level numbers the dashboard shows outside the NB26 extract.

Every value is copied from committed evidence, never recomputed from raw data:
  - report_pack/REPORT_PACK_20261112/03_NUMBERS.json     (NB28: 158 source-located numbers, fold 1)
  - REPORT_PACK_EXT_20261115/03_NUMBERS_EXT.json + tables (NB28b: robustness NB29-NB36)
  - results/10_final_test_20261107/*.csv                 (V1 final TEST, NB10)
  - V2_25B_ETL_20261112T082157Z/tables/*.csv             (ETL throughput, NB25b)
Only aggregate tables are kept. The build stops if any output string looks like a raw meter id (MACnnnnnn) or if a
per-household column is about to be written. The one exploratory summary (NB36_post_hoc) is labelled as such.

Run from research_renewal/:  python v2_app/build_facts.py
"""
import hashlib
import json
import math
import re
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
OUT = Path(__file__).resolve().parent / 'serve' / 'facts.json'
RP1 = ROOT / 'report_pack' / 'REPORT_PACK_20261112'
RP2 = ROOT / 'REPORT_PACK_EXT_20261115'
V1 = ROOT / 'results' / '10_final_test_20261107'
ETL = ROOT / 'V2_25B_ETL_20261112T082157Z' / 'tables'
METER_ID = re.compile(r'MAC\d{6}')
FORBIDDEN_COLUMNS = {'household_hash', 'LCLid', 'meter_id', 'household_id'}
INPUTS = []


def read(path):
    INPUTS.append({'path': path.relative_to(ROOT).as_posix(), 'sha256': hashlib.sha256(path.read_bytes()).hexdigest()})
    return path


def table(path, keep=None, query=None):
    df = pd.read_csv(read(path), encoding='utf-8-sig')
    bad = FORBIDDEN_COLUMNS & set(df.columns)
    if bad:
        raise RuntimeError(f'{path.name} carries per-household columns {bad}; refusing to export')
    if query is not None:
        df = df.query(query)
    if keep:
        df = df[keep]
    return records(df)


def clean(v):
    if isinstance(v, (np.integer,)):
        return int(v)
    if isinstance(v, (np.floating, float)):
        return None if not math.isfinite(float(v)) else float(v)
    if isinstance(v, (np.bool_,)):
        return bool(v)
    return v


def records(df):
    return [{k: clean(v) for k, v in row.items()} for row in df.to_dict('records')]


def numbers():
    raw = json.loads(read(RP1 / '03_NUMBERS.json').read_text(encoding='utf-8'))
    out = {}
    for n in raw['numbers']:
        v = n['value']
        try:
            v = float(v) if not isinstance(v, bool) else v
        except (TypeError, ValueError):
            pass
        out[n['key']] = {'value': v, 'unit': n.get('unit', ''), 'description': n.get('description', ''),
                         'source': f"{n.get('source_file', '')}" + (f" → {n['source_key']}" if n.get('source_key') else '')}
    return out


def conclusions():
    raw = json.loads(read(RP2 / '03_NUMBERS_EXT.json').read_text(encoding='utf-8'))
    return {k: {'branch': v['branch'], 'criterion': v['criterion'], 'sentence': v['run_sentence']} for k, v in raw['conclusions'].items()}


def checks():
    c = pd.read_csv(read(RP2 / '05_CHECKS.csv'), encoding='utf-8-sig')
    t = c.groupby(['nb', 'status']).size().unstack(fill_value=0).reset_index()
    return records(t)


def nb36_post_hoc():
    """Exploratory, added 21/11/2026 after the confirmatory NB36 verdict: how much of the wide CI comes from a few
    households. Aggregates only; no household identifier leaves this function."""
    d = pd.read_csv(read(RP2 / 'tables' / 'NB36_excluded_households.csv'), encoding='utf-8-sig')
    e = d[d['eligible'] == True].dropna(subset=['mase48_gbm_l4', 'mase48_sn48'])  # noqa: E712
    x = (e['mase48_gbm_l4'] - e['mase48_sn48']).to_numpy()
    rng = np.random.default_rng(20131101)
    order = np.sort(x)[::-1]

    def ci(values, stat):
        b = [stat(rng.choice(values, len(values))) for _ in range(2000)]
        return [float(np.percentile(b, 2.5)), float(np.percentile(b, 97.5))]

    trim = lambda v: float(np.mean(np.sort(v)[int(0.05 * len(v)):len(v) - int(0.05 * len(v))]))
    rows = [{'statistic': 'Trung bình (theo giao thức)', 'value': float(x.mean()), 'ci': ci(x, np.mean)},
            {'statistic': 'Trung vị', 'value': float(np.median(x)), 'ci': ci(x, np.median)},
            {'statistic': 'Trung bình cắt 5% mỗi đầu', 'value': trim(x), 'ci': ci(x, trim)}]
    for k in (1, 2):
        y = order[k:]
        rows.append({'statistic': f'Trung bình sau khi bỏ {k} hộ chênh lệch lớn nhất', 'value': float(y.mean()), 'ci': ci(y, np.mean)})
    top = np.sort(order[:2])[::-1]
    return {'label': 'Phân tích khám phá (làm sau khi đã thấy kết quả NB36); kết luận xác nhận vẫn là "không xác nhận".',
            'n': int(len(x)), 'rows': rows, 'top2_diff': [float(v) for v in top],
            'quantiles': {q: float(np.quantile(x, q)) for q in (0.01, 0.05, 0.5, 0.95, 0.99)},
            'diff_histogram': np.histogram(np.clip(x, -1.5, 1.0), bins=50, range=(-1.5, 1.0))[0].tolist()}


def etl_sizes():
    """Bytes of each storage layer: raw CSV from NB01's protocol.json, the rest from NB25b's first run (identical across runs)."""
    csv_bytes = json.loads(read(ROOT / 'results' / '01_source_20261104' / 'protocol.json').read_text(encoding='utf-8'))
    csv_bytes = int(re.search(r'"csv_bytes":\s*(\d+)', json.dumps(csv_bytes)).group(1))
    r = pd.read_csv(read(ETL / 'etl_runs_raw.csv')).iloc[0]
    return [{'layer': 'CSV nguồn (LCL)', 'bytes': csv_bytes, 'source': 'results/01_source_20261104/protocol.json → csv_bytes'},
            {'layer': 'Khóa chuẩn hóa (trung gian)', 'bytes': int(r['bytes_keys']), 'source': 'NB25b etl_runs_raw.csv → bytes_keys'},
            {'layer': 'Silver Parquet', 'bytes': int(r['bytes_silver']), 'source': 'NB25b etl_runs_raw.csv → bytes_silver'},
            {'layer': 'Lưới L4 (hộ × nửa giờ)', 'bytes': int(r['bytes_l4']), 'source': 'NB25b etl_runs_raw.csv → bytes_l4'},
            {'layer': 'Chuỗi L0–L3 (ROLLUP)', 'bytes': int(r['bytes_series_all_levels']), 'source': 'NB25b etl_runs_raw.csv → bytes_series_all_levels (k = 4)'}]


def etl_stages():
    s = pd.read_csv(read(ETL / 'etl_summary.csv'))
    stages = ['E1a_csv_to_keys', 'E1b_keys_to_silver', 'E1c_quarantine', 'E2_l4_grid_fill', 'E3_rollup_write']
    rows = [{'k': int(r['k']), 'stage': st, 'median_s': float(r[f'{st}_median'])} for _, r in s.iterrows() for st in stages]
    return rows


def main():
    t2 = RP2 / 'tables'
    facts = {
        'built_at_utc': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
        'builder': 'v2_app/build_facts.py',
        'numbers': numbers(),
        'robustness': {
            'conclusions': conclusions(),
            'checks': checks(),
            'nb29_fold': table(t2 / 'NB29_fold_comparison.csv'),
            'nb29_hf2': table(t2 / 'NB29_hf2_test.csv'),
            'nb31_curve': table(t2 / 'NB31_data_curve_summary.csv'),
            'nb32_fits': table(t2 / 'NB32_h1_fits.csv'),
            'nb33_speedups': table(t2 / 'NB33_speedups.csv', keep=['workload', 'config', 'master', 'cpus', 'logical_cpus', 'physical_cores',
                                                                    'T_median_s', 'speedup_vs_A', 'speedup_lo', 'speedup_hi']),
            'nb34_h3': table(t2 / 'NB34_h3_tests.csv'),
            'nb35_mase': table(t2 / 'NB35_mase48_by_level.csv', keep=['model', 'window', 'level', 'MASE48', 'family', 'variant', 'MASE48_base',
                                                                       'delta_mase48_pct', 'variant_label']),
            'nb35_dm': table(t2 / 'NB35_dm_tests.csv', keep=['family', 'variant', 'unique_id', 'level', 'mean_diff', 'p', 'p_holm',
                                                              'a_better_significant', 'a_worse_significant']),
            'nb35_floor': table(t2 / 'NB35_h1_floor.csv', keep=['variant', 'model', 'p', 'p_lo', 'p_hi', 'sqrt_alpha1', 'sqrt_alpha1_lo',
                                                                 'sqrt_alpha1_hi', 'variant_label']),
            'nb35_cold': table(t2 / 'NB35_cold_days.csv', keep=['model', 'level', 'MASE48', 'stratum', 'family', 'variant', 'MASE48_base',
                                                                 'delta_mase48_pct', 'days']),
            'nb36_test': table(t2 / 'NB36_h2ext_test.csv'),
            'nb36_groups': table(t2 / 'NB36_metrics_by_group.csv'),
            'nb36_post_hoc': nb36_post_hoc(),
        },
        'v1': {
            'gate_decision': json.loads(read(ROOT / 'results' / '09_v2_hybrid_20261107' / 'summary.json').read_text(encoding='utf-8'))['decision'],
            'train_scope': {k: v for k, v in json.loads(read(V1 / 'pre_test_freeze.json').read_text(encoding='utf-8'))['plan'].items()
                            if k in ('actual_base_train', 'actual_base_validation_stop', 'validation_select')},
            'test': table(V1 / 'test_metrics.csv'),
            'by_load': table(V1 / 'test_errors_by_observed_load.csv', keep=['group', 'model', 'rows', 'MAE_kwh']),
            'by_month': table(V1 / 'test_metrics_by_month.csv', keep=['group', 'model', 'rows', 'MAE_kwh', 'RMSE_kwh']),
        },
        'etl': {
            'scaling': table(ETL / 'etl_scaling.csv'),
            'ledger': table(ETL / 'row_ledger_vs_nb01.csv'),
            'levels': table(ETL / 'reference_fingerprint_nb18.csv', keep=['level', 'rows', 'n_y']),
            'inherited': table(ETL / 'etl_inherited_measurements.csv'),
            'sizes': etl_sizes(),
            'stages': etl_stages(),
        },
    }
    facts['inputs'] = INPUTS
    text = json.dumps(facts, ensure_ascii=False, indent=1, allow_nan=False)
    hit = METER_ID.search(text)
    if hit:
        raise RuntimeError(f'facts.json would contain a raw meter id ({hit.group(0)[:3]}…); refusing to write')
    OUT.write_text(text, encoding='utf-8')
    print(f'wrote {OUT} ({len(text) / 1024:.0f} KiB, {len(INPUTS)} inputs, {len(facts["numbers"])} numbers)')


if __name__ == '__main__':
    main()
