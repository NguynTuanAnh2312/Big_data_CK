"""Build 29b_fold2_select_eval_cpu.ipynb: protocol P1 (decision D20), steps 5-10 of fold 2 (winter 2012-2013).

SEL2 selection (NB23 rules) -> reconciliation of SEL2 origins (two bases x six methods) -> D14g2 choice on SEL2 ->
sel2_frozen.json -> unlock EVAL2 -> scoring, H-F2, secondary tests, fold comparison. Every metric on a fold-2 origin goes
through lock_gate(): a call that touches EVAL2 before sel2_frozen.json exists raises.
"""

import hashlib
import json
import pprint
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '29b_fold2_select_eval_cpu.ipynb'
HARNESS = (HERE / 'v2_harness.py').read_text(encoding='utf-8')
COMMON = (HERE / 'nb29_common.py').read_text(encoding='utf-8')
PROTOCOL_TAG = 'v2-ext-protocol'
PROTOCOL_FILES = ['00_README_QUY_UOC_CHUNG.md', 'P1_NB29_fold2_mua_dong_2012.md', 'P1_NB29_CACH_HIEU.md']


def git(*args):
    return subprocess.run(['git', *args], cwd=HERE, capture_output=True, check=True).stdout


try:
    PROTOCOL_COMMIT = git('rev-list', '-n', '1', PROTOCOL_TAG).decode().strip()
    BUILD_COMMIT = git('rev-parse', 'HEAD').decode().strip()
    TAG_TIME = [l for l in (HERE / 'protocol_ext' / 'TAG_TIME.txt').read_text(encoding='utf-8').splitlines() if l.startswith('tagged_utc')][0].split()[1]
    PROTOCOL_SHA = {f: hashlib.sha256(git('show', f'{PROTOCOL_TAG}:./protocol_ext/{f}')).hexdigest() for f in PROTOCOL_FILES}
    PROTOCOL_SHA['AMENDMENTS.md'] = hashlib.sha256((HERE / 'protocol_ext' / 'AMENDMENTS.md').read_bytes()).hexdigest()
    for f in PROTOCOL_FILES:
        assert hashlib.sha256((HERE / 'protocol_ext' / f).read_bytes()).hexdigest() == PROTOCOL_SHA[f], f'{f} đã đổi sau tag'
except (OSError, subprocess.CalledProcessError, IndexError) as error:
    raise SystemExit(f'Không đọc được tag {PROTOCOL_TAG}: {error}')
HARNESS_SHA256 = hashlib.sha256(HARNESS.encode('utf-8')).hexdigest()
COMMON_SHA256 = hashlib.sha256(COMMON.encode('utf-8')).hexdigest()

# Fold-1 evidence (committed runs). Files are read from the attached NB23/NB23b outputs when present; otherwise from
# the copies embedded here. Either way the sha256 must equal the committed file.
FOLD1_FILES = {'dayahead_mase48_eval.csv': 'V2_23_SELREC_20261111T195548Z', 'reconciliation_delta_mase48_pct.csv': 'V2_23_SELREC_20261111T195548Z',
               'tests_h2_h3_f1.csv': 'V2_23_SELREC_20261111T195548Z', 'final_system_by_level.csv': 'V2_23B_FINAL_20261112T080352Z'}
FOLD1 = {}
for name, run in FOLD1_FILES.items():
    raw = (HERE / run / 'tables' / name).read_bytes()
    FOLD1[name] = {'run': run, 'sha256': hashlib.sha256(raw).hexdigest(), 'text': raw.decode('utf-8')}

COST_TIER = {'SN48': 0, 'SN336': 2, 'SWA7': 3, 'GBM_agg': 4, 'GBM_L4': 4, 'GBM_L4_kwh': 4, 'GBM_L4_kwh_BU': 4, 'AutoTheta': 5, 'AutoETS_ZZA': 6}
CANDIDATES = {'agg': ['SN48', 'SN336', 'SWA7', 'AutoETS_ZZA', 'AutoTheta', 'GBM_agg', 'GBM_L4_kwh_BU'],
              'l4': ['SN48', 'SN336', 'SWA7', 'GBM_L4', 'GBM_L4_kwh']}
P1_FROZEN = {'candidates': CANDIDATES, 'cost_tier': COST_TIER, 'r1_margin': 0.01, 'r2_tie': 0.005, 'min_sel_coverage': 0.99,
             'recon_chunk': 14, 'resid_origins': 28, 'resid_min_origins': 7, 'bootstrap_B': 2000, 'hf2_seed': 20121101,
             'seed': 20131101, 'dm_lag': 7, 'block_days': 7, 'eval2_first': '2012-11-01', 'protocol_tag': PROTOCOL_TAG}
ORIGINS2 = {'SEL': ['2012-09-01', '2012-10-31', 61], 'EVAL': ['2012-11-01', '2013-02-27', 119]}


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


CELLS = []
CELLS.append(md(r'''
# NB29b — Fold 2 mùa đông 2012–2013: chọn trên SEL₂, khóa, chấm EVAL₂ và kiểm định (giao thức P1, quyết định D20; chỉ CPU)

**Phần b** của NB29 hiện thực bước 5–10 của `protocol_ext/P1_NB29_fold2_mua_dong_2012.md`, trên kho dự báo `STORE2` và phân cấp `DATA2` do NB29a tạo.

| Bước | Nội dung | Đầu ra |
|---|---|---|
| 5 | Chọn mô hình theo chuỗi trên SEL₂ (NB23: ứng viên trừ V1, R1 1%, R2 0,5% + bậc chi phí, R3, độ phủ ≥ 99% của SN48) | `selection_sel2.parquet` |
| 6 | Điều hòa hai nền RB_GBM, RB_SEL × BU, TD, MinT-ols, MinT-wls, MinT-wlsvar, MinT-shrink (`reconcile_origin`, phần dư 28 origin, tối thiểu 7) — **chỉ origin SEL₂** | — |
| 7 | D14g₂ = cặp (nền, phương pháp) có MASE48 trung bình đều năm cấp thấp nhất trên SEL₂ | `tables/NB29_d14g2_choice.csv`, `sel2_frozen.json` |
| 8 | D18: A = RB_GBM/MinT-shrink cho L0–L3; B = lựa chọn theo hộ cho L4 | — |
| 9 | **Mở khóa EVAL₂**, chấm, H-F2 và kiểm định phụ | `NB29_mase48_by_level.csv`, `NB29_nmae_by_level.csv`, `NB29_hf2_test.csv`, `NB29_secondary_tests.csv` |
| 10 | So sánh hai fold | `NB29_fold_comparison.csv`, hai hình |

### Khóa EVAL₂

Mọi phép chấm đi qua `lock_gate()`. Hàm này ghi thời điểm của từng lượt gọi vào `tables/NB29_scorer_log.csv` và từ chối lượt nào chạm origin ≥ 01/11/2012 khi `sel2_frozen.json` chưa tồn tại.

Ở bước điều hòa SEL₂, bảng nền chỉ chứa origin và số thực của SEL₂. Vì vậy dữ liệu EVAL₂ không thể lọt vào phép chọn D14g₂, kể cả do lỗi lập trình.

`sel2_frozen.json` ghi sha256 của `selection_sel2.parquet` và của bảng chọn D14g₂. Cuối notebook, cả hai tệp được băm lại để chứng minh chúng không đổi sau khi mở khóa.

### Chạy trên Kaggle

1. **Chạy thử FIXTURE trước.** Đặt `FIXTURE = True` rồi chọn *Run All*. Notebook sinh dữ liệu giả gồm một phân cấp 40 hộ, 28 origin và bảng fold 1 giả. Ô này không đọc dữ liệu thật.
2. Gắn **output của NB29a** (`V2_29_FOLD2_A_…`). Notebook tìm `STORE2` theo manifest và kiểm hash `DATA2`.
3. Tùy chọn: gắn output NB23 và NB23b (thư mục `tables/`). Nếu không gắn, notebook dùng bản sao bảng fold 1 nhúng sẵn. Cả hai nguồn đều được kiểm cùng sha256 với bằng chứng đã commit.
4. Chỉ cần CPU. Thời gian dự kiến 1,5–2,5 giờ.
'''))

CELLS.append(code(r'''
import importlib.util, subprocess, sys
for package, spec in [('pyspark', 'pyspark==4.0.4'), ('pyarrow', 'pyarrow'), ('pandas', 'pandas'), ('scipy', 'scipy'),
                      ('matplotlib', 'matplotlib'), ('IPython', 'IPython'), ('psutil', 'psutil')]:
    if importlib.util.find_spec(package) is None:
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', '-q', spec])
print('Python', sys.version)
'''))

CELLS.append(md(r'''
## Cấu hình

Ứng viên, bậc chi phí, R1/R2, ngưỡng độ phủ, tham số điều hòa và bootstrap lấy từ NB23 và P1. Từ NB23, notebook bỏ các mô hình intraday và V1 (cách hiểu 13). Ứng viên BU cố định là GBM_L4_kwh_BU (cách hiểu 5).

H-F2 dùng seed 20121101 (P1). Các kiểm định phụ dùng seed mặc định của dự án, 20131101. Ở lượt thật, notebook dừng nếu `CONFIG` khác `P1_FROZEN`.
'''))

CELLS.append(code('''
CONFIG = {
    'input_root': '/kaggle/input',
    'output_root': '/kaggle/working',
    'scratch_root': '/tmp',
    'nb29a_root': '',                               # thư mục run NB29a; trống: tìm STORE_MANIFEST.json có run_id V2_29_FOLD2_A_
    'verify_input_hashes': True,
    'candidates': %s,
    'cost_tier': %s,
    'r1_margin': 0.01, 'r2_tie': 0.005, 'min_sel_coverage': 0.99,
    'recon_chunk': 14, 'resid_origins': 28, 'resid_min_origins': 7,
    'bootstrap_B': 2000, 'hf2_seed': 20121101, 'seed': 20131101, 'dm_lag': 7, 'block_days': 7,
    'eval2_first': '2012-11-01',
    'spark_master': 'local[4]', 'cores': 4, 'driver_memory': '10g', 'shuffle_partitions': 64, 'eval_write_partitions': 16,
    'protocol_tag': %r,
    'protocol_commit': %r,
    'protocol_tag_time': %r,
    'protocol_files_sha256': %s,
    'build_commit': %r,
    'harness_sha256': %r,
    'common_sha256': %r,
    'fold1_tables': %s,
    'fixture': False,
}
ORIGINS2 = %s
P1_FROZEN = %s
P1_FROZEN_ORIGINS2 = dict(ORIGINS2)
FOLD1_EMBEDDED = %s
''' % (pprint.pformat(CANDIDATES, width=110), pprint.pformat(COST_TIER, width=110), PROTOCOL_TAG, PROTOCOL_COMMIT, TAG_TIME,
       pprint.pformat(PROTOCOL_SHA, width=110), BUILD_COMMIT, HARNESS_SHA256, COMMON_SHA256,
       pprint.pformat({k: {'run': v['run'], 'sha256': v['sha256']} for k, v in FOLD1.items()}, width=110),
       pprint.pformat(ORIGINS2, width=110), pprint.pformat(P1_FROZEN, width=110, sort_dicts=False, compact=True),
       pprint.pformat({k: v['text'] for k, v in FOLD1.items()}, width=150))))

CELLS.append(md(r'''
## Harness dùng chung (`v2_harness.py`) và hàm chung NB29 (`nb29_common.py`), nguyên văn
'''))
CELLS.append(code(HARNESS))
CELLS.append(code(COMMON))

# ---------------------------------------------------------------- FIXTURE
CELLS.append(md(r'''
## FIXTURE — kiểm thử toàn notebook trên dữ liệu giả

Đặt `FIXTURE = True` rồi chọn *Run All*. Ô này chọn một trong hai nguồn dữ liệu:

- Nếu `FIXTURE_NB29A` trỏ tới output FIXTURE của NB29a, notebook dùng output đó. Cách này kiểm cả chuỗi a → b.
- Nếu không, notebook tự sinh `DATA2` và `STORE2` giả: 40 hộ, 2 tariff, 4 ô L2, 8 lộ, 14 origin SEL₂ và 14 origin EVAL₂ liên tiếp (18/10–14/11/2012). Dự báo giả có mức nhiễu khác nhau theo mô hình.

Trong cả hai trường hợp, bảng fold 1 cũng là bản giả cùng định dạng. Thời gian vận hành được thu nhỏ; `CONFIG_MATCHES_PROTOCOL` báo SKIP. **Ô này không đọc dữ liệu thật.**
'''))

CELLS.append(code(r'''
FIXTURE = False
FIXTURE_ROOT = '/tmp/nb29b_fixture'
FIXTURE_NB29A = ''          # đường dẫn thư mục run NB29a FIXTURE (tùy chọn)


def make_fixture_29b(root):
    """Synthetic DATA2 + STORE2 in the NB29a layout and synthetic fold-1 tables. Nothing real is read."""
    import shutil
    import pyarrow as pa, pyarrow.parquet as pq
    root = Path(root)
    shutil.rmtree(root, ignore_errors=True)
    rng = np.random.default_rng(2912)
    run = root / 'input' / 'nb29a' / 'V2_29_FOLD2_A_FIXTURE'
    d2, s2 = run / 'DATA2', run / 'STORE2'
    labels = pd.date_range('2012-08-01 00:30', '2012-11-15 00:00', freq='30min')
    hour = (labels - pd.Timedelta(minutes=30)).hour.to_numpy()
    shape = 0.15 + 0.45 * np.exp(-((hour - 19) / 2.5) ** 2)
    rows, hh_rows = [], []
    for t in ('Std', 'ToU'):
        for a in ('Affluent', 'Adversity'):
            for f in range(2):
                for i in range(5):
                    mid = f'FIX{len(hh_rows):04d}'
                    fid = f'{t}/{a}/F{f:03d}'
                    hh_rows.append({'meter_id': mid, 'tariff': t, 'acorn_grp': a, 'feeder_idx': f, 'feeder_id': fid, 'l1_id': f'Total/{t}',
                                    'l2_id': f'Total/{t}/{a}', 'l3_id': f'Total/{fid}', 'l4_id': f'Total/{fid}/{mid}', 'seed_main': 20131101})
    hh = pd.DataFrame(hh_rows)
    Y = {r.l4_id: (0.5 + rng.random()) * shape * rng.lognormal(0, 0.35, len(labels)) for r in hh.itertuples()}
    if True:
        Y[hh['l4_id'].iloc[3]][:] = np.where(labels <= pd.Timestamp('2012-09-01'), 0.0, Y[hh['l4_id'].iloc[3]])
    groups = {'Total': list(hh['l4_id'])}
    for col in ('l1_id', 'l2_id', 'l3_id'):
        for k, g in hh.groupby(col):
            groups[k] = list(g['l4_id'])
    for k, members in groups.items():
        Y[k] = np.sum([Y[m] for m in members], axis=0)
    level_of = {'Total': 0, **{k: 1 for k in hh['l1_id']}, **{k: 2 for k in hh['l2_id']}, **{k: 3 for k in hh['l3_id']}, **{k: 4 for k in hh['l4_id']}}
    parent = {**{k: 'Total' for k in hh['l1_id']}, **dict(zip(hh['l2_id'], hh['l1_id'])), **dict(zip(hh['l3_id'], hh['l2_id'])),
              **dict(zip(hh['l4_id'], hh['l3_id']))}
    nhh = {k: len(groups.get(k, [k])) for k in level_of}
    for lvl in range(5):
        p = d2 / 'series_all_levels' / f'level={lvl}'
        p.mkdir(parents=True)
        part = [pd.DataFrame({'unique_id': k, 'ds': labels.astype('datetime64[us]'), 'y': Y[k], 'n_meters': np.int32(nhh[k]),
                              'n_expected': np.int32(nhh[k]), 'is_masked': False, 'is_complete': True}) for k, l in level_of.items() if l == lvl]
        pd.concat(part).to_parquet(p / 'part-0.parquet', index=False)
    scale = labels <= pd.Timestamp('2012-09-01')
    dim = []
    for k, l in level_of.items():
        s = pd.Series(Y[k], index=labels)
        d48 = (s - s.shift(48)).abs()[scale]
        dim.append({'unique_id': k, 'level': l, 'parent_id': parent.get(k), 'n_households': nhh[k], 's48_mae': float(d48.mean()),
                    's48_mse': float((d48 ** 2).mean()), 's48_pairs': int(d48.notna().sum()), 'mean_load_scale': float(s[scale].mean()),
                    'energy_28d': float(s[scale].tail(28 * 48).sum())})
    dim = pd.DataFrame(dim)
    dim['tariff'] = dim['unique_id'].str.split('/').str[1]
    dim['mase_eligible'] = dim['s48_mae'].gt(0)
    dim.sort_values(['level', 'unique_id']).to_parquet(d2 / 'dim_series.parquet', index=False)
    hh.to_parquet(d2 / 'dim_household.parquet', index=False)
    dman = write_manifest(d2, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', {'run_id': 'V2_29_FOLD2_A_FIXTURE', 'fixture': True})

    cal_f = origin_calendar(ORIGINS2)
    schema = pa.schema([('run_id', pa.string()), ('reconciler', pa.string()), ('level', pa.int8()), ('unique_id', pa.string()),
                        ('origin', pa.timestamp('us')), ('ds', pa.timestamp('us')), ('h', pa.int16()), ('yhat', pa.float32()),
                        ('lo80', pa.float32()), ('hi80', pa.float32()), ('lo95', pa.float32()), ('hi95', pa.float32()),
                        ('interval_method', pa.string()), ('status', pa.string()), ('info_max_ds', pa.timestamp('us')),
                        ('inputs_rescaled', pa.bool_())])
    pos = {d: i for i, d in enumerate(labels)}
    noise = {'SN48': None, 'SN336': None, 'SWA7': None, 'AutoETS_ZZA': 0.12, 'AutoTheta': 0.14, 'GBM_agg': 0.05, 'GBM_L4': 0.25, 'GBM_L4_kwh': 0.3}
    fc = {}
    for model, nz in noise.items():
        keep = [k for k, l in level_of.items() if (l == 4) == (model in ('GBM_L4', 'GBM_L4_kwh')) or model in ('SN48', 'SN336', 'SWA7')]
        if model in ('AutoETS_ZZA', 'AutoTheta', 'GBM_agg'):
            keep = [k for k in keep if level_of[k] < 4]
        recs = []
        for o in cal_f['origin']:
            ds = o + pd.to_timedelta(np.arange(1, 49) * 30, unit='min')
            ix = np.array([pos[d] for d in ds])
            for k in keep:
                y = Y[k]
                if model == 'SN48':
                    v = y[ix - 48]
                elif model == 'SN336':
                    v = y[ix - 336]
                elif model == 'SWA7':
                    v = np.mean([y[ix - 48 * j] for j in range(1, 8)], axis=0)
                else:
                    v = np.maximum(y[ix] * (0.95 if model == 'GBM_L4' else 1.0) * (1 + nz * rng.standard_normal(48)), 0)
                recs.append(pd.DataFrame({'unique_id': k, 'level': level_of[k], 'origin': o, 'ds': ds, 'h': np.arange(1, 49), 'yhat': v}))
        fc[model] = pd.concat(recs, ignore_index=True)
    bu = fc['GBM_L4_kwh'].copy()
    anc = []
    for col, lvl in (('l3_id', 3), ('l2_id', 2), ('l1_id', 1)):
        anc.append(pd.DataFrame({'unique_id': hh['l4_id'], 'anc': hh[col], 'lvl': lvl}))
    anc.append(pd.DataFrame({'unique_id': hh['l4_id'], 'anc': 'Total', 'lvl': 0}))
    bu = bu.merge(pd.concat(anc), on='unique_id').groupby(['anc', 'lvl', 'origin', 'ds', 'h'], as_index=False)['yhat'].sum()
    fc['GBM_L4_kwh_BU'] = bu.rename(columns={'anc': 'unique_id', 'lvl': 'level'})
    for model, f in fc.items():
        f = f.assign(run_id='V2_29_FOLD2_A_FIXTURE', reconciler='base', lo80=np.nan, hi80=np.nan, lo95=np.nan, hi95=np.nan,
                     interval_method=None, status='ok', info_max_ds=f['origin'], inputs_rescaled=False)
        f['month'] = f['origin'].dt.strftime('%Y-%m')
        for m_, g in f.groupby('month'):
            p = s2 / 'forecasts' / 'horizon_type=dayahead' / f'model={model}' / f'origin_month={m_}'
            p.mkdir(parents=True)
            g = g.astype({'level': 'int8', 'h': 'int16', 'yhat': 'float32', 'lo80': 'float32', 'hi80': 'float32', 'lo95': 'float32', 'hi95': 'float32'})
            pq.write_table(pa.Table.from_pandas(g[schema.names], schema=schema, preserve_index=False), p / 'part-0.parquet')
    cal_f.to_parquet(s2 / 'origins.parquet', index=False)
    write_manifest(s2, 'STORE_MANIFEST.json', 'store_files_manifest_sha256',
                   {'run_id': 'V2_29_FOLD2_A_FIXTURE', 'input_data_manifest_sha256': dman['data_files_manifest_sha256'],
                    'models': sorted(fc), 'origins': ORIGINS2, 'scored_fold2': False, 'fixture': True})
    (run / 'checks.json').write_text(json.dumps([{'name': 'FIXTURE_SYNTHETIC', 'status': 'PASS', 'value': '', 'rule': '', 'blocking': True}]), encoding='utf-8')
    (run / 'summary.json').write_text(json.dumps({'run_id': 'V2_29_FOLD2_A_FIXTURE', 'panel': {'households': len(hh), 'step': 'F0'}}), encoding='utf-8')
    return run


def make_fold1_fixture_tables(root):
    """Fold-1 tables in the committed formats, with made-up numbers."""
    t = Path(root) / 'input' / 'fold1_tables'
    t.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(1)
    cols = ['SN48', 'GBM_agg', 'GBM_L4', 'RB_GBM', 'RB_GBM/MinT-shrink', 'RB_SEL']
    m = pd.DataFrame({c: 0.7 + 0.5 * rng.random(5) for c in cols}, index=pd.Index(range(5), name='level'))
    m.loc[:3, 'GBM_L4'] = np.nan
    m.to_csv(t / 'dayahead_mase48_eval.csv')
    rows = [{'window': w, 'level': l, 'base_model': b, 'reconciler': r, 'delta_mase48_pct': float(rng.normal(0, 3))}
            for w in ('EVAL', 'SEL') for b in ('RB_GBM', 'RB_SEL') for r in RECONCILERS for l in range(5)]
    pd.DataFrame(rows).to_csv(t / 'reconciliation_delta_mase48_pct.csv', index=False)
    pd.DataFrame([{'test': 'H2', 'A': 'GBM_L4', 'B': 'SN48', 'level': 4, 'mean_diff': -0.3, 'boot_lo': -0.32, 'boot_hi': -0.29, 'supported': True},
                  {'test': 'H3', 'A': 'RB_GBM/MinT-wls', 'B': 'RB_GBM/base', 'level': 3, 'mean_diff': -0.01, 'boot_lo': -0.02, 'boot_hi': -0.005,
                   'supported': True}]).to_csv(t / 'tests_h2_h3_f1.csv', index=False)
    lines = [',,MASE48,MASE48,nMAE,nMAE', 'window,,EVAL,SEL,EVAL,SEL', 'system,level,,,,']
    for s in ('D14g RB_SEL/base', 'D18 two-product (A + B)', 'RB_GBM/MinT-shrink (L0-L4)'):
        for l in range(5):
            v = 0.7 + 0.3 * rng.random(4)
            lines.append(f'{s},{l},' + ','.join(f'{x:.4f}' for x in v))
    (t / 'final_system_by_level.csv').write_text('\n'.join(lines) + '\n', encoding='utf-8')
    return {n: {'run': 'FIXTURE', 'sha256': sha256_file(t / n)} for n in ('dayahead_mase48_eval.csv', 'reconciliation_delta_mase48_pct.csv',
                                                                          'tests_h2_h3_f1.csv', 'final_system_by_level.csv')}


if FIXTURE:
    ORIGINS2 = {'SEL': ['2012-10-18', '2012-10-31', 14], 'EVAL': ['2012-11-01', '2012-11-14', 14]}
    src = Path(FIXTURE_NB29A) if FIXTURE_NB29A else make_fixture_29b(FIXTURE_ROOT)
    f1 = make_fold1_fixture_tables(FIXTURE_ROOT)
    FOLD1_EMBEDDED = {}
    CONFIG.update({'input_root': FIXTURE_ROOT + '/input', 'output_root': FIXTURE_ROOT + '/working', 'scratch_root': FIXTURE_ROOT + '/scratch',
                   'nb29a_root': str(src), 'fold1_tables': f1, 'spark_master': 'local[2]', 'cores': 2, 'driver_memory': '3g',
                   'shuffle_partitions': 8, 'eval_write_partitions': 2, 'fixture': True})
    print('FIXTURE: NB29a =', src)
'''))

# ---------------------------------------------------------------- setup
CELLS.append(md(r'''
## Khởi tạo: cấu hình, môi trường, tag, đầu vào, khóa EVAL₂
'''))

CELLS.append(code(r'''
from datetime import datetime, timezone
from functools import reduce
import io, shutil, time, zipfile
import matplotlib
import matplotlib.pyplot as plt
from scipy import stats
from IPython.display import display
from pyspark.sql import SparkSession

NOTEBOOK = '29b_fold2_select_eval_cpu.ipynb'
T0, T0_UTC = time.perf_counter(), utc_now()
run_id = 'V2_29_FOLD2_B_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
out = Path(CONFIG['output_root']) / run_id
for d in [out / 'tables', out / 'figures', out / 'STORE', out / 'eventlog']:
    d.mkdir(parents=True, exist_ok=True)
scratch = Path(CONFIG['scratch_root']) / (run_id + '_scratch')
scratch.mkdir(parents=True, exist_ok=True)
checks, query_seconds, STAGE_LOG = Checks(out), {}, []
ENV = env_info()
print('run_id:', run_id, '| FIXTURE:', FIXTURE)
print('CONFIG =', json.dumps(jsonable({k: v for k, v in CONFIG.items()}), ensure_ascii=False, indent=1))
print('ORIGINS2 =', ORIGINS2)
print('ENV =', json.dumps(ENV, ensure_ascii=False, indent=1))


def timed(name, action):
    start = time.perf_counter()
    result = action()
    query_seconds[name] = round(time.perf_counter() - start, 2)
    print(f'[{name}] {query_seconds[name]} s')
    return result


def stage(name, t0, s0):
    STAGE_LOG.append({'job': name, 'start_utc': s0, 'end_utc': utc_now(), 'wall_s': round(time.perf_counter() - t0, 2)})


PROTO = assert_protocol_tag(CONFIG, CONFIG['input_root'])
checks.add('PROTOCOL_TAG', True, PROTO, rule='Tag v2-ext-protocol phải tồn tại (commit nhúng lúc dựng); TAG_TIME.txt đính kèm phải trùng commit')
dev = config_deviations(CONFIG, P1_FROZEN)
if ORIGINS2 != P1_FROZEN_ORIGINS2:
    dev['ORIGINS2'] = {'protocol': P1_FROZEN_ORIGINS2, 'config': ORIGINS2}
if FIXTURE:
    checks.add('CONFIG_MATCHES_PROTOCOL', True, {'fixture_overrides': sorted(dev)}, rule='Lượt thật: CONFIG trùng P1_FROZEN', skip=True)
else:
    checks.require('CONFIG_MATCHES_PROTOCOL', not dev, dev or 'trùng mọi khóa', rule='Không đổi tham số, ngưỡng, seed, cửa sổ đã ghi trong P1')

# ---- NB29a output: STORE2 + DATA2
IR = Path(CONFIG['input_root'])
if CONFIG['nb29a_root']:
    a_root = Path(CONFIG['nb29a_root'])
else:
    hits = find_manifests(IR, 'STORE_MANIFEST.json', lambda v: str(v.get('run_id', '')).startswith('V2_29_FOLD2_A_'), 'forecasts')
    checks.require('INPUT_NB29A_FOUND', len(hits) >= 1, [str(h) for h in hits], rule='Output NB29a có STORE2/STORE_MANIFEST.json')
    a_root = hits[-1].parent
store2, data2 = a_root / 'STORE2', a_root / 'DATA2'
sman, s_fp = verify_manifest(store2, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', deep=CONFIG['verify_input_hashes'])
dman, d_fp = verify_manifest(data2, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', sman['input_data_manifest_sha256'],
                             deep=CONFIG['verify_input_hashes'])
checks.require('INPUT_STORE2_INTACT', s_fp['hash_ok'] and (s_fp['files_ok'] or not CONFIG['verify_input_hashes']), s_fp)
checks.require('INPUT_DATA2_INTACT', d_fp['hash_ok'] and (d_fp['files_ok'] or not CONFIG['verify_input_hashes']), d_fp,
               rule='DATA2 có đúng hash mà STORE2 ghi (input_data_manifest_sha256)')
checks.require('INPUT_NOT_SCORED_BEFORE', sman.get('scored_fold2') is False, sman.get('scored_fold2'),
               rule='NB29a không chấm origin nào của fold 2')
checks.require('INPUT_FIXTURE_MATCH', bool(sman.get('fixture')) == bool(FIXTURE),
               {'store_fixture': sman.get('fixture'), 'notebook_fixture': FIXTURE}, rule='Lượt thật không được dùng kho FIXTURE')
a_checks = read_json(a_root / 'checks.json') or []
a_block = [c['name'] for c in a_checks if c.get('status') == 'FAIL' and c.get('blocking', True)]
checks.require('INPUT_NB29A_CHECKS', bool(a_checks) and not a_block,
               {'checks': len(a_checks), 'blocking_fail': a_block,
                'nonblocking_fail': [c['name'] for c in a_checks if c.get('status') == 'FAIL' and not c.get('blocking', True)]},
               rule='Mọi check chặn của NB29a PASS')
a_summary = read_json(a_root / 'summary.json') or {}
checks.require('INPUT_SAME_ORIGINS', sman.get('origins') in (None, ORIGINS2) and len(pd.read_parquet(store2 / 'origins.parquet')) == sum(v[2] for v in ORIGINS2.values()),
               sman.get('origins'))

# ---- fold-1 tables: attached NB23/NB23b outputs, else the embedded copies; same sha256 either way
FOLD1_SRC, fold1_text = {}, {}
for name, meta in CONFIG['fold1_tables'].items():
    found = [p for p in IR.rglob(name) if sha256_file(p) == meta['sha256']] if IR.exists() else []
    if found:
        fold1_text[name], FOLD1_SRC[name] = found[0].read_text(encoding='utf-8'), {'source': str(found[0]), **meta}
    elif name in FOLD1_EMBEDDED and hashlib.sha256(FOLD1_EMBEDDED[name].encode('utf-8')).hexdigest() == meta['sha256']:
        fold1_text[name], FOLD1_SRC[name] = FOLD1_EMBEDDED[name], {'source': 'embedded copy of committed evidence', **meta}
checks.require('INPUT_FOLD1_TABLES', set(fold1_text) == set(CONFIG['fold1_tables']), FOLD1_SRC,
               rule='4 bảng fold 1 (NB23, NB23b) có sha256 trùng bằng chứng đã commit')
INPUTS = {'nb29a': {'path': str(a_root), 'run_id': sman['run_id'], **s_fp}, 'data2': {'path': str(data2), **d_fp},
          'fold1_tables': FOLD1_SRC, 'protocol': PROTO, 'harness_sha256': CONFIG['harness_sha256'], 'common_sha256': CONFIG['common_sha256'],
          'fixture': FIXTURE}
(out / 'inputs.json').write_text(json.dumps(jsonable(INPUTS), ensure_ascii=False, indent=2), encoding='utf-8')

spark = (SparkSession.builder.master(CONFIG['spark_master']).appName('NB29b_fold2_select_eval')
         .config('spark.driver.memory', CONFIG['driver_memory'])
         .config('spark.driver.maxResultSize', '4g')
         .config('spark.sql.shuffle.partitions', str(CONFIG['shuffle_partitions']))
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.sql.sources.partitionOverwriteMode', 'dynamic')
         .config('spark.sql.sources.partitionColumnTypeInference.enabled', 'false')
         .config('spark.sql.autoBroadcastJoinThreshold', str(64 * 1024 * 1024))
         .config('spark.sql.execution.arrow.pyspark.enabled', 'true')
         .config('spark.eventLog.enabled', 'true')
         .config('spark.eventLog.dir', (out / 'eventlog').resolve().as_uri())
         .config('spark.local.dir', str(scratch / 'spark'))
         .getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
ENV['pyspark_session'] = spark.version
dims = pd.read_parquet(data2 / 'dim_series.parquet')
hh = pd.read_parquet(data2 / 'dim_household.parquet')
series = spark.read.parquet(str(data2 / 'series_all_levels')).withColumn('level', F.col('level').cast('tinyint'))
cal = origin_calendar(ORIGINS2)
cal_s = calendar_sdf(spark, cal)
N_O = len(cal)
EVAL2_FIRST = pd.Timestamp(CONFIG['eval2_first'])
EVAL_OI0 = int((cal['window'] == 'SEL').sum())
checks.require('CALENDAR_CONTIGUOUS', bool((cal['origin'].diff().dropna() == pd.Timedelta(days=1)).all())
               and cal.loc[cal['window'] == 'EVAL', 'origin'].min() == EVAL2_FIRST, {'origins': N_O, 'eval_first_index': EVAL_OI0})
oi_tab = F.broadcast(spark.createDataFrame(pd.DataFrame({'origin': cal['origin'].dt.strftime('%Y-%m-%d %H:%M:%S'), 'oi': np.arange(N_O, dtype=np.int32),
                                                         'window': cal['window']})).withColumn('origin', F.col('origin').cast('timestamp_ntz')))
fc_store = spark.read.parquet(str(store2 / 'forecasts')).filter(F.col('horizon_type') == 'dayahead')
EV_COLS = EVAL_KEYS + ['h_bucket'] + EVAL_SUMS
LEVEL_NAMES = ['L0', 'L1', 'L2', 'L3', 'L4']
figure_style(plt)

# ---- the EVAL2 lock
FROZEN = out / 'sel2_frozen.json'
LOCK_LOG = []


def lock_gate(windows, tag):
    """Every scoring call passes here. Touching EVAL2 before sel2_frozen.json exists raises PermissionError."""
    touches = 'EVAL' in windows
    allowed = (not touches) or FROZEN.exists()
    LOCK_LOG.append({'utc': utc_now(), 'call': tag, 'windows': '+'.join(windows), 'touches_eval2': touches,
                     'frozen_exists': FROZEN.exists(), 'allowed': allowed})
    pd.DataFrame(LOCK_LOG).to_csv(out / 'tables' / 'NB29_scorer_log.csv', index=False)
    if not allowed:
        raise PermissionError(f'EVAL2 đang bị khóa: lượt "{tag}" gọi trước khi có sel2_frozen.json')


def score(fc, windows, tag):
    lock_gate(windows, tag)
    ev = aggregate_eval(spark, scored_rows(fc, series, cal, cal_s, windows), 'ev_' + tag).filter(F.col('h_bucket') == 'all')
    p = scratch / f'ev_{tag}'
    timed('SCORE_' + tag, lambda: ev.select(*EV_COLS).write.mode('overwrite').parquet(str(p)))
    return spark.read.parquet(str(p))
'''))

# ---------------------------------------------------------------- step 5 selection
CELLS.append(md(r'''
## Bước 5 — Chọn mô hình theo chuỗi trên SEL₂ (NB23)

Mỗi ứng viên được chấm trên SEL₂ bằng harness: `scored_rows`, rồi `aggregate_eval`, rồi `series_metrics`. Điểm của mỗi ứng viên là MAE gộp trên SEL₂.

- **R1:** giữ SN48, trừ khi ứng viên tốt nhất thắng ≥ 1%.
- **R2:** trong các ứng viên cách ứng viên tốt nhất < 0,5%, lấy bậc chi phí thấp nhất.
- **Điều kiện hợp lệ:** một ứng viên chỉ hợp lệ khi số khe được chấm ≥ 99% của SN48.
- **R3** (dự phòng khi thiếu dự báo) đã nằm trong kho và trong bảng nền ở bước 6.
'''))

CELLS.append(code(r'''
T, S0 = time.perf_counter(), utc_now()
CAND = CONFIG['candidates']
TIER = CONFIG['cost_tier']
cand_models = sorted(set(CAND['agg']) | set(CAND['l4']))
checks.require('CANDIDATES_IN_STORE', set(cand_models) <= set(sman['models']), {'need': cand_models, 'store': sman['models']})
ev_cand_sel = score(fc_store.filter(F.col('model').isin(cand_models)), ['SEL'], 'cand_sel')
per_cand_sel = timed('SERIES_METRICS_SEL', lambda: series_metrics(ev_cand_sel, dims))
lvl_of = dims.set_index('unique_id')['level']


def choose(g, sn_score):
    """NB23 R1/R2 verbatim. g: candidates with columns model, score (lower is better)."""
    g = g.sort_values('score')
    best = g.iloc[0]
    runner = g.iloc[1]['model'] if len(g) > 1 else None
    if not np.isfinite(best['score']) or best['score'] > (1 - CONFIG['r1_margin']) * sn_score:
        return 'SN48', 'parsimony', best['model']
    near = g[g['score'] <= best['score'] * (1 + CONFIG['r2_tie'])].copy()
    near['tier'] = near['model'].map(TIER)
    pick = near.sort_values(['tier', 'score']).iloc[0]['model']
    return pick, ('best' if pick == best['model'] else 'tie_cheaper'), runner


sel_rows = []
for uid, g in per_cand_sel.groupby('unique_id', sort=True):
    lvl = int(lvl_of[uid])
    g = g[g['model'].isin(CAND['l4' if lvl == 4 else 'agg'])]
    sn = g[g['model'] == 'SN48']
    if sn.empty or not (sn['n'].iloc[0] > 0) or not np.isfinite(sn['mae'].iloc[0]):
        sel_rows.append({'unique_id': uid, 'level': lvl, 'horizon_type': 'dayahead', 'chosen_model': 'SN48', 'rule': 'no_sel_data', 'n_eligible': 0})
        continue
    n_sn = float(sn['n'].iloc[0])
    g = g[(g['n'] >= CONFIG['min_sel_coverage'] * n_sn) & g['mae'].notna()]
    sn_mae = float(g.loc[g['model'] == 'SN48', 'mae'].iloc[0])
    pick, rule, runner = choose(g.rename(columns={'mae': 'score'})[['model', 'score']], sn_mae)
    r = g.set_index('model')
    sel_rows.append({'run_id': run_id, 'unique_id': uid, 'level': lvl, 'horizon_type': 'dayahead', 'chosen_model': pick,
                     'score_mase48': r.loc[pick, 'mase48'], 'runner_up': runner, 'sn48_score': r.loc['SN48', 'mase48'],
                     'chosen_mae_sel': r.loc[pick, 'mae'], 'sn48_mae_sel': sn_mae, 'rule': rule, 'n_eligible': len(g)})
selection = pd.DataFrame(sel_rows)
selection['run_id'] = run_id
checks.require('SELECTION_COMPLETE', len(selection) == len(dims) and selection['chosen_model'].notna().all(), len(selection))
selection.to_parquet(out / 'selection_sel2.parquet', index=False)
share = (selection.groupby(['level', 'chosen_model']).size() / selection.groupby('level').size()).rename('share').reset_index()
share.to_csv(out / 'tables' / 'NB29_selection_share_by_level.csv', index=False)
display(share.pivot_table(index='level', columns='chosen_model', values='share').round(3))
checks.add('V1_EXCLUDED', not any('V1' in m or m.startswith('GBM_ID') for m in cand_models + sorted(set(selection['chosen_model']))),
           {'candidates': cand_models, 'chosen': sorted(set(selection['chosen_model']))},
           rule='Ứng viên như NB23(b) trừ V1 và intraday')
ch = F.broadcast(spark.createDataFrame(selection[['unique_id', 'chosen_model']].rename(columns={'chosen_model': 'model'})))


def sel_da(ev):
    return ev.join(ch, ['unique_id', 'model']).withColumn('model', F.lit('SEL_DA')).withColumn('run_id', F.lit(run_id))


stage('select_sel2', T, S0)
'''))

# ---------------------------------------------------------------- step 6 reconciliation
CELLS.append(md(r'''
## Bước 6 — Điều hòa hai nền × sáu phương pháp (NB23), lượt 1: chỉ origin SEL₂

**Nền.**

- **RB_GBM:** GBM_agg cho L0–L3, GBM_L4_kwh cho L4.
- **RB_SEL:** mô hình được chọn ở bước 5 cho từng chuỗi.

Khung là lưới SN48 của STORE2. Ô nào thiếu dự báo nền thì lấy SN48, theo R3, và được đếm.

**Song song.** Các origin được chia thành khối 14 origin. Mỗi khối nhận thêm 28 origin trước nó để làm phần dư. Hàm UDF gọi `reconcile_origin` của harness cho từng origin mục tiêu. Origin chưa có đủ 7 origin trước thì các phương pháp cần phương sai lùi về MinT-wls cấu trúc.

UDF chỉ trả tổng đủ của `eval` (`h_bucket = 'all'`) cho mọi chuỗi, kèm chẩn đoán:

- sai lệch nhất quán so với L4;
- sai lệch cha–con trong L0–L3, dùng cho `A_COHERENT_L0_L3`.

Ở lượt 1, bảng nền **chỉ chứa origin và số thực của SEL₂**.

**Đối chiếu:**

- bản gốc của RB_GBM phải bằng `eval` của GBM_agg/GBM_L4_kwh;
- BU của RB_GBM phải bằng GBM_L4_kwh_BU;
- bản gốc của RB_SEL phải bằng lựa chọn ở bước 5.
'''))

CELLS.append(code(r'''
T, S0 = time.perf_counter(), utc_now()
ORDER, Cm, PARENT, LEVEL = hierarchy_arrays(dims, hh)
NA, NB = Cm.shape
NS = NA + NB
NHH = dims.set_index('unique_id').loc[ORDER, 'n_households'].to_numpy().astype(float)
checks.require('HIERARCHY_MATRIX', NS == len(dims) and np.allclose(np.asarray(Cm.sum(axis=1)).ravel(), NHH[:NA]), {'n_agg': NA, 'n_bottom': NB})
sid_map = F.broadcast(spark.createDataFrame(pd.DataFrame({'unique_id': ORDER, 'sid': np.arange(NS, dtype=np.int32)})))
lvl_map = F.broadcast(spark.createDataFrame(pd.DataFrame({'sid': np.arange(NS, dtype=np.int32), 'unique_id': ORDER, 'level': LEVEL.astype(np.int8)})))
BASES = {0: 'RB_GBM', 1: 'RB_SEL'}
base_choice = pd.concat([
    dims[['unique_id']].assign(base=0, model=np.where(dims['level'] < 4, 'GBM_agg', 'GBM_L4_kwh')),
    selection[['unique_id', 'chosen_model']].rename(columns={'chosen_model': 'model'}).assign(base=1)], ignore_index=True)
bc = F.broadcast(spark.createDataFrame(base_choice[['base', 'unique_id', 'model']]))
fc_src = fc_store.filter(F.col('model').isin(sorted(set(base_choice['model'])))).select('model', 'unique_id', 'origin', 'h', 'yhat')
grid = fc_store.filter(F.col('model') == 'SN48').select('unique_id', 'origin', 'ds', 'h', F.col('yhat').alias('sn48'))
CH, RO, RMIN = CONFIG['recon_chunk'], CONFIG['resid_origins'], CONFIG['resid_min_origins']
K = (N_O + CH - 1) // CH
REC_COLS = ['kind', 'base', 'variant', 'sid', 'oi', 'status', 'n', 'n_missing_fc', 'n_not_ok', 'sae', 'sse', 'say', 'sy', 'sape', 'n_ape',
            'lam', 'max_coh', 'coh_l03', 'incoh', 'neg_share', 'resid_rows', 'wall_s']
REC_SCHEMA = ('kind string, base int, variant string, sid double, oi int, status string, n double, n_missing_fc double, n_not_ok double, '
              'sae double, sse double, say double, sy double, sape double, n_ape double, lam double, max_coh double, coh_l03 double, '
              'incoh double, neg_share double, resid_rows double, wall_s double')


def build_base(windows, tag):
    """Base grid (base, sid, oi, h, yhat, y, filled) for the origins of `windows` only; actuals limited to the same days."""
    lock_gate(windows, tag)
    w = cal[cal['window'].isin(windows)]
    lo, hi = w['origin'].min(), w['origin'].max() + pd.Timedelta(days=1)
    act = series.filter((F.col('ds') > ntz(lo)) & (F.col('ds') <= ntz(hi))).select('unique_id', 'ds', 'y')
    df = (grid.join(oi_tab.filter(F.col('window').isin(list(windows))), 'origin').join(bc, 'unique_id')
          .join(fc_src, ['unique_id', 'model', 'origin', 'h'], 'left').join(act, ['unique_id', 'ds'], 'left').join(sid_map, 'unique_id')
          .select(F.col('base').cast('tinyint').alias('base'), 'sid', F.col('oi').cast('smallint').alias('oi'), F.col('h').cast('tinyint').alias('h'),
                  F.coalesce(F.col('yhat'), F.col('sn48')).cast('double').alias('yhat'), F.col('y').cast('double').alias('y'),
                  F.col('yhat').isNull().alias('filled')))
    p = scratch / f'base_{tag}'
    timed('BASE_' + tag, lambda: df.write.mode('overwrite').parquet(str(p)))
    df = spark.read.parquet(str(p))
    st = df.groupBy('base').agg(F.count('*').alias('rows'), F.sum(F.col('filled').cast('long')).alias('filled'),
                                F.sum(F.col('yhat').isNull().cast('long')).alias('null_after_fill'), F.max('oi').alias('max_oi')).toPandas()
    checks.require(f'BASE_GRID_COMPLETE_{tag.upper()}', bool((st['rows'] == NS * len(w) * DA_H).all() and (st['null_after_fill'] == 0).all()),
                   st.to_dict('records'))
    return df, st


def make_recon(t_min, t_max):
    C_, PARENT_, LEVEL_, NHH_ = Cm, PARENT, LEVEL, NHH
    NS_, NA_, CH_, RO_, RMIN_ = NS, NA, CH, RO, RMIN
    idx13 = np.flatnonzero((LEVEL >= 1) & (LEVEL <= 3))
    par13 = PARENT[idx13]
    up = np.unique(par13)
    cols = REC_COLS

    def recon_chunk(pdf):
        base, k = int(pdf['base'].iat[0]), int(pdf['chunk'].iat[0])
        o_lo = max(0, k * CH_ - RO_)
        t_lo, t_hi = max(k * CH_, t_min), min(k * CH_ + CH_ - 1, t_max)
        if t_hi < t_lo:
            return pd.DataFrame(columns=cols)
        no = t_hi - o_lo + 1
        Yh = np.full((no, NS_, DA_H), np.nan)
        Y = np.full((no, NS_, DA_H), np.nan)
        Fl = np.zeros((no, NS_, DA_H), dtype=bool)
        oi = pdf['oi'].to_numpy().astype(int) - o_lo
        keep = (oi >= 0) & (oi < no)
        ix = (oi[keep], pdf['sid'].to_numpy()[keep].astype(int), pdf['h'].to_numpy().astype(int)[keep] - 1)
        Yh[ix] = pdf['yhat'].to_numpy()[keep]
        Y[ix] = pdf['y'].to_numpy()[keep]
        Fl[ix] = pdf['filled'].to_numpy()[keep]
        ev, dg = [], []
        for t in range(t_lo, t_hi + 1):
            t0 = time.perf_counter()
            ti = t - o_lo
            yh = Yh[ti]
            yh_nan = int(np.isnan(yh).sum())
            yh = np.nan_to_num(yh)
            prev = [p - o_lo for p in range(max(0, t - RO_), t) if p >= o_lo]
            X = None
            if prev:
                R = (Y[prev] - Yh[prev]).transpose(0, 2, 1).reshape(-1, NS_)
                R = R[~np.isnan(R).any(axis=1)]
                X = R if len(R) else None
            res, lam = reconcile_origin(yh, C_, PARENT_, LEVEL_, NHH_, X=X, min_rows=DA_H * RMIN_)
            variants = {'base': (yh, 'ok'), **res}
            yt = Y[ti]
            sc = ~np.isnan(yt)
            ytz = np.nan_to_num(yt)
            for name, (P, status) in variants.items():
                E = np.where(sc, yt - P, 0.0)
                AE = np.abs(E)
                ape_ok = sc & (np.abs(ytz) > 0)
                APE = np.where(ape_ok, AE / np.where(ape_ok, np.abs(ytz), 1.0), 0.0)
                NOK = (sc & Fl[ti]) if name == 'base' else (sc if status != 'ok' else np.zeros_like(sc))
                ev.append(pd.DataFrame({'kind': 'ev', 'base': base, 'variant': name, 'sid': np.arange(NS_, dtype=float), 'oi': t,
                                        'n': sc.sum(1).astype(float), 'n_missing_fc': 0.0, 'n_not_ok': NOK.sum(1).astype(float),
                                        'sae': AE.sum(1), 'sse': (E ** 2).sum(1), 'say': np.where(sc, np.abs(yt), 0.0).sum(1),
                                        'sy': np.where(sc, yt, 0.0).sum(1), 'sape': APE.sum(1), 'n_ape': ape_ok.sum(1).astype(float)}))
                sums = np.zeros_like(P)
                np.add.at(sums, par13, P[idx13])
                dg.append({'kind': 'diag', 'base': base, 'variant': name, 'oi': t, 'status': status, 'lam': lam,
                           'max_coh': float(np.abs(P[:NA_] - C_ @ P[NA_:]).max()), 'coh_l03': float(np.abs(P[up] - sums[up]).max()),
                           'incoh': float(np.abs(P[:NA_] - C_ @ P[NA_:]).sum() / max(np.abs(P[:NA_]).sum(), 1e-12)),
                           'neg_share': float((P < 0).mean()), 'resid_rows': float(0 if X is None else len(X)),
                           'n_missing_fc': float(yh_nan), 'wall_s': time.perf_counter() - t0})
        outdf = pd.concat(ev + [pd.DataFrame(dg)], ignore_index=True).reindex(columns=cols)
        outdf['base'] = base
        outdf['oi'] = outdf['oi'].astype('int64')
        outdf['sid'] = outdf['sid'].astype('float64')
        for c in ('kind', 'variant', 'status'):
            outdf[c] = outdf[c].astype(object)
        return outdf

    return recon_chunk


def reconcile(base_df, t_min, t_max, tag):
    klo = F.greatest(F.ceil((F.col('oi') - (CH - 1)) / CH), F.lit(0))
    khi = F.least(F.floor((F.col('oi') + RO) / CH), F.lit(K - 1))
    ex = (base_df.withColumn('chunk', F.explode(F.sequence(klo.cast('int'), khi.cast('int'))))
          .filter((F.col('chunk') * CH + CH - 1 >= t_min) & (F.col('chunk') * CH <= t_max)))
    rec = ex.groupBy('base', 'chunk').applyInPandas(make_recon(t_min, t_max), REC_SCHEMA)
    p = scratch / f'rec_{tag}'
    timed('RECONCILE_' + tag, lambda: rec.write.mode('overwrite').partitionBy('kind').parquet(str(p)))
    diag = spark.read.parquet(str(p / 'kind=diag')).toPandas()
    diag['model'] = diag['base'].map(BASES)
    diag['origin'] = diag['oi'].map(dict(enumerate(cal['origin'])))
    ev = (spark.read.parquet(str(p / 'kind=ev')).withColumn('sid', F.col('sid').cast('int')).join(lvl_map, 'sid').join(oi_tab, 'oi')
          .select(F.lit(run_id).alias('run_id'), F.lit('dayahead').alias('horizon_type'),
                  F.when(F.col('base') == 0, F.lit(BASES[0])).otherwise(F.lit(BASES[1])).alias('model'),
                  F.col('variant').alias('reconciler'), F.col('level').cast('tinyint').alias('level'), 'unique_id', 'origin', 'window',
                  F.lit('all').alias('h_bucket'), *[F.col(c).cast('int').alias(c) for c in ('n', 'n_missing_fc', 'n_not_ok')],
                  'sae', 'sse', 'say', 'sy', 'sape', F.col('n_ape').cast('int').alias('n_ape'), F.lit(0).alias('n_int'),
                  F.lit(None).cast('int').alias('cov80_hits'), F.lit(None).cast('int').alias('cov95_hits'),
                  F.lit(None).cast('double').alias('pinball_sum'), F.lit(None).cast('double').alias('winkler80_sum')))
    pe = scratch / f'ev_rec_{tag}'
    timed('EV_REC_' + tag, lambda: ev.select(*EV_COLS).write.mode('overwrite').parquet(str(pe)))
    return spark.read.parquet(str(pe)), diag


def lvl_sums(df, model, recon=None, levels=None):
    q = df.filter(F.col('model') == model)
    if recon is not None:
        q = q.filter(F.col('reconciler') == recon)
    if levels is not None:
        q = q.filter(F.col('level').isin(list(levels)))
    return q.groupBy('level', 'window').agg(F.sum('sae').alias('sae'), F.sum('n').alias('n')).toPandas().set_index(['level', 'window']).sort_index()


def rel_diff(a, b):
    j = a.join(b, lsuffix='_a', rsuffix='_b', how='outer')
    return float((np.abs(j['sae_a'] - j['sae_b']) / j['sae_b'].abs().clip(lower=1e-12)).max()), bool((j['n_a'] == j['n_b']).all()), len(j)


def recon_checks(ev_rec, ev_cand, diag, tag):
    src = lvl_sums(ev_cand, 'GBM_agg', levels=range(4)).add(lvl_sums(ev_cand, 'GBM_L4_kwh', levels=[4]), fill_value=0)
    r = rel_diff(lvl_sums(ev_rec, 'RB_GBM', 'base'), src)
    checks.require(f'RB_GBM_BASE_MATCHES_SOURCE_{tag}', r[0] < 1e-6 and r[1], r)
    r = rel_diff(lvl_sums(ev_rec, 'RB_GBM', 'BU', levels=range(4)), lvl_sums(ev_cand, 'GBM_L4_kwh_BU'))
    checks.require(f'RB_GBM_BU_MATCHES_STORED_BU_{tag}', r[0] < 1e-5 and r[1], r)
    r = rel_diff(lvl_sums(ev_rec, 'RB_SEL', 'base'), lvl_sums(sel_da(ev_cand), 'SEL_DA'))
    checks.require(f'RB_SEL_BASE_MATCHES_SELECTION_{tag}', r[0] < 1e-6 and r[1], r)
    n_rec = diag.groupby(['model', 'variant']).size()
    exp_o = int(diag['oi'].nunique())
    checks.require(f'RECONCILED_EVERY_ORIGIN_{tag}', bool((n_rec == exp_o).all()) and len(n_rec) == 2 * (1 + len(RECONCILERS)), n_rec.to_dict())
    recd = diag[diag['variant'] != 'base']
    checks.require(f'RECON_COHERENT_{tag}', float(recd['max_coh'].max()) < 1e-6, {'max_abs_coherence_error': float(recd['max_coh'].max())})


lock_gate(['SEL'], 'reconcile_sel2')
base_sel, bstat_sel = build_base(['SEL'], 'sel2')
checks.require('SEL2_BASE_HAS_ONLY_SEL2', int(bstat_sel['max_oi'].max()) == EVAL_OI0 - 1, bstat_sel.to_dict('records'),
               rule='Bảng nền của lượt 1 chỉ có origin SEL2 (khóa theo cấu trúc)')
ev_rec_sel, diag_sel = reconcile(base_sel, 0, EVAL_OI0 - 1, 'sel2')
recon_checks(ev_rec_sel, ev_cand_sel, diag_sel, 'SEL2')
stage('reconcile_sel2', T, S0)
'''))

# ---------------------------------------------------------------- step 7 D14g2 + freeze
CELLS.append(md(r'''
## Bước 7–8 — D14g₂ trên SEL₂, định nghĩa D18, ghi `sel2_frozen.json`

D14g₂ là cặp (nền, phương pháp) có MASE48 trung bình đều trên năm cấp thấp nhất trên SEL₂. Có 14 cặp: hai nền nhân bảy biến thể, gồm bản gốc và sáu phương pháp điều hòa.

D18 ghép hai sản phẩm theo đúng quy tắc NB23b(a): **A** = RB_GBM/MinT-shrink cho L0–L3, **B** = RB_SEL/base (lựa chọn theo hộ) cho L4.

**Trường hợp đặc biệt đã chốt:** nếu D14g₂ chính là RB_GBM/MinT-shrink, thì ở L0–L3 D14g₂ trùng D18, và H-F2 chỉ so B với lựa chọn L4 của D14g₂.

Sau bước này, `selection_sel2.parquet` và `NB29_d14g2_choice.csv` được băm vào `sel2_frozen.json`. Chỉ khi đó EVAL₂ mới mở khóa.
'''))

CELLS.append(code(r'''
T, S0 = time.perf_counter(), utc_now()
windows_seen = sorted(ev_rec_sel.select('window').distinct().toPandas()['window'])
max_origin_seen = ev_rec_sel.agg(F.max('origin')).first()[0]
per_rec_sel = series_metrics(ev_rec_sel, dims)
w_sel = level_metrics(per_rec_sel)
w_sel = w_sel[w_sel['window'] == 'SEL']
lv = w_sel.pivot_table(index=['model', 'reconciler'], columns='level', values='MASE48')
lv.columns = [f'MASE48_SEL2_L{int(c)}' for c in lv.columns]
lv['levels'] = lv.notna().sum(axis=1)
lv['mean_level_MASE48_SEL2'] = lv[[c for c in lv.columns if c.startswith('MASE48_SEL2_L')]].mean(axis=1)
choice = lv.reset_index().sort_values(['mean_level_MASE48_SEL2', 'model', 'reconciler']).reset_index(drop=True)
choice['rank'] = np.arange(1, len(choice) + 1)
choice['chosen'] = choice['rank'] == 1
checks.require('D14G2_CANDIDATE_PAIRS', len(choice) == 2 * (1 + len(RECONCILERS)) and bool((choice['levels'] == 5).all()),
               choice[['model', 'reconciler', 'levels']].to_dict('records'), rule='14 cặp, mỗi cặp đủ 5 cấp')
choice.to_csv(out / 'tables' / 'NB29_d14g2_choice.csv', index=False)
display(choice.round(4))
D14G2 = (str(choice.iloc[0]['model']), str(choice.iloc[0]['reconciler']))
SPECIAL = D14G2 == ('RB_GBM', 'MinT-shrink')
eval_calls_before = [c for c in LOCK_LOG if c['touches_eval2']]
checks.require('D14G2_CHOSEN_ON_SEL2_ONLY', windows_seen == ['SEL'] and pd.Timestamp(max_origin_seen) < EVAL2_FIRST and not eval_calls_before,
               {'windows_in_choice_data': windows_seen, 'max_origin': str(max_origin_seen), 'eval2_calls_before_choice': len(eval_calls_before),
                'd14g2': '/'.join(D14G2), 'mean_level_MASE48_SEL2': float(choice.iloc[0]['mean_level_MASE48_SEL2'])},
               rule='D14g2 chọn chỉ trên eval SEL2; chưa lượt chấm nào chạm EVAL2')
sel18 = (per_rec_sel[((per_rec_sel['model'] == 'RB_GBM') & (per_rec_sel['reconciler'] == 'MinT-shrink') & (per_rec_sel['level'] <= 3))
                     | ((per_rec_sel['model'] == 'RB_SEL') & (per_rec_sel['reconciler'] == 'base') & (per_rec_sel['level'] == 4))]
         .groupby('level')['mase48'].mean())
D18_SEL2 = float(sel18.mean())
frozen = {'run_id': run_id, 'written_utc': utc_now(), 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
          'selection_sel2_sha256': sha256_file(out / 'selection_sel2.parquet'),
          'd14g2_choice_sha256': sha256_file(out / 'tables' / 'NB29_d14g2_choice.csv'),
          'd14g2': {'model': D14G2[0], 'reconciler': D14G2[1], 'mean_level_MASE48_SEL2': float(choice.iloc[0]['mean_level_MASE48_SEL2'])},
          'd18': {'A': {'levels': [0, 1, 2, 3], 'model': 'RB_GBM', 'reconciler': 'MinT-shrink'},
                  'B': {'levels': [4], 'model': 'RB_SEL', 'reconciler': 'base'}, 'mean_level_MASE48_SEL2': D18_SEL2},
          'special_case_d14g2_equals_A': SPECIAL, 'scorer_calls_before_freeze': list(LOCK_LOG)}
FROZEN.write_text(json.dumps(jsonable(frozen), ensure_ascii=False, indent=2), encoding='utf-8')
FROZEN_UTC = frozen['written_utc']
print('ĐÃ KHÓA SEL2:', frozen['d14g2'], '| D18 SEL2 =', round(D18_SEL2, 4), '| trường hợp đặc biệt:', SPECIAL)
stage('choose_freeze', T, S0)
'''))

# ---------------------------------------------------------------- step 9 unlock, scoring
CELLS.append(md(r'''
## Bước 9 — Mở khóa EVAL₂: chấm ứng viên, điều hòa lượt 2, chỉ số theo cấp

Lượt 2 điều hòa các origin EVAL₂. Phần dư của mỗi origin lấy từ 28 origin trước nó, nên các origin EVAL₂ đầu tiên dùng phần dư của SEL₂.

Chỉ số theo cấp (MASE48, nMAE, RMSSE48) được tính cho các hệ thống sau, trên cả SEL₂ và EVAL₂:

- SN48;
- GBM_agg/GBM_L4;
- RB_GBM/base;
- RB_GBM/MinT-shrink;
- D14g₂;
- D18.

Bảng `NB29_all_pairs_by_level.csv` ghi đủ 14 cặp.

`EVAL2_ORIGINS_SCORED` báo số origin EVAL₂ thực sự được chấm (cách hiểu 17).
'''))

CELLS.append(code(r'''
T, S0 = time.perf_counter(), utc_now()
ev_cand_eval = score(fc_store.filter(F.col('model').isin(cand_models)), ['EVAL'], 'cand_eval2')
base_all, _ = build_base(['SEL', 'EVAL'], 'all')
ev_rec_eval, diag_eval = reconcile(base_all, EVAL_OI0, N_O - 1, 'eval2')
recon_checks(ev_rec_eval, ev_cand_eval, diag_eval, 'EVAL2')
diag = pd.concat([diag_sel, diag_eval], ignore_index=True)
fb = diag[diag['status'] != 'ok'].groupby(['model', 'variant']).agg(origins=('oi', 'count'), last=('origin', 'max'))
checks.add('VAR_METHODS_FALLBACK_ONLY_EARLY_SEL2', fb.empty or bool((fb['last'] < cal['origin'].min() + pd.Timedelta(days=RMIN + 1)).all()),
           fb.reset_index().astype(str).to_dict('records'), blocking=False, rule='MinT-wls cấu trúc chỉ ở các origin SEL2 đầu (< 7 origin trước)')
a_diag = diag[(diag['model'] == 'RB_GBM') & (diag['variant'] == 'MinT-shrink')]
checks.require('A_COHERENT_L0_L3', float(a_diag['coh_l03'].max()) < 1e-6 and len(a_diag) == N_O,
               {'max_parent_child_error_L0_L3': float(a_diag['coh_l03'].max()), 'origins': len(a_diag)},
               rule='Sản phẩm A (RB_GBM/MinT-shrink) nhất quán cha–con ở L0–L3, sai lệch < 1e-6 ở mọi origin')
diag.drop(columns=['kind'], errors='ignore').to_parquet(out / 'STORE' / 'reconcile_diag.parquet', index=False)

ev_cand = ev_cand_sel.unionByName(ev_cand_eval)
ev_rec = ev_rec_sel.unionByName(ev_rec_eval)
ev_d18 = (ev_rec.filter(((F.col('model') == 'RB_GBM') & (F.col('reconciler') == 'MinT-shrink') & (F.col('level') <= 3))
                        | ((F.col('model') == 'RB_SEL') & (F.col('reconciler') == 'base') & (F.col('level') == 4)))
          .withColumn('model', F.lit('D18')).withColumn('reconciler', F.lit('two_product')))
ev_d14 = (ev_rec.filter((F.col('model') == D14G2[0]) & (F.col('reconciler') == D14G2[1]))
          .withColumn('model', F.lit('D14g2')).withColumn('reconciler', F.lit('/'.join(D14G2))))
ev_gbm = (ev_cand.filter(((F.col('model') == 'GBM_agg') & (F.col('level') <= 3)) | ((F.col('model') == 'GBM_L4') & (F.col('level') == 4)))
          .withColumn('model', F.lit('GBM_agg/GBM_L4')).withColumn('run_id', F.lit(run_id)))
ev_all = reduce(lambda a, b: a.unionByName(b), [ev_cand, ev_rec, ev_d18, ev_d14, ev_gbm, sel_da(ev_cand)])
ev_path = out / 'STORE' / 'eval'
timed('STORE_EVAL', lambda: ev_all.repartition(CONFIG['eval_write_partitions'], 'model').write.mode('overwrite')
      .partitionBy('model').option('compression', 'zstd').parquet(str(ev_path)))
ev_all = spark.read.parquet(str(ev_path))
per = timed('SERIES_METRICS', lambda: series_metrics(ev_all, dims))
dupl = int(per.groupby(['model', 'reconciler', 'window', 'unique_id']).size().max())
checks.require('SERIES_ROWS_UNIQUE', dupl == 1, dupl)
per.to_parquet(out / 'STORE' / 'eval_series.parquet', index=False)
wide = level_metrics(per)
wide.to_csv(out / 'tables' / 'NB29_eval_level_wide.csv', index=False)
scored = ev_d18.filter((F.col('window') == 'EVAL') & (F.col('level') == 0)).groupBy('origin').agg(F.sum('n').alias('n')).toPandas()
n_scored = int((scored['n'] > 0).sum())
checks.add('EVAL2_ORIGINS_SCORED', n_scored == int((cal['window'] == 'EVAL').sum()),
           {'eval2_origins': int((cal['window'] == 'EVAL').sum()), 'scored': n_scored, 'not_scored': sorted(str(o) for o in scored.loc[scored['n'] == 0, 'origin'])},
           blocking=False, rule='Cách hiểu 17: báo số origin EVAL2 thực được chấm (mặt nạ F1 có thể bỏ cả ngày)')

SYSTEMS = [('SN48', 'SN48', 'base'), ('GBM_agg/GBM_L4', 'GBM_agg/GBM_L4', 'base'), ('RB_GBM/base', 'RB_GBM', 'base'),
           ('RB_GBM/MinT-shrink', 'RB_GBM', 'MinT-shrink'), ('D14g2', 'D14g2', '/'.join(D14G2)), ('D18', 'D18', 'two_product')]


def by_level(metric):
    rows = []
    for wname, w in (('SEL2', 'SEL'), ('EVAL2', 'EVAL')):
        t = {}
        for label, m, r in SYSTEMS:
            g = wide[(wide['model'] == m) & (wide['reconciler'] == r) & (wide['window'] == w)].set_index('level')[metric]
            t[label] = g
        t = pd.DataFrame(t).reindex(range(5))
        t.loc['mean_L0_L4'] = t.mean()
        t.insert(0, 'window', wname)
        rows.append(t.reset_index().rename(columns={'index': 'level'}))
    res = pd.concat(rows, ignore_index=True)
    res['d14g2_pair'] = '/'.join(D14G2)
    return res


for metric, fname in (('MASE48', 'NB29_mase48_by_level.csv'), ('nMAE', 'NB29_nmae_by_level.csv'), ('RMSSE48', 'NB29_rmsse48_by_level.csv')):
    by_level(metric).to_csv(out / 'tables' / fname, index=False)
MASE_TAB = by_level('MASE48')
display(MASE_TAB.round(4))
ap = wide[wide['model'].isin(['RB_GBM', 'RB_SEL'])].pivot_table(index=['window', 'model', 'reconciler'], columns='level', values='MASE48')
ap.columns = [f'L{int(c)}' for c in ap.columns]
ap['mean_L0_L4'] = ap.mean(axis=1)
ap.reset_index().to_csv(out / 'tables' / 'NB29_all_pairs_by_level.csv', index=False)
stage('unlock_score', T, S0)
'''))

# ---------------------------------------------------------------- H-F2 + secondary
CELLS.append(md(r'''
## H-F2 và kiểm định phụ

**H-F2.**

- Đại lượng kiểm định là chênh lệch (D18 − D14g₂) của MASE48 trung bình đều năm cấp trên EVAL₂.
- Khoảng tin cậy lấy từ block bootstrap theo tuần: các origin EVAL₂ được chia thành khối 7 origin liên tiếp từ 01/11/2012, gồm 17 khối.
- Mỗi lượt bootstrap lấy lại các khối có hoàn lại, gộp `sae` và `n` theo chuỗi, rồi tính MASE48 của từng chuỗi, trung bình theo cấp và trung bình năm cấp.
- B = 2.000, seed 20121101.
- **Ủng hộ** khi cận trên 97,5% < 0.

Ở trường hợp đặc biệt (D14g₂ = A), đại lượng so sánh là MASE48 của L4: B so với lựa chọn L4 của D14g₂.

**Kiểm định phụ.** Holm được áp trên toàn họ kiểm định phụ. Seed là 20131101, B = 2.000.

- (a) A so với D14g₂ ở từng chuỗi L0–L2 (11 chuỗi), DM-HLN với HAC lag 7, trên MAE theo ngày.
- (b) A so với D14g₂ ở L3: sign test và paired bootstrap trên lộ.
- (c) H2: GBM_L4 so với SN48 ở L4: sign test, paired bootstrap và block bootstrap theo tuần (như NB23).
- (d) H3: RB_GBM/MinT-wls so với RB_GBM/base ở L3: sign test và paired bootstrap.

Quy tắc "supported" của H2 và H3 giữ nguyên như NB23.
'''))

CELLS.append(code(r'''
T, S0 = time.perf_counter(), utc_now()
B = CONFIG['bootstrap_B']
s48 = dims.set_index('unique_id')['s48_mae']
elig = dims.set_index('unique_id')['mase_eligible'].fillna(False).astype(bool)
eval_days = np.sort(cal.loc[cal['window'] == 'EVAL', 'origin'].to_numpy())
blocks = [np.arange(i, min(i + CONFIG['block_days'], len(eval_days))) for i in range(0, len(eval_days), CONFIG['block_days'])]


def daily(model, reconciler, levels):
    return (ev_all.filter((F.col('window') == 'EVAL') & (F.col('model') == model) & (F.col('reconciler') == reconciler)
                          & F.col('level').isin(list(levels)))
            .select('unique_id', 'level', 'origin', 'sae', 'n').toPandas())


def matrices(d):
    d = d[d['unique_id'].map(elig).fillna(False).astype(bool)]
    uids = np.sort(d['unique_id'].unique())
    ui = pd.Series(np.arange(len(uids)), index=uids)
    di = pd.Series(np.arange(len(eval_days)), index=pd.DatetimeIndex(eval_days))
    sae, n = np.zeros((len(uids), len(eval_days))), np.zeros((len(uids), len(eval_days)))
    r, c = ui[d['unique_id']].to_numpy(), di[pd.DatetimeIndex(d['origin'])].to_numpy()
    sae[r, c], n[r, c] = d['sae'].fillna(0).to_numpy(), d['n'].fillna(0).to_numpy()
    lev = d.groupby('unique_id')['level'].first().reindex(uids).to_numpy()
    return {'uids': uids, 'sae': sae, 'n': n, 'scale': s48.reindex(uids).to_numpy(), 'level': lev}


def level_mean_mase(M, W):
    """W: (days x R) weights -> (R,) mean over the levels present of the level-mean MASE48."""
    sae, n = M['sae'] @ W, M['n'] @ W
    mase = np.where(n > 0, sae / np.where(n > 0, n, 1) / M['scale'][:, None], np.nan)
    lv = [np.nanmean(mase[M['level'] == l], axis=0) for l in np.unique(M['level'])]
    return np.mean(lv, axis=0)


def boot_weights(rng, reps):
    W = np.zeros((len(eval_days), reps))
    for b in range(reps):
        for bi in rng.integers(0, len(blocks), len(blocks)):
            W[blocks[bi], b] += 1
    return W


rng_hf2 = np.random.default_rng(CONFIG['hf2_seed'])
levels_hf2 = [4] if SPECIAL else [0, 1, 2, 3, 4]
d18_parts = (pd.concat([daily('RB_GBM', 'MinT-shrink', [0, 1, 2, 3]), daily('RB_SEL', 'base', [4])], ignore_index=True))
d18_parts = d18_parts[d18_parts['level'].isin(levels_hf2)]
M18, M14 = matrices(d18_parts), matrices(daily(D14G2[0], D14G2[1], levels_hf2))
ones = np.ones((len(eval_days), 1))
p18, p14 = float(level_mean_mase(M18, ones)[0]), float(level_mean_mase(M14, ones)[0])
W = boot_weights(rng_hf2, B)
diffs = np.concatenate([level_mean_mase(M18, W[:, i:i + 250]) - level_mean_mase(M14, W[:, i:i + 250]) for i in range(0, B, 250)])
lo, hi = np.percentile(diffs, [2.5, 97.5])
tab_d18 = float(MASE_TAB.loc[(MASE_TAB['window'] == 'EVAL2') & (MASE_TAB['level'] == ('mean_L0_L4' if not SPECIAL else 4)), 'D18'].iloc[0])
tab_d14 = float(MASE_TAB.loc[(MASE_TAB['window'] == 'EVAL2') & (MASE_TAB['level'] == ('mean_L0_L4' if not SPECIAL else 4)), 'D14g2'].iloc[0])
checks.require('HF2_POINT_MATCHES_TABLE', abs(p18 - tab_d18) < 1e-9 and abs(p14 - tab_d14) < 1e-9,
               {'D18': [p18, tab_d18], 'D14g2': [p14, tab_d14]}, rule='Ước lượng điểm của bootstrap = số trong NB29_mase48_by_level.csv')
SUPPORTED = bool(hi < 0)
hf2 = pd.DataFrame([{
    'hypothesis': 'H-F2', 'comparison': 'D18 - D14g2', 'special_case_d14g2_equals_A': SPECIAL,
    'statistic': 'L4 MASE48 (B vs D14g2 L4)' if SPECIAL else 'mean over L0-L4 of level-mean MASE48',
    'd14g2_pair': '/'.join(D14G2), 'D18': p18, 'D14g2': p14, 'diff': p18 - p14, 'ci95_lo': float(lo), 'ci95_hi': float(hi),
    'B': B, 'seed': CONFIG['hf2_seed'], 'blocks': len(blocks), 'block_days': CONFIG['block_days'],
    'eval2_origins': len(eval_days), 'eval2_origins_scored': n_scored, 'supported': SUPPORTED}])
hf2.to_csv(out / 'tables' / 'NB29_hf2_test.csv', index=False)
display(hf2)

# ---- secondary family
rng = np.random.default_rng(CONFIG['seed'])
pe = per[(per['window'] == 'EVAL')]


def series_pair(a, b, level):
    g = pe[pe['level'] == level]
    x = g[(g['model'] == a[0]) & (g['reconciler'] == a[1])].set_index('unique_id')['mase48']
    y = g[(g['model'] == b[0]) & (g['reconciler'] == b[1])].set_index('unique_id')['mase48']
    return pd.concat([x.rename('a'), y.rename('b')], axis=1).dropna()


def sign_boot(j):
    d = (j['a'] - j['b']).to_numpy()
    wins, losses = int((d < 0).sum()), int((d > 0).sum())
    p = stats.binomtest(wins, wins + losses, 0.5).pvalue if wins + losses else np.nan
    bm = d[rng.integers(0, len(d), (B, len(d)))].mean(axis=1) if len(d) else np.array([np.nan])
    return {'series': len(d), 'a_better': wins, 'a_worse': losses, 'share_a_better': wins / max(wins + losses, 1), 'p': p,
            'mean_diff': float(d.mean()) if len(d) else np.nan, 'boot_lo': float(np.percentile(bm, 2.5)), 'boot_hi': float(np.percentile(bm, 97.5)),
            'mean_a': float(j['a'].mean()), 'mean_b': float(j['b'].mean())}


def holm(p):
    p = np.asarray(p, dtype=float)
    order = np.argsort(p)
    adj = np.empty_like(p)
    running = 0.0
    for rank, i in enumerate(order):
        running = max(running, min(1.0, (len(p) - rank) * p[i]))
        adj[i] = running
    return adj


def dm_hln(d, lag):
    d = d[np.isfinite(d)]
    n = len(d)
    if n < 10:
        return np.nan, np.nan, n
    x = d - d.mean()
    s = x @ x / n + 2 * sum((1 - k / (lag + 1)) * (x[k:] @ x[:-k]) / n for k in range(1, lag + 1))
    if s <= 0:
        return np.nan, np.nan, n
    stat = d.mean() / np.sqrt(s / n) * np.sqrt((n - 1) / n)
    return float(stat), float(2 * stats.t.sf(abs(stat), n - 1)), n


sec = []
A = ('RB_GBM', 'MinT-shrink')
la = daily(*A, [0, 1, 2]).assign(loss=lambda d: d['sae'] / d['n'].where(d['n'] > 0))
lb = daily(*D14G2, [0, 1, 2]).assign(loss=lambda d: d['sae'] / d['n'].where(d['n'] > 0))
jl = la.merge(lb, on=['unique_id', 'level', 'origin'], suffixes=('_a', '_b'))
for uid, g in jl.groupby('unique_id', sort=True):
    g = g.sort_values('origin')
    dd = (g['loss_a'] - g['loss_b']).to_numpy()
    st, p, n = dm_hln(dd, CONFIG['dm_lag'])
    sec.append({'test': '(a) A vs D14g2, DM-HLN', 'A': 'RB_GBM/MinT-shrink', 'B': '/'.join(D14G2), 'level': int(g['level'].iloc[0]),
                'unique_id': uid, 'n_days': n, 'mean_diff': float(np.nanmean(dd)), 'dm_hln': st, 'p': p,
                'note': 'identical forecasts (D14g2 = A)' if SPECIAL else ''})
r = sign_boot(series_pair(A, D14G2, 3))
sec.append({'test': '(b) A vs D14g2 at L3, sign + paired bootstrap', 'A': 'RB_GBM/MinT-shrink', 'B': '/'.join(D14G2), 'level': 3, **r,
            'note': 'identical forecasts (D14g2 = A)' if SPECIAL else ''})
r = sign_boot(series_pair(('GBM_L4', 'base'), ('SN48', 'base'), 4))
Mg, Ms = matrices(daily('GBM_L4', 'base', [4])), matrices(daily('SN48', 'base', [4]))
common = np.intersect1d(Mg['uids'], Ms['uids'])
for M in (Mg, Ms):
    keep = np.isin(M['uids'], common)
    for k in ('uids', 'sae', 'n', 'scale', 'level'):
        M[k] = M[k][keep]
Wb = boot_weights(rng, B)
wd = np.concatenate([level_mean_mase(Mg, Wb[:, i:i + 250]) - level_mean_mase(Ms, Wb[:, i:i + 250]) for i in range(0, B, 250)])
r['week_lo'], r['week_hi'], r['week_blocks'] = float(np.percentile(wd, 2.5)), float(np.percentile(wd, 97.5)), len(blocks)
r['supported'] = bool(r['a_better'] > r['a_worse'] and r['p'] < 0.05 and r['boot_hi'] < 0 and r['week_hi'] < 0)
sec.append({'test': '(c) H2: GBM_L4 vs SN48 at L4', 'A': 'GBM_L4', 'B': 'SN48', 'level': 4, **r})
r = sign_boot(series_pair(('RB_GBM', 'MinT-wls'), ('RB_GBM', 'base'), 3))
r['supported'] = bool(r['boot_hi'] < 0)
sec.append({'test': '(d) H3: RB_GBM/MinT-wls vs RB_GBM/base at L3', 'A': 'RB_GBM/MinT-wls', 'B': 'RB_GBM/base', 'level': 3, **r})
sec = pd.DataFrame(sec)
sec['p_holm'] = holm(sec['p'].fillna(1.0).to_numpy())
sec['family'] = 'secondary (Holm over all rows)'
sec.to_csv(out / 'tables' / 'NB29_secondary_tests.csv', index=False)
display(sec.drop(columns=[c for c in ('mean_a', 'mean_b', 'family') if c in sec]).round(4))
n_top = int((dims['level'] <= 2).sum())
checks.add('SECONDARY_TESTS_RUN', len(sec) == n_top + 3 and (SPECIAL or sec['p'].notna().mean() > 0.9),
           {'rows': len(sec), 'expected': n_top + 3, 'finite_p_share': float(sec['p'].notna().mean())}, rule='DM-HLN (a) cho mọi chuỗi L0–L2 (11 ở lượt thật) + (b) + (c) + (d), Holm trong họ')
H2_F2 = sec[sec['test'].str.startswith('(c)')].iloc[0]
H3_F2 = sec[sec['test'].str.startswith('(d)')].iloc[0]
stage('tests', T, S0)
'''))

# ---------------------------------------------------------------- step 10 fold comparison + figures
CELLS.append(md(r'''
## Bước 10 — So sánh hai fold và hình

Fold 1 lấy từ các bảng NB23/NB23b đã commit, cùng sha256:

- MASE48 EVAL theo cấp của SN48, GBM_agg/GBM_L4, D14g (RB_SEL/base) và D18;
- ΔMASE48 của MinT-shrink so với bản gốc;
- kết luận H2 và H3.

Fold 2 lấy từ các bảng ở trên.

**Hình** (300 dpi, nền trắng, chữ đen, không tiêu đề trong ảnh):

- `NB29_fold_comparison_mase.png`: hai panel (fold 1, fold 2), MASE48 EVAL theo cấp của bốn hệ thống;
- `NB29_reconciliation_delta.png`: ΔMASE48 (%) của sáu phương pháp so với bản gốc, theo cấp, cho hai nền trên EVAL₂, kèm số liệu từng ô.
'''))

CELLS.append(code(r'''
T, S0 = time.perf_counter(), utc_now()
f1_mase = pd.read_csv(io.StringIO(fold1_text['dayahead_mase48_eval.csv'])).set_index('level')
f1_delta = pd.read_csv(io.StringIO(fold1_text['reconciliation_delta_mase48_pct.csv']))
f1_tests = pd.read_csv(io.StringIO(fold1_text['tests_h2_h3_f1.csv']))
ftxt = fold1_text['final_system_by_level.csv'].splitlines()
checks.require('FOLD1_FINAL_TABLE_FORMAT', ftxt[0].startswith(',,MASE48,MASE48,nMAE,nMAE') and ftxt[1].startswith('window,,EVAL,SEL'), ftxt[:3])
f1_final = pd.read_csv(io.StringIO('\n'.join(ftxt[3:])), header=None, names=['system', 'level', 'MASE48_EVAL', 'MASE48_SEL', 'nMAE_EVAL', 'nMAE_SEL'])
f1_sys = {'D14g': f1_final[f1_final['system'].str.startswith('D14g')].set_index('level')['MASE48_EVAL'],
          'D18': f1_final[f1_final['system'].str.startswith('D18')].set_index('level')['MASE48_EVAL']}
f2 = MASE_TAB[(MASE_TAB['window'] == 'EVAL2') & (MASE_TAB['level'] != 'mean_L0_L4')].set_index('level')
f2.index = f2.index.astype(int)
gbm1 = pd.concat([f1_mase.loc[[0, 1, 2, 3], 'GBM_agg'], f1_mase.loc[[4], 'GBM_L4']])
FOLD = {'SN48': (f1_mase['SN48'], f2['SN48']), 'GBM_agg/GBM_L4': (gbm1, f2['GBM_agg/GBM_L4']),
        'D14g': (f1_sys['D14g'], f2['D14g2']), 'D18': (f1_sys['D18'], f2['D18'])}
rows = []
for name, (a, b) in FOLD.items():
    for l in range(5):
        rows.append({'item': 'MASE48_EVAL', 'system': name, 'level': str(l), 'fold1_EVAL_2013_14': float(a.get(l, np.nan)),
                     'fold2_EVAL2_2012_13': float(b.get(l, np.nan)),
                     'fold2_note': ('D14g2 = ' + '/'.join(D14G2)) if name == 'D14g' else ''})
    rows.append({'item': 'MASE48_EVAL', 'system': name, 'level': 'mean_L0_L4', 'fold1_EVAL_2013_14': float(a.reindex(range(5)).mean()),
                 'fold2_EVAL2_2012_13': float(b.reindex(range(5)).mean()), 'fold2_note': ''})
d2 = wide[(wide['window'] == 'EVAL') & wide['model'].isin(['RB_GBM', 'RB_SEL'])].pivot_table(index=['model', 'level'], columns='reconciler', values='MASE48')
DELTA2 = {r_: 100 * (d2[r_] - d2['base']) / d2['base'] for r_ in RECONCILERS}
for b_ in ('RB_GBM', 'RB_SEL'):
    for l in range(5):
        v1 = f1_delta[(f1_delta['window'] == 'EVAL') & (f1_delta['base_model'] == b_) & (f1_delta['reconciler'] == 'MinT-shrink') & (f1_delta['level'] == l)]
        rows.append({'item': 'delta_MASE48_pct_MinT-shrink_vs_base', 'system': b_, 'level': str(l),
                     'fold1_EVAL_2013_14': float(v1['delta_mase48_pct'].iloc[0]) if len(v1) else np.nan,
                     'fold2_EVAL2_2012_13': float(DELTA2['MinT-shrink'].get((b_, l), np.nan)), 'fold2_note': ''})
for test, f2r in (('H2', H2_F2), ('H3', H3_F2)):
    t1 = f1_tests[f1_tests['test'] == test].iloc[0]
    rows.append({'item': f'{test}_mean_diff', 'system': f"{t1['A']} - {t1['B']}", 'level': str(int(t1['level'])),
                 'fold1_EVAL_2013_14': float(t1['mean_diff']), 'fold2_EVAL2_2012_13': float(f2r['mean_diff']), 'fold2_note': ''})
    rows.append({'item': f'{test}_supported', 'system': f"{t1['A']} - {t1['B']}", 'level': str(int(t1['level'])),
                 'fold1_EVAL_2013_14': float(bool(t1['supported'])), 'fold2_EVAL2_2012_13': float(bool(f2r['supported'])), 'fold2_note': '1 = ủng hộ'})
rows.append({'item': 'D14g_pair', 'system': 'D14g', 'level': 'all', 'fold1_EVAL_2013_14': np.nan, 'fold2_EVAL2_2012_13': np.nan,
             'fold2_note': f"fold 1: RB_SEL/base; fold 2: {'/'.join(D14G2)}"})
rows.append({'item': 'H-F2_diff_D18_minus_D14g', 'system': 'D18 - D14g', 'level': 'mean_L0_L4' if not SPECIAL else '4',
             'fold1_EVAL_2013_14': float(f1_sys['D18'].reindex(range(5)).mean() - f1_sys['D14g'].reindex(range(5)).mean()),
             'fold2_EVAL2_2012_13': float(hf2['diff'].iloc[0]), 'fold2_note': f"CI95 [{hf2['ci95_lo'].iloc[0]:.4f}; {hf2['ci95_hi'].iloc[0]:.4f}]"})
fold_cmp = pd.DataFrame(rows)
fold_cmp.to_csv(out / 'tables' / 'NB29_fold_comparison.csv', index=False)
display(fold_cmp.round(4))

# ---- figures (300 dpi; white background; black text; no in-image titles)
COLORS = {'SN48': '#2a78d6', 'GBM_agg/GBM_L4': '#eb6834', 'D14g': '#2f9e6e', 'D18': '#1f2328'}
MARKERS = {'SN48': 'o', 'GBM_agg/GBM_L4': 's', 'D14g': '^', 'D18': 'D'}
fig, axes = plt.subplots(1, 2, figsize=(9.6, 3.6), sharey=True)
for ax, k, label in ((axes[0], 0, 'Fold 1: EVAL 01/11/2013–27/02/2014'), (axes[1], 1, f'Fold 2: EVAL₂ 01/11/2012–27/02/2013 (D14g₂ = {"/".join(D14G2)})')):
    for name, pair in FOLD.items():
        s = pair[k].reindex(range(5))
        ax.plot(range(5), s.to_numpy(), color=COLORS[name], marker=MARKERS[name], ms=5.5, lw=1.6, label=name)
    ax.set_xticks(range(5), LEVEL_NAMES)
    ax.set_xlabel(label, fontsize=9)
axes[0].set_ylabel('MASE48 (trung bình theo cấp)')
h_, l_ = axes[0].get_legend_handles_labels()
fig.tight_layout(rect=(0, 0.08, 1, 1))
fig.legend(h_, l_, loc='lower center', ncol=4, fontsize=8.5, frameon=False)
fig.savefig(out / 'figures' / 'NB29_fold_comparison_mase.png', dpi=300, bbox_inches='tight', facecolor='white')
plt.show(); plt.close(fig)

from matplotlib.colors import LinearSegmentedColormap, TwoSlopeNorm
cmap = LinearSegmentedColormap.from_list('div', ['#2a78d6', '#f2f2f2', '#eb6834'])
fig, axes = plt.subplots(1, 2, figsize=(10.4, 3.4))
for ax, b_ in zip(axes, ('RB_GBM', 'RB_SEL')):
    M = np.array([[DELTA2[r_].get((b_, l), np.nan) for l in range(5)] for r_ in RECONCILERS])
    ax.imshow(np.clip(M, -20, 20), cmap=cmap, norm=TwoSlopeNorm(vmin=-20, vcenter=0, vmax=20), aspect='auto')
    for i in range(M.shape[0]):
        for j in range(M.shape[1]):
            ax.text(j, i, f'{M[i, j]:+.1f}' if np.isfinite(M[i, j]) else '–', ha='center', va='center', fontsize=8, color='black')
    ax.set_xticks(range(5), LEVEL_NAMES)
    ax.set_yticks(range(len(RECONCILERS)), RECONCILERS)
    ax.set_xlabel(f'Nền {b_}: ΔMASE48 (%) so với bản gốc, EVAL₂ (màu cắt ở ±20%)', fontsize=9)
    ax.grid(False)
fig.tight_layout()
fig.savefig(out / 'figures' / 'NB29_reconciliation_delta.png', dpi=300, bbox_inches='tight', facecolor='white')
plt.show(); plt.close(fig)
stage('fold_comparison', T, S0)
'''))

# ---------------------------------------------------------------- final checks + package
CELLS.append(md(r'''
## Check cuối, `runs.parquet`, `summary.json`, `README.md`

- `SEL2_FROZEN_BEFORE_EVAL2`: thời điểm ghi `sel2_frozen.json` sớm hơn lượt chấm đầu tiên chạm EVAL₂, và mọi lượt gọi trước đó chỉ chạm SEL₂.
- `SEL2_FROZEN_FILES_UNCHANGED`: băm lại hai tệp đã khóa ở cuối notebook.
- Câu kết luận trong README là một trong hai câu đã chốt ở mục 7 của P1, chọn theo kết quả H-F2.
'''))

CELLS.append(code(r'''
first_eval = next((c for c in LOCK_LOG if c['touches_eval2']), None)
before = [c for c in LOCK_LOG if c['utc'] < FROZEN_UTC]
checks.require('SEL2_FROZEN_BEFORE_EVAL2', first_eval is not None and FROZEN_UTC < first_eval['utc'] and not any(c['touches_eval2'] for c in before),
               {'sel2_frozen_utc': FROZEN_UTC, 'first_eval2_call_utc': first_eval and first_eval['utc'], 'first_eval2_call': first_eval and first_eval['call'],
                'calls_before_freeze': [c['call'] for c in before]},
               rule='sel2_frozen.json ghi trước lần đọc đầu tiên một origin EVAL2')
fz = json.loads(FROZEN.read_text(encoding='utf-8'))
same = fz['selection_sel2_sha256'] == sha256_file(out / 'selection_sel2.parquet') and fz['d14g2_choice_sha256'] == sha256_file(out / 'tables' / 'NB29_d14g2_choice.csv')
checks.require('SEL2_FROZEN_FILES_UNCHANGED', same, {k: fz[k] for k in ('selection_sel2_sha256', 'd14g2_choice_sha256')})
sman_b = write_manifest(out / 'STORE', 'STORE_MANIFEST.json', 'store_files_manifest_sha256',
                        {'run_id': run_id, 'notebook': NOTEBOOK, 'fold': 2, 'input_store_run_id': sman['run_id'],
                         'input_data_manifest_sha256': sman['input_data_manifest_sha256'], 'd14g2': '/'.join(D14G2), 'fixture': FIXTURE})
END_UTC, WALL = utc_now(), time.perf_counter() - T0
runs = pd.DataFrame([run_row(run_id, NOTEBOOK, s['job'], CONFIG, ENV, s['start_utc'], s['end_utc'], s['wall_s']) for s in STAGE_LOG]
                    + [run_row(run_id, NOTEBOOK, 'total', CONFIG, ENV, T0_UTC, END_UTC, WALL, {'query_seconds': query_seconds})])
runs.to_parquet(out / 'runs.parquet', index=False)
ct = checks.table()
counts = ct['status'].value_counts().to_dict()
r = hf2.iloc[0]
num = lambda v: f'{v:.4f}'.replace('.', ',')
if SUPPORTED:
    conclusion = (f"Trên fold độc lập mùa đông 2012–2013, với quy tắc chốt trước, hệ thống hai sản phẩm có MASE48 trung bình năm cấp thấp hơn hệ thống do D14g chọn "
                  f"(chênh lệch {num(r['diff'])}, khoảng tin cậy 95% [{num(r['ci95_lo'])}; {num(r['ci95_hi'])}]). D18 được nâng từ kết quả khám phá thành kết quả xác nhận.")
else:
    conclusion = (f"Trên fold mùa đông 2012–2013, lợi thế của hệ thống hai sản phẩm không được xác nhận (chênh lệch {num(r['diff'])}, "
                  f"khoảng tin cậy 95% [{num(r['ci95_lo'])}; {num(r['ci95_hi'])}] {'chứa 0' if r['ci95_lo'] <= 0 <= r['ci95_hi'] else 'nằm trên 0'}). "
                  f"D18 giữ vai trò kết quả khám phá; kết luận chính của đồ án dựa trên D14g.")
if SPECIAL:
    conclusion = 'D14g₂ trùng D18 ở các cấp tổng hợp (D14g₂ = RB_GBM/MinT-shrink), một kết quả ủng hộ thiết kế A; H-F2 chỉ so sản phẩm B với lựa chọn L4 của D14g₂. ' + conclusion
mean_row = MASE_TAB[(MASE_TAB['window'] == 'EVAL2') & (MASE_TAB['level'] == 'mean_L0_L4')].iloc[0]
summary = {
    'run_id': run_id, 'notebook': NOTEBOOK, 'fixture': FIXTURE, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
    'build_commit': CONFIG['build_commit'], 'input_nb29a_run_id': sman['run_id'], 'start_utc': T0_UTC, 'end_utc': END_UTC, 'wall_s': round(WALL, 1),
    'panel_households': (a_summary.get('panel') or {}).get('households'), 'panel_step': (a_summary.get('panel') or {}).get('step'),
    'd14g2': {'model': D14G2[0], 'reconciler': D14G2[1], 'mean_level_MASE48_SEL2': frozen['d14g2']['mean_level_MASE48_SEL2']},
    'd18_mean_level_MASE48_SEL2': D18_SEL2, 'special_case_d14g2_equals_A': SPECIAL, 'sel2_frozen_utc': FROZEN_UTC,
    'hf2': jsonable(r.to_dict()), 'hf2_supported': SUPPORTED, 'conclusion': conclusion,
    'eval2_mean_level_MASE48': {k: float(mean_row[k]) for k, _, _ in SYSTEMS},
    'secondary': jsonable(sec[['test', 'unique_id', 'level', 'mean_diff', 'p', 'p_holm']].to_dict('records') if 'unique_id' in sec else []),
    'h2_fold2_supported': bool(H2_F2['supported']), 'h3_fold2_supported': bool(H3_F2['supported']),
    'eval2_origins_scored': n_scored, 'checks': counts, 'blocking_failures': checks.blocking_failures(),
    'nonblocking_failures': ct[(ct['status'] == 'FAIL') & ~ct['blocking']]['name'].tolist(), 'stages': STAGE_LOG}
(out / 'summary.json').write_text(json.dumps(jsonable(summary), ensure_ascii=False, indent=2), encoding='utf-8')
readme = f"""# {run_id} — NB29b, fold 2 mùa đông 2012–2013 (P1, D20){' — FIXTURE (dữ liệu giả)' if FIXTURE else ''}

{conclusion}

Trên SEL₂ (01/09–31/10/2012), quy tắc D14g chọn **{'/'.join(D14G2)}**, với MASE48 trung bình năm cấp {num(frozen['d14g2']['mean_level_MASE48_SEL2'])}; D18 đạt {num(D18_SEL2)}. Lựa chọn được khóa lúc {FROZEN_UTC}, trước lần chấm EVAL₂ đầu tiên. Trên EVAL₂ ({n_scored} origin được chấm), MASE48 trung bình năm cấp là: SN48 {num(mean_row['SN48'])}, GBM_agg/GBM_L4 {num(mean_row['GBM_agg/GBM_L4'])}, D14g₂ {num(mean_row['D14g2'])}, D18 {num(mean_row['D18'])}. Tái lập trên fold 2: H2 (GBM_L4 so với SN48 ở L4) {'được ủng hộ' if H2_F2['supported'] else 'không được ủng hộ'}; H3 (MinT-wls so với bản gốc ở L3) {'được ủng hộ' if H3_F2['supported'] else 'không được ủng hộ'}. Đầu vào là tập hộ fold 2 của NB29a `{sman['run_id']}`, gồm {summary['panel_households']} hộ (bậc {summary['panel_step']}). Check: {counts}.

**Hạn chế đã chốt (cách hiểu 18).** V1 đã dùng 01–02/2013, nên bị loại khỏi fold này. Một số lựa chọn thiết kế chung của V2 (đặc trưng, siêu tham số, D12) có gốc từ bằng chứng V1 hoặc fold 1. Fold 2 kiểm định quy tắc chọn đã chốt; nó không độc lập hoàn toàn với các quyết định thiết kế đó.
"""
(out / 'README.md').write_text(readme, encoding='utf-8')
archive = out.with_name(run_id + '_EVIDENCE.zip')
with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as z:
    for f in sorted(out.rglob('*')):
        rel = f.relative_to(out)
        if f.is_file() and rel.parts[0] not in ('eventlog',) and not (rel.parts[0] == 'STORE' and len(rel.parts) > 1 and rel.parts[1] == 'eval'):
            z.write(f, f'{run_id}/{rel.as_posix()}')
spark.stop()
shutil.rmtree(scratch, ignore_errors=True)
pd.set_option('display.max_colwidth', 160)
print('BẢNG CHECK')
display(ct[['name', 'status', 'blocking', 'value']])
print('summary.json =')
print(json.dumps(jsonable(summary), ensure_ascii=False, indent=1))
if checks.blocking_failures():
    raise RuntimeError(f'Check chặn bị FAIL: {checks.blocking_failures()}')
'''))

notebook = {'cells': CELLS,
            'metadata': {'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'}, 'language_info': {'name': 'python'}},
            'nbformat': 4, 'nbformat_minor': 5}
for i, cell in enumerate(notebook['cells']):
    cell['id'] = f'nb29b-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol', PROTOCOL_COMMIT, '| build', BUILD_COMMIT)
