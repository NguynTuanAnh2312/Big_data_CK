"""Build 23_select_reconcile_stats_cpu.ipynb (V2 forecast factory: model selection, hierarchical reconciliation, intervals, tests)."""

import hashlib
import json
import pprint
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '23_select_reconcile_stats_cpu.ipynb'
PROTOCOL_PATH = HERE / 'protocol_v2.json'
PROTOCOL = json.loads(PROTOCOL_PATH.read_text(encoding='utf-8'))
HARNESS = (HERE / 'v2_harness.py').read_text(encoding='utf-8')
try:
    PROTOCOL_COMMIT = subprocess.run(['git', 'rev-list', '-n', '1', 'v2-protocol'], cwd=HERE, capture_output=True,
                                     text=True, check=True).stdout.strip()
    BUILD_COMMIT = subprocess.run(['git', 'rev-parse', 'HEAD'], cwd=HERE, capture_output=True, text=True, check=True).stdout.strip()
except (OSError, subprocess.CalledProcessError):
    PROTOCOL_COMMIT = BUILD_COMMIT = 'unknown'
PROTOCOL_SHA256 = hashlib.sha256(PROTOCOL_PATH.read_bytes()).hexdigest()
HARNESS_SHA256 = hashlib.sha256(HARNESS.encode('utf-8')).hexdigest()
NB18_DATA_SHA256 = '196a0b014bbbad8b092f115a30100962be8e34028c063bf7d26b3a3d7f958ac5'


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


CELLS = []
CELLS.append(md(r'''
# NB23 — Chọn mô hình, reconciliation, khoảng dự báo và kiểm định (chỉ CPU)

Tầng T6 của thiết kế. Notebook đọc kho `eval` và `forecasts` của NB19–NB22 rồi làm bốn việc, theo đúng D14 đã đăng ký trước:

1. **Chọn mô hình theo chuỗi trên SEL** (R1 tiết kiệm 1%, R2 hòa 0,5% thì lấy mô hình rẻ hơn), cho day-ahead và intraday; R4 gắn cờ review trong EVAL; R5 `sel-online` là biến thể thứ cấp.
2. **Reconciliation day-ahead** trên hai nền: `RB_GBM` (`GBM_agg` ở L0–L3 + `GBM_L4_kwh` ở L4) và `RB_SEL` (mô hình được chọn cho từng chuỗi). Sáu phương pháp: BU, TD, MinT-ols, MinT-wls, MinT-wlsvar, MinT-shrink. Chạy song song theo khối origin bằng `groupBy(...).applyInPandas`. MinT dùng dạng hiệu chỉnh trên 100 chuỗi tổng nên MinT-shrink chạy được trên mọi origin mà không cần ma trận 4.467 × 4.467.
3. **Khoảng dự báo thực nghiệm** (quantile của e/s48 trên SEL) cho mọi dự báo L0–L3 đã ghi; coverage theo tháng.
4. **Kiểm định:** H2 (GBM_L4 so với SN48 ở L4), H3 (MinT-wls so với bản gốc ở L3), sign test, bootstrap, DM-HLN, Holm.

Hệ thống day-ahead cuối cùng là cặp (nền, reconciler) có MASE48 trung bình đều qua 5 cấp thấp nhất **trên SEL**; EVAL chỉ dùng để báo.

### Chạy trên Kaggle
Gắn `v2-hierarchy-data` và output của NB19, NB20 (run 2, có `AutoETS_ZZA`), NB21, NB21b; NB22 là tùy chọn. Chỉ cần CPU.
'''))

CELLS.append(code(r'''
import importlib.util, subprocess, sys
for package, spec in [('pyspark', 'pyspark==4.0.4'), ('pyarrow', 'pyarrow'), ('pandas', 'pandas'), ('scipy', 'scipy'),
                      ('matplotlib', 'matplotlib'), ('IPython', 'IPython')]:
    if importlib.util.find_spec(package) is None:
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', '-q', spec])
print('Python', sys.version)
'''))

CELLS.append(md(r'''
## Cấu hình
'''))

CELLS.append(code('''
CONFIG = {
    'input_root': '/kaggle/input',
    'output_root': '/kaggle/working',
    'scratch_root': '/tmp',
    'data_root': '', 'store19_root': '', 'store20_root': '', 'store21_root': '', 'store21b_root': '', 'store22_root': '',
    'verify_input_hashes': True,
    'expected_data_manifest_sha256': %r,
    'expected_series': 4467,
    'expected_households': 4367,
    'candidates': {
        'dayahead': {'agg': ['SN48', 'SN336', 'SWA7', 'AutoETS_ZZA', 'AutoTheta', 'GBM_agg', '<BU>'],
                     'l4': ['SN48', 'SN336', 'SWA7', 'GBM_L4', 'GBM_L4_kwh']},
        'intraday': {'agg': ['Persistence', 'SN48', 'GBM_ID_agg', 'GBM_ID_kwh_BU'],
                     'l4': ['Persistence', 'SN48', 'GBM_ID', 'GBM_ID_kwh']}},
    'cost_tier': {'SN48': 0, 'Persistence': 1, 'SN336': 2, 'SWA7': 3, 'GBM_agg': 4, 'GBM_L4': 4, 'GBM_L4_kwh': 4, 'GBM_L4_kwh_BU': 4,
                  'GBM_L4_BU': 4, 'GBM_ID': 4, 'GBM_ID_kwh': 4, 'GBM_ID_agg': 4, 'GBM_ID_kwh_BU': 4, 'AutoTheta': 5, 'AutoETS_ZZA': 6},
    'r1_margin': 0.01,
    'r2_tie': 0.005,
    'min_sel_coverage': 0.99,
    'online_window': 7,
    'recon_chunk': 14,
    'resid_origins': 28,
    'resid_min_origins': 7,
    'bootstrap_B': 2000,
    'seed': 23,
    'dm_lag': 7,
    'spark_master': 'local[4]',
    'cores': 4,
    'driver_memory': '10g',
    'shuffle_partitions': 64,
    'forecast_write_partitions': 8,
    'eval_write_partitions': 16,
    'windows': ['SEL', 'EVAL'],
    'protocol_tag': 'v2-protocol',
    'protocol_commit': %r,
    'build_commit': %r,
    'protocol_sha256': %r,
    'harness_sha256': %r,
}
ORIGINS = %s
''' % (NB18_DATA_SHA256, PROTOCOL_COMMIT, BUILD_COMMIT, PROTOCOL_SHA256, HARNESS_SHA256,
       pprint.pformat({k: PROTOCOL['origins'][k] for k in ('SEL', 'EVAL')}, width=110))))

CELLS.append(md(r'''
## Harness dùng chung (`v2_harness.py`)
'''))

CELLS.append(code(HARNESS))

CELLS.append(md(r'''
## Khởi tạo và kiểm đầu vào
'''))

CELLS.append(code(r'''
from datetime import datetime, timezone
from functools import reduce
from pathlib import Path
import hashlib, json, os, platform, shutil, sys, time, zipfile
import matplotlib
import matplotlib.pyplot as plt
import scipy.sparse as sp
from scipy import stats
from IPython.display import display, FileLink
from pyspark.sql import SparkSession

run_id = 'V2_23_SELREC_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
out = Path(CONFIG['output_root']) / run_id
store = out / 'STORE'
for d in [out / 'tables', out / 'figures', store, out / 'eventlog']:
    d.mkdir(parents=True)
scratch = Path(CONFIG['scratch_root']) / (run_id + '_scratch')
scratch.mkdir(parents=True)
checks, query_seconds, runs_rows = [], {}, []


def check(label, ok, detail='', skip=False):
    status = 'SKIP' if skip else ('PASS' if ok else 'FAIL')
    checks.append({'check': label, 'status': status, 'detail': str(detail)})
    print(status, label, str(detail)[:400])
    pd.DataFrame(checks).to_csv(out / 'checks.csv', index=False)
    return ok


def require(label, ok, detail=''):
    if not check(label, ok, detail):
        raise ValueError(f'{label}: {detail}')


def timed(name, action):
    start = time.perf_counter()
    result = action()
    query_seconds[name] = round(time.perf_counter() - start, 2)
    print(f'[{name}] {query_seconds[name]} s')
    return result


def sha256(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for block in iter(lambda: f.read(1 << 20), b''):
            h.update(block)
    return h.hexdigest()


def read_json(p):
    try:
        return json.loads(Path(p).read_text(encoding='utf-8-sig'))
    except (ValueError, OSError):
        return None


def find_manifests(name, accept, must_have):
    found = []
    for manifest in Path(CONFIG['input_root']).rglob(name):
        value = read_json(manifest)
        if value is not None and accept(value) and (manifest.parent / must_have).exists():
            found.append(manifest.parent)
    return sorted(found, key=lambda p: str(read_json(p / name).get('run_id', '')))


# Checks that only report HOW something ran (training path, fraction reached); they never affect forecast correctness.
INFO_CHECKS = {'DISTRIBUTED_TRAINING', 'PILOT_NUM_WORKERS', 'OOM_SHIELD', 'ID_LARGEST_FRACTION_TRAINED', 'FULL_DATA_TRAINED'}


def verify(root, manifest_name, key, label, expected=None):
    manifest = json.loads((root / manifest_name).read_text(encoding='utf-8'))
    recomputed = hashlib.sha256(json.dumps(manifest['files'], sort_keys=True).encode()).hexdigest()
    require(label + '_MANIFEST_HASH', recomputed == (expected or manifest[key]), recomputed)
    if CONFIG['verify_input_hashes']:
        fs = manifest['files']
        bad = [f['path'] for f in fs if not (root / f['path']).is_file() or sha256(root / f['path']) != f['sha256']]
        require(label + '_FILES_INTACT', bool(fs) and not bad, f'{len(fs)} tệp, lệch: {bad[:5]}')
    c = root.parent / 'checks.csv'
    if c.is_file():
        c = pd.read_csv(c)
        bad = c[~c['status'].isin(['PASS', 'SKIP']) & ~c['check'].isin(INFO_CHECKS)]
        require(label + '_RUN_ALL_PASS', bad.empty, {'counts': c['status'].value_counts().to_dict(), 'blocking': bad['check'].tolist()})
    return manifest


def has_model(root, model):
    man = read_json(root / 'STORE_MANIFEST.json') or {}
    return any(f'model={model}/' in f['path'] for f in man.get('files', []))


DATA_HASH = CONFIG['expected_data_manifest_sha256']
same_data = lambda prefix: (lambda v: str(v.get('run_id', '')).startswith(prefix) and v.get('input_data_manifest_sha256') == DATA_HASH)


def locate(key, prefix, label, must=None, optional=False):
    if CONFIG[key]:
        return Path(CONFIG[key])
    hits = [h for h in find_manifests('STORE_MANIFEST.json', same_data(prefix), 'eval') if must is None or has_model(h, must)]
    if optional and not hits:
        return None
    require(label + '_FOUND', len(hits) >= 1, [str(h) for h in hits])
    return hits[-1]


if CONFIG['data_root']:
    data_root = Path(CONFIG['data_root'])
else:
    hits = find_manifests('DATA_MANIFEST.json', lambda v: v.get('data_files_manifest_sha256') == DATA_HASH, 'series_all_levels')
    require('DATA_FOUND', len(hits) == 1, hits)
    data_root = hits[0]
store19 = locate('store19_root', 'V2_19_', 'STORE19')
store20 = locate('store20_root', 'V2_20_', 'STORE20', must='AutoETS_ZZA')
store21 = locate('store21_root', 'V2_21_GBM_', 'STORE21', must='GBM_agg')
store21b = locate('store21b_root', 'V2_21B_GBMID_', 'STORE21B', must='GBM_L4_kwh')
store22 = locate('store22_root', 'V2_22_V1ID_', 'STORE22', optional=True)
STORES = {'19': store19, '20': store20, '21': store21, '21b': store21b, '22': store22}
for k, v in STORES.items():
    print(f'STORE {k:>3}:', v)
verify(data_root, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', 'DATA', DATA_HASH)
MANIFESTS = {k: verify(v, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', 'STORE' + k.upper()) for k, v in STORES.items() if v is not None}
if store22 is None:
    check('STORE22_FOUND', True, 'không gắn output NB22: bảng intraday không có dòng V1', skip=True)
BU_MODEL = MANIFESTS['21b'].get('bu_mean_model_chosen_on_sel', 'GBM_L4_kwh_BU')
require('BU_MODEL_FROM_D12B', BU_MODEL in ('GBM_L4_kwh_BU', 'GBM_L4_BU'), BU_MODEL)
CAND = json.loads(json.dumps(CONFIG['candidates']).replace('<BU>', BU_MODEL))

spark = (SparkSession.builder.master(CONFIG['spark_master']).appName('NB23_select_reconcile')
         .config('spark.driver.memory', CONFIG['driver_memory'])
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
dims = pd.read_parquet(data_root / 'dim_series.parquet')
hh = pd.read_parquet(data_root / 'dim_household.parquet')
require('SERIES_IN_DIMS', len(dims) == CONFIG['expected_series'] and len(hh) == CONFIG['expected_households'],
        dims['level'].value_counts().sort_index().to_dict())
series = spark.read.parquet(str(data_root / 'series_all_levels'))
cal = origin_calendar(ORIGINS)
cal_s = calendar_sdf(spark, cal)
require('TEST_LOCK', assert_test_lock(CONFIG['windows'], CONFIG['protocol_commit'], CONFIG['protocol_tag']),
        f"{CONFIG['protocol_tag']} = {CONFIG['protocol_commit']}")
FIRST = cal['origin'].min()
N_O = len(cal)
EVAL_FIRST = int((cal['window'] == 'SEL').sum())
INK, INK2, GRID = '#1f2328', '#59636e', '#e6e8eb'
plt.rcParams.update({'axes.spines.top': False, 'axes.spines.right': False, 'axes.edgecolor': INK2,
                     'axes.grid': True, 'grid.color': GRID, 'grid.linewidth': 0.8, 'font.size': 9.5})
LEVEL_NAMES = ['L0 Tổng', 'L1 Tariff', 'L2 Tariff×ACORN', 'L3 Pseudo-feeder', 'L4 Hộ']


def add_run(job, wall, n_series_job, rows_in, rows_out, extra=None):
    runs_rows.append({'run_id': run_id, 'git_sha': CONFIG['build_commit'], 'protocol_tag': CONFIG['protocol_tag'], 'job': job,
                      'stage': 'all', 'master': CONFIG['spark_master'], 'cores_logical': os.cpu_count(), 'cores_physical': None,
                      'shuffle_partitions': CONFIG['shuffle_partitions'], 'input_partitions': None, 'aqe_coalesce': True,
                      'n_series': n_series_job, 'n_origins': N_O, 'n_rows_in': rows_in, 'n_rows_out': rows_out, 'rep': 1,
                      'cold_warm': 'cold', 'wall_s': round(wall, 2), 'series_per_s': n_series_job / wall if wall else None,
                      'forecasts_per_s': (rows_out / wall) if (wall and rows_out) else None, 'start_ts': None,
                      'env_json': json.dumps({'python': sys.version, 'spark': spark.version, 'pandas': pd.__version__,
                                              'platform': platform.platform(), **(extra or {})}, default=str),
                      'event_log_path': 'eventlog/'})
    pd.DataFrame(runs_rows).to_csv(out / 'tables' / 'runs_progress.csv', index=False)
'''))

# ---------------------------------------------------------------- 1. candidate eval
CELLS.append(md(r'''
## 1. Điểm của các ứng viên

Hợp các dòng `eval` theo origin của mọi ứng viên (cả SN48 làm mốc) từ các kho NB19–NB21b, cho SEL và EVAL. Từ đó tính chỉ số theo chuỗi (`series_metrics` của harness). Một ứng viên chỉ hợp lệ cho một chuỗi khi số điểm được chấm trên SEL đạt ≥ 99% của SN48 (D14b).
'''))

CELLS.append(code(r'''
T1 = time.perf_counter()
EV_COLS = EVAL_KEYS + ['h_bucket'] + EVAL_SUMS
MODEL_STORE = {}
for k, st in STORES.items():
    if st is None or k == '22':
        continue
    for f in MANIFESTS[k]['files']:
        p = f['path']
        if p.startswith('eval/'):
            ht, mdl = p.split('/')[1].split('=')[1], p.split('/')[2].split('=')[1]
            MODEL_STORE.setdefault((ht, mdl), k)
need = {(ht, m) for ht in CAND for g in CAND[ht].values() for m in g}
missing = sorted(need - set(MODEL_STORE))
require('CANDIDATE_EVAL_PRESENT', not missing, {'missing': missing, 'found': sorted(MODEL_STORE)})
parts = []
for k in sorted({MODEL_STORE[x] for x in need}):
    for ht in CAND:
        ms = sorted({m for (h2, m) in need if h2 == ht and MODEL_STORE[(h2, m)] == k})
        if ms:
            parts.append(spark.read.parquet(str(STORES[k] / 'eval')).filter((F.col('horizon_type') == ht) & F.col('model').isin(ms)).select(*EV_COLS))
ev_src_path = scratch / 'ev_src'
timed('EV_SRC', lambda: reduce(lambda a, b: a.unionByName(b), parts).write.mode('overwrite').parquet(str(ev_src_path)))
ev_src = spark.read.parquet(str(ev_src_path))
per_src = timed('SERIES_METRICS_SRC', lambda: series_metrics(ev_src, dims))
lvl_of = dims.set_index('unique_id')['level']
cnt = per_src[(per_src['h_bucket'] == 'all')].groupby(['horizon_type', 'model', 'window'])['unique_id'].nunique().unstack('window')
display(cnt)
add_run('candidate_eval', time.perf_counter() - T1, len(dims), None, len(per_src))
'''))

# ---------------------------------------------------------------- 2. selection
CELLS.append(md(r'''
## 2. Chọn mô hình (R1, R2), theo cấp, R4 và R5

- **R1/R2 theo chuỗi:** điểm là MAE gộp trên SEL (`h_bucket = 'all'`). Giữ SN48 trừ khi ứng viên tốt nhất thắng ≥ 1%; trong các ứng viên cách ứng viên tốt nhất < 0,5%, lấy bậc chi phí thấp nhất.
- **Theo cấp (thứ cấp):** cùng quy tắc trên MASE48 trung bình của cả cấp.
- **R4:** cờ review khi MAE 7 origin gần nhất (D−7..D−1) của mô hình được chọn vượt SN48; chỉ báo, không đổi mô hình.
- **R5 `sel-online`:** tại mỗi origin, ứng viên có MAE thấp nhất trên D−7..D−1.

Điểm của bản chọn (`SEL_DA`, `SEL_ID`, `SEL_level_*`, `SEL_online_*`) lấy thẳng từ dòng `eval` của ứng viên được chọn, nên là tổng đủ chính xác.
'''))

CELLS.append(code(r'''
T2 = time.perf_counter()
TIER = CONFIG['cost_tier']


def choose(g, sn_score, level_rule=False):
    """g: candidates with columns model, score (lower is better). Returns (model, rule, runner_up)."""
    g = g.sort_values('score')
    best = g.iloc[0]
    runner = g.iloc[1]['model'] if len(g) > 1 else None
    if not np.isfinite(best['score']) or best['score'] > (1 - CONFIG['r1_margin']) * sn_score:
        return 'SN48', 'parsimony', best['model']
    near = g[g['score'] <= best['score'] * (1 + CONFIG['r2_tie'])].copy()
    near['tier'] = near['model'].map(TIER)
    pick = near.sort_values(['tier', 'score']).iloc[0]['model']
    return pick, ('best' if pick == best['model'] else 'tie_cheaper'), runner


sel_rows, elig_rows = [], []
src_sel = per_src[(per_src['window'] == 'SEL') & (per_src['h_bucket'] == 'all')]
for (ht, uid), g in src_sel.groupby(['horizon_type', 'unique_id'], sort=False):
    lvl = int(lvl_of[uid])
    cands = CAND[ht]['l4' if lvl == 4 else 'agg']
    g = g[g['model'].isin(cands)]
    sn = g[g['model'] == 'SN48']
    n_sn = float(sn['n'].iloc[0]) if len(sn) else 0.0
    g = g[(g['n'] >= CONFIG['min_sel_coverage'] * n_sn) & g['mae'].notna()]
    elig_rows += [{'horizon_type': ht, 'unique_id': uid, 'model': m} for m in g['model']]
    sn_mae = float(g.loc[g['model'] == 'SN48', 'mae'].iloc[0])
    pick, rule, runner = choose(g.rename(columns={'mae': 'score'})[['model', 'score']], sn_mae)
    r = g.set_index('model')
    sel_rows.append({'run_id': run_id, 'unique_id': uid, 'level': lvl, 'horizon_type': ht, 'chosen_model': pick,
                     'score_mase48': r.loc[pick, 'mase48'], 'runner_up': runner, 'sn48_score': r.loc['SN48', 'mase48'],
                     'chosen_mae_sel': r.loc[pick, 'mae'], 'sn48_mae_sel': sn_mae, 'rule': rule, 'n_eligible': len(g)})
selection = pd.DataFrame(sel_rows)
elig = pd.DataFrame(elig_rows)
require('SELECTION_COMPLETE', len(selection) == 2 * len(dims) and selection['chosen_model'].notna().all(),
        selection.groupby('horizon_type').size().to_dict())
share = (selection.groupby(['horizon_type', 'level', 'chosen_model']).size() / selection.groupby(['horizon_type', 'level']).size()).rename('share').reset_index()
share.to_csv(out / 'tables' / 'selection_share_by_level.csv', index=False)
display(share.pivot_table(index=['horizon_type', 'level'], columns='chosen_model', values='share').round(3))

# Level-wise choice (secondary): same rules on the level mean MASE48 over eligible series
wide_src = level_metrics(per_src)
lv_rows = []
for (ht, lvl), g in wide_src[(wide_src['window'] == 'SEL') & (wide_src['h_bucket'] == 'all')].groupby(['horizon_type', 'level']):
    g = g[g['model'].isin(CAND[ht]['l4' if lvl == 4 else 'agg'])]
    g = g[g['n'] >= CONFIG['min_sel_coverage'] * float(g.loc[g['model'] == 'SN48', 'n'].iloc[0])]
    pick, rule, runner = choose(g.rename(columns={'MASE48': 'score'})[['model', 'score']],
                                float(g.loc[g['model'] == 'SN48', 'MASE48'].iloc[0]))
    lv_rows.append({'horizon_type': ht, 'level': int(lvl), 'chosen_model': pick, 'rule': rule, 'runner_up': runner})
level_choice = pd.DataFrame(lv_rows)
display(level_choice)
level_choice.to_csv(out / 'tables' / 'selection_level_choice.csv', index=False)

ch = spark.createDataFrame(selection[['horizon_type', 'unique_id', 'chosen_model']].rename(columns={'chosen_model': 'model'}))
lc = spark.createDataFrame(dims[['unique_id', 'level']].merge(level_choice, on='level')[['horizon_type', 'unique_id', 'chosen_model']]
                           .rename(columns={'chosen_model': 'model'}))
NAME = {'dayahead': 'DA', 'intraday': 'ID'}
name_col = lambda prefix: F.concat(F.lit(prefix), F.when(F.col('horizon_type') == 'dayahead', 'DA').otherwise('ID'))
sel_ev = (ev_src.join(F.broadcast(ch), ['horizon_type', 'unique_id', 'model']).withColumn('model', name_col('SEL_'))
          .unionByName(ev_src.join(F.broadcast(lc), ['horizon_type', 'unique_id', 'model']).withColumn('model', name_col('SEL_level_'))))

# R4 flags and R5 online choice from rolling 7-origin MAE (origins D-7..D-1, labels known at D)
el = spark.createDataFrame(elig)
oday = F.datediff(F.col('origin'), F.lit(FIRST.strftime('%Y-%m-%d')))
roll = (ev_src.filter(F.col('h_bucket') == 'all').join(F.broadcast(el), ['horizon_type', 'unique_id', 'model'])
        .withColumn('oday', oday))
w7 = Window.partitionBy('horizon_type', 'unique_id', 'model').orderBy('oday').rangeBetween(-CONFIG['online_window'], -1)
roll = (roll.withColumn('r_sae', F.sum(F.coalesce('sae', F.lit(0.0))).over(w7)).withColumn('r_n', F.sum('n').over(w7))
        .withColumn('r_cnt', F.count('*').over(w7))
        .withColumn('r_mae', F.when((F.col('r_cnt') == CONFIG['online_window']) & (F.col('r_n') > 0), F.col('r_sae') / F.col('r_n'))))
roll_path = scratch / 'roll'
timed('ROLL', lambda: roll.select('horizon_type', 'unique_id', 'level', 'model', 'origin', 'window', 'oday', 'r_mae')
      .write.mode('overwrite').parquet(str(roll_path)))
roll = spark.read.parquet(str(roll_path))
tier = spark.createDataFrame(pd.DataFrame({'model': list(TIER), 'tier': list(TIER.values())}))
wpick = Window.partitionBy('horizon_type', 'unique_id', 'origin').orderBy(F.col('r_mae').asc_nulls_last(), 'tier')
online = (roll.join(F.broadcast(tier), 'model').withColumn('rk', F.row_number().over(wpick)).filter('rk = 1')
          .select('horizon_type', 'unique_id', 'origin', F.col('model').alias('online_model'), F.col('r_mae').alias('online_r_mae')))
online = (online.join(F.broadcast(ch.withColumnRenamed('model', 'r1_model')), ['horizon_type', 'unique_id'])
          .withColumn('model', F.when(F.col('online_r_mae').isNotNull(), F.col('online_model')).otherwise(F.col('r1_model'))))
sel_ev = sel_ev.unionByName(ev_src.join(online.select('horizon_type', 'unique_id', 'origin', 'model'),
                                        ['horizon_type', 'unique_id', 'origin', 'model']).withColumn('model', name_col('SEL_online_')))
sel_ev_path = scratch / 'sel_ev'
sel_ev = sel_ev.withColumn('run_id', F.lit(run_id))  # one row per series in series_metrics (it groups by run_id)
timed('SEL_EV', lambda: sel_ev.select(*EV_COLS).write.mode('overwrite').parquet(str(sel_ev_path)))
sel_ev = spark.read.parquet(str(sel_ev_path))
cnt_sel = sel_ev.filter(F.col('h_bucket') == 'all').groupBy('model', 'window').agg(F.countDistinct('unique_id').alias('series'),
                                                                                  F.count('*').alias('rows')).toPandas()
display(cnt_sel)
require('SELECTED_EVAL_ROWS', set(cnt_sel['model']) == {f'{p}{s}' for p in ('SEL_', 'SEL_level_', 'SEL_online_') for s in ('DA', 'ID')}
        and (cnt_sel['series'] == len(dims)).all()
        and cnt_sel.groupby(['window', cnt_sel['model'].str[-2:]])['rows'].nunique().eq(1).all(), cnt_sel.to_dict('records'))

flags = (roll.filter(F.col('window') == 'EVAL').join(F.broadcast(ch), ['horizon_type', 'unique_id', 'model'])
         .select('horizon_type', 'unique_id', 'origin', F.col('r_mae').alias('chosen'))
         .join(roll.filter((F.col('window') == 'EVAL') & (F.col('model') == 'SN48'))
               .select('horizon_type', 'unique_id', 'origin', F.col('r_mae').alias('sn48')), ['horizon_type', 'unique_id', 'origin'])
         .withColumn('flag', F.col('chosen') > F.col('sn48'))
         .groupBy('horizon_type', 'unique_id').agg(F.max(F.col('flag').cast('int')).alias('flag_review'),
                                                     F.min(F.when(F.col('flag'), F.col('origin'))).alias('flag_date'),
                                                     F.avg(F.col('flag').cast('double')).alias('flag_share'))).toPandas()
selection = selection.merge(flags, on=['horizon_type', 'unique_id'], how='left')
selection['flag_review'] = selection['flag_review'].fillna(0).astype(bool)
selection.to_parquet(store / 'selection.parquet', index=False)
fl = selection.groupby(['horizon_type', 'level']).agg(flagged_share=('flag_review', 'mean'), mean_flag_day_share=('flag_share', 'mean')).reset_index()
display(fl)
fl.to_csv(out / 'tables' / 'r4_flags_by_level.csv', index=False)
add_run('selection', time.perf_counter() - T2, len(dims), None, len(selection))
'''))

# ---------------------------------------------------------------- 3. reconciliation
CELLS.append(md(r'''
## 3. Reconciliation day-ahead: hai nền × sáu phương pháp

**Nền.** Lưới SN48 của NB19 cho mọi chuỗi, origin và bước là khung: mỗi ô lấy dự báo của mô hình nền (theo chuỗi); ô thiếu lấy SN48 (đã có sẵn chuỗi dự phòng SN336 → SWA7, R3) và được đếm.

**Song song.** 180 origin được chia thành khối 14 origin. Mỗi khối nhận thêm 28 origin trước nó để làm residual, rồi `groupBy(nền, khối).applyInPandas` chạy cho từng origin của khối: dựng ma trận ŷ (4.467 × 48), residual X = y − ŷ của 28 origin trước (bỏ khe có `y` thiếu), rồi gọi `reconcile_origin` của harness. Trong UDF: tổng đủ của `eval` cho mọi chuỗi (kể cả L4) và dự báo L0–L3 được trả ra; ma trận L4 không rời UDF.

**Toán.** MinT: b = ŷ_b − (JWU)(U′WU)⁻¹(ŷ_a − Cŷ_b) với U′ = [I | −C]; U′WU cỡ 100 × 100. MinT-shrink: W = λ·diag(s) + (1 − λ)·X′X/T, λ của Schäfer–Strimmer tính từ ma trận Gram T × T.
'''))

CELLS.append(code(r'''
T3 = time.perf_counter()
ORDER, Cm, PARENT, LEVEL = hierarchy_arrays(dims, hh)
NA, NB = Cm.shape
NS = NA + NB
NHH = dims.set_index('unique_id').loc[ORDER, 'n_households'].to_numpy().astype(float)
require('HIERARCHY_MATRIX', NS == len(dims) and np.allclose(np.asarray(Cm.sum(axis=1)).ravel(), NHH[:NA]),
        {'n_agg': NA, 'n_bottom': NB, 'nnz': int(Cm.nnz)})
sid_map = F.broadcast(spark.createDataFrame(pd.DataFrame({'unique_id': ORDER, 'sid': np.arange(NS, dtype=np.int32)})))

FC_STORE = {}
for k in ('19', '20', '21', '21b'):
    for f in MANIFESTS[k]['files']:
        if f['path'].startswith('forecasts/horizon_type=dayahead/'):
            FC_STORE.setdefault(f['path'].split('/')[2].split('=')[1], k)
BASES = {0: 'RB_GBM', 1: 'RB_SEL'}
base_choice = pd.concat([
    dims[['unique_id', 'level']].assign(base=0, model=np.where(dims['level'] < 4, 'GBM_agg', 'GBM_L4_kwh')),
    selection[selection['horizon_type'] == 'dayahead'][['unique_id', 'level', 'chosen_model']].rename(columns={'chosen_model': 'model'}).assign(base=1)],
    ignore_index=True)
models_needed = sorted(set(base_choice['model']))
require('BASE_FORECASTS_STORED', all(m in FC_STORE for m in models_needed), {m: FC_STORE.get(m) for m in models_needed})
fc_parts = [spark.read.parquet(str(STORES[k] / 'forecasts')).filter((F.col('horizon_type') == 'dayahead') & F.col('model').isin(ms))
            .select('model', 'unique_id', 'origin', 'h', 'yhat')
            for k in sorted({FC_STORE[m] for m in models_needed}) for ms in [[m for m in models_needed if FC_STORE[m] == k]]]
fc_src = reduce(lambda a, b: a.unionByName(b), fc_parts)
grid = (spark.read.parquet(str(store19 / 'forecasts')).filter((F.col('horizon_type') == 'dayahead') & (F.col('model') == 'SN48'))
        .select('unique_id', 'origin', 'ds', 'h', F.col('yhat').alias('sn48')))
bc = F.broadcast(spark.createDataFrame(base_choice[['base', 'unique_id', 'model']]))
lo, hi = FIRST, cal['origin'].max() + pd.Timedelta(days=1)
act = series.filter((F.col('ds') > ntz(lo)) & (F.col('ds') <= ntz(hi))).select('unique_id', 'ds', 'y')
base_df = (grid.join(bc, 'unique_id').join(fc_src, ['unique_id', 'model', 'origin', 'h'], 'left')
           .join(act, ['unique_id', 'ds'], 'left').join(sid_map, 'unique_id')
           .select(F.col('base').cast('tinyint').alias('base'), 'sid', oday.cast('smallint').alias('oi'), F.col('h').cast('tinyint').alias('h'),
                   F.coalesce(F.col('yhat'), F.col('sn48')).cast('double').alias('yhat'), F.col('y').cast('double').alias('y'),
                   F.col('yhat').isNull().alias('filled')))
base_path = scratch / 'base'
timed('BASE_BUILD', lambda: base_df.write.mode('overwrite').parquet(str(base_path)))
base_df = spark.read.parquet(str(base_path))
bstat = base_df.groupBy('base').agg(F.count('*').alias('rows'), F.sum(F.col('filled').cast('long')).alias('filled'),
                                     F.sum(F.col('yhat').isNull().cast('long')).alias('null_after_fill')).toPandas()
display(bstat)
require('BASE_GRID_COMPLETE', (bstat['rows'] == NS * N_O * DA_H).all() and (bstat['null_after_fill'] == 0).all(), bstat.to_dict('records'))

CH, RO, RMIN = CONFIG['recon_chunk'], CONFIG['resid_origins'], CONFIG['resid_min_origins']
K = (N_O + CH - 1) // CH
klo = F.greatest(F.ceil((F.col('oi') - (CH - 1)) / CH), F.lit(0))
khi = F.least(F.floor((F.col('oi') + RO) / CH), F.lit(K - 1))
exploded = base_df.withColumn('chunk', F.explode(F.sequence(klo.cast('int'), khi.cast('int'))))
BUCK = [(name, a - 1, b) for name, a, b in DA_BUCKETS] + [('all', 0, DA_H)]
REC_SCHEMA = ('kind string, base int, variant string, sid double, oi int, h_bucket string, h double, yhat double, status string, '
              'n double, n_missing_fc double, n_not_ok double, sae double, sse double, say double, sy double, sape double, n_ape double, '
              'lam double, max_coh double, incoh double, neg_share double, resid_rows double, wall_s double')
C_, PARENT_, LEVEL_, NHH_ = Cm, PARENT, LEVEL, NHH


def recon_chunk(pdf):
    base, k = int(pdf['base'].iat[0]), int(pdf['chunk'].iat[0])
    o_lo, t_lo, t_hi = max(0, k * CH - RO), k * CH, min(k * CH + CH - 1, N_O - 1)
    no = t_hi - o_lo + 1
    Yh = np.full((no, NS, DA_H), np.nan)
    Y = np.full((no, NS, DA_H), np.nan)
    Fl = np.zeros((no, NS, DA_H), dtype=bool)
    oi = pdf['oi'].to_numpy().astype(int) - o_lo
    keep = (oi >= 0) & (oi < no)
    ix = (oi[keep], pdf['sid'].to_numpy()[keep], pdf['h'].to_numpy().astype(int)[keep] - 1)
    Yh[ix] = pdf['yhat'].to_numpy()[keep]
    Y[ix] = pdf['y'].to_numpy()[keep]
    Fl[ix] = pdf['filled'].to_numpy()[keep]
    ev, fc, dg = [], [], []
    for t in range(t_lo, t_hi + 1):
        t0 = time.perf_counter()
        ti = t - o_lo
        yh = Yh[ti]
        yh_nan = int(np.isnan(yh).sum())
        yh = np.nan_to_num(yh)
        prev = [p - o_lo for p in range(max(0, t - RO), t) if p >= o_lo]
        X = None
        if prev:
            R = (Y[prev] - Yh[prev]).transpose(0, 2, 1).reshape(-1, NS)        # (origins*48) x NS
            R = R[~np.isnan(R).any(axis=1)]
            X = R if len(R) else None
        assert all(p + o_lo < t for p in prev)
        res, lam = reconcile_origin(yh, C_, PARENT_, LEVEL_, NHH_, X=X, min_rows=DA_H * RMIN)
        variants = {'base': (yh, 'ok'), **res}
        yt = Y[ti]
        sc = ~np.isnan(yt)
        for name, (P, status) in variants.items():
            E = np.where(sc, yt - P, 0.0)
            AE = np.abs(E)
            AY = np.where(sc, np.abs(yt), 0.0)
            ape_ok = sc & (np.abs(np.nan_to_num(yt)) > 0)
            APE = np.where(ape_ok, AE / np.where(ape_ok, np.abs(np.nan_to_num(yt)), 1.0), 0.0)
            NOK = (sc & Fl[ti]) if name == 'base' else (sc if status != 'ok' else np.zeros_like(sc))
            for bname, a, b in BUCK:
                sl = slice(a, b)
                ev.append(pd.DataFrame({'kind': 'ev', 'base': base, 'variant': name, 'sid': np.arange(NS), 'oi': t, 'h_bucket': bname,
                                        'n': sc[:, sl].sum(1), 'n_missing_fc': 0.0, 'n_not_ok': NOK[:, sl].sum(1),
                                        'sae': AE[:, sl].sum(1), 'sse': (E[:, sl] ** 2).sum(1), 'say': AY[:, sl].sum(1),
                                        'sy': np.where(sc, yt, 0.0)[:, sl].sum(1), 'sape': APE[:, sl].sum(1), 'n_ape': ape_ok[:, sl].sum(1)}))
            sid, hh_ = np.meshgrid(np.arange(NA), np.arange(1, DA_H + 1), indexing='ij')
            fc.append(pd.DataFrame({'kind': 'fc', 'base': base, 'variant': name, 'sid': sid.ravel(), 'oi': t, 'h': hh_.ravel(),
                                    'yhat': P[:NA].ravel(), 'status': status}))
            coh = float(np.abs(P[:NA] - C_ @ P[NA:]).max())
            inc = float(np.abs(P[:NA] - C_ @ P[NA:]).sum() / max(np.abs(P[:NA]).sum(), 1e-12))
            dg.append({'kind': 'diag', 'base': base, 'variant': name, 'oi': t, 'status': status, 'lam': lam, 'max_coh': coh, 'incoh': inc,
                       'neg_share': float((P < 0).mean()), 'resid_rows': float(0 if X is None else len(X)), 'n_missing_fc': float(yh_nan),
                       'wall_s': time.perf_counter() - t0})
    cols = ['kind', 'base', 'variant', 'sid', 'oi', 'h_bucket', 'h', 'yhat', 'status', 'n', 'n_missing_fc', 'n_not_ok', 'sae', 'sse',
            'say', 'sy', 'sape', 'n_ape', 'lam', 'max_coh', 'incoh', 'neg_share', 'resid_rows', 'wall_s']
    outdf = pd.concat(ev + fc + [pd.DataFrame(dg)], ignore_index=True).reindex(columns=cols)
    outdf['base'] = base
    outdf['oi'] = outdf['oi'].astype('int64')
    outdf[['sid', 'h']] = outdf[['sid', 'h']].astype('float64')
    for c in ('kind', 'variant', 'h_bucket', 'status'):
        outdf[c] = outdf[c].astype(object)
    return outdf


rec = exploded.groupBy('base', 'chunk').applyInPandas(recon_chunk, REC_SCHEMA)
rec_path = scratch / 'rec'
timed('RECONCILE', lambda: rec.write.mode('overwrite').partitionBy('kind').parquet(str(rec_path)))
diag = spark.read.parquet(str(rec_path / 'kind=diag')).toPandas()
diag['model'] = diag['base'].map(BASES)
diag['origin'] = FIRST + pd.to_timedelta(diag['oi'], unit='D')
n_rec = diag.groupby(['model', 'variant']).size()
require('RECONCILED_EVERY_ORIGIN', (n_rec == N_O).all() and len(n_rec) == len(BASES) * (1 + len(RECONCILERS)), n_rec.to_dict())
recd = diag[diag['variant'] != 'base']
require('RECON_COHERENT', float(recd['max_coh'].max()) < 1e-6, {'max_abs_coherence_error': float(recd['max_coh'].max())})
check('RECON_BASE_COMPLETE', float(diag['n_missing_fc'].max()) == 0, float(diag['n_missing_fc'].max()))
fb = diag[diag['status'] != 'ok'].groupby(['model', 'variant']).agg(origins=('oi', 'count'), last=('origin', 'max'))
display(fb)
check('VAR_METHODS_FALLBACK_ONLY_EARLY_SEL', fb.empty or (fb['last'] < FIRST + pd.Timedelta(days=RMIN + 1)).all(), fb.reset_index().to_dict('records'))
diag_out = diag.rename(columns={'variant': 'reconciler', 'max_coh': 'max_coherence_err', 'incoh': 'base_incoherence_rel'})
diag_out.insert(0, 'run_id', run_id)
diag_out = diag_out[['run_id', 'model', 'reconciler', 'origin', 'status', 'lam', 'max_coherence_err', 'base_incoherence_rel', 'neg_share',
                     'resid_rows', 'wall_s']]
diag_out.to_parquet(store / 'reconcile_diag.parquet', index=False)
ds_ = diag_out.groupby(['model', 'reconciler']).agg(wall_s_mean=('wall_s', 'mean'), lam_median=('lam', 'median'),
                                                    neg_share_mean=('neg_share', 'mean'), incoherence_base=('base_incoherence_rel', 'mean'))
display(ds_)
ds_.to_csv(out / 'tables' / 'reconcile_diag_summary.csv')
add_run('reconcile', time.perf_counter() - T3, NS, int(bstat['rows'].sum()), int(len(diag)), {'chunk': CH, 'resid_origins': RO})
'''))

CELLS.append(md(r'''
### 3b. Đối chiếu độc lập

- **Bản gốc = kho nguồn:** `eval` của biến thể `base` trong `RB_GBM` phải bằng `eval` đã lưu của `GBM_agg`/`GBM_L4_kwh`; biến thể `BU` phải bằng `GBM_L4_kwh_BU`; bản gốc của `RB_SEL` phải bằng `SEL_DA`.
- **Công thức dense:** ở origin EVAL đầu tiên, giải lại MinT-ols, MinT-wls, MinT-wlsvar và MinT-shrink bằng công thức sách giáo khoa ỹ = S(S′W⁻¹S)⁻¹S′W⁻¹ŷ với W đầy đủ (4.467 × 4.467), rồi so với dự báo L0–L3 của UDF.
'''))

CELLS.append(code(r'''
T3b = time.perf_counter()
EVK = ['run_id', 'horizon_type', 'model', 'reconciler', 'level', 'unique_id', 'origin', 'window', 'h_bucket']
lvl_map = F.broadcast(spark.createDataFrame(pd.DataFrame({'sid': np.arange(NS, dtype=np.int32), 'unique_id': ORDER,
                                                          'level': LEVEL.astype(np.int8)})))
base_name = F.when(F.col('base') == 0, F.lit(BASES[0])).otherwise(F.lit(BASES[1]))
origin_col = F.expr(f"timestampadd(DAY, oi, TIMESTAMP_NTZ'{FIRST.strftime('%Y-%m-%d %H:%M:%S')}')")
ev_rec = (spark.read.parquet(str(rec_path / 'kind=ev')).withColumn('sid', F.col('sid').cast('int')).join(lvl_map, 'sid')
          .select(F.lit(run_id).alias('run_id'), F.lit('dayahead').alias('horizon_type'), base_name.alias('model'),
                  F.col('variant').alias('reconciler'), F.col('level').cast('tinyint').alias('level'), 'unique_id', origin_col.alias('origin'),
                  'h_bucket', *[F.col(c).cast('int').alias(c) for c in ('n', 'n_missing_fc', 'n_not_ok')],
                  *[F.col(c) for c in ('sae', 'sse', 'say', 'sy', 'sape')], F.col('n_ape').cast('int').alias('n_ape'),
                  F.lit(0).alias('n_int'), F.lit(None).cast('int').alias('cov80_hits'), F.lit(None).cast('int').alias('cov95_hits'),
                  F.lit(None).cast('double').alias('pinball_sum'), F.lit(None).cast('double').alias('winkler80_sum'))
          .join(cal_s.select('origin', 'window'), 'origin').select(*EV_COLS))
ev_rec_path = scratch / 'ev_rec'
timed('EV_REC', lambda: ev_rec.write.mode('overwrite').parquet(str(ev_rec_path)))
ev_rec = spark.read.parquet(str(ev_rec_path))


def lvl_sums(df, models, recon=None):
    q = df.filter(F.col('model').isin(models) & (F.col('h_bucket') == 'all') & (F.col('horizon_type') == 'dayahead'))
    if recon is not None:
        q = q.filter(F.col('reconciler') == recon)
    return q.groupBy('level', 'window').agg(F.sum('sae').alias('sae'), F.sum('n').alias('n')).toPandas().set_index(['level', 'window']).sort_index()


def rel_diff(a, b):
    j = a.join(b, lsuffix='_a', rsuffix='_b', how='outer')
    return float((np.abs(j['sae_a'] - j['sae_b']) / j['sae_b'].abs().clip(lower=1e-12)).max()), bool((j['n_a'] == j['n_b']).all())


r, same_n = rel_diff(lvl_sums(ev_rec, ['RB_GBM'], 'base'), lvl_sums(ev_src, ['GBM_agg', 'GBM_L4_kwh']))
require('RB_GBM_BASE_MATCHES_SOURCE_EVAL', r < 1e-6 and same_n, {'max_rel': r, 'same_n': same_n})
a = lvl_sums(ev_rec.filter(F.col('level') <= 3), ['RB_GBM'], 'BU')
b = lvl_sums(spark.read.parquet(str(store21b / 'eval')).filter(F.col('model') == 'GBM_L4_kwh_BU'), ['GBM_L4_kwh_BU'])
r, same_n = rel_diff(a, b)
require('RB_GBM_BU_MATCHES_STORED_BU', r < 1e-5 and same_n, {'max_rel': r, 'same_n': same_n})
r, same_n = rel_diff(lvl_sums(ev_rec, ['RB_SEL'], 'base'), lvl_sums(sel_ev, ['SEL_DA']))
require('RB_SEL_BASE_MATCHES_SEL_DA', r < 1e-6 and same_n, {'max_rel': r, 'same_n': same_n})

# Dense textbook MinT at the first EVAL origin, RB_GBM
t = EVAL_FIRST
win = base_df.filter((F.col('base') == 0) & (F.col('oi') >= t - RO) & (F.col('oi') <= t)).toPandas()
Yh = np.full((RO + 1, NS, DA_H), np.nan); Yv = np.full((RO + 1, NS, DA_H), np.nan)
ix = (win['oi'].to_numpy() - (t - RO), win['sid'].to_numpy(), win['h'].to_numpy().astype(int) - 1)
Yh[ix] = win['yhat'].to_numpy(); Yv[ix] = win['y'].to_numpy()
Rr = (Yv[:RO] - Yh[:RO]).transpose(0, 2, 1).reshape(-1, NS)
Rr = Rr[~np.isnan(Rr).any(axis=1)]
S = np.vstack([Cm.toarray(), np.eye(NB)])
yh = Yh[RO]
s_var = (Rr * Rr).mean(axis=0)
s_var = np.maximum(s_var, max(float(s_var[s_var > 0].mean()) * 1e-9, 1e-12))
lam, _ = shrink_lambda(Rr)
cov = Rr.T @ Rr / len(Rr)
Ws = {'MinT-ols': np.eye(NS), 'MinT-wls': np.diag(NHH), 'MinT-wlsvar': np.diag(s_var),
      'MinT-shrink': lam * np.diag(s_var) + (1 - lam) * cov}
got = (spark.read.parquet(str(rec_path / 'kind=fc')).filter((F.col('base') == 0) & (F.col('oi') == t)).toPandas())
dense_err = {}
for name, W in Ws.items():
    dW = np.diagonal(W)
    Wi_S = S / dW[:, None] if not np.count_nonzero(W - np.diag(dW)) else np.linalg.solve(W, S)
    ref = S @ np.linalg.solve(S.T @ Wi_S, Wi_S.T @ yh)
    g = got[got['variant'] == name]
    mine = np.full((NA, DA_H), np.nan); mine[g['sid'].to_numpy().astype(int), g['h'].to_numpy().astype(int) - 1] = g['yhat'].to_numpy()
    dense_err[name] = float((np.abs(mine - ref[:NA]) / np.maximum(np.abs(ref[:NA]), 1e-9)).max())
require('RECON_MATCHES_DENSE_MINT', max(dense_err.values()) < 1e-6, {**dense_err, 'lambda': lam, 'resid_rows': len(Rr)})
del win, Yh, Yv, Rr, S, cov, Ws
add_run('reconcile_checks', time.perf_counter() - T3b, NS, None, None)
'''))

# ---------------------------------------------------------------- 4. intervals, store, metrics
CELLS.append(md(r'''
## 4. Khoảng dự báo, kho và chỉ số

Với mọi dự báo L0–L3 đã reconcile (hai nền × bảy biến thể, kể cả `base`): z = (y − ŷ)/s48 trên SEL, gom theo (cấp, `h_bucket`, mô hình, reconciler), lấy quantile 0,025/0,1/0,9/0,975 (`percentile_approx`), rồi lo/hi = ŷ + q·s48, cận dưới cắt tại 0. Dự báo kèm khoảng được ghi vào kho; `eval` L0–L3 được chấm lại bằng `aggregate_eval` của harness (có coverage, pinball, Winkler) và phải khớp tổng đủ của UDF.
'''))

CELLS.append(code(r'''
T4 = time.perf_counter()
s48 = F.broadcast(spark.createDataFrame(dims[['unique_id', 's48_mae']]))
fcr = (spark.read.parquet(str(rec_path / 'kind=fc')).withColumn('sid', F.col('sid').cast('int')).join(lvl_map, 'sid')
       .select(base_name.alias('model'), F.col('variant').alias('reconciler'), F.col('level').cast('tinyint').alias('level'), 'unique_id',
               origin_col.alias('origin'), F.col('h').cast('smallint').alias('h'), 'yhat', 'status')
       .withColumn('ds', F.expr('timestampadd(MINUTE, 30 * h, origin)')))
bucket = reduce(lambda acc, b: acc.when(F.col('h').between(b[1], b[2]), F.lit(b[0])), DA_BUCKETS[1:],
                F.when(F.col('h').between(DA_BUCKETS[0][1], DA_BUCKETS[0][2]), F.lit(DA_BUCKETS[0][0])))
z = (fcr.join(cal_s.select('origin', 'window'), 'origin').filter(F.col('window') == 'SEL').join(act, ['unique_id', 'ds']).join(s48, 'unique_id')
     .filter(F.col('y').isNotNull() & (F.col('s48_mae') > 0)).withColumn('h_bucket', bucket)
     .withColumn('z', (F.col('y') - F.col('yhat')) / F.col('s48_mae')))
QS = [0.025, 0.1, 0.9, 0.975]
qtab = timed('QUANTILES', lambda: z.groupBy('model', 'reconciler', 'level', 'h_bucket')
             .agg(F.percentile_approx('z', QS, 10000).alias('q'), F.count('*').alias('n_sel')).toPandas())
for i, qn in enumerate(['q025', 'q10', 'q90', 'q975']):
    qtab[qn] = qtab['q'].map(lambda v: float(v[i]))
qtab = qtab.drop(columns='q')
qtab.to_csv(out / 'tables' / 'interval_quantiles_sel.csv', index=False)
require('INTERVAL_QUANTILES_COMPLETE', len(qtab) == len(BASES) * (1 + len(RECONCILERS)) * 4 * len(DA_BUCKETS), len(qtab))
qs = F.broadcast(spark.createDataFrame(qtab.drop(columns='n_sel')))
fc_store = (fcr.withColumn('h_bucket', bucket).join(qs, ['model', 'reconciler', 'level', 'h_bucket']).join(s48, 'unique_id')
            .select(F.lit(run_id).alias('run_id'), F.lit('dayahead').alias('horizon_type'), 'model', 'reconciler', 'level', 'unique_id',
                    'origin', 'ds', 'h', F.col('yhat').cast('float').alias('yhat'),
                    F.greatest(F.col('yhat') + F.col('q10') * F.col('s48_mae'), F.lit(0.0)).cast('float').alias('lo80'),
                    F.greatest(F.col('yhat') + F.col('q90') * F.col('s48_mae'), F.lit(0.0)).cast('float').alias('hi80'),
                    F.greatest(F.col('yhat') + F.col('q025') * F.col('s48_mae'), F.lit(0.0)).cast('float').alias('lo95'),
                    F.greatest(F.col('yhat') + F.col('q975') * F.col('s48_mae'), F.lit(0.0)).cast('float').alias('hi95'),
                    F.lit('empirical_sel_e_over_s48').alias('interval_method'), 'status', F.col('origin').alias('info_max_ds'),
                    F.lit(False).alias('inputs_rescaled'), F.date_format('origin', 'yyyy-MM').alias('origin_month')))
fc_path = store / 'forecasts'
timed('STORE_FORECASTS', lambda: write_forecasts(fc_store.select(*FORECAST_COLUMNS), fc_path, CONFIG['forecast_write_partitions']))
fcs = spark.read.parquet(str(fc_path))
n_fc = fcs.groupBy('model', 'reconciler').count().toPandas()
require('FORECAST_ROWS', len(n_fc) == len(BASES) * (1 + len(RECONCILERS)) and (n_fc['count'] == NA * N_O * DA_H).all(),
        {'expected_each': NA * N_O * DA_H, 'got': n_fc.to_dict('records')})
dups = fcs.groupBy('model', 'reconciler', 'unique_id', 'origin', 'h').count().filter('count > 1').count()
require('FORECAST_KEY_UNIQUE', dups == 0, dups)
ev03 = aggregate_eval(spark, scored_rows(fcs, series, cal, cal_s, CONFIG['windows']), 'eval_23')
ev03_path = scratch / 'ev03'
timed('EVAL_L03', lambda: ev03.write.mode('overwrite').parquet(str(ev03_path)))
ev03 = spark.read.parquet(str(ev03_path))
a = ev03.filter(F.col('h_bucket') == 'all').groupBy('model', 'reconciler', 'level', 'window').agg(F.sum('sae').alias('sae'), F.sum('n').alias('n')).toPandas()
b = ev_rec.filter((F.col('h_bucket') == 'all') & (F.col('level') <= 3)).groupBy('model', 'reconciler', 'level', 'window').agg(
    F.sum('sae').alias('sae'), F.sum('n').alias('n')).toPandas()
j = a.merge(b, on=['model', 'reconciler', 'level', 'window'], suffixes=('_harness', '_udf'))
rel = float((np.abs(j['sae_harness'] - j['sae_udf']) / j['sae_udf']).max())
require('METRICS_RECOMPUTE_L0_L3', len(j) == len(a) == len(b) and rel < 1e-5 and (j['n_harness'] == j['n_udf']).all(), {'max_rel': rel, 'rows': len(j)})
eval_all = (ev03.select(*EV_COLS).unionByName(ev_rec.filter(F.col('level') == 4).select(*EV_COLS)).unionByName(sel_ev.select(*EV_COLS)))
eval_path = store / 'eval'
timed('STORE_EVAL', lambda: write_eval(eval_all, eval_path, CONFIG['eval_write_partitions']))
ev23 = spark.read.parquet(str(eval_path))

ev_rep = ev23.select(*EV_COLS).unionByName(ev_src.select(*EV_COLS))
if store22 is not None:
    ev_rep = ev_rep.unionByName(spark.read.parquet(str(store22 / 'eval')).select(*EV_COLS))
per = timed('SERIES_METRICS', lambda: series_metrics(ev_rep, dims))
dup_series = int(per.groupby(['horizon_type', 'model', 'reconciler', 'window', 'h_bucket', 'unique_id']).size().max())
require('SERIES_ROWS_UNIQUE', dup_series == 1, dup_series)
per.to_parquet(store / 'eval_series.parquet', index=False)
wide = level_metrics(per)
to_long(wide).to_parquet(store / 'eval_level.parquet', index=False)
wide.to_csv(out / 'tables' / 'eval_level_wide.csv', index=False)

# Final day-ahead system (D14g): lowest equal-weight mean over L0-L4 of level MASE48 on SEL
da_all = wide[(wide['horizon_type'] == 'dayahead') & (wide['h_bucket'] == 'all')]
sysm = (da_all[da_all['model'].isin(list(BASES.values()))].groupby(['window', 'model', 'reconciler'])['MASE48'].agg(['mean', 'count'])
        .reset_index().rename(columns={'mean': 'mean_level_MASE48', 'count': 'levels'}))
sysm = sysm.pivot_table(index=['model', 'reconciler'], columns='window', values='mean_level_MASE48').reset_index().sort_values('SEL')
display(sysm)
sysm.to_csv(out / 'tables' / 'system_choice_mean_level_mase48.csv', index=False)
FINAL = (sysm.iloc[0]['model'], sysm.iloc[0]['reconciler'])
print('Hệ thống day-ahead cuối cùng (chọn trên SEL):', FINAL)
check('FINAL_SYSTEM_CHOSEN_ON_SEL', True, {'model': FINAL[0], 'reconciler': FINAL[1], 'SEL': float(sysm.iloc[0]['SEL']),
                                           'EVAL': float(sysm.iloc[0]['EVAL'])})

def table(ht, rows, metric='MASE48', window='EVAL'):
    t = wide[(wide['horizon_type'] == ht) & (wide['h_bucket'] == 'all') & (wide['window'] == window)].copy()
    t['name'] = np.where(t['reconciler'] == 'base', t['model'], t['model'] + '/' + t['reconciler'])
    return t.pivot_table(index='level', columns='name', values=metric).reindex(columns=[r for r in rows if r in set(t['name'])])

BEST_SINGLE = ['SN48', 'SWA7', 'AutoETS_ZZA', 'GBM_agg', BU_MODEL, 'GBM_L4', 'GBM_L4_kwh']
FINAL_NAME = FINAL[0] if FINAL[1] == 'base' else f'{FINAL[0]}/{FINAL[1]}'
DA_ROWS = BEST_SINGLE + ['SEL_DA', 'SEL_level_DA', 'SEL_online_DA'] + [f'{b}/{r}' if r != 'base' else b for b in BASES.values()
                                                                        for r in ['base'] + list(RECONCILERS)]
for window in ('EVAL', 'SEL'):
    for metric in ('MASE48', 'nMAE', 'Skill_MAE_vs_SN48', 'MASE48_median', 'RMSSE48'):
        t = table('dayahead', DA_ROWS, metric, window).round(4)
        t.to_csv(out / 'tables' / f'dayahead_{metric.lower()}_{window.lower()}.csv')
        if metric in ('MASE48', 'Skill_MAE_vs_SN48'):
            print(f'Day-ahead {metric} ({window})'); display(t.T)
ID_ROWS = ['Persistence', 'SN48', 'GBM_ID_agg', 'GBM_ID_kwh_BU', 'GBM_ID', 'GBM_ID_kwh', 'SEL_ID', 'SEL_level_ID', 'SEL_online_ID',
           'V1_gate', 'V1_gate_BU']
for window in ('EVAL', 'SEL'):
    for metric in ('MASE48', 'nMAE', 'Skill_MAE_vs_SN48'):
        t = table('intraday', ID_ROWS, metric, window).round(4)
        t.to_csv(out / 'tables' / f'intraday_{metric.lower()}_{window.lower()}.csv')
        if metric == 'MASE48':
            print(f'Intraday MASE48 ({window})'); display(t.T)
dm = []
for b in BASES.values():
    t = da_all[(da_all['model'] == b)].pivot_table(index=['window', 'level'], columns='reconciler', values='MASE48')
    for r in RECONCILERS:
        dm.append(pd.DataFrame({'base_model': b, 'reconciler': r, 'delta_mase48_pct': 100 * (t[r] - t['base']) / t['base']}).reset_index())
delta = pd.concat(dm, ignore_index=True)
delta.to_csv(out / 'tables' / 'reconciliation_delta_mase48_pct.csv', index=False)
display(delta[delta['window'] == 'EVAL'].pivot_table(index=['base_model', 'reconciler'], columns='level', values='delta_mase48_pct').round(2))
wm = da_all.groupby(['window', 'model', 'reconciler'])['WMASE48'].mean().rename('WMASE48_M5_mean_over_levels').reset_index()
wm.to_csv(out / 'tables' / 'wmase_m5_dayahead.csv', index=False)
cov = (ev23.filter((F.col('h_bucket') == 'all') & (F.col('n_int') > 0)).withColumn('month', F.date_format('origin', 'yyyy-MM'))
       .groupBy('model', 'reconciler', 'level', 'month').agg((F.sum('cov80_hits') / F.sum('n_int')).alias('coverage80'),
                                                             (F.sum('cov95_hits') / F.sum('n_int')).alias('coverage95')).toPandas())
cov.to_csv(out / 'tables' / 'coverage_by_month.csv', index=False)
display(cov[(cov['model'] == FINAL[0]) & (cov['reconciler'] == FINAL[1])].pivot_table(index='month', columns='level',
                                                                                         values=['coverage80', 'coverage95']).round(3))
add_run('intervals_store_metrics', time.perf_counter() - T4, NS, None, int(n_fc['count'].sum()))
'''))

# ---------------------------------------------------------------- 5. tests
CELLS.append(md(r'''
## 5. Kiểm định (EVAL)

- **H2** (`GBM_L4` so với SN48, L4): sign test theo hộ; paired bootstrap theo hộ; block bootstrap theo tuần trên ngày (17 khối 7 ngày) cho chênh lệch MASE48 trung bình.
- **H3** (`RB_GBM` MinT-wls so với `RB_GBM` gốc, L3): sign test và paired bootstrap theo feeder.
- **F1** mọi reconciler so với bản gốc ở L3 và L4 (sign test, Holm trong từng nền). **F2** DM-HLN cho 11 chuỗi L0–L2, mọi reconciler so với bản gốc (Holm trong từng nền). **F3** hệ thống cuối so với SN48 và `GBM_agg` ở L0–L2 (DM-HLN, Holm).

Chênh lệch luôn là A − B: âm nghĩa là A tốt hơn.
'''))

CELLS.append(code(r'''
T5 = time.perf_counter()
rng = np.random.default_rng(CONFIG['seed'])
B = CONFIG['bootstrap_B']
pe = per[(per['window'] == 'EVAL') & (per['h_bucket'] == 'all') & (per['horizon_type'] == 'dayahead')]


def series_pair(a, b, level):
    """Per-series MASE48 of A and B (eligible series), keyed by unique_id. a/b = (model, reconciler)."""
    g = pe[pe['level'] == level]
    x = g[(g['model'] == a[0]) & (g['reconciler'] == a[1])].set_index('unique_id')['mase48']
    y = g[(g['model'] == b[0]) & (g['reconciler'] == b[1])].set_index('unique_id')['mase48']
    j = pd.concat([x.rename('a'), y.rename('b')], axis=1).dropna()
    return j


def sign_boot(j):
    d = (j['a'] - j['b']).to_numpy()
    wins, losses = int((d < 0).sum()), int((d > 0).sum())
    p = stats.binomtest(wins, wins + losses, 0.5).pvalue if wins + losses else np.nan
    idx = rng.integers(0, len(d), (B, len(d)))
    bm = d[idx].mean(axis=1)
    return {'series': len(d), 'a_better': wins, 'a_worse': losses, 'share_a_better': wins / max(wins + losses, 1), 'sign_p': p,
            'mean_diff': float(d.mean()), 'boot_lo': float(np.percentile(bm, 2.5)), 'boot_hi': float(np.percentile(bm, 97.5)),
            'mean_a': float(j['a'].mean()), 'mean_b': float(j['b'].mean())}


def daily(model, reconciler, level, src):
    q = (src.filter((F.col('window') == 'EVAL') & (F.col('h_bucket') == 'all') & (F.col('horizon_type') == 'dayahead')
                    & (F.col('model') == model) & (F.col('reconciler') == reconciler) & (F.col('level') == level))
         .select('unique_id', 'origin', 'sae', 'n').toPandas())
    return q


def week_block(model_a, model_b, level, src):
    A, Bq = daily(*model_a, level, src), daily(*model_b, level, src)
    j = A.merge(Bq, on=['unique_id', 'origin'], suffixes=('_a', '_b'))
    s = dims.set_index('unique_id')
    j = j[j['unique_id'].map(s['mase_eligible']).fillna(False).astype(bool)]
    days = np.sort(j['origin'].unique())
    di = pd.Series(np.arange(len(days)), index=days)
    uids = np.sort(j['unique_id'].unique())
    ui = pd.Series(np.arange(len(uids)), index=uids)
    mats = {}
    for c in ('sae_a', 'sae_b', 'n_a'):
        m = np.zeros((len(uids), len(days)))
        m[ui[j['unique_id']].to_numpy(), di[j['origin']].to_numpy()] = j[c].fillna(0).to_numpy()
        mats[c] = m
    sc = s.loc[uids, 's48_mae'].to_numpy()
    blocks = [np.arange(i, min(i + 7, len(days))) for i in range(0, len(days), 7)]
    res = []
    for _ in range(B):
        w = np.zeros(len(days))
        for bi in rng.integers(0, len(blocks), len(blocks)):
            w[blocks[bi]] += 1
        n = mats['n_a'] @ w
        ok = n > 0
        res.append(np.mean(((mats['sae_a'] @ w)[ok] - (mats['sae_b'] @ w)[ok]) / n[ok] / sc[ok]))
    return float(np.percentile(res, 2.5)), float(np.percentile(res, 97.5)), len(blocks)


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


ev_t = ev23.select(*EV_COLS).unionByName(ev_src.select(*EV_COLS))
tests = []
# H2
j = series_pair(('GBM_L4', 'base'), ('SN48', 'base'), 4)
r = sign_boot(j)
r['week_lo'], r['week_hi'], r['week_blocks'] = week_block(('GBM_L4', 'base'), ('SN48', 'base'), 4, ev_t)
r['supported'] = bool(r['a_better'] > r['a_worse'] and r['sign_p'] < 0.05 and r['boot_hi'] < 0 and r['week_hi'] < 0)
tests.append({'test': 'H2', 'A': 'GBM_L4', 'B': 'SN48', 'level': 4, **r})
j = series_pair(('GBM_L4_kwh', 'base'), ('SN48', 'base'), 4)
tests.append({'test': 'H2_secondary_kwh', 'A': 'GBM_L4_kwh', 'B': 'SN48', 'level': 4, **sign_boot(j)})
# H3
j = series_pair(('RB_GBM', 'MinT-wls'), ('RB_GBM', 'base'), 3)
r = sign_boot(j)
r['supported'] = bool(r['boot_hi'] < 0)
tests.append({'test': 'H3', 'A': 'RB_GBM/MinT-wls', 'B': 'RB_GBM/base', 'level': 3, **r})
# F1
for b in BASES.values():
    fam = []
    for lvl in (3, 4):
        for rc in RECONCILERS:
            fam.append({'test': f'F1_{b}', 'A': f'{b}/{rc}', 'B': f'{b}/base', 'level': lvl, **sign_boot(series_pair((b, rc), (b, 'base'), lvl))})
    adj = holm([x['sign_p'] for x in fam])
    for x, pa in zip(fam, adj):
        x['p_holm'] = pa
    tests += fam
tests = pd.DataFrame(tests)
display(tests.drop(columns=[c for c in ('mean_a', 'mean_b') if c in tests]).round(4))
tests.to_csv(out / 'tables' / 'tests_h2_h3_f1.csv', index=False)
check('H2_RESULT', True, tests[tests['test'] == 'H2'][['a_better', 'a_worse', 'sign_p', 'mean_diff', 'boot_hi', 'week_hi', 'supported']].to_dict('records'))
check('H3_RESULT', True, tests[tests['test'] == 'H3'][['a_better', 'a_worse', 'sign_p', 'mean_diff', 'boot_lo', 'boot_hi', 'supported']].to_dict('records'))

# F2, F3: DM-HLN on daily mean absolute loss at the 11 L0-L2 series
top = ev_t.filter((F.col('window') == 'EVAL') & (F.col('h_bucket') == 'all') & (F.col('horizon_type') == 'dayahead') & (F.col('level') <= 2)
                  & (F.col('n') > 0)).select('model', 'reconciler', 'level', 'unique_id', 'origin', (F.col('sae') / F.col('n')).alias('loss')).toPandas()
top['name'] = np.where(top['reconciler'] == 'base', top['model'], top['model'] + '/' + top['reconciler'])
L = top.pivot_table(index=['unique_id', 'origin'], columns='name', values='loss')
lv = top.groupby('unique_id')['level'].first()
dms = []
fams = {f'F2_{b}': [(f'{b}/{rc}', b) for rc in RECONCILERS] for b in BASES.values()}
fams['F3_final'] = [(FINAL_NAME, 'SN48'), (FINAL_NAME, 'GBM_agg')]
for fam, pairs in fams.items():
    rows = []
    for a, b2 in pairs:
        if a == b2 or a not in L or b2 not in L:
            continue
        for uid, g in L.groupby(level=0):
            st, p, n = dm_hln((g[a] - g[b2]).to_numpy(), CONFIG['dm_lag'])
            rows.append({'family': fam, 'A': a, 'B': b2, 'unique_id': uid, 'level': int(lv[uid]), 'n_days': n, 'mean_diff': float((g[a] - g[b2]).mean()),
                         'dm_hln': st, 'p': p})
    if rows:
        adj = holm([x['p'] if np.isfinite(x['p']) else 1.0 for x in rows])
        for x, pa in zip(rows, adj):
            x['p_holm'] = pa
    dms += rows
dms = pd.DataFrame(dms)
dms.to_csv(out / 'tables' / 'tests_dm_hln_l0_l2.csv', index=False)
if len(dms):
    sm = dms.assign(sig_better=(dms['p_holm'] < 0.05) & (dms['mean_diff'] < 0), sig_worse=(dms['p_holm'] < 0.05) & (dms['mean_diff'] > 0)).groupby(
        ['family', 'A', 'B']).agg(series=('unique_id', 'count'), sig_better=('sig_better', 'sum'), sig_worse=('sig_worse', 'sum'))
    display(sm)
    sm.to_csv(out / 'tables' / 'tests_dm_hln_summary.csv')
check('DM_HLN_RUN', len(dms) > 0 and dms['p'].notna().mean() > 0.9, {'tests': len(dms), 'finite_p_share': float(dms['p'].notna().mean()) if len(dms) else 0})
add_run('tests', time.perf_counter() - T5, NS, None, len(tests) + len(dms))
'''))

# ---------------------------------------------------------------- 6. figures
CELLS.append(md(r'''
## 6. Hình

- **G1:** MASE48 day-ahead theo cấp (EVAL): SN48, mô hình đơn tốt nhất, bản chọn theo chuỗi và hệ thống cuối.
- **G2:** thay đổi MASE48 (%) so với bản gốc, theo reconciler và cấp (EVAL), hai nền.
- **G3:** tỷ lệ mô hình được chọn theo cấp.
- **G4:** coverage 80/95% theo tháng của hệ thống cuối ở L0–L3.
'''))

CELLS.append(code(r'''
PALETTE = ['#2a78d6', '#d4a017', '#2f9e6e', '#c2408a', '#8a5cd1', '#e0662f', '#5c6b7a', '#1f2328']
t = table('dayahead', ['SN48', 'GBM_agg', BU_MODEL, 'GBM_L4', 'SEL_DA', FINAL_NAME], 'MASE48', 'EVAL')
fig, ax = plt.subplots(figsize=(8.5, 3.6))
for jx, m in enumerate(t.columns):
    ax.scatter(t[m], t.index + (jx - (len(t.columns) - 1) / 2) * 0.1, s=34, color=PALETTE[jx % len(PALETTE)], label=m, zorder=3,
               edgecolor='white', linewidth=0.8)
ax.set_yticks(range(5), LEVEL_NAMES); ax.invert_yaxis(); ax.set_xscale('log')
ax.set_xlabel('MASE48 (thang log), day-ahead, EVAL'); ax.set_title('G1 — Hệ thống cuối so với các mô hình đơn', loc='left', fontsize=10)
ax.legend(frameon=False, fontsize=8, loc='upper left', bbox_to_anchor=(1.01, 1.0))
fig.tight_layout(); fig.savefig(out / 'figures' / 'G1_dayahead_by_level.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

fig, axes = plt.subplots(1, 2, figsize=(10, 3.4), sharey=True)
lim = max(5.0, float(np.nanmax(np.abs(delta.loc[delta['window'] == 'EVAL', 'delta_mase48_pct'].to_numpy()))))
for ax, b in zip(axes, BASES.values()):
    d = delta[(delta['window'] == 'EVAL') & (delta['base_model'] == b)].pivot_table(index='reconciler', columns='level', values='delta_mase48_pct')
    d = d.reindex(list(RECONCILERS))
    im = ax.imshow(d.values, cmap='RdBu_r', vmin=-lim, vmax=lim, aspect='auto')
    for (r_, c_), v in np.ndenumerate(d.values):
        ax.text(c_, r_, f'{v:+.1f}', ha='center', va='center', fontsize=8, color='white' if abs(v) > 0.6 * lim else INK)
    ax.set_xticks(range(d.shape[1]), [f'L{c}' for c in d.columns]); ax.set_yticks(range(len(d)), d.index); ax.grid(False)
    ax.set_title(f'{b}', loc='left', fontsize=9.5)
fig.suptitle('G2 — ΔMASE48 (%) so với bản gốc, EVAL (âm = tốt hơn)', x=0.01, ha='left', fontsize=10)
fig.colorbar(im, ax=axes, shrink=0.8)
fig.savefig(out / 'figures' / 'G2_reconciliation_delta.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

fig, axes = plt.subplots(1, 2, figsize=(10, 3.4), sharey=True)
MCOL = {m: PALETTE[i % len(PALETTE)] for i, m in enumerate(sorted(share['chosen_model'].unique(), key=lambda m: (TIER.get(m, 9), m)))}
for ax, ht in zip(axes, ('dayahead', 'intraday')):
    s_ = share[share['horizon_type'] == ht].pivot_table(index='level', columns='chosen_model', values='share').fillna(0)
    left = np.zeros(len(s_))
    for jx, m in enumerate(s_.columns):
        ax.barh(s_.index, s_[m], left=left, color=MCOL[m], label=m, height=0.6, edgecolor='white', linewidth=1)
        left += s_[m].to_numpy()
    ax.set_yticks(range(5), LEVEL_NAMES); ax.invert_yaxis(); ax.set_xlim(0, 1); ax.set_title(ht, loc='left', fontsize=9.5); ax.set_axisbelow(True)
    ax.legend(frameon=False, fontsize=7.5, loc='lower right')
fig.suptitle('G3 — Tỷ lệ chuỗi chọn mỗi mô hình (R1/R2 trên SEL)', x=0.01, ha='left', fontsize=10)
fig.tight_layout(); fig.savefig(out / 'figures' / 'G3_selection_share.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

c = cov[(cov['model'] == FINAL[0]) & (cov['reconciler'] == FINAL[1])]
fig, axes = plt.subplots(1, 2, figsize=(10, 3.2), sharey=True)
for ax, (col, nominal) in zip(axes, (('coverage80', 0.8), ('coverage95', 0.95))):
    for lvl in range(4):
        g = c[c['level'] == lvl].sort_values('month')
        ax.plot(g['month'], g[col], marker='o', lw=2, ms=4, color=PALETTE[lvl], label=LEVEL_NAMES[lvl])
    ax.axhline(nominal, color=INK2, lw=1, ls='--')
    ax.set_title(f'{col} (danh định {nominal:.0%})', loc='left', fontsize=9.5); ax.tick_params(axis='x', rotation=45)
axes[0].legend(frameon=False, fontsize=8)
fig.suptitle(f'G4 — Coverage theo tháng, {FINAL_NAME}', x=0.01, ha='left', fontsize=10)
fig.tight_layout(); fig.savefig(out / 'figures' / 'G4_coverage_by_month.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)
'''))

CELLS.append(md(r'''
## 7. Manifest và ZIP
'''))

CELLS.append(code(r'''
runs = pd.DataFrame(runs_rows)
runs.to_parquet(store / 'runs.parquet', index=False)
files = []
for p in sorted(store.rglob('*')):
    if p.is_file() and not p.name.startswith(('.', '_')):
        files.append({'path': p.relative_to(store).as_posix(), 'bytes': p.stat().st_size, 'sha256': sha256(p)})
manifest = {'run_id': run_id, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
            'build_commit': CONFIG['build_commit'], 'protocol_sha256': CONFIG['protocol_sha256'], 'harness_sha256': CONFIG['harness_sha256'],
            'input_data_manifest_sha256': DATA_HASH,
            **{f'input_store{k}_manifest_sha256': MANIFESTS[k]['store_files_manifest_sha256'] for k in MANIFESTS},
            'bu_model': BU_MODEL, 'final_system': {'model': FINAL[0], 'reconciler': FINAL[1]}, 'files': files}
manifest['store_files_manifest_sha256'] = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()
(store / 'STORE_MANIFEST.json').write_text(json.dumps(manifest, indent=2, default=str), encoding='utf-8')
summary = {'run_id': run_id, 'notebook': '23_select_reconcile_stats_cpu.ipynb', 'checks': checks, 'query_seconds': query_seconds,
           'final_system': {'model': FINAL[0], 'reconciler': FINAL[1]}, 'system_choice': sysm.to_dict('records'),
           'level_choice': level_choice.to_dict('records'), 'tests': tests.to_dict('records'),
           'store_files_manifest_sha256': manifest['store_files_manifest_sha256']}
(out / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
(out / 'config.json').write_text(json.dumps(CONFIG, ensure_ascii=False, indent=2), encoding='utf-8')
pd.DataFrame(checks).to_csv(out / 'checks.csv', index=False)
archive = out.with_name(run_id + '_EVIDENCE.zip')
small = {'STORE_MANIFEST.json', 'eval_level.parquet', 'eval_series.parquet', 'runs.parquet', 'selection.parquet', 'reconcile_diag.parquet'}
with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as bundle:
    for p in sorted(out.rglob('*')):
        rel = p.relative_to(out)
        if p.is_file() and (rel.parts[0] != 'STORE' or (len(rel.parts) == 2 and rel.name in small)):
            bundle.write(p, run_id + '/' + rel.as_posix())
spark.stop()
shutil.rmtree(scratch, ignore_errors=True)
print(pd.DataFrame(checks)['status'].value_counts().to_dict(), {k: round(v / 60, 1) for k, v in query_seconds.items()}, 'phút')
display(FileLink(str(archive)))
'''))

notebook = {'cells': CELLS,
            'metadata': {'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'},
                         'language_info': {'name': 'python'}},
            'nbformat': 4, 'nbformat_minor': 5}
for i, cell in enumerate(notebook['cells']):
    cell['id'] = f'nb23-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol commit', PROTOCOL_COMMIT, '| build commit', BUILD_COMMIT, '| harness', HARNESS_SHA256[:12])
