"""Build 23b_final_system_intervals_cpu.ipynb (V2: final two-product day-ahead system and rolling 28-day intervals, deviation D18)."""

import hashlib
import json
import pprint
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '23b_final_system_intervals_cpu.ipynb'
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
# NB23b — Hệ thống cuối hai sản phẩm và khoảng dự báo trượt 28 ngày (chỉ CPU)

Notebook này thực hiện D18 (đăng ký trước khi chạy). Nó sửa hai hạn chế của hệ thống cuối ở NB23:

1. **Lệch coherent 15%.** Hệ thống D14g (`RB_SEL`/base) lấy dự báo trung vị cho từng hộ, nên tổng các hộ thấp hơn L0 khoảng 15%. D18 tách thành **hai sản phẩm**:
   - **A, chuỗi tổng hợp L0–L3:** `RB_GBM`/MinT-shrink, coherent.
   - **B, từng hộ L4:** lựa chọn theo hộ của NB23, chủ yếu `GBM_L4` (trung vị). B không dùng để cộng lại.
2. **Coverage tụt vào mùa đông** (cov80 khoảng 0,66–0,71 vào tháng 2). Khoảng tĩnh lấy từ SEL (tháng 9–10) không theo kịp. D18 thay bằng **quantile thực nghiệm trượt 28 ngày** theo từng chuỗi, chỉ dùng các origin trước D (online).

Quantile tĩnh và R28-level chỉ để so sánh; không có bước chọn giữa các phương pháp.

### Chạy trên Kaggle
Gắn `v2-hierarchy-data` và output của NB19, NB21, NB21b, NB23 (cả thư mục run, có `STORE/forecasts`). Chỉ cần CPU.
'''))

CELLS.append(code(r'''
import importlib.util, subprocess, sys
for package, spec in [('pyspark', 'pyspark==4.0.4'), ('pyarrow', 'pyarrow'), ('pandas', 'pandas'), ('matplotlib', 'matplotlib'),
                      ('IPython', 'IPython')]:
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
    'data_root': '', 'store19_root': '', 'store21_root': '', 'store21b_root': '', 'store23_root': '',
    'verify_input_hashes': True,
    'expected_data_manifest_sha256': %r,
    'expected_series': 4467,
    'expected_households': 4367,
    'window_origins': 28,
    'min_z': 168,
    'quantiles': [0.025, 0.1, 0.9, 0.975],
    'sel_late_start': '2013-09-29',
    'match_tol': 1e-6,
    'coherence_tol': 1e-5,
    'lookahead_cells': 50,
    'lookahead_seed': 18,
    'spark_master': 'local[4]',
    'driver_memory': '10g',
    'shuffle_partitions': 64,
    'forecast_write_partitions': 16,
    'eval_write_partitions': 8,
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
from pathlib import Path
import hashlib, json, os, platform, shutil, sys, time, zipfile
from functools import reduce
import matplotlib
import matplotlib.pyplot as plt
from IPython.display import display, FileLink
from pyspark.sql import SparkSession

run_id = 'V2_23B_FINAL_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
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


def locate(key, prefix, label, must=None, must_have='eval'):
    if CONFIG[key]:
        return Path(CONFIG[key])
    hits = [h for h in find_manifests('STORE_MANIFEST.json', same_data(prefix), must_have) if must is None or has_model(h, must)]
    require(label + '_FOUND', len(hits) >= 1, [str(h) for h in hits])
    return hits[-1]


if CONFIG['data_root']:
    data_root = Path(CONFIG['data_root'])
else:
    hits = find_manifests('DATA_MANIFEST.json', lambda v: v.get('data_files_manifest_sha256') == DATA_HASH, 'series_all_levels')
    require('DATA_FOUND', len(hits) == 1, hits)
    data_root = hits[0]
store19 = locate('store19_root', 'V2_19_', 'STORE19')
store21 = locate('store21_root', 'V2_21_GBM_', 'STORE21', must='GBM_L4')
store21b = locate('store21b_root', 'V2_21B_GBMID_', 'STORE21B', must='GBM_L4_kwh')
store23 = locate('store23_root', 'V2_23_SELREC_', 'STORE23', must='RB_GBM', must_have='forecasts')
STORES = {'19': store19, '21': store21, '21b': store21b, '23': store23}
for k, v in STORES.items():
    print(f'STORE {k:>3}:', v)
verify(data_root, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', 'DATA', DATA_HASH)
MANIFESTS = {k: verify(v, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', 'STORE' + k.upper()) for k, v in STORES.items()}

spark = (SparkSession.builder.master(CONFIG['spark_master']).appName('NB23b_final_system')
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
O_ALL = pd.DatetimeIndex(cal['origin'])
require('ORIGINS_CONTIGUOUS', (O_ALL[1:] - O_ALL[:-1] == pd.Timedelta(days=1)).all(), {'n': len(O_ALL), 'first': str(O_ALL[0].date())})
N_O, NA, H = len(cal), int((dims['level'] <= 3).sum()), len(hh)
SEL_LATE = pd.Timestamp(CONFIG['sel_late_start'])
INK, INK2, GRID = '#1f2328', '#59636e', '#e6e8eb'
PALETTE = ['#2a78d6', '#d4a017', '#2f9e6e', '#c2408a', '#8a5cd1', '#e0662f', '#5c6b7a', '#1f2328']
plt.rcParams.update({'axes.spines.top': False, 'axes.spines.right': False, 'axes.edgecolor': INK2,
                     'axes.grid': True, 'grid.color': GRID, 'grid.linewidth': 0.8, 'font.size': 9.5})


def add_run(job, wall, n_series_job, rows_in, rows_out):
    runs_rows.append({'run_id': run_id, 'git_sha': CONFIG['build_commit'], 'protocol_tag': CONFIG['protocol_tag'], 'job': job,
                      'stage': 'all', 'master': CONFIG['spark_master'], 'cores_logical': os.cpu_count(), 'cores_physical': None,
                      'shuffle_partitions': CONFIG['shuffle_partitions'], 'input_partitions': None, 'aqe_coalesce': True,
                      'n_series': n_series_job, 'n_origins': N_O, 'n_rows_in': rows_in, 'n_rows_out': rows_out, 'rep': 1,
                      'cold_warm': 'cold', 'wall_s': round(wall, 2), 'series_per_s': n_series_job / wall if wall else None,
                      'forecasts_per_s': (rows_out / wall) if (wall and rows_out) else None, 'start_ts': None,
                      'env_json': json.dumps({'python': sys.version, 'spark': spark.version, 'pandas': pd.__version__,
                                              'platform': platform.platform()}, default=str),
                      'event_log_path': 'eventlog/'})
    pd.DataFrame(runs_rows).to_csv(out / 'tables' / 'runs_progress.csv', index=False)
'''))

# ---------------------------------------------------------------- 1. point forecasts
CELLS.append(md(r'''
## 1. Dự báo điểm của hai sản phẩm (D18a)

- **A (L0–L3):** `RB_GBM`/MinT-shrink từ kho NB23, cùng khoảng tĩnh của NB23 (để so sánh).
- **B (L4):** với mỗi hộ, mô hình mà NB23 đã chọn trên SEL, đọc từ kho gốc (NB19: SN48/SN336/SWA7; NB21: `GBM_L4`; NB21b: `GBM_L4_kwh`).

Kiểm tra: tổng |y − ŷ| và số khe theo chuỗi × cửa sổ phải bằng `eval_series` của NB23 (A so với `RB_GBM`/MinT-shrink, B so với `RB_SEL`/base ở L4), và A phải coherent trên L0–L3.
'''))

CELLS.append(code(r'''
T1 = time.perf_counter()
PT_COLS = ['unique_id', 'level', 'origin', 'ds', 'h', 'yhat', 'status']
fc23 = spark.read.parquet(str(store23 / 'forecasts')).filter(F.col('horizon_type') == 'dayahead')
a = (fc23.filter((F.col('model') == 'RB_GBM') & (F.col('reconciler') == 'MinT-shrink') & (F.col('level') <= 3))
     .select(*PT_COLS, *[F.col(c).alias(c + '_st') for c in ('lo80', 'hi80', 'lo95', 'hi95')]))
sel = pd.read_parquet(store23 / 'selection.parquet')
sel4 = sel[(sel['horizon_type'] == 'dayahead') & (sel['level'] == 4)][['unique_id', 'chosen_model']]
require('SELECTION_L4_COMPLETE', sel4['unique_id'].nunique() == len(sel4) == H, sel4['chosen_model'].value_counts().to_dict())
SRC = {'SN48': store19, 'SN336': store19, 'SWA7': store19, 'GBM_L4': store21, 'GBM_L4_kwh': store21b}
need = sorted(sel4['chosen_model'].unique())
require('L4_MODELS_AVAILABLE', set(need) <= set(SRC), need)
b_parts = []
for m in need:
    ids = F.broadcast(spark.createDataFrame(sel4.loc[sel4['chosen_model'] == m, ['unique_id']].astype(object)))
    b_parts.append(spark.read.parquet(str(SRC[m] / 'forecasts'))
                   .filter((F.col('horizon_type') == 'dayahead') & (F.col('model') == m) & (F.col('level') == 4)
                           & (F.col('reconciler') == 'base'))
                   .join(ids, 'unique_id').select(*PT_COLS, *[F.lit(None).cast('float').alias(c + '_st') for c in ('lo80', 'hi80', 'lo95', 'hi95')]))
b = reduce(lambda x, y: x.unionByName(y), b_parts)
pts = (a.unionByName(b).join(cal_s.select('origin'), 'origin')
       .withColumn('level', F.col('level').cast('tinyint')).withColumn('h', F.col('h').cast('smallint')))
pts_path = scratch / 'points'
timed('POINTS_WRITE', lambda: pts.repartition(CONFIG['shuffle_partitions'], 'unique_id').write.mode('overwrite').parquet(str(pts_path)))
pts = spark.read.parquet(str(pts_path))
cnt = pts.groupBy(F.col('level') <= 3).agg(F.count('*').alias('rows'), F.countDistinct('unique_id').alias('series')).toPandas()
cnt.columns = ['agg', 'rows', 'series']
exp = {True: NA * N_O * DA_H, False: H * N_O * DA_H}
require('POINT_ROWS', all(int(r['rows']) == exp[bool(r['agg'])] for _, r in cnt.iterrows()) and len(cnt) == 2, cnt.to_dict('records'))
dup = pts.groupBy('unique_id', 'origin', 'h').count().filter('count > 1').count()
require('POINT_KEY_UNIQUE', dup == 0, dup)

# point check against NB23 eval_series (re-pooled per series, ignoring run_id: NB23 CORRECTION.md)
act = series.select('unique_id', 'ds', 'y')
ptsy = pts.join(act, ['unique_id', 'ds'], 'left').join(cal_s.select('origin', 'window'), 'origin')
mine = (ptsy.filter(F.col('y').isNotNull() & F.col('yhat').isNotNull())
        .groupBy('unique_id', 'window').agg(F.sum(F.abs(F.col('y') - F.col('yhat').cast('double'))).alias('sae'), F.count('*').alias('n'))
        .toPandas())
es = pd.read_parquet(store23 / 'eval_series.parquet')
es = es[(es['horizon_type'] == 'dayahead') & (es['h_bucket'] == 'all')]
ref = pd.concat([es[(es['model'] == 'RB_GBM') & (es['reconciler'] == 'MinT-shrink') & (es['level'] <= 3)],
                 es[(es['model'] == 'RB_SEL') & (es['reconciler'] == 'base') & (es['level'] == 4)]])
ref = ref.groupby(['unique_id', 'window'], as_index=False)[['sae', 'n']].sum()
j = mine.merge(ref, on=['unique_id', 'window'], how='outer', suffixes=('', '_nb23'), indicator=True)
only = int((j['_merge'] != 'both').sum())
rel = float((np.abs(j['sae'] - j['sae_nb23']) / j['sae_nb23'].where(j['sae_nb23'] > 0)).max())
nbad = int((j['n'] != j['n_nb23']).sum())
require('POINTS_MATCH_NB23_EVAL', only == 0 and rel <= CONFIG['match_tol'] and nbad == 0,
        {'rows': len(j), 'only_one_side': only, 'max_rel_err': rel, 'n_mismatch': nbad})

# coherence of A on L0-L3
par = F.broadcast(spark.createDataFrame(dims.loc[dims['level'].between(1, 3), ['unique_id', 'parent_id']].astype(object)))
kids = (pts.filter(F.col('level').between(1, 3)).join(par, 'unique_id').groupBy('parent_id', 'origin', 'h')
        .agg(F.sum(F.col('yhat').cast('double')).alias('kids')))
coh = (pts.filter(F.col('level') <= 2).select(F.col('unique_id').alias('parent_id'), 'origin', 'h', F.col('yhat').cast('double').alias('par'))
       .join(kids, ['parent_id', 'origin', 'h'])
       .agg(F.max(F.abs(F.col('par') - F.col('kids')) / F.greatest(F.abs(F.col('par')), F.lit(1e-9))).alias('max_rel'), F.count('*').alias('n'))
       .first())
require('PRODUCT_A_COHERENT', coh['n'] > 0 and coh['max_rel'] <= CONFIG['coherence_tol'], coh.asDict())
add_run('points_and_checks', time.perf_counter() - T1, NA + H, None, NA * N_O * DA_H + H * N_O * DA_H)
'''))

# ---------------------------------------------------------------- 2. rolling quantiles
CELLS.append(md(r'''
## 2. Quantile trượt 28 ngày (D18b)

- **R28-series (chính):** với mỗi chuỗi, mỗi origin D và mỗi nhóm h (1–12, 13–24, 25–36, 37–48): quantile của sai số e = y − ŷ trên các origin D−28..D−1. Theo từng chuỗi, chia cho s48 rồi nhân lại là như nhau, nên tính thẳng trên e. Cần ít nhất 168 giá trị.
- **R28-level (so sánh, L0–L3):** quantile của z = e/s48 gộp mọi chuỗi trong cấp, cùng cửa sổ.
- **Tĩnh:** A dùng đúng khoảng của NB23 (quantile z trên SEL theo cấp × nhóm h); B dùng quantile z của SEL gộp ở L4, cùng cách tính.

Cửa sổ trượt được tính bằng `sliding_window_view` trên ma trận (origin × h) của mỗi chuỗi trong `groupBy(unique_id).applyInPandas`, nên mỗi chuỗi chỉ qua một lần.
'''))

CELLS.append(code(r'''
from numpy.lib.stride_tricks import sliding_window_view
T2 = time.perf_counter()
W, QS, MINZ = CONFIG['window_origins'], CONFIG['quantiles'], CONFIG['min_z']
QN = ['q025', 'q10', 'q90', 'q975']
BUCKETS = [(name, lo, hi) for name, lo, hi in DA_BUCKETS]
O_INDEX = {o: i for i, o in enumerate(O_ALL)}
s48 = F.broadcast(spark.createDataFrame(dims[['unique_id', 's48_mae']].astype({'unique_id': object})))
err = (ptsy.select('unique_id', 'level', 'origin', 'h', (F.col('y') - F.col('yhat').cast('double')).alias('e'))
       .join(s48, 'unique_id'))
err_path = scratch / 'err'
timed('ERR_WRITE', lambda: err.repartition(CONFIG['shuffle_partitions'], 'unique_id').write.mode('overwrite').parquet(str(err_path)))
err = spark.read.parquet(str(err_path))


def rolling_q(values, n_o):
    """values: (n_o, k) matrix for one bucket (rows = origins in calendar order, NaN = missing). Returns (n_o, 4) quantiles and
    the count of finite values in the window D-W..D-1 of each origin."""
    pad = np.vstack([np.full((W, values.shape[1]), np.nan), values])
    win = sliding_window_view(pad, W, axis=0)[:n_o]                 # (n_o, k, W): rows o-W .. o-1 of the original matrix
    flat = win.reshape(n_o, -1)
    n = np.isfinite(flat).sum(axis=1)
    q = np.full((n_o, len(QS)), np.nan)
    ok = n >= MINZ
    if ok.any():
        q[ok] = np.nanquantile(flat[ok], QS, axis=1).T
    return q, n


ROLL_SCHEMA = 'unique_id string, origin timestamp_ntz, h_bucket string, n_z int, q025 double, q10 double, q90 double, q975 double'


def roll_series(pdf):
    uid = pdf['unique_id'].iloc[0]
    M = np.full((N_O, DA_H), np.nan)
    oi = pdf['origin'].map(O_INDEX).to_numpy()
    M[oi, pdf['h'].to_numpy().astype(int) - 1] = pdf['e'].to_numpy(float)
    outs = []
    for name, lo, hi in BUCKETS:
        q, n = rolling_q(M[:, lo - 1:hi], N_O)
        outs.append(pd.DataFrame({'unique_id': uid, 'origin': O_ALL, 'h_bucket': name, 'n_z': n.astype('int32'),
                                  **{QN[i]: q[:, i] for i in range(len(QS))}}))
    return pd.concat(outs, ignore_index=True).astype({c: object for c in ('unique_id', 'h_bucket') if c in outs[0]})


roll_s = err.select('unique_id', 'origin', 'h', 'e').groupBy('unique_id').applyInPandas(roll_series, ROLL_SCHEMA)
rs_path = scratch / 'roll_series'
timed('ROLL_SERIES', lambda: roll_s.write.mode('overwrite').parquet(str(rs_path)))
roll_s = spark.read.parquet(str(rs_path))


def roll_level(pdf):
    lvl = int(pdf['level'].iloc[0])
    ids = sorted(pdf['unique_id'].unique())
    pos = {u: i for i, u in enumerate(ids)}
    M = np.full((N_O, len(ids), DA_H), np.nan)
    M[pdf['origin'].map(O_INDEX).to_numpy(), pdf['unique_id'].map(pos).to_numpy(), pdf['h'].to_numpy().astype(int) - 1] = pdf['z'].to_numpy(float)
    outs = []
    for name, lo, hi in BUCKETS:
        q, n = rolling_q(M[:, :, lo - 1:hi].reshape(N_O, -1), N_O)
        outs.append(pd.DataFrame({'level': lvl, 'origin': O_ALL, 'h_bucket': name, 'n_z': n.astype('int32'),
                                  **{QN[i]: q[:, i] for i in range(len(QS))}}))
    return pd.concat(outs, ignore_index=True).astype({c: object for c in ('unique_id', 'h_bucket') if c in outs[0]})


zrows = (err.filter((F.col('level') <= 3) & (F.col('s48_mae') > 0))
         .select('level', 'unique_id', 'origin', 'h', (F.col('e') / F.col('s48_mae')).alias('z')))
roll_l = timed('ROLL_LEVEL', lambda: zrows.groupBy('level').applyInPandas(
    roll_level, 'level int, origin timestamp_ntz, h_bucket string, n_z int, q025 double, q10 double, q90 double, q975 double').toPandas())

# static quantiles of B: SEL z pooled at L4 per bucket, the NB23 rule (percentile_approx, accuracy 10000)
bucket_col = reduce(lambda acc, bb: acc.when(F.col('h').between(bb[1], bb[2]), F.lit(bb[0])), BUCKETS[1:],
                    F.when(F.col('h').between(BUCKETS[0][1], BUCKETS[0][2]), F.lit(BUCKETS[0][0])))
st4 = (err.join(cal_s.select('origin', 'window'), 'origin')
       .filter((F.col('window') == 'SEL') & (F.col('level') == 4) & (F.col('s48_mae') > 0) & F.col('e').isNotNull())
       .withColumn('h_bucket', bucket_col).withColumn('z', F.col('e') / F.col('s48_mae'))
       .groupBy('h_bucket').agg(F.percentile_approx('z', QS, 10000).alias('q'), F.count('*').alias('n_sel')).toPandas())
for i, qn in enumerate(QN):
    st4[qn] = st4['q'].map(lambda v: float(v[i]))
st4 = st4.drop(columns='q').assign(level=4)
require('STATIC_L4_QUANTILES', len(st4) == len(BUCKETS), st4.round(3).to_dict('records'))

# look-ahead audit: recompute random cells by direct filtering on origins D-W..D-1
rs_pd = roll_s.filter(F.col('n_z') >= MINZ).sample(fraction=min(1.0, 20 * CONFIG['lookahead_cells'] / max(1, (NA + H) * N_O * 4)),
                                                  seed=CONFIG['lookahead_seed']).limit(CONFIG['lookahead_cells']).toPandas()
ids = rs_pd['unique_id'].unique().tolist()
e_pd = err.filter(F.col('unique_id').isin(ids)).select('unique_id', 'origin', 'h', 'e').toPandas()
worst = 0.0
for _, r in rs_pd.iterrows():
    lo_b, hi_b = next((lo, hi) for name, lo, hi in BUCKETS if name == r['h_bucket'])
    o = pd.Timestamp(r['origin'])
    v = e_pd[(e_pd['unique_id'] == r['unique_id']) & (e_pd['origin'] >= o - pd.Timedelta(days=W)) & (e_pd['origin'] < o)
             & e_pd['h'].between(lo_b, hi_b)]['e'].dropna().to_numpy()
    qq = np.quantile(v, QS)
    worst = max(worst, float(np.max(np.abs(qq - r[QN].to_numpy(float)))), abs(len(v) - int(r['n_z'])))
require('ROLLING_USES_PAST_ONLY', len(rs_pd) > 0 and worst < 1e-9, {'cells': len(rs_pd), 'max_abs_diff': worst})
cov_share = roll_s.join(cal_s.select('origin', 'window'), 'origin').groupBy('window').agg(
    F.avg((F.col('n_z') >= MINZ).cast('double')).alias('share_series_quantiles')).toPandas()
print(cov_share)
add_run('rolling_quantiles', time.perf_counter() - T2, NA + H, None, (NA + H) * N_O * len(BUCKETS))
'''))

# ---------------------------------------------------------------- 3. intervals and scoring
CELLS.append(md(r'''
## 3. Khoảng dự báo, chấm và kho (D18c, D18e)

Ba bộ khoảng trên cùng dự báo điểm:
- `FINAL` (chính): R28-series nếu đủ 168 giá trị; nếu không, R28-level (L0–L3); nếu không, tĩnh. Phương pháp thực dùng ghi vào `interval_method` của từng dòng.
- `FINAL_static`: tĩnh ở mọi origin.
- `FINAL_r28level`: R28-level (chỉ L0–L3), thiếu thì tĩnh.

Chấm bằng `aggregate_eval` của harness. Ngoài SEL và EVAL còn một cửa sổ `SEL_late` (origin SEL từ 29/09/2013, có đủ 28 origin trước).
'''))

CELLS.append(code(r'''
T3 = time.perf_counter()
qa = lambda df, p: df.select(F.col('origin').cast('timestamp_ntz').alias('origin'), F.col('h_bucket'), *[F.col(q).alias(p + q) for q in QN], *(
    [F.col('unique_id')] if 'unique_id' in df.columns else [F.col('level').cast('tinyint').alias('level')]),
    F.col('n_z').alias(p + 'n'))
rl = spark.createDataFrame(roll_l.astype({'level': 'int32'}))
stl = spark.createDataFrame(st4[['level', 'h_bucket'] + QN].astype({'level': 'int32'}))
base = (pts.withColumn('h_bucket', bucket_col).join(s48, 'unique_id')
        .join(qa(roll_s, 'rs_'), ['unique_id', 'origin', 'h_bucket'], 'left')
        .join(F.broadcast(qa(rl, 'rl_')), ['level', 'origin', 'h_bucket'], 'left')
        .join(F.broadcast(stl.select(F.col('level').cast('tinyint').alias('level'), 'h_bucket', *[F.col(q).alias('st4_' + q) for q in QN])),
              ['level', 'h_bucket'], 'left'))
pos = lambda c: F.greatest(c, F.lit(0.0)).cast('float')
use_rs = F.col('rs_n') >= MINZ
use_rl = (F.col('level') <= 3) & (F.col('rl_n') >= MINZ)
# static bounds: A = NB23 stored intervals; B = yhat + q * s48 from the SEL L4 quantiles
static_b = {'lo80': ('lo80_st', 'st4_q10'), 'hi80': ('hi80_st', 'st4_q90'), 'lo95': ('lo95_st', 'st4_q025'), 'hi95': ('hi95_st', 'st4_q975')}
QCOL = {'lo80': 'q10', 'hi80': 'q90', 'lo95': 'q025', 'hi95': 'q975'}


def static_bound(c):
    a_col, b_q = static_b[c]
    return F.when(F.col('level') <= 3, F.col(a_col).cast('double')).otherwise(F.col('yhat') + F.col(b_q) * F.col('s48_mae'))


def method_cols(method):
    cols = {}
    for c, q in QCOL.items():
        rs = F.col('yhat') + F.col('rs_' + q)
        rlv = F.col('yhat') + F.col('rl_' + q) * F.col('s48_mae')
        st = static_bound(c)
        if method == 'FINAL':
            v = F.when(use_rs, rs).when(use_rl, rlv).otherwise(st)
        elif method == 'FINAL_r28level':
            v = F.when(use_rl, rlv).otherwise(st)
        else:
            v = st
        cols[c] = pos(v)
    im = {'FINAL': F.when(use_rs, 'r28_series').when(use_rl, 'r28_level').otherwise('static_sel'),
          'FINAL_r28level': F.when(use_rl, 'r28_level').otherwise('static_sel'), 'FINAL_static': F.lit('static_sel')}[method]
    return cols, im


def interval_rows(method, levels_max=4):
    cols, im = method_cols(method)
    return (base.filter(F.col('level') <= levels_max)
            .select(F.lit(run_id).alias('run_id'), F.lit('dayahead').alias('horizon_type'), F.lit(method).alias('model'),
                    F.lit('two_product').alias('reconciler'), 'level', 'unique_id', 'origin', 'ds', 'h', F.col('yhat').cast('float').alias('yhat'),
                    *[cols[c].alias(c) for c in ('lo80', 'hi80', 'lo95', 'hi95')], im.alias('interval_method'), 'status',
                    F.col('origin').alias('info_max_ds'), F.lit(False).alias('inputs_rescaled'),
                    F.date_format('origin', 'yyyy-MM').alias('origin_month')))


final = interval_rows('FINAL')
fc_path = store / 'forecasts'
timed('STORE_FORECASTS', lambda: write_forecasts(final.select(*FORECAST_COLUMNS), fc_path, CONFIG['forecast_write_partitions']))
fcs = spark.read.parquet(str(fc_path))
im_tab = (fcs.join(cal_s.select('origin', 'window'), 'origin').groupBy('window', F.col('level') <= 3, 'interval_method').count().toPandas())
im_tab.columns = ['window', 'aggregate', 'interval_method', 'rows']
im_tab.to_csv(out / 'tables' / 'interval_method_rows.csv', index=False)
display(im_tab)
miss = fcs.join(cal_s.filter(F.col('window') == 'EVAL').select('origin'), 'origin').filter(
    F.col('yhat').isNotNull() & (F.col('lo80').isNull() | F.col('hi80').isNull() | F.col('lo95').isNull() | F.col('hi95').isNull())).count()
require('EVAL_INTERVALS_COMPLETE', miss == 0, miss)
ev_all = None
for method, lmax in (('FINAL', 4), ('FINAL_static', 4), ('FINAL_r28level', 3)):
    rows = fcs if method == 'FINAL' else interval_rows(method, lmax)
    ev = aggregate_eval(spark, scored_rows(rows.filter(F.col('level') <= lmax), series, cal, cal_s, CONFIG['windows']), 'ev_' + method)
    ev_all = ev if ev_all is None else ev_all.unionByName(ev)
eval_path = store / 'eval'
timed('STORE_EVAL', lambda: write_eval(ev_all, eval_path, CONFIG['eval_write_partitions']))
ev = spark.read.parquet(str(eval_path))
late = ev.filter((F.col('window') == 'SEL') & (F.col('origin') >= ntz(SEL_LATE))).withColumn('window', F.lit('SEL_late'))
per = timed('SERIES_METRICS', lambda: series_metrics(ev.unionByName(late), dims))
require('SERIES_ROWS_UNIQUE', int(per.groupby(['horizon_type', 'model', 'reconciler', 'window', 'h_bucket', 'unique_id']).size().max()) == 1)
per.to_parquet(store / 'eval_series.parquet', index=False)
wide = level_metrics(per)
to_long(wide).to_parquet(store / 'eval_level.parquet', index=False)
wide.to_csv(out / 'tables' / 'eval_level_wide.csv', index=False)
pt = ev.filter((F.col('model') == 'FINAL') & (F.col('h_bucket') == 'all')).groupBy('unique_id', 'window').agg(
    F.sum('sae').alias('sae'), F.sum('n').alias('n')).toPandas().merge(mine, on=['unique_id', 'window'], suffixes=('', '_pts'))
require('FINAL_EVAL_EQUALS_POINTS', len(pt) == len(mine) and float((np.abs(pt['sae'] - pt['sae_pts']) / pt['sae_pts'].where(pt['sae_pts'] > 0)).max()) < 1e-6
        and (pt['n'] == pt['n_pts']).all(), len(pt))
add_run('intervals_eval_store', time.perf_counter() - T3, NA + H, None, int(fcs.count()))
'''))

# ---------------------------------------------------------------- 4. tables
CELLS.append(md(r'''
## 4. Bảng kết quả

- **Hệ thống cuối:** MASE48/nMAE theo cấp của D14g (`RB_SEL`/base), của A và B, và của `RB_GBM`/MinT-shrink trọn gói; trung bình đều L0–L4 trên SEL và EVAL.
- **Trung vị và trung bình:** tổng dự báo B của mọi hộ so với L0 thực tế và với A ở L0. Đây là lý do B không dùng để cộng.
- **Hiệu chỉnh khoảng:** coverage 80/95 theo cấp × tháng, sai lệch coverage trung bình, Winkler80/s48, pinball/s48 theo phương pháp.
'''))

CELLS.append(code(r'''
es_all = es.groupby(['model', 'reconciler', 'window', 'level', 'unique_id'], as_index=False)[['sae', 'say', 'n']].sum()
es_all = es_all.merge(dims[['unique_id', 's48_mae', 'mase_eligible']], on='unique_id')
es_all['mase48'] = (es_all['sae'] / es_all['n'] / es_all['s48_mae']).where(es_all['mase_eligible'].fillna(False).astype(bool))


def lvl(df):
    g = df.groupby(['window', 'level'])
    return pd.DataFrame({'MASE48': g['mase48'].mean(), 'nMAE': g['sae'].sum() / g['say'].sum()})


d14g = lvl(es_all[(es_all['model'] == 'RB_SEL') & (es_all['reconciler'] == 'base')]).assign(system='D14g RB_SEL/base')
mint = lvl(es_all[(es_all['model'] == 'RB_GBM') & (es_all['reconciler'] == 'MinT-shrink')]).assign(system='RB_GBM/MinT-shrink (L0-L4)')
two = wide[(wide['model'] == 'FINAL') & (wide['h_bucket'] == 'all') & wide['window'].isin(['SEL', 'EVAL'])].set_index(['window', 'level'])[
    ['MASE48', 'nMAE']].assign(system='D18 two-product (A + B)')
sys_tab = pd.concat([d14g, mint, two]).reset_index()
sys_wide = sys_tab.pivot_table(index=['system', 'level'], columns='window', values=['MASE48', 'nMAE']).round(4)
sys_wide.to_csv(out / 'tables' / 'final_system_by_level.csv')
sys_mean = sys_tab.groupby(['system', 'window'])['MASE48'].mean().unstack().round(5)
sys_mean.to_csv(out / 'tables' / 'final_system_mean_level_mase48.csv')
display(sys_wide); display(sys_mean)

# median vs mean: sum over households of B against the L0 actual and A at L0, per window
l0 = dims.loc[dims['level'] == 0, 'unique_id'].iloc[0]
sums = (ptsy.filter(F.col('level') == 4).groupBy('window', 'origin', 'ds').agg(F.sum(F.col('yhat').cast('double')).alias('sum_B'))
        .join(ptsy.filter(F.col('unique_id') == l0).select('window', 'origin', 'ds', F.col('y').alias('y_L0'), F.col('yhat').cast('double').alias('A_L0')),
              ['window', 'origin', 'ds'])
        .filter(F.col('y_L0').isNotNull())
        .groupBy('window').agg(F.sum('sum_B').alias('sum_B'), F.sum('A_L0').alias('A_L0'), F.sum('y_L0').alias('y_L0'), F.count('*').alias('slots'))
        .toPandas())
sums['bias_sum_B_vs_actual_pct'] = 100 * (sums['sum_B'] / sums['y_L0'] - 1)
sums['bias_A_L0_vs_actual_pct'] = 100 * (sums['A_L0'] / sums['y_L0'] - 1)
sums.to_csv(out / 'tables' / 'median_vs_mean_sum.csv', index=False)
display(sums.round(3))

cov_m = (ev.filter((F.col('h_bucket') == 'all') & (F.col('n_int') > 0)).withColumn('month', F.date_format('origin', 'yyyy-MM'))
         .groupBy('model', 'level', 'window', 'month').agg((F.sum('cov80_hits') / F.sum('n_int')).alias('coverage80'),
                                                          (F.sum('cov95_hits') / F.sum('n_int')).alias('coverage95'),
                                                          F.sum('n_int').alias('n_int')).toPandas())
cov_m.to_csv(out / 'tables' / 'coverage_by_level_month.csv', index=False)
ce = cov_m[cov_m['window'] == 'EVAL'].assign(err80=lambda d: (d['coverage80'] - 0.8).abs(), err95=lambda d: (d['coverage95'] - 0.95).abs())
calib = pd.concat([ce.groupby('model')[['err80', 'err95']].mean().assign(levels='L0-L4'),
                   ce[ce['level'] <= 3].groupby('model')[['err80', 'err95']].mean().assign(levels='L0-L3')]).reset_index()
calib.to_csv(out / 'tables' / 'calibration_error_eval.csv', index=False)
iw = wide[(wide['h_bucket'] == 'all')][['model', 'window', 'level', 'Coverage80', 'Coverage95', 'Winkler80_s48', 'Pinball_s48']]
iw.to_csv(out / 'tables' / 'interval_scores_by_level.csv', index=False)
display(calib.round(4))
display(iw.pivot_table(index=['window', 'level'], columns='model', values=['Coverage80', 'Winkler80_s48']).round(3))
check('INTERVAL_TABLES', len(calib) > 0 and len(iw) > 0, {'models': sorted(iw['model'].unique())})
'''))

# ---------------------------------------------------------------- 5. figures
CELLS.append(md(r'''
## 5. Hình

- **G1:** coverage 80% theo tháng cho từng cấp, khoảng tĩnh so với R28 (đường ngang là 0,8).
- **G2:** Winkler80/s48 theo cấp trên EVAL, ba phương pháp.
- **G3:** một tuần tháng 2/2014 ở L0: số thực, A, khoảng 80% tĩnh và R28.
- **G4:** MASE48 theo cấp trên EVAL của D14g và hệ thống hai sản phẩm.
'''))

CELLS.append(code(r'''
MCOL = {'FINAL': PALETTE[0], 'FINAL_static': PALETTE[6], 'FINAL_r28level': PALETTE[2]}
MLAB = {'FINAL': 'R28 theo chuỗi (chính)', 'FINAL_static': 'Tĩnh (SEL)', 'FINAL_r28level': 'R28 theo cấp'}
levels = sorted(cov_m['level'].unique())
fig, axes = plt.subplots(1, len(levels), figsize=(3.0 * len(levels), 3.2), sharey=True)
for ax, l in zip(np.atleast_1d(axes), levels):
    for m in ('FINAL_static', 'FINAL_r28level', 'FINAL'):
        d = cov_m[(cov_m['model'] == m) & (cov_m['level'] == l)].sort_values('month')
        if len(d):
            ax.plot(d['month'].str[2:], d['coverage80'], '-o', ms=3.5, lw=1.5, color=MCOL[m], label=MLAB[m])
    ax.axhline(0.8, color=INK2, lw=0.8, ls='--')
    ax.set_title(f'L{l}', loc='left', fontsize=9.5); ax.tick_params(axis='x', rotation=60, labelsize=7.5)
np.atleast_1d(axes)[0].set_ylabel('Coverage 80%')
hl = {}
for ax in np.atleast_1d(axes):
    for hnd, lab in zip(*ax.get_legend_handles_labels()):
        hl.setdefault(lab, hnd)
np.atleast_1d(axes)[-1].legend(hl.values(), hl.keys(), frameon=False, fontsize=7.5, loc='upper left', bbox_to_anchor=(1.02, 1.0))
fig.suptitle('G1 — Coverage 80% theo tháng (SEL 09–10/2013, EVAL 11/2013–02/2014)', x=0.01, ha='left', fontsize=10)
fig.tight_layout(); fig.savefig(out / 'figures' / 'G1_coverage_by_month.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

w = iw[iw['window'] == 'EVAL'].pivot_table(index='level', columns='model', values='Winkler80_s48')
fig, ax = plt.subplots(figsize=(6.4, 3.4))
x = np.arange(len(w)); width = 0.26
for i, m in enumerate([c for c in ('FINAL_static', 'FINAL_r28level', 'FINAL') if c in w]):
    ax.bar(x + (i - 1) * width, w[m], width=width - 0.02, color=MCOL[m], label=MLAB[m])
ax.set_xticks(x, [f'L{l}' for l in w.index]); ax.set_ylabel('Winkler80 / s48 (thấp hơn là tốt)'); ax.grid(axis='x', visible=False)
ax.legend(frameon=False, fontsize=8); ax.set_title('G2 — Điểm Winkler 80% theo cấp, EVAL', loc='left', fontsize=10)
fig.tight_layout(); fig.savefig(out / 'figures' / 'G2_winkler_by_level.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

wk_lo, wk_hi = pd.Timestamp('2014-02-10'), pd.Timestamp('2014-02-17')
g3 =(base.filter((F.col('unique_id') == l0) & (F.col('origin') >= ntz(wk_lo)) & (F.col('origin') < ntz(wk_hi)))
      .select('unique_id', 'ds', 'yhat', *[method_cols('FINAL')[0][c].alias('r_' + c) for c in ('lo80', 'hi80')],
              *[method_cols('FINAL_static')[0][c].alias('s_' + c) for c in ('lo80', 'hi80')])
      .join(act, ['unique_id', 'ds'], 'left').orderBy('ds').toPandas())
if len(g3):
    fig, ax = plt.subplots(figsize=(9, 3.4))
    ax.fill_between(g3['ds'], g3['s_lo80'], g3['s_hi80'], color=PALETTE[6], alpha=0.18, lw=0, label='80% tĩnh')
    ax.fill_between(g3['ds'], g3['r_lo80'], g3['r_hi80'], color=PALETTE[0], alpha=0.22, lw=0, label='80% R28 theo chuỗi')
    ax.plot(g3['ds'], g3['yhat'], color=PALETTE[0], lw=1.2, label='A (MinT-shrink)')
    ax.plot(g3['ds'], g3['y'], color=INK, lw=1.0, label='Thực tế')
    ax.set_ylabel('kWh / nửa giờ'); ax.legend(frameon=False, fontsize=8, ncol=4, loc='upper left')
    ax.set_title('G3 — L0, tuần 10–16/02/2014: khoảng 80% tĩnh và trượt', loc='left', fontsize=10)
    fig.tight_layout(); fig.savefig(out / 'figures' / 'G3_l0_week_bands.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

g4 = sys_tab[sys_tab['window'] == 'EVAL'].pivot_table(index='level', columns='system', values='MASE48')
fig, ax = plt.subplots(figsize=(6.4, 3.4))
x = np.arange(len(g4)); width = 0.26
for i, s_ in enumerate(g4.columns):
    ax.bar(x + (i - 1) * width, g4[s_], width=width - 0.02, color=PALETTE[[6, 2, 0][i % 3]], label=s_)
ax.set_xticks(x, [f'L{l}' for l in g4.index]); ax.set_ylabel('MASE48, EVAL (thấp hơn là tốt)'); ax.grid(axis='x', visible=False)
ax.legend(frameon=False, fontsize=7.5, loc='upper left'); ax.set_title('G4 — Hệ thống cuối theo cấp, EVAL', loc='left', fontsize=10)
fig.tight_layout(); fig.savefig(out / 'figures' / 'G4_final_system_by_level.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)
'''))

# ---------------------------------------------------------------- 6. manifest
CELLS.append(md(r'''
## 6. Kho, manifest và gói bằng chứng
'''))

CELLS.append(code(r'''
runs = pd.DataFrame(runs_rows)
runs.to_parquet(store / 'runs.parquet', index=False)
final_system = {'name': 'D18 two-product', 'model': 'FINAL', 'reconciler': 'two_product',
                'product_A': {'levels': [0, 1, 2, 3], 'model': 'RB_GBM', 'reconciler': 'MinT-shrink'},
                'product_B': {'levels': [4], 'model': 'RB_SEL', 'reconciler': 'base', 'note': 'per-household NB23 selection; not for summing'},
                'interval_method': 'r28_series (fallback r28_level, static_sel)', 'window_origins': W, 'min_z': MINZ,
                'replaces': {'model': 'RB_SEL', 'reconciler': 'base', 'rule': 'D14g'}}
(store / 'final_system.json').write_text(json.dumps(final_system, indent=2), encoding='utf-8')
files = []
for p in sorted(store.rglob('*')):
    if p.is_file() and not p.name.startswith(('.', '_')):
        files.append({'path': p.relative_to(store).as_posix(), 'bytes': p.stat().st_size, 'sha256': sha256(p)})
manifest = {'run_id': run_id, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
            'build_commit': CONFIG['build_commit'], 'protocol_sha256': CONFIG['protocol_sha256'], 'harness_sha256': CONFIG['harness_sha256'],
            'input_data_manifest_sha256': DATA_HASH,
            **{f'input_store{k}_manifest_sha256': MANIFESTS[k]['store_files_manifest_sha256'] for k in MANIFESTS},
            'final_system': final_system, 'files': files}
manifest['store_files_manifest_sha256'] = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()
(store / 'STORE_MANIFEST.json').write_text(json.dumps(manifest, indent=2, default=str), encoding='utf-8')
summary = {'run_id': run_id, 'notebook': '23b_final_system_intervals_cpu.ipynb', 'checks': checks, 'query_seconds': query_seconds,
           'final_system': final_system, 'system_mean': sys_mean.reset_index().to_dict('records'),
           'calibration': calib.to_dict('records'), 'median_vs_mean': sums.to_dict('records'),
           'store_files_manifest_sha256': manifest['store_files_manifest_sha256']}
(out / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
(out / 'config.json').write_text(json.dumps(CONFIG, ensure_ascii=False, indent=2), encoding='utf-8')
pd.DataFrame(checks).to_csv(out / 'checks.csv', index=False)
archive = out.with_name(run_id + '_EVIDENCE.zip')
small = {'STORE_MANIFEST.json', 'eval_level.parquet', 'eval_series.parquet', 'runs.parquet', 'final_system.json'}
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
    cell['id'] = f'nb23b-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol commit', PROTOCOL_COMMIT, '| build commit', BUILD_COMMIT, '| harness', HARNESS_SHA256[:12])
