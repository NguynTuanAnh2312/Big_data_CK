"""Build 21b_gbm_intraday_kwh_cpu.ipynb (V2 forecast factory, phase 2b: intraday GBM and the kWh mean model for BU)."""

import hashlib
import json
import pprint
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '21b_gbm_intraday_kwh_cpu.ipynb'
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
NB18_DATA_SHA256 = '196a0b014bbbad8b092f115a30100962be8e34028c063bf7d26b3a3d7f958ac5'   # dataset v2-hierarchy-data


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


CELLS = []
CELLS.append(md(r'''
# NB21b — GBM intraday và mô hình trung bình theo kWh (chỉ CPU)

Notebook **Pha 2b** của nhà máy dự báo V2. Nó làm hai việc còn lại sau NB21.

**A. Sửa mô hình trung bình cho bottom-up (D12).** Ở NB21, `GBM_L4_mean` dùng mất mát bình phương **không trọng số** trên `y/norm`. Vài hộ có `norm` rất nhỏ thì có `y/norm` rất lớn và chi phối mô hình. Kết quả là BU dự báo cao hơn thực tế 5,9% trên SEL, và trên SEL BU đã thua SN48 ở L0. Mô hình mới `GBM_L4_kwh` dùng cùng mất mát bình phương nhưng có trọng số `norm²`, tức sai số bình phương **tính bằng kWh**. Khi đó sai số của các hộ cộng lại giống như sai số của chuỗi tổng. Trọng số được chia cho trung bình của nó trên các hộ, để `min_child_weight` giữ nguyên ý nghĩa.

**B. GBM intraday (thiết kế mục 3.4, "GBM-ID").** Origin là mỗi nửa giờ `o`, horizon `h = 1..4`, và mọi đặc trưng đọc dữ liệu tại `ts_end ≤ o`:

| Nhóm | Đặc trưng |
|---|---|
| Từ origin | x(o), x(o−1), x(o−2), x(o−3); trung bình 4 và 48 khe kết thúc tại o; độ lệch so với hôm qua: x(o) − x(o−48) và trung bình 4 khe trừ cùng trung bình đó của hôm qua |
| Theo khe mục tiêu t = o + h | x(t−48), x(t−336); trung bình và độ lệch chuẩn của x(t−48k), k = 1..7 |
| Lịch của t, tĩnh | như NB21, cộng `h` |

Giá trị tải được chia cho `norm` như NB21. Có ba mô hình intraday:

| Mô hình | Train trên | Mất mát | Chấm ở |
|---|---|---|---|
| **GBM_ID** | 4.367 hộ | MAE, trọng số `norm/s48` | L4 |
| **GBM_ID_kwh** | 4.367 hộ | bình phương theo kWh (D12) | L4; tổng lên L0–L3 thành **GBM_ID_kwh_BU** |
| **GBM_ID_agg** | 100 chuỗi L0–L3 | MAE, trọng số `norm/s48` | L0–L3 |

`GBM_ID_agg` không có trong bảng của thiết kế, vốn lấy intraday cấp tổng hợp bằng BU. Nó được thêm vào vì ở NB21, mô hình riêng cho các chuỗi tổng hợp (GBM_agg) thắng BU rất xa.

So sánh với baseline intraday của NB19 (Persistence, SN48) bằng cùng harness: một dòng `eval` cho mỗi chuỗi × ngày origin × h. Dự báo intraday cấp hộ (khoảng 151 triệu dòng mỗi mô hình) không được ghi đủ vào kho, giống baseline (D8(c)); chỉ `GBM_ID` ở h = 1 được ghi, để NB22 so cặp với V1. Dự báo intraday L0–L3 được ghi đủ.

### Train (D12)
- Siêu tham số giống NB21 (D11(b)), không tune.
- Đường cong dữ liệu của NB21 phẳng: train trên 10% cho MASE48 như 100%. Vì vậy:
  - `GBM_L4_kwh` dùng **30%** số dòng L4;
  - các mô hình intraday cấp hộ chạy đường cong **3% → 10%** số origin trên SEL, và dùng mức lớn nhất chạy được;
  - `GBM_ID_agg` dùng 100%.
- Train chọn mô hình đến 31/08/2013, chấm SEL; refit đến 31/10/2013, chấm EVAL.

### Chạy trên Kaggle
Gắn `v2-hierarchy-data` (DATA NB18), output NB19 (bắt buộc) và output NB21 (tùy chọn, để so cùng bảng; chỉ cần thư mục `STORE/eval`). Chỉ cần CPU, nên bật Internet. Dự kiến 4–6 giờ.
'''))

CELLS.append(code(r'''
import importlib.util, subprocess, sys
for package, spec in [('pyspark', 'pyspark==4.0.4'), ('pyarrow', 'pyarrow'), ('pandas', 'pandas'), ('scipy', 'scipy'),
                      ('matplotlib', 'matplotlib'), ('IPython', 'IPython'), ('xgboost', 'xgboost'), ('sklearn', 'scikit-learn'),
                      ('psutil', 'psutil')]:
    if importlib.util.find_spec(package) is None:
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', '-q', spec])
import xgboost
print('Python', sys.version, '| xgboost', xgboost.__version__)
'''))

CELLS.append(md(r'''
## Cấu hình
'''))

CELLS.append(code('''
CONFIG = {
    'input_root': '/kaggle/input',
    'output_root': '/kaggle/working',
    'scratch_root': '/tmp',
    'data_root': '',
    'store19_root': '',
    'store21_root': '',                         # tùy chọn
    'verify_input_hashes': True,
    'expected_data_manifest_sha256': %r,
    'expected_series': 4467,
    'expected_households': 4367,
    'spark_master': 'local[4]',
    'cores': 4,
    'driver_memory': '8g',
    'shuffle_partitions': 64,
    'feature_files': 64,
    'forecast_write_partitions': 16,
    'eval_write_partitions': 8,
    'windows': ['SEL', 'EVAL'],
    'train_start': '2012-07-01 00:00',
    'selection_train_end': '2013-09-01 00:00',
    'evaluation_train_end': '2013-11-01 00:00',
    'input_min_present_share': 0.95,
    'num_workers_try': [4, 2, 1],
    'pilot_fraction': 0.02,
    'pilot_timeout_s': 1200,
    'fit_timeout_s': 3 * 3600,
    'spark_max_rows_without_shield': 90_000_000,
    'xgb_params': {'n_estimators': 300, 'max_depth': 8, 'learning_rate': 0.1, 'min_child_weight': 100, 'subsample': 0.8,
                   'colsample_bytree': 0.8, 'max_bin': 256, 'reg_lambda': 1.0, 'objective': 'reg:absoluteerror',
                   'tree_method': 'hist', 'random_state': 20131101},
    'xgb_params_kwh': {'objective': 'reg:squarederror'},   # trọng số weight_kwh (D12)
    'da_kwh_fraction': 0.3,
    'id_fractions': [0.03, 0.1],
    'sample_seed': 20131101,
    'masked_origin': '2014-01-19',
    'reference_origins': ['2013-09-01', '2013-11-15', '2014-01-20', '2014-01-26'],
    'id_reference_origins': ['2013-09-01 00:00', '2013-11-15 13:30', '2014-01-20 00:30', '2014-01-26 08:00', '2014-01-19 12:00'],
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
## Khởi tạo, kiểm đầu vào, lịch origin, khóa test
'''))

CELLS.append(code(r'''
from datetime import datetime, timezone
from pathlib import Path
import hashlib, importlib, json, os, platform, shutil, sys, time, zipfile
import matplotlib
import matplotlib.pyplot as plt
from IPython.display import display, FileLink
from pyspark.sql import SparkSession

run_id = 'V2_21B_GBMID_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
out = Path(CONFIG['output_root']) / run_id
store = out / 'STORE'
for d in [out / 'tables', out / 'figures', store, out / 'eventlog', out / 'models']:
    d.mkdir(parents=True)
scratch = Path(CONFIG['scratch_root']) / (run_id + '_scratch')
scratch.mkdir(parents=True)
checks, query_seconds, runs_rows = [], {}, []
os.environ.update({'OMP_NUM_THREADS': '1', 'OPENBLAS_NUM_THREADS': '1', 'MKL_NUM_THREADS': '1'})


def check(label, ok, detail='', skip=False):
    status = 'SKIP' if skip else ('PASS' if ok else 'FAIL')
    checks.append({'check': label, 'status': status, 'detail': str(detail)})
    print(status, label, detail)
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


def find_manifests(name, accept, must_have):
    found = []
    for manifest in Path(CONFIG['input_root']).rglob(name):
        try:
            value = json.loads(manifest.read_text(encoding='utf-8'))
        except (ValueError, OSError):
            continue
        if accept(value) and (manifest.parent / must_have).is_dir():
            found.append(manifest.parent)
    return found


def verify(root, manifest_name, key, label, expected=None):
    manifest = json.loads((root / manifest_name).read_text(encoding='utf-8'))
    recomputed = hashlib.sha256(json.dumps(manifest['files'], sort_keys=True).encode()).hexdigest()
    require(label + '_MANIFEST_HASH', recomputed == (expected or manifest[key]), recomputed)
    if CONFIG['verify_input_hashes']:
        bad = [f['path'] for f in manifest['files'] if not (root / f['path']).is_file() or sha256(root / f['path']) != f['sha256']]
        require(label + '_FILES_INTACT', not bad, f"{len(manifest['files'])} tệp, lệch: {bad[:5]}")
    runs_checks = root.parent / 'checks.csv'
    if runs_checks.is_file():
        c = pd.read_csv(runs_checks)
        require(label + '_RUN_ALL_PASS', (c['status'] == 'PASS').all(), c['status'].value_counts().to_dict())
    return manifest


def verify_eval_only(root, label):
    """NB21 is optional and only its eval/ is read: hash the eval files listed in its manifest."""
    manifest = json.loads((root / 'STORE_MANIFEST.json').read_text(encoding='utf-8'))
    recomputed = hashlib.sha256(json.dumps(manifest['files'], sort_keys=True).encode()).hexdigest()
    require(label + '_MANIFEST_HASH', recomputed == manifest['store_files_manifest_sha256'], recomputed)
    ev_files = [f for f in manifest['files'] if f['path'].startswith('eval/')]
    bad = [f['path'] for f in ev_files if not (root / f['path']).is_file() or sha256(root / f['path']) != f['sha256']]
    require(label + '_EVAL_FILES_INTACT', bool(ev_files) and not bad, f'{len(ev_files)} tệp eval, lệch: {bad[:5]}')
    c = root.parent / 'checks.csv'
    if c.is_file():
        c = pd.read_csv(c)
        require(label + '_RUN_ALL_PASS', (c['status'] == 'PASS').all(), c['status'].value_counts().to_dict())
    return manifest


DATA_HASH = CONFIG['expected_data_manifest_sha256']
same_data = lambda prefix: (lambda v: str(v.get('run_id', '')).startswith(prefix) and v.get('input_data_manifest_sha256') == DATA_HASH)
data_root = Path(CONFIG['data_root']) if CONFIG['data_root'] else None
if data_root is None:
    hits = find_manifests('DATA_MANIFEST.json', lambda v: v.get('data_files_manifest_sha256') == DATA_HASH, 'series_all_levels')
    require('DATA_FOUND', len(hits) == 1, hits)
    data_root = hits[0]
store19 = Path(CONFIG['store19_root']) if CONFIG['store19_root'] else None
if store19 is None:
    hits = find_manifests('STORE_MANIFEST.json', same_data('V2_19_'), 'eval')
    require('STORE19_FOUND', len(hits) == 1, hits)
    store19 = hits[0]
store21 = Path(CONFIG['store21_root']) if CONFIG['store21_root'] else None
if store21 is None:
    hits = find_manifests('STORE_MANIFEST.json', same_data('V2_21_GBM_'), 'eval')
    store21 = hits[-1] if hits else None
print('DATA NB18 :', data_root, '\nSTORE NB19:', store19, '\nSTORE NB21:', store21)
verify(data_root, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', 'DATA', DATA_HASH)
m19 = verify(store19, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', 'STORE19')
m21 = verify_eval_only(store21, 'STORE21') if store21 else None
if store21 is None:
    check('STORE21_FOUND', True, 'không gắn output NB21: không so với GBM_L4_BU cũ', skip=True)

spark = (SparkSession.builder.master(CONFIG['spark_master']).appName('NB21b_gbm_intraday')
         .config('spark.driver.memory', CONFIG['driver_memory'])
         .config('spark.driver.maxResultSize', '4g')
         .config('spark.sql.shuffle.partitions', str(CONFIG['shuffle_partitions']))
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.sql.sources.partitionOverwriteMode', 'dynamic')
         .config('spark.sql.sources.partitionColumnTypeInference.enabled', 'false')
         .config('spark.sql.autoBroadcastJoinThreshold', str(64 * 1024 * 1024))
         .config('spark.python.worker.reuse', 'false')
         .config('spark.eventLog.enabled', 'true')
         .config('spark.eventLog.dir', (out / 'eventlog').resolve().as_uri())
         .config('spark.local.dir', str(scratch / 'spark'))
         .getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
print('Spark', spark.version, CONFIG['spark_master'])

dims = pd.read_parquet(data_root / 'dim_series.parquet')
hh = pd.read_parquet(data_root / 'dim_household.parquet')
require('SERIES_IN_DIMS', len(dims) == CONFIG['expected_series'] and (dims['level'] == 4).sum() == CONFIG['expected_households'] == len(hh),
        dims['level'].value_counts().sort_index().to_dict())
series = spark.read.parquet(str(data_root / 'series_all_levels'))
static = series_static(dims)
cal = origin_calendar(ORIGINS)
cal_s = calendar_sdf(spark, cal)
cal.to_parquet(store / 'origins.parquet', index=False)
require('TEST_LOCK', assert_test_lock(CONFIG['windows'], CONFIG['protocol_commit'], CONFIG['protocol_tag']),
        f"{CONFIG['protocol_tag']} = {CONFIG['protocol_commit']}")
first_origin, last_target = cal['origin'].min(), cal['origin'].max() + pd.Timedelta(days=1)
check('TRAIN_BEFORE_SCORE', pd.Timestamp(CONFIG['selection_train_end']) <= first_origin
      and pd.Timestamp(CONFIG['evaluation_train_end']) <= cal.loc[cal['window'] == 'EVAL', 'origin'].min(),
      {'selection_train_end': CONFIG['selection_train_end'], 'evaluation_train_end': CONFIG['evaluation_train_end']})
l4w = static.merge(dims[['unique_id', 'level']], on='unique_id')
check('KWH_WEIGHT_MEAN_1', abs(float(l4w.loc[l4w['level'] == 4, 'weight_kwh'].mean()) - 1) < 1e-9,
      l4w.loc[l4w['level'] == 4, 'weight_kwh'].describe().round(3).to_dict())

INK, INK2, GRID = '#1f2328', '#59636e', '#e6e8eb'
MODEL_COLORS = {'SN48': '#2a78d6', 'SN336': '#eb6834', 'SWA7': '#2f9e6e', 'Persistence': '#8a5cd1', 'GBM_agg': '#d4a017',
                'GBM_L4': '#1f2328', 'GBM_L4_BU': '#b3b3b3', 'GBM_L4_kwh': '#4d4d4d', 'GBM_L4_kwh_BU': '#7a7a7a',
                'GBM_ID': '#1f2328', 'GBM_ID_kwh': '#4d4d4d', 'GBM_ID_agg': '#d4a017', 'GBM_ID_kwh_BU': '#7a7a7a'}
plt.rcParams.update({'axes.spines.top': False, 'axes.spines.right': False, 'axes.edgecolor': INK2,
                     'axes.grid': True, 'grid.color': GRID, 'grid.linewidth': 0.8, 'font.size': 9.5})


def add_run(job, wall, n_series_job, rows_in, rows_out, forecasts=None, extra=None):
    runs_rows.append({
        'run_id': run_id, 'git_sha': CONFIG['build_commit'], 'protocol_tag': CONFIG['protocol_tag'], 'job': job, 'stage': 'all',
        'master': CONFIG['spark_master'], 'cores_logical': os.cpu_count(), 'cores_physical': None,
        'shuffle_partitions': CONFIG['shuffle_partitions'], 'input_partitions': None, 'aqe_coalesce': True,
        'n_series': n_series_job, 'n_origins': len(cal), 'n_rows_in': rows_in, 'n_rows_out': rows_out, 'rep': 1, 'cold_warm': 'cold',
        'wall_s': round(wall, 2), 'series_per_s': n_series_job / wall if wall else None,
        'forecasts_per_s': (forecasts / wall) if forecasts and wall else None, 'start_ts': None,
        'env_json': json.dumps({'python': sys.version, 'spark': spark.version, 'pandas': pd.__version__, 'xgboost': xgboost.__version__,
                                'platform': platform.platform(), **(extra or {})}, default=str), 'event_log_path': 'eventlog/'})
    pd.DataFrame(runs_rows).to_csv(out / 'tables' / 'runs_progress.csv', index=False)
'''))

# ---------------------------------------------------------------- part A: day-ahead features, pilot, kWh model
CELLS.append(md(r'''
## 1. Đặc trưng day-ahead và pilot `num_workers`

Bảng đặc trưng day-ahead dựng lại bằng đúng hàm của NB21 (`dayahead_features`, đã kiểm tương đương với bản pandas ở NB21); lần này nó có thêm cột trọng số `weight_kwh`. Pilot và quy tắc dự phòng (SparkXGB hai lần → XGBoost một máy, chắn OOM cho JVM) giống NB21.
'''))

CELLS.append(code(r'''
feat_path = scratch / 'features_dayahead'
spark.sparkContext.setJobGroup('A1', 'day-ahead feature table')
fdf = dayahead_features(spark, series, static, CONFIG['train_start'], last_target, CONFIG['input_min_present_share'])
fdf = fdf.withColumn('grp', F.when(F.col('level') == 4, F.lit('L4')).otherwise(F.lit('AGG')))
timed('A1_features', lambda: fdf.repartition(CONFIG['feature_files'], 'grp', 'unique_id').write.mode('overwrite')
      .partitionBy('grp').option('compression', 'zstd').parquet(str(feat_path)))
feat = spark.read.parquet(str(feat_path))
n_slots = int((last_target - pd.Timestamp(CONFIG['train_start'])) / pd.Timedelta(minutes=30))
DA_ROWS = feat.count()
require('DA_FEATURE_ROWS', DA_ROWS == len(dims) * n_slots, {'rows': DA_ROWS, 'expected': len(dims) * n_slots})
add_run('A1_features', query_seconds['A1_features'], len(dims), None, DA_ROWS)


def da_train_rows(grp, end, fraction, seed=CONFIG['sample_seed']):
    df = feat.filter((F.col('grp') == grp) & (F.col('ds') <= ntz(end)) & F.col('label').isNotNull())
    if fraction < 1.0:
        df = df.filter(F.abs(F.xxhash64('unique_id', 'ds', F.lit(seed))) % 100000 < int(round(fraction * 100000)))
    return assemble(df)


pilot_params = dict(CONFIG['xgb_params'], n_estimators=100)
pilot_df = da_train_rows('L4', CONFIG['selection_train_end'], CONFIG['pilot_fraction']).cache()
pilot_n = pilot_df.count()
NUM_WORKERS, pilot_log, OOM_SHIELD_LOG = None, [], []
for nw in [n for n in CONFIG['num_workers_try'] if n <= CONFIG['cores']]:
    OOM_SHIELD_LOG.append({'fit': f'pilot_nw{nw}', **protect_jvm_from_oom()})
    t0 = time.perf_counter()
    model, error = fit_xgb(spark, pilot_df, pilot_params, nw, CONFIG['pilot_timeout_s'], f'pilot_nw{nw}')
    pilot_log.append({'num_workers': nw, 'seconds': round(time.perf_counter() - t0, 1), 'ok': model is not None, 'error': error})
    print(pilot_log[-1])
    if model is not None:
        NUM_WORKERS = nw
        break
pilot_df.unpersist()
shield = protect_jvm_from_oom()
check('OOM_SHIELD', shield['status'] in ('ok', 'not_linux'), shield)
check('PILOT_NUM_WORKERS', NUM_WORKERS is not None, {'rows': pilot_n, 'log': pilot_log, 'fallback': None if NUM_WORKERS else 'single_node_xgb'})
train_paths = {}


def fit_any(df, tag, params=None, weighted=True, features=GBM_FEATURES):
    """SparkXGB (one retry for a transient barrier failure) -> design fallback: single-node XGBoost on Parquet."""
    params = params or CONFIG['xgb_params']
    errors, use_spark = [], bool(NUM_WORKERS)
    shield = protect_jvm_from_oom()
    if use_spark and shield['status'] not in ('ok', 'not_linux'):
        n = df.count()
        if n > CONFIG['spark_max_rows_without_shield']:
            use_spark = False
            errors.append(f"spark skipped: {n} rows > {CONFIG['spark_max_rows_without_shield']} and no OOM shield ({shield})")
    if use_spark:
        for attempt in (1, 2):
            OOM_SHIELD_LOG.append({'fit': f'{tag}_a{attempt}', **protect_jvm_from_oom()})
            t0 = time.perf_counter()
            m, err = fit_xgb(spark, df, params, NUM_WORKERS, CONFIG['fit_timeout_s'], f'{tag}_a{attempt}', weighted=weighted)
            if m is not None:
                return m, f'spark_xgb_nw{NUM_WORKERS}', time.perf_counter() - t0, errors
            errors.append(err)
            if not jvm_alive(spark):
                raise RuntimeError(f'{tag}: JVM của Spark đã chết khi train SparkXGB ({err}); không thể chuyển sang dự phòng')
            if str(err).startswith('timeout') or any(k in str(err) for k in WORKER_DIED):
                break
    t0 = time.perf_counter()
    try:
        m, n_rows = fit_xgb_local(df, params, CONFIG['cores'], scratch / f'train_{tag}', features=features, weighted=weighted)
        return m, 'single_node_xgb', time.perf_counter() - t0, errors
    except Exception as error:
        errors.append(f'{type(error).__name__}: {str(error)[:300]}')
        return None, 'failed', time.perf_counter() - t0, errors


def fit_required(df, tag, label, n_series_job, params=None, weighted=True, features=GBM_FEATURES, extra=None):
    m, path, secs, err = fit_any(df, tag, params, weighted, features)
    require(label, m is not None, {'path': path, 'errors': err})
    train_paths[tag] = path
    add_run(tag, secs, n_series_job, None, None, None, {'train_path': path, 'errors': err, **(extra or {})})
    return m
'''))

CELLS.append(md(r'''
## 2. A — `GBM_L4_kwh`: mô hình trung bình theo kWh cho bottom-up (D12)

Fit chọn mô hình (train đến 31/08/2013) dự báo SEL; refit (đến 31/10/2013) dự báo EVAL; 30% số dòng L4. `GBM_L4_kwh_BU` cộng dự báo của các hộ lên mọi tổ tiên bằng `bottom_up` của harness, giống `GBM_L4_BU` của NB21.

**Quy tắc chọn đăng ký trước (D12):** NB23 dùng làm nền cho BU và reconciliation mô hình trung bình nào (`GBM_L4_mean` của NB21 hay `GBM_L4_kwh`) có BU với MASE48 ở L0 thấp hơn **trên SEL**.
'''))

CELLS.append(code(r'''
KWH_PARAMS = dict(CONFIG['xgb_params'], **CONFIG['xgb_params_kwh'])


def da_predict_and_write(model, grp, windows, model_name, path):
    origins = cal.loc[cal['window'].isin(windows), 'origin']
    lo, hi = origins.min(), origins.max() + pd.Timedelta(days=1)
    rows = feat.filter((F.col('grp') == grp) & (F.col('ds') > ntz(lo)) & (F.col('ds') <= ntz(hi)))
    write_forecasts(gbm_forecasts(model, rows, run_id, model_name), path, CONFIG['forecast_write_partitions'])


da_models = {}
for tag, end, windows in (('sel', CONFIG['selection_train_end'], ['SEL']), ('eval', CONFIG['evaluation_train_end'], ['EVAL'])):
    m = fit_required(da_train_rows('L4', end, CONFIG['da_kwh_fraction']), f'A2_fit_L4_kwh_{tag}', f'FIT_L4_KWH_{tag.upper()}',
                     CONFIG['expected_households'], KWH_PARAMS, weighted='weight_kwh', extra={'fraction': CONFIG['da_kwh_fraction']})
    da_models[tag] = m
    timed(f'A2_predict_{tag}', lambda: da_predict_and_write(m, 'L4', windows, 'GBM_L4_kwh', scratch / f'fc_{tag}_L4_kwh'))
save_model(da_models['eval'], out / 'models' / 'GBM_L4_kwh_eval')
shutil.rmtree(feat_path, ignore_errors=True)        # free /tmp before the intraday table
'''))

# ---------------------------------------------------------------- part B: intraday features
CELLS.append(md(r'''
## 3. B — Bảng đặc trưng intraday (Spark)

`intraday_wide` (harness) dựng **một dòng cho mỗi (chuỗi, origin nửa giờ o)** từ 01/07/2012 đến 28/02/2014. Dòng đó chứa đặc trưng phía origin và, cho từng `h = 1..4`, khe mục tiêu `ds_h`, `y_h` cùng đặc trưng phía mục tiêu. Mọi thứ đến từ một cửa sổ sắp theo `unique_id` (lag, lead, trung bình trượt), nên chỉ có một lần shuffle. `intraday_explode` trải mỗi dòng thành 4 dòng (một cho mỗi h) ngay khi train hoặc dự báo, nên bảng ghi xuống đĩa chỉ có khoảng 130 triệu dòng, không phải 520 triệu.

**Kiểm tra:**
- đủ dòng;
- **tương đương với bản pandas** `reference_intraday`, bản này chỉ nhận dữ liệu `ds ≤ o`. Phép so chạy trên 3 chuỗi × 5 origin, gồm các origin có lag rơi vào ngày bị che 19/01/2014 và một origin nằm trong ngày đó. Khớp nghĩa là không đặc trưng nào nhìn trước.
'''))

CELLS.append(code(r'''
id_path = scratch / 'features_intraday'
spark.sparkContext.setJobGroup('B1', 'intraday feature table')
iw = intraday_wide(spark, series, static, CONFIG['train_start'], last_target, CONFIG['input_min_present_share'])
iw = iw.withColumn('grp', F.when(F.col('level') == 4, F.lit('L4')).otherwise(F.lit('AGG')))
timed('B1_features', lambda: iw.repartition(CONFIG['feature_files'], 'grp', 'unique_id').write.mode('overwrite')
      .partitionBy('grp').option('compression', 'zstd').parquet(str(id_path)))
idw = spark.read.parquet(str(id_path))
ia = idw.groupBy('grp').agg(F.count('*').alias('rows'), F.countDistinct('unique_id').alias('series')).toPandas()
ID_ROWS = int(ia['rows'].sum())
require('ID_FEATURE_ROWS', ID_ROWS == len(dims) * n_slots and int(ia['series'].sum()) == len(dims), {'rows': ID_ROWS, 'expected': len(dims) * n_slots})
add_run('B1_features', query_seconds['B1_features'], len(dims), None, ID_ROWS)

ref_ids = ['Total', sorted(dims.loc[dims['level'] == 2, 'unique_id'])[0], sorted(dims.loc[dims['level'] == 4, 'unique_id'])[7]]
ref_os = [pd.Timestamp(o) for o in CONFIG['id_reference_origins']]
hist = (series.filter(F.col('unique_id').isin(ref_ids) & (F.col('ds') > ntz(min(ref_os) - pd.Timedelta(days=9))) & (F.col('ds') <= ntz(max(ref_os))))
        .select('unique_id', 'ds', 'y', 'n_meters', 'n_expected', 'is_masked', 'is_complete').toPandas())
got = (intraday_explode(idw.filter(F.col('unique_id').isin(ref_ids) & F.col('o').cast('string').isin([o.strftime('%Y-%m-%d %H:%M:%S') for o in ref_os])))
       .select('unique_id', 'o', 'origin', 'ds', 'h', *ID_DATA_FEATURES).toPandas())
norm_of = static.set_index('unique_id')['norm']
worst, compared, nan_mismatch = 0.0, 0, 0
for uid in ref_ids:
    g = hist[hist['unique_id'] == uid]
    for o in ref_os:
        ref = reference_intraday(g[g['ds'] <= o], o, float(norm_of[uid]), CONFIG['input_min_present_share'])
        gg = got[(got['unique_id'] == uid) & (got['o'] == o)].sort_values('h').reset_index(drop=True)
        if len(gg) != 4 or not (gg['ds'].to_numpy() == ref['ds'].to_numpy()).all() or not (gg['origin'] == o.normalize()).all():
            nan_mismatch += 1000
            continue
        for c in ID_DATA_FEATURES:
            a, b = gg[c].astype(float).to_numpy(), ref[c].astype(float).to_numpy()
            nan_mismatch += int((np.isnan(a) != np.isnan(b)).sum())
            if (~np.isnan(b)).any():
                worst = max(worst, float(np.nanmax(np.abs(a - b) / np.maximum(1.0, np.abs(b)))))
            compared += int((~np.isnan(b)).sum())
require('ID_FEATURES_MATCH_REFERENCE', nan_mismatch == 0 and worst < 1e-5 and compared > 0,
        {'values_compared': compared, 'nan_mismatch': nan_mismatch, 'max_rel_diff': worst})


def id_train_rows(grp, end, fraction, seed=CONFIG['sample_seed']):
    w = idw.filter((F.col('grp') == grp) & (F.col('o') <= ntz(end)))
    if fraction < 1.0:
        w = w.filter(F.abs(F.xxhash64('unique_id', 'o', F.lit(seed))) % 100000 < int(round(fraction * 100000)))
    t = intraday_explode(w).filter((F.col('ds') <= ntz(end)) & F.col('label').isNotNull())
    return assemble(t, ID_FEATURES)


def id_rows(grp, windows):
    """Every intraday origin of the window days (o = D 00:00 .. D 23:30), exploded to h = 1..4."""
    days = cal.loc[cal['window'].isin(windows), 'origin']
    lo, hi = days.min(), days.max() + pd.Timedelta(days=1)
    return intraday_explode(idw.filter((F.col('grp') == grp) & (F.col('o') >= ntz(lo)) & (F.col('o') < ntz(hi))))


ID_KEEP = ['unique_id', 'level', 'o', 'origin', 'ds', 'h', 'y', 'norm']


def id_predict(boosters, grp, windows, path):
    p = predict_boosters(id_rows(grp, windows), boosters, ID_FEATURES, ID_KEEP)
    for n in boosters:
        p = p.withColumn(f'yhat_{n}', (F.greatest(F.col(f'p_{n}'), F.lit(0.0)) * F.col('norm')).cast('float')).drop(f'p_{n}')
    p.join(cal_s.select('origin', 'window'), 'origin').write.mode('overwrite').partitionBy('window').option('compression', 'zstd').parquet(str(path))
    return spark.read.parquet(str(path))


def sel_mase(pred, name, view):
    ev = aggregate_eval(spark, intraday_eval_rows(pred.drop('window'), run_id, name, cal_s, f'yhat_{name}'), view).filter(F.col('h_bucket') == 'all')
    per = series_metrics(ev, dims)
    return float(per['mase48'].mean()), float(per['sae'].sum() / per['say'].sum())
'''))

CELLS.append(md(r'''
## 4. B — Đường cong dữ liệu và train các mô hình intraday

1. **Đường cong của `GBM_ID`** trên SEL: 3% → 10% số origin L4 (lấy mẫu tất định bằng `xxhash64(unique_id, o)`); mỗi điểm ghi MASE48 cấp hộ, thời gian train và đường train. Mức lớn nhất chạy được (`F_ID`) dùng cho các fit L4 còn lại.
2. **`GBM_ID_kwh`** (cấp hộ, mất mát bình phương theo kWh) ở `F_ID`, fit SEL và refit EVAL.
3. **`GBM_ID_agg`** (100 chuỗi L0–L3, 100% dữ liệu), fit SEL và refit EVAL.
'''))

CELLS.append(code(r'''
curve, best = [], None
for f in CONFIG['id_fractions']:
    df = id_train_rows('L4', CONFIG['selection_train_end'], f)
    model, path, train_s, errors = fit_any(df, f'B2_fit_ID_{f}', features=ID_FEATURES)
    point = {'fraction': f, 'train_path': path, 'train_s': round(train_s, 1), 'ok': model is not None, 'errors': errors}
    if model is not None:
        t1 = time.perf_counter()
        pred = id_predict({'GBM_ID': model}, 'L4', ['SEL'], scratch / f'id_curve_{f}')
        point['predict_s'] = round(time.perf_counter() - t1, 1)
        point['rows_train'] = int(df.count())
        point['mase48_L4_SEL'], point['nmae_L4_SEL'] = sel_mase(pred, 'GBM_ID', f'ev_id_{int(f * 1000)}')
        best = (f, model, path)
    curve.append(point)
    print(point)
    pd.DataFrame(curve).to_csv(out / 'tables' / 'id_data_fraction_curve.csv', index=False)
    add_run(f'B2_fit_ID_L4_f{f}', train_s, CONFIG['expected_households'], point.get('rows_train'), None, None,
            {'train_path': path, 'num_workers': NUM_WORKERS, 'errors': errors})
    if model is None:
        break
require('ID_CURVE_HAS_A_MODEL', best is not None, curve)
F_ID, id_sel_model, PATH_ID = best
train_paths['B2_fit_ID_sel'] = PATH_ID
check('ID_LARGEST_FRACTION_TRAINED', F_ID == max(CONFIG['id_fractions']), f'F_ID = {F_ID} ({PATH_ID})')
check('DISTRIBUTED_TRAINING', all(str(p).startswith('spark_xgb') for p in [PATH_ID] + list(train_paths.values())),
      train_paths)
display(pd.DataFrame(curve))

id_models = {'sel': {'GBM_ID': id_sel_model}, 'eval': {}}
id_models['eval']['GBM_ID'] = fit_required(id_train_rows('L4', CONFIG['evaluation_train_end'], F_ID), 'B3_refit_ID_eval', 'REFIT_ID_EVAL',
                                           CONFIG['expected_households'], features=ID_FEATURES, extra={'fraction': F_ID})
for tag, end in (('sel', CONFIG['selection_train_end']), ('eval', CONFIG['evaluation_train_end'])):
    id_models[tag]['GBM_ID_kwh'] = fit_required(id_train_rows('L4', end, F_ID), f'B3_fit_ID_kwh_{tag}', f'FIT_ID_KWH_{tag.upper()}',
                                                CONFIG['expected_households'], KWH_PARAMS, weighted='weight_kwh', features=ID_FEATURES,
                                                extra={'fraction': F_ID})
    id_models[tag]['GBM_ID_agg'] = fit_required(id_train_rows('AGG', end, 1.0), f'B3_fit_ID_agg_{tag}', f'FIT_ID_AGG_{tag.upper()}',
                                                len(dims) - CONFIG['expected_households'], features=ID_FEATURES)
for n, m in id_models['eval'].items():
    save_model(m, out / 'models' / f'{n}_eval')
print('Đường train:', train_paths)

imp = []
for name, m, feats in (('GBM_ID', id_models['eval']['GBM_ID'], ID_FEATURES), ('GBM_ID_agg', id_models['eval']['GBM_ID_agg'], ID_FEATURES),
                       ('GBM_L4_kwh', da_models['eval'], GBM_FEATURES)):
    gain = m.get_booster().get_score(importance_type='gain')
    tot = sum(gain.values()) or 1.0
    for key, v in gain.items():
        idx = int(key[1:]) if key.startswith('f') and key[1:].isdigit() else None
        imp.append({'model': name, 'feature': feats[idx] if idx is not None else key, 'gain_share': v / tot})
imp = pd.DataFrame(imp).sort_values(['model', 'gain_share'], ascending=[True, False])
imp.to_csv(out / 'tables' / 'feature_importance_gain.csv', index=False)
display(imp.groupby('model').head(8))
'''))

# ---------------------------------------------------------------- predictions, BU, stores
CELLS.append(md(r'''
## 5. Dự báo intraday, bottom-up và kho dự báo

- **L4:** một lượt `mapInPandas` dự báo cả `GBM_ID` và `GBM_ID_kwh` (mô hình SEL cho ngày SEL, mô hình EVAL cho ngày EVAL). Bảng tạm ở `/tmp`, không vào kho.
- **BU intraday:** tổng `GBM_ID_kwh` của các hộ lên feeder (L3), rồi từ feeder lên L2, L1, Total. Mỗi dòng phải cộng đúng `n_households` hộ.
- **L0–L3:** `GBM_ID_agg`.
- **Kho:** dự báo intraday L0–L3 của `GBM_ID_agg` và `GBM_ID_kwh_BU` (origin = nửa giờ `o`); `GBM_ID` cấp hộ **chỉ ở h = 1** (để NB22 so cặp với LSTM/gate V1 trên cùng khóa); cùng dự báo day-ahead `GBM_L4_kwh` và `GBM_L4_kwh_BU`.

**Kiểm tra:** đủ dòng, khóa không trùng, `ds = o + 30·h` và `info_max_ds = o` (không nhìn trước), không có dự báo âm hoặc rỗng.
'''))

CELLS.append(code(r'''
spark.sparkContext.setJobGroup('B4', 'intraday predictions')
B4_T0 = time.perf_counter()
pred_paths = {}
for tag, win in (('sel', 'SEL'), ('eval', 'EVAL')):
    m = id_models[tag]
    pred_paths[('L4', win)] = timed(f'B4_predict_L4_{win}', lambda: id_predict({'GBM_ID': m['GBM_ID'], 'GBM_ID_kwh': m['GBM_ID_kwh']}, 'L4', [win],
                                                                               scratch / f'id_pred_L4_{win}'))
    pred_paths[('AGG', win)] = timed(f'B4_predict_AGG_{win}', lambda: id_predict({'GBM_ID_agg': m['GBM_ID_agg']}, 'AGG', [win],
                                                                                 scratch / f'id_pred_AGG_{win}'))
pl4 = pred_paths[('L4', 'SEL')].unionByName(pred_paths[('L4', 'EVAL')])
pagg = pred_paths[('AGG', 'SEL')].unionByName(pred_paths[('AGG', 'EVAL')])
ID_L4_ROWS = pl4.count()
add_run('B4_predict', time.perf_counter() - B4_T0, len(dims), None, ID_L4_ROWS + pagg.count(), ID_L4_ROWS * 2)

# Bottom-up of the kWh model: households -> feeder, then feeder -> L2, L1, Total.
m3 = F.broadcast(spark.createDataFrame(hh[['l4_id', 'l3_id']].rename(columns={'l4_id': 'unique_id'})))
up = hh[['l3_id', 'l2_id', 'l1_id']].drop_duplicates()
m_up = F.broadcast(spark.createDataFrame(pd.concat(
    [pd.DataFrame({'l3_id': up['l3_id'], 'anc': up['l3_id'], 'anc_level': 3}),
     pd.DataFrame({'l3_id': up['l3_id'], 'anc': up['l2_id'], 'anc_level': 2}),
     pd.DataFrame({'l3_id': up['l3_id'], 'anc': up['l1_id'], 'anc_level': 1}),
     pd.DataFrame({'l3_id': up['l3_id'], 'anc': 'Total', 'anc_level': 0})], ignore_index=True)))
feeder = (pl4.filter(F.col('ds').isNotNull()).join(m3, 'unique_id').groupBy('l3_id', 'o', 'origin', 'window', 'ds', 'h')
          .agg(F.sum('yhat_GBM_ID_kwh').alias('yhat'), F.count('*').alias('n_children')))
bu_id = (feeder.join(m_up, 'l3_id').groupBy('anc', 'anc_level', 'o', 'origin', 'window', 'ds', 'h')
         .agg(F.sum('yhat').alias('yhat'), F.sum('n_children').alias('n_children'))
         .select(F.col('anc').alias('unique_id'), F.col('anc_level').alias('level'), 'o', 'origin', 'window', 'ds', 'h', 'yhat', 'n_children'))
act = series.filter((F.col('level') <= 3) & (F.col('ds') > ntz(first_origin))).select('unique_id', 'ds', 'y')
bu_path = scratch / 'id_bu'
timed('B4_bu', lambda: bu_id.join(act, ['unique_id', 'ds'], 'left').write.mode('overwrite').parquet(str(bu_path)))
bu_id = spark.read.parquet(str(bu_path))
nh = F.broadcast(spark.createDataFrame(dims[['unique_id', 'n_households']]))
bu_bad = bu_id.join(nh, 'unique_id').filter(F.col('n_children') != F.col('n_households')).count()
require('ID_BU_SUMS_ALL_CHILDREN', bu_bad == 0, bu_bad)

# Forecast store: intraday L0-L3 (GBM_ID_agg, GBM_ID_kwh_BU) + day-ahead GBM_L4_kwh and its BU.
def id_store_rows(df, name, ycol):
    return df.filter(F.col('ds').isNotNull()).select(
        F.lit(run_id).alias('run_id'), F.lit('intraday').alias('horizon_type'), F.lit(name).alias('model'), F.lit('base').alias('reconciler'),
        F.col('level').cast('tinyint').alias('level'), 'unique_id', F.col('o').alias('origin'), 'ds', F.col('h').cast('smallint').alias('h'),
        F.col(ycol).cast('float').alias('yhat'), *[F.lit(None).cast('float').alias(c) for c in ('lo80', 'hi80', 'lo95', 'hi95')],
        F.lit(None).cast('string').alias('interval_method'), F.lit('ok').alias('status'), F.col('o').alias('info_max_ds'),
        F.lit(False).alias('inputs_rescaled'), F.date_format('o', 'yyyy-MM').alias('origin_month'))


read = lambda p: spark.read.parquet(str(p)).select(*FORECAST_COLUMNS)
da_l4 = read(scratch / 'fc_sel_L4_kwh').unionByName(read(scratch / 'fc_eval_L4_kwh'))
da_bu = bottom_up(spark, da_l4, hh, 'GBM_L4_kwh_BU')
da_bad = da_bu.join(nh, 'unique_id').filter(F.col('n_children') != F.col('n_households')).count()
require('DA_BU_SUMS_ALL_CHILDREN', da_bad == 0, da_bad)
fc_path = store / 'forecasts'
B5_T0 = time.perf_counter()
timed('B5_write_store', lambda: write_forecasts(
    id_store_rows(pagg, 'GBM_ID_agg', 'yhat_GBM_ID_agg').unionByName(id_store_rows(bu_id, 'GBM_ID_kwh_BU', 'yhat'))
    .unionByName(id_store_rows(pl4.filter(F.col('h') == 1), 'GBM_ID', 'yhat_GBM_ID'))
    .unionByName(da_l4).unionByName(da_bu.select(*FORECAST_COLUMNS)), fc_path, CONFIG['forecast_write_partitions']))
fcs = spark.read.parquet(str(fc_path))
audit = fcs.groupBy('horizon_type', 'model', 'level').agg(
    F.count('*').alias('rows'), F.countDistinct('unique_id').alias('series'),
    F.sum((F.col('info_max_ds') != F.col('origin')).cast('long')).alias('lookahead'),
    F.sum((F.col('ds') != F.expr('timestampadd(MINUTE, 30 * h, origin)')).cast('long')).alias('bad_ds'),
    F.sum(F.col('yhat').isNull().cast('long')).alias('null_yhat'), F.min('yhat').alias('min_yhat')).toPandas()
display(audit.sort_values(['horizon_type', 'model', 'level']))
audit.to_csv(out / 'tables' / 'forecast_audit.csv', index=False)
n_by_level = dims.groupby('level').size()
n_l4, n_agg = int(n_by_level[4]), int(n_by_level.loc[:3].sum())
tail = int(pagg.filter(F.col('ds').isNull()).count())          # targets after the last data slot (end of Feb 27, h > 0)
tail_l4_h1 = int(pl4.filter((F.col('h') == 1) & F.col('ds').isNull()).count())
expected = {('dayahead', 'GBM_L4_kwh'): n_l4 * len(cal) * 48, ('dayahead', 'GBM_L4_kwh_BU'): n_agg * len(cal) * 48,
            ('intraday', 'GBM_ID_agg'): n_agg * len(cal) * 48 * 4 - tail, ('intraday', 'GBM_ID_kwh_BU'): n_agg * len(cal) * 48 * 4 - tail,
            ('intraday', 'GBM_ID'): n_l4 * len(cal) * 48 - tail_l4_h1}
got_rows = {k: int(v) for k, v in audit.groupby(['horizon_type', 'model'])['rows'].sum().items()}
require('FORECAST_ROWS', got_rows == expected, {'got': got_rows, 'expected': expected, 'tail_without_data': tail})
dups = fcs.groupBy('horizon_type', 'model', 'unique_id', 'origin', 'h').count().filter('count > 1').count()
require('FORECAST_KEY_UNIQUE', dups == 0, dups)
require('NO_LOOKAHEAD', int(audit[['lookahead', 'bad_ds']].to_numpy().sum()) == 0, audit[['lookahead', 'bad_ds']].sum().to_dict())
l4_bad = pl4.filter(F.col('ds').isNotNull() & (F.col('ds') != F.expr('timestampadd(MINUTE, 30 * h, o)'))).count()
require('ID_L4_TARGETS_AFTER_ORIGIN', l4_bad == 0, l4_bad)
check('NO_NULL_OR_NEGATIVE', int(audit['null_yhat'].sum()) == 0 and float(audit['min_yhat'].min()) >= 0,
      {'null': int(audit['null_yhat'].sum()), 'min_yhat': float(audit['min_yhat'].min())})
FC_ROWS = sum(got_rows.values())
add_run('B5_store', time.perf_counter() - B5_T0, len(dims), None, FC_ROWS)
'''))

# ---------------------------------------------------------------- scoring
CELLS.append(md(r'''
## 6. Chấm điểm, so với baseline, NB21 và quy tắc chọn BU

- **Day-ahead:** `scored_rows` trên kho, như NB21.
- **Intraday:** dòng dự báo đã mang `y`, đi thẳng vào `aggregate_eval`. Một dòng `eval` là một chuỗi × ngày origin × h, giống baseline intraday của NB19.

`eval` của NB21b được hợp với `eval` của NB19 (mọi horizon) và, nếu được gắn, `eval` day-ahead của NB21. **Sai số trung bình** `y − ŷ` theo % tải được tính cho mọi mô hình GBM của notebook này: số dương nghĩa là dự báo thấp, số âm là dự báo cao.
'''))

CELLS.append(code(r'''
eval_path = store / 'eval'
spark.sparkContext.setJobGroup('C1', 'metrics')
da_rows = scored_rows(fcs.filter(F.col('horizon_type') == 'dayahead'), series, cal, cal_s, CONFIG['windows'])
id_rows_all = (intraday_eval_rows(pl4.drop('window'), run_id, 'GBM_ID', cal_s, 'yhat_GBM_ID')
               .unionByName(intraday_eval_rows(pl4.drop('window'), run_id, 'GBM_ID_kwh', cal_s, 'yhat_GBM_ID_kwh'))
               .unionByName(intraday_eval_rows(pagg.drop('window'), run_id, 'GBM_ID_agg', cal_s, 'yhat_GBM_ID_agg'))
               .unionByName(intraday_eval_rows(bu_id.drop('window'), run_id, 'GBM_ID_kwh_BU', cal_s, 'yhat')))
ev = aggregate_eval(spark, da_rows.select(*id_rows_all.columns).unionByName(id_rows_all), 'eval_21b')
timed('C1_metrics', lambda: write_eval(ev, eval_path, CONFIG['eval_write_partitions']))
ev21b = spark.read.parquet(str(eval_path))
evs = ev21b.unionByName(spark.read.parquet(str(store19 / 'eval')).select(*ev21b.columns))
if store21 is not None:
    evs = evs.unionByName(spark.read.parquet(str(store21 / 'eval')).filter(F.col('horizon_type') == 'dayahead').select(*ev21b.columns))
ev_counts = ev21b.groupBy('horizon_type', 'model').agg(F.count('*').alias('rows'),
                                                       F.sum(F.when(F.col('h_bucket') == 'all', F.col('n_missing_fc'))).alias('missing_all')).toPandas()
exp_rows = {('dayahead', 'GBM_L4_kwh'): n_l4 * len(cal) * 5, ('dayahead', 'GBM_L4_kwh_BU'): n_agg * len(cal) * 5,
            ('intraday', 'GBM_ID'): n_l4 * len(cal) * 5, ('intraday', 'GBM_ID_kwh'): n_l4 * len(cal) * 5,
            ('intraday', 'GBM_ID_agg'): n_agg * len(cal) * 5, ('intraday', 'GBM_ID_kwh_BU'): n_agg * len(cal) * 5}
got_ev = {(r.horizon_type, r.model): int(r.rows) for r in ev_counts.itertuples()}
require('EVAL_ROWS', got_ev == exp_rows, {'got': got_ev, 'expected': exp_rows})
require('NO_MISSING_FORECASTS', int(ev_counts['missing_all'].sum()) == 0, ev_counts.to_dict('records'))

per = timed('C1_series_metrics', lambda: series_metrics(evs, dims))
per.to_parquet(store / 'eval_series.parquet', index=False)
wide = level_metrics(per)
to_long(wide).to_parquet(store / 'eval_level.parquet', index=False)
wide.to_csv(out / 'tables' / 'eval_level_wide.csv', index=False)

# Recompute the Total intraday MAE of GBM_ID_agg in pandas from the stored forecasts.
tf = fcs.filter((F.col('horizon_type') == 'intraday') & (F.col('unique_id') == 'Total') & (F.col('model') == 'GBM_ID_agg')).select('origin', 'ds', 'yhat').toPandas()
ty = series.filter((F.col('unique_id') == 'Total') & (F.col('ds') > ntz(first_origin))).select('ds', 'y').toPandas()
tf = tf.merge(ty, on='ds', how='left')
tf['day'] = tf['origin'].dt.normalize()
tf = tf.merge(cal[['origin', 'window']].rename(columns={'origin': 'day'}), on='day')
tf = tf[tf['y'].notna()]
mae_pd = (tf['y'] - tf['yhat'].astype(float)).abs().groupby(tf['window']).mean()
sp = per[(per['model'] == 'GBM_ID_agg') & (per['unique_id'] == 'Total') & (per['h_bucket'] == 'all')].set_index('window')['mae']
rel = float(((mae_pd - sp).abs() / mae_pd).max())
check('METRICS_RECOMPUTE_TOTAL_ID', rel < 1e-9, {'pandas': mae_pd.to_dict(), 'store': sp.to_dict(), 'max_rel_err': rel})

me = (da_rows.select(*id_rows_all.columns).unionByName(id_rows_all)
      .filter(F.col('y').isNotNull() & F.col('yhat').isNotNull())
      .groupBy('horizon_type', 'model', 'window', 'level').agg(F.sum(F.col('y') - F.col('yhat')).alias('sum_err'), F.sum(F.abs('y')).alias('say'))
      .toPandas())
me['mean_error_pct_of_load'] = me['sum_err'] / me['say'] * 100
me.to_csv(out / 'tables' / 'gbm_mean_error_by_level.csv', index=False)
print('Sai số trung bình (y − ŷ), % tải:')
display(me.pivot_table(index='level', columns=['horizon_type', 'window', 'model'], values='mean_error_pct_of_load').round(2))

allw = wide[wide['h_bucket'] == 'all']
tables = {}
for hz, models in (('dayahead', ['SN48', 'SN336', 'SWA7', 'GBM_agg', 'GBM_L4', 'GBM_L4_BU', 'GBM_L4_kwh', 'GBM_L4_kwh_BU']),
                   ('intraday', ['Persistence', 'SN48', 'GBM_ID', 'GBM_ID_kwh', 'GBM_ID_agg', 'GBM_ID_kwh_BU'])):
    sub = allw[allw['horizon_type'] == hz]
    cols = [m for m in models if m in set(sub['model'])]
    for metric in ['MASE48', 'nMAE', 'Skill_MAE_vs_SN48']:
        t = sub.pivot_table(index='level', columns=['window', 'model'], values=metric).reindex(columns=cols, level=1).round(4)
        print(hz, metric); display(t)
        t.to_csv(out / 'tables' / f'{hz}_{metric.lower()}_by_level.csv')
        tables[(hz, metric)] = t
best = allw.sort_values('MASE48').groupby(['horizon_type', 'window', 'level']).head(1)[
    ['horizon_type', 'window', 'level', 'model', 'MASE48', 'Skill_MAE_vs_SN48']].sort_values(['horizon_type', 'window', 'level'])
display(best)
best.to_csv(out / 'tables' / 'best_by_level.csv', index=False)
byh = wide[(wide['horizon_type'] == 'intraday') & (wide['h_bucket'] != 'all')]
byh[['model', 'window', 'level', 'h_bucket', 'MASE48', 'nMAE']].to_csv(out / 'tables' / 'intraday_by_h.csv', index=False)

# D12 selection rule (SEL only): which mean model feeds BU / reconciliation in NB23.
sel0 = allw[(allw['horizon_type'] == 'dayahead') & (allw['window'] == 'SEL') & (allw['level'] == 0)].set_index('model')['MASE48']
cands = {m: float(sel0[m]) for m in ('GBM_L4_BU', 'GBM_L4_kwh_BU') if m in sel0.index}
BU_CHOICE = min(cands, key=cands.get) if cands else 'GBM_L4_kwh_BU'
check('BU_MEAN_MODEL_CHOSEN_ON_SEL', bool(cands), {'SEL_L0_MASE48': cands, 'chosen': BU_CHOICE}, skip=len(cands) < 2)
add_run('C1_metrics', query_seconds['C1_metrics'], len(dims), None, int(ev_counts['rows'].sum()))
'''))

# ---------------------------------------------------------------- figures
CELLS.append(md(r'''
## 7. Hình

- **G1:** MASE48 intraday theo cấp, SEL và EVAL.
- **G2:** MASE48 intraday theo h (1–4) ở L0 và L4, EVAL.
- **G3:** day-ahead: MASE48 theo cấp của BU cũ (NB21), BU theo kWh, GBM_agg và SWA7; kèm sai số trung bình của BU theo kWh.
- **G4:** đặc trưng quan trọng (gain) của GBM_ID và GBM_ID_agg.
'''))

CELLS.append(code(r'''
LEVEL_NAMES = ['L0 Tổng', 'L1 Tariff', 'L2 Tariff×ACORN', 'L3 Pseudo-feeder', 'L4 Hộ']
ID_ALL = [m for m in ['Persistence', 'SN48', 'GBM_ID', 'GBM_ID_kwh', 'GBM_ID_agg', 'GBM_ID_kwh_BU'] if m in set(allw['model'])]
ida = allw[allw['horizon_type'] == 'intraday']
fig, axes = plt.subplots(1, 2, figsize=(10.5, 3.8), sharey=True, sharex=True)
for ax, win in zip(axes, ['SEL', 'EVAL']):
    for j, m in enumerate(ID_ALL):
        g = ida[(ida['window'] == win) & (ida['model'] == m)].set_index('level').reindex(range(5))
        ax.scatter(g['MASE48'], np.arange(5) + (j - (len(ID_ALL) - 1) / 2) * 0.12, s=30, color=MODEL_COLORS.get(m, INK2), label=m,
                   zorder=3, edgecolor='white', linewidth=0.8, marker='o' if m not in ('GBM_ID_kwh', 'GBM_ID_kwh_BU') else 's')
    ax.set_yticks(range(5), LEVEL_NAMES); ax.invert_yaxis()
    ax.set_xlabel('MASE48 (trung bình các chuỗi của cấp)')
    ax.set_title(f'G1 — Intraday h = 1..4, {win}', loc='left', fontsize=10)
fig.tight_layout()
h_, l_ = axes[0].get_legend_handles_labels()
fig.legend(h_, l_, loc='upper center', ncol=len(ID_ALL), frameon=False, bbox_to_anchor=(0.5, 1.08), fontsize=8.5)
fig.savefig(out / 'figures' / 'G1_intraday_mase_by_level.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

fig, axes = plt.subplots(1, 2, figsize=(10.5, 3.2))
for ax, lvl in zip(axes, [0, 4]):
    g = byh[(byh['window'] == 'EVAL') & (byh['level'] == lvl)]
    for m in ID_ALL:
        gm = g[g['model'] == m].sort_values('h_bucket')
        if len(gm):
            ax.plot(gm['h_bucket'].astype(int), gm['MASE48'], marker='o', lw=2, color=MODEL_COLORS.get(m, INK2), label=m)
    ax.set_xticks([1, 2, 3, 4]); ax.set_xlabel('h (nửa giờ sau origin)'); ax.set_ylabel('MASE48, EVAL')
    ax.set_title(f'G2 — Intraday theo h, {LEVEL_NAMES[lvl]}', loc='left', fontsize=10)
axes[0].legend(frameon=False, fontsize=8.5)
fig.tight_layout()
fig.savefig(out / 'figures' / 'G2_intraday_by_h.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

da = allw[allw['horizon_type'] == 'dayahead']
DA_SHOW = [m for m in ['SWA7', 'GBM_agg', 'GBM_L4_BU', 'GBM_L4_kwh_BU'] if m in set(da['model'])]
fig, axes = plt.subplots(1, 2, figsize=(10.5, 3.4))
for j, m in enumerate(DA_SHOW):
    g = da[(da['window'] == 'EVAL') & (da['model'] == m)].set_index('level').reindex(range(4))
    axes[0].scatter(g['MASE48'], np.arange(4) + (j - (len(DA_SHOW) - 1) / 2) * 0.15, s=34, color=MODEL_COLORS.get(m, INK2), label=m,
                    zorder=3, edgecolor='white', linewidth=0.8)
axes[0].set_yticks(range(4), LEVEL_NAMES[:4]); axes[0].invert_yaxis(); axes[0].set_xlabel('MASE48, EVAL')
axes[0].set_title('G3a — Day-ahead L0–L3: BU cũ và BU theo kWh', loc='left', fontsize=10); axes[0].legend(frameon=False, fontsize=8.5)
mk = me[(me['horizon_type'] == 'dayahead') & (me['model'] == 'GBM_L4_kwh_BU')].pivot_table(index='level', columns='window', values='mean_error_pct_of_load')
for k, win in enumerate(['SEL', 'EVAL']):
    if win in mk:
        axes[1].bar(np.arange(len(mk)) + (k - 0.5) * 0.35, mk[win], width=0.35, color=['#7a7a7a', '#1f2328'][k], label=win)
axes[1].axhline(0, color=INK2, lw=0.8)
axes[1].set_xticks(range(len(mk)), [LEVEL_NAMES[i] for i in mk.index], fontsize=8.5); axes[1].set_ylabel('y − ŷ, % tải')
axes[1].set_title('G3b — Sai số trung bình của GBM_L4_kwh_BU', loc='left', fontsize=10); axes[1].legend(frameon=False, fontsize=8.5)
fig.tight_layout()
fig.savefig(out / 'figures' / 'G3_dayahead_bu_kwh.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

fig, axes = plt.subplots(1, 2, figsize=(10.5, 3.8))
for ax, name in zip(axes, ['GBM_ID', 'GBM_ID_agg']):
    g = imp[imp['model'] == name].head(12).iloc[::-1]
    ax.barh(g['feature'], g['gain_share'] * 100, color=MODEL_COLORS[name], height=0.6)
    ax.set_xlabel('Tỷ trọng gain (%)'); ax.set_title(f'G4 — Đặc trưng quan trọng, {name}', loc='left', fontsize=10)
fig.tight_layout()
fig.savefig(out / 'figures' / 'G4_feature_importance.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)
'''))

# ---------------------------------------------------------------- package
CELLS.append(md(r'''
## 8. Bảng `runs`, manifest và ZIP

`STORE/` chứa dự báo intraday L0–L3, dự báo day-ahead của `GBM_L4_kwh` và BU của nó, cùng `eval`. NB23 đọc STORE của NB19, NB20, NB21 và NB21b.
'''))

CELLS.append(code(r'''
runs = pd.DataFrame(runs_rows)
runs.to_parquet(store / 'runs.parquet', index=False)
display(runs[['job', 'wall_s', 'n_rows_in', 'n_rows_out', 'forecasts_per_s']])
files = []
for p in sorted(store.rglob('*')):
    if p.is_file() and not p.name.startswith(('.', '_')):
        files.append({'path': p.relative_to(store).as_posix(), 'bytes': p.stat().st_size, 'sha256': sha256(p)})
manifest = {'run_id': run_id, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
            'build_commit': CONFIG['build_commit'], 'protocol_sha256': CONFIG['protocol_sha256'], 'harness_sha256': CONFIG['harness_sha256'],
            'input_data_manifest_sha256': DATA_HASH, 'input_store19_manifest_sha256': m19['store_files_manifest_sha256'],
            'input_store21_manifest_sha256': m21['store_files_manifest_sha256'] if m21 else None,
            'num_workers': NUM_WORKERS, 'train_paths': train_paths, 'id_fraction_used': F_ID, 'da_kwh_fraction': CONFIG['da_kwh_fraction'],
            'bu_mean_model_chosen_on_sel': BU_CHOICE, 'xgb_params': CONFIG['xgb_params'], 'id_features': ID_FEATURES,
            'forecast_rows': FC_ROWS, 'files': files}
manifest['store_files_manifest_sha256'] = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()
(store / 'STORE_MANIFEST.json').write_text(json.dumps(manifest, indent=2, default=str), encoding='utf-8')
summary = {'run_id': run_id, 'notebook': '21b_gbm_intraday_kwh_cpu.ipynb', 'checks': checks, 'query_seconds': query_seconds,
           'num_workers': NUM_WORKERS, 'train_paths': train_paths, 'pilot': pilot_log, 'oom_shield': OOM_SHIELD_LOG,
           'id_fraction_curve': curve, 'id_fraction_used': F_ID, 'bu_mean_model_chosen_on_sel': BU_CHOICE, 'forecast_rows': FC_ROWS,
           'store_files_manifest_sha256': manifest['store_files_manifest_sha256'], 'store_bytes': sum(f['bytes'] for f in files),
           'headline': allw[['horizon_type', 'model', 'window', 'level', 'MASE48', 'nMAE', 'Skill_MAE_vs_SN48', 'n_origins']].to_dict('records')}
(out / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
(out / 'config.json').write_text(json.dumps(CONFIG, ensure_ascii=False, indent=2), encoding='utf-8')
pd.DataFrame(checks).to_csv(out / 'checks.csv', index=False)
archive = out.with_name(run_id + '_EVIDENCE.zip')
small = {'STORE_MANIFEST.json', 'eval_level.parquet', 'eval_series.parquet', 'origins.parquet', 'runs.parquet'}
with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as bundle:
    for p in sorted(out.rglob('*')):
        rel = p.relative_to(out)
        if p.is_file() and rel.parts[0] != 'models' and (rel.parts[0] != 'STORE' or (len(rel.parts) == 2 and rel.name in small)):
            bundle.write(p, run_id + '/' + rel.as_posix())
spark.stop()
shutil.rmtree(scratch, ignore_errors=True)
print(pd.DataFrame(checks)['status'].value_counts().to_dict(), '| STORE:', round(summary['store_bytes'] / 1e9, 2), 'GB |',
      {k: round(v / 60, 1) for k, v in query_seconds.items()}, 'phút')
display(FileLink(str(archive)))
'''))

notebook = {'cells': CELLS,
            'metadata': {'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'},
                         'language_info': {'name': 'python'}},
            'nbformat': 4, 'nbformat_minor': 5}
for i, cell in enumerate(notebook['cells']):
    cell['id'] = f'nb21b-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol commit', PROTOCOL_COMMIT, '| build commit', BUILD_COMMIT, '| harness', HARNESS_SHA256[:12])
