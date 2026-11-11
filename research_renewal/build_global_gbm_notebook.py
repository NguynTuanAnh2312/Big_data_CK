"""Build 21_global_gbm_spark_cpu.ipynb (V2 forecast factory, phase 2: global gradient boosting, day-ahead)."""

import hashlib
import json
import pprint
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '21_global_gbm_spark_cpu.ipynb'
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
# NB21 — GBM toàn cục bằng SparkXGB, day-ahead (chỉ CPU)

Notebook **Pha 2** của nhà máy dự báo V2 (`Thiết kế hệ thống dự báo.md`, mục 3.4 và 5). Đây là họ mô hình **toàn cục**: một mô hình học chung cho mọi chuỗi, train phân tán bằng `xgboost.spark.SparkXGBRegressor`, trái với NB20 (một mô hình cho mỗi chuỗi).

| Mô hình | Train trên | Dự báo |
|---|---|---|
| **GBM_L4** | 4.367 hộ, mất mát MAE (dự báo **trung vị**) | L4 |
| **GBM_L4_mean** | như trên, mất mát bình phương (dự báo **trung bình**) | L4 |
| **GBM_agg** | 100 chuỗi L0–L3, MAE | L0–L3 |
| **GBM_L4_BU** | — | L0–L3 = tổng dự báo **GBM_L4_mean** của các hộ con (bottom-up) |
| **GBM_L4_BU_med** | — | L0–L3 = tổng dự báo GBM_L4 (trung vị): minh họa độ lệch khi cộng trung vị |

**Vì sao cần hai mô hình L4.** Với MAE, dự báo tối ưu là trung vị. Tải hộ lệch phải, nên trung vị thấp hơn trung bình, và tổng của 4.367 trung vị thấp hơn tổng thực tế một cách hệ thống. Bottom-up (và reconciliation ở NB23) cần dự báo trung bình. Vì vậy L4 dùng mô hình MAE cho chính cấp hộ, và mô hình bình phương làm nền cho BU.

### Đặc trưng (mọi giá trị dữ liệu đọc tại `ds ≤ origin = D 00:00`)

| Nhóm | Đặc trưng |
|---|---|
| Lag | cùng khe 1…7 ngày trước (`lag1`…`lag7`) |
| Thống kê | trung bình và độ lệch chuẩn của 7 lag; trung bình và max ngày D−1; trung bình 7 ngày D−7…D−1 |
| Lịch (giờ London của `ts_start`) | khe, thứ, cuối tuần, ngày lễ England, 24/12–01/01, h |
| Tĩnh | cấp, log số hộ, tariff, nhóm ACORN, tải trung bình / s48 |

Mọi giá trị tải được **chia cho tải trung bình của chuỗi** (`norm`, đo trên cửa sổ thang đo 03–08/2013), nên mọi chuỗi, từ hộ đến Total, đều xoay quanh 1, và một mô hình dùng chung được quy luật. Mục tiêu là `y / norm`. Mô hình MAE có trọng số `norm / s48`, nên hàm mất mát bằng đúng `|y − ŷ| / s48`, tức tử số của MASE48. Dự báo = `max(0, ŷ) · norm`.

### Train, chọn và đánh giá (thiết kế mục 5)

1. **Pilot `num_workers`:** thử 4 → 2 → 1 worker trên 2% dữ liệu, mỗi lần tối đa 20 phút. Treo (barrier) hoặc lỗi thì lùi xuống mức tiếp theo.
   Mỗi lần fit sau đó được thử SparkXGB hai lần. Nếu vẫn hỏng, notebook chuyển sang **dự phòng của thiết kế (mục 9)**: XGBoost một máy, đọc Parquet theo lô vào `QuantileDMatrix`. Dự báo khi đó vẫn chạy phân tán trên Spark. Đường train của từng mô hình được ghi lại và kiểm tra `DISTRIBUTED_TRAINING` báo rõ.
2. **Đường cong dữ liệu (fit chọn mô hình, train đến 31/08/2013, chấm trên SEL):** 10% → 30% → 100% số dòng L4. Hết RAM hoặc quá giờ thì dừng ở mức lớn nhất chạy được.
3. **Refit đánh giá:** cùng siêu tham số, cùng tỷ lệ dữ liệu, train đến 31/10/2013, chấm trên EVAL.

Siêu tham số **cố định, không tune** (D11): 300 cây, sâu 8, learning rate 0,1, `min_child_weight` 100, subsample và colsample 0,8, `max_bin` 256.

### Chạy trên Kaggle

Gắn các input:

- `v2-hierarchy-data` (DATA NB18);
- output NB19 (bắt buộc);
- output NB20 (tùy chọn, để so cùng bảng).

Chỉ cần CPU, nên bật Internet. Bảng đặc trưng trung gian (khoảng 130 triệu dòng) và thư mục shuffle của Spark nằm ở `/tmp`, không chiếm 20 GB của `/kaggle/working`. Thời gian dự kiến 2,5–4 giờ, tùy mức dữ liệu train được.
'''))

CELLS.append(code(r'''
import importlib.util, subprocess, sys
for package, spec in [('pyspark', 'pyspark==4.0.4'), ('pyarrow', 'pyarrow'), ('pandas', 'pandas'), ('scipy', 'scipy'),
                      ('matplotlib', 'matplotlib'), ('IPython', 'IPython'), ('xgboost', 'xgboost'), ('sklearn', 'scikit-learn')]:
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
    'scratch_root': '/tmp',                     # bảng đặc trưng + shuffle; lớn, không phải sản phẩm
    'data_root': '',
    'store19_root': '',
    'store20_root': '',                         # tùy chọn
    'verify_input_hashes': True,
    'expected_data_manifest_sha256': %r,
    'expected_series': 4467,
    'expected_households': 4367,
    'spark_master': 'local[4]',
    'cores': 4,
    'driver_memory': '8g',                      # run 1: JVM 10g + 4 SparkXGB workers vượt RAM Kaggle
    'shuffle_partitions': 64,
    'feature_files': 64,
    'forecast_write_partitions': 16,
    'eval_write_partitions': 8,
    'windows': ['SEL', 'EVAL'],
    'train_start': '2012-07-01 00:00',          # gbm_training trong protocol
    'selection_train_end': '2013-09-01 00:00',  # nhãn cuối của ngày 31/08/2013
    'evaluation_train_end': '2013-11-01 00:00', # nhãn cuối của ngày 31/10/2013
    'input_min_present_share': 0.95,
    'num_workers_try': [4, 2, 1],
    'pilot_fraction': 0.02,
    'pilot_timeout_s': 1200,
    'fractions': [0.1, 0.3, 1.0],
    'fit_timeout_s': 3 * 3600,
    'spark_max_rows_without_shield': 90_000_000,   # run 1: 86 triệu dòng train được bằng SparkXGB 4 worker, ~98 triệu thì hết RAM
    'xgb_params': {'n_estimators': 300, 'max_depth': 8, 'learning_rate': 0.1, 'min_child_weight': 100, 'subsample': 0.8,
                   'colsample_bytree': 0.8, 'max_bin': 256, 'reg_lambda': 1.0, 'objective': 'reg:absoluteerror',
                   'tree_method': 'hist', 'random_state': 20131101},
    'xgb_params_mean': {'objective': 'reg:squarederror'},   # các tham số khác giống xgb_params; không trọng số
    'sample_seed': 20131101,
    'masked_origin': '2014-01-19',
    'reference_origins': ['2013-09-01', '2013-11-15', '2014-01-20', '2014-01-26'],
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

run_id = 'V2_21_GBM_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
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
    pd.DataFrame(checks).to_csv(out / 'checks.csv', index=False)          # survives a crash later on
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
        real = c[c['check'] != 'FULL_CALENDAR'] if label == 'STORE20' else c
        require(label + '_RUN_ALL_PASS', (real['status'] == 'PASS').all(), c['status'].value_counts().to_dict())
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
store20 = Path(CONFIG['store20_root']) if CONFIG['store20_root'] else None
if store20 is None:
    hits = find_manifests('STORE_MANIFEST.json', same_data('V2_20_'), 'eval')
    store20 = hits[-1] if hits else None
print('DATA NB18 :', data_root, '\nSTORE NB19:', store19, '\nSTORE NB20:', store20)
verify(data_root, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', 'DATA', DATA_HASH)
m19 = verify(store19, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', 'STORE19')
m20 = verify(store20, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', 'STORE20') if store20 else None
if store20 is None:
    check('STORE20_FOUND', True, 'không gắn output NB20: chỉ so với baseline NB19', skip=True)

spark = (SparkSession.builder.master(CONFIG['spark_master']).appName('NB21_global_gbm')
         .config('spark.driver.memory', CONFIG['driver_memory'])
         .config('spark.driver.maxResultSize', '4g')
         .config('spark.sql.shuffle.partitions', str(CONFIG['shuffle_partitions']))
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.sql.sources.partitionOverwriteMode', 'dynamic')
         .config('spark.sql.sources.partitionColumnTypeInference.enabled', 'false')
         .config('spark.sql.autoBroadcastJoinThreshold', str(64 * 1024 * 1024))
         .config('spark.python.worker.reuse', 'false')     # a reused worker timed out inside a barrier stage in testing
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
sel_end = cal.loc[cal['window'] == 'SEL', 'origin'].max() + pd.Timedelta(days=1)
check('TRAIN_BEFORE_SCORE', pd.Timestamp(CONFIG['selection_train_end']) <= first_origin
      and pd.Timestamp(CONFIG['evaluation_train_end']) <= cal.loc[cal['window'] == 'EVAL', 'origin'].min(),
      {'selection_train_end': CONFIG['selection_train_end'], 'first_SEL_origin': str(first_origin),
       'evaluation_train_end': CONFIG['evaluation_train_end'], 'first_EVAL_origin': str(cal.loc[cal['window'] == 'EVAL', 'origin'].min())})
try:
    import holidays as _hol
    pkg = sorted(str(d) for d in _hol.country_holidays('GB', subdiv='ENG', years=[2012, 2013, 2014]) if '2012-07-01' <= str(d) <= '2014-02-28')
    check('HOLIDAYS_MATCH_PACKAGE', pkg == ENGLAND_BANK_HOLIDAYS, pkg)
except ImportError:
    check('HOLIDAYS_MATCH_PACKAGE', True, 'gói holidays không có', skip=True)

INK, INK2, GRID = '#1f2328', '#59636e', '#e6e8eb'
LEVEL_COLORS = ['#2a78d6', '#eb6834', '#2f9e6e', '#8a5cd1', '#59636e']
MODEL_COLORS = {'SN48': '#2a78d6', 'SN336': '#eb6834', 'SWA7': '#2f9e6e', 'AutoETS_ZZA': '#8a5cd1', 'AutoTheta': '#c2408a',
                'GBM_L4': '#1f2328', 'GBM_L4_mean': '#4d4d4d', 'GBM_agg': '#d4a017', 'GBM_L4_BU': '#7a7a7a', 'GBM_L4_BU_med': '#b3b3b3'}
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

# ---------------------------------------------------------------- J7 features
CELLS.append(md(r'''
## 1. J7 — Bảng đặc trưng day-ahead (Spark)

`dayahead_features` (trong harness) dựng một dòng cho mỗi (chuỗi, khe mục tiêu) từ 01/07/2012 đến 28/02/2014:

- **lag** bằng `lag(x/s48, 48·k)` trên cửa sổ theo `unique_id` (một shuffle);
- **thống kê ngày** bằng một `groupBy(unique_id, day)` rồi cửa sổ theo ngày; bảng ngày (khoảng 2,7 triệu dòng) được `broadcast` khi join lại, nên bảng lớn không bị shuffle lần hai;
- **lịch** tính theo giờ London; đặc trưng **tĩnh** là bảng nhỏ được broadcast.

Bảng được ghi ra `/tmp`, phân vùng theo nhóm `L4` / `AGG`.

**Kiểm tra:**

- đủ dòng (mọi chuỗi × mọi khe);
- nhãn có mặt đúng ở các khe có `y`;
- **tương đương với bản pandas** `reference_features`, bản này chỉ nhận dữ liệu `ds ≤ origin`, trên 3 chuỗi × 4 origin (gồm hai origin có lag rơi vào ngày bị che). Khớp nghĩa là không đặc trưng nào nhìn trước.
'''))

CELLS.append(code(r'''
feat_path = scratch / 'features_dayahead'
spark.sparkContext.setJobGroup('J7', 'day-ahead feature table')
fdf = dayahead_features(spark, series, static, CONFIG['train_start'], last_target, CONFIG['input_min_present_share'])
fdf = fdf.withColumn('grp', F.when(F.col('level') == 4, F.lit('L4')).otherwise(F.lit('AGG')))
timed('J7_features', lambda: fdf.repartition(CONFIG['feature_files'], 'grp', 'unique_id').write.mode('overwrite')
      .partitionBy('grp').option('compression', 'zstd').parquet(str(feat_path)))
feat = spark.read.parquet(str(feat_path))
n_slots = int((last_target - pd.Timestamp(CONFIG['train_start'])) / pd.Timedelta(minutes=30))
fa = timed('J7_audit', lambda: feat.groupBy('grp').agg(F.count('*').alias('rows'), F.countDistinct('unique_id').alias('series'),
                                                      F.sum(F.col('label').isNull().cast('long')).alias('no_label'),
                                                      F.sum((F.col('label').isNull() != F.col('y').isNull()).cast('long')).alias('label_mismatch'),
                                                      F.sum(F.col('lag1').isNull().cast('long')).alias('no_lag1')).toPandas())
display(fa)
require('FEATURE_ROWS', int(fa['rows'].sum()) == len(dims) * n_slots and int(fa['series'].sum()) == len(dims),
        {'rows': int(fa['rows'].sum()), 'expected': len(dims) * n_slots})
require('LABEL_MATCHES_Y', int(fa['label_mismatch'].sum()) == 0, fa[['grp', 'no_label', 'label_mismatch']].to_dict('records'))
FEATURE_ROWS = int(fa['rows'].sum())
add_run('J7_features', query_seconds['J7_features'], len(dims), None, FEATURE_ROWS)

ref_ids = ['Total', sorted(dims.loc[dims['level'] == 2, 'unique_id'])[0], sorted(dims.loc[dims['level'] == 4, 'unique_id'])[7]]
ref_origins = [pd.Timestamp(o) for o in CONFIG['reference_origins']]
hist = (series.filter(F.col('unique_id').isin(ref_ids) & (F.col('ds') > ntz(min(ref_origins) - pd.Timedelta(days=9))) & (F.col('ds') <= ntz(max(ref_origins))))
        .select('unique_id', 'ds', 'y', 'n_meters', 'n_expected', 'is_masked', 'is_complete').toPandas())
got = (feat.filter(F.col('unique_id').isin(ref_ids) & F.col('origin').cast('string').isin([o.strftime('%Y-%m-%d %H:%M:%S') for o in ref_origins]))
       .select('unique_id', 'origin', 'ds', *DATA_FEATURES).toPandas())
scale_of = static.set_index('unique_id')['norm']
worst, compared, nan_mismatch = 0.0, 0, 0
for uid in ref_ids:
    g = hist[hist['unique_id'] == uid]
    for o in ref_origins:
        ref = reference_features(g[g['ds'] <= o], o, float(scale_of[uid]), CONFIG['input_min_present_share'])
        gg = got[(got['unique_id'] == uid) & (got['origin'] == o)].sort_values('ds').reset_index(drop=True)
        if len(gg) != 48 or not (gg['ds'].to_numpy() == ref['ds'].to_numpy()).all():
            nan_mismatch += 1000
            continue
        for c in DATA_FEATURES:
            a, b = gg[c].astype(float).to_numpy(), ref[c].astype(float).to_numpy()
            nan_mismatch += int((np.isnan(a) != np.isnan(b)).sum())
            if (~np.isnan(b)).any():
                worst = max(worst, float(np.nanmax(np.abs(a - b) / np.maximum(1.0, np.abs(b)))))
            compared += int((~np.isnan(b)).sum())
require('FEATURES_MATCH_REFERENCE', nan_mismatch == 0 and worst < 1e-5 and compared > 0,
        {'values_compared': compared, 'nan_mismatch': nan_mismatch, 'max_rel_diff': worst})
'''))

# ---------------------------------------------------------------- pilot num_workers
CELLS.append(md(r'''
## 2. Pilot `num_workers`

`SparkXGBRegressor` train ở *barrier mode*: cần đủ `num_workers` task chạy cùng lúc. Ở local mode, cấu hình này có thể treo. Notebook thử 4 → 2 → 1 worker trên 2% dữ liệu L4 của cửa sổ train chọn mô hình, với 100 cây. Mỗi lần thử chạy trong một luồng riêng; quá `pilot_timeout_s` thì job group bị hủy và lùi xuống mức tiếp theo. Mức đầu tiên chạy được dùng cho cả notebook.
'''))

CELLS.append(code(r'''
def train_rows(grp, end, fraction, seed=CONFIG['sample_seed']):
    df = feat.filter((F.col('grp') == grp) & (F.col('ds') <= ntz(end)) & F.col('label').isNotNull())
    if fraction < 1.0:
        df = df.filter(F.abs(F.xxhash64('unique_id', 'ds', F.lit(seed))) % 100000 < int(round(fraction * 100000)))
    return assemble(df)


pilot_params = dict(CONFIG['xgb_params'], n_estimators=100)
pilot_df = train_rows('L4', CONFIG['selection_train_end'], CONFIG['pilot_fraction']).cache()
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
pd.DataFrame(pilot_log).to_csv(out / 'tables' / 'pilot_num_workers.csv', index=False)
shield = protect_jvm_from_oom()
check('OOM_SHIELD', shield['status'] in ('ok', 'not_linux'), shield)
check('PILOT_NUM_WORKERS', NUM_WORKERS is not None, {'rows': pilot_n, 'log': pilot_log, 'fallback': None if NUM_WORKERS else 'single_node_xgb'})


def fit_any(df, tag, params=None, weighted=True):
    """SparkXGB (one retry for a transient barrier failure) -> design fallback: single-node XGBoost on Parquet."""
    params = params or CONFIG['xgb_params']
    errors, use_spark = [], bool(NUM_WORKERS)
    shield = protect_jvm_from_oom()
    if use_spark and shield['status'] not in ('ok', 'not_linux'):
        n = df.count()                      # no shield: losing the JVM ends the run, so stay within the size run 1 proved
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
                break                                      # hang or out-of-memory: retrying the same fit cannot help
    t0 = time.perf_counter()
    try:
        m, n_rows = fit_xgb_local(df, params, CONFIG['cores'], scratch / f'train_{tag}', weighted=weighted)
        return m, 'single_node_xgb', time.perf_counter() - t0, errors
    except Exception as error:          # MemoryError and friends: the curve stops here
        errors.append(f'{type(error).__name__}: {str(error)[:300]}')
        return None, 'failed', time.perf_counter() - t0, errors

'''))

# ---------------------------------------------------------------- fraction curve
CELLS.append(md(r'''
## 3. J8 — Đường cong dữ liệu của GBM_L4 (fit chọn mô hình, chấm trên SEL)

Với mỗi tỷ lệ 10% → 30% → 100% số dòng L4 (lấy mẫu tất định bằng `xxhash64(unique_id, ds)`), notebook:

1. train trên 01/07/2012–31/08/2013;
2. dự báo 61 origin SEL cho 4.367 hộ;
3. chấm bằng **cùng** `scored_rows` / `aggregate_eval` của harness.

Mỗi điểm ghi MASE48 trung bình cấp hộ, thời gian train và số dòng. Kết quả được lưu ngay sau mỗi bước, nên một lần hết RAM ở mức 100% không làm mất các điểm trước. Mức **lớn nhất chạy được** là mức dùng cho dự báo cuối và cho refit EVAL.
'''))

CELLS.append(code(r'''
def predict_and_write(model, grp, windows, model_name, path):
    origins = cal.loc[cal['window'].isin(windows), 'origin']
    lo, hi = origins.min(), origins.max() + pd.Timedelta(days=1)
    rows = feat.filter((F.col('grp') == grp) & (F.col('ds') > ntz(lo)) & (F.col('ds') <= ntz(hi)))
    write_forecasts(gbm_forecasts(model, rows, run_id, model_name), path, CONFIG['forecast_write_partitions'])
    return spark.read.parquet(str(path))


def sel_mase(fc, view):
    ev = aggregate_eval(spark, scored_rows(fc, series, cal, cal_s, ['SEL']), view).filter(F.col('h_bucket') == 'all')
    per = series_metrics(ev, dims)
    return float(per['mase48'].mean()), float(per['sae'].sum() / per['say'].sum())


curve, best = [], None
for f in CONFIG['fractions']:
    df = train_rows('L4', CONFIG['selection_train_end'], f)
    model, path, train_s, errors = fit_any(df, f'J8_fit_{int(f * 100)}')
    point = {'fraction': f, 'train_path': path, 'train_s': round(train_s, 1), 'ok': model is not None, 'errors': errors}
    if model is not None:
        t1 = time.perf_counter()
        fc = predict_and_write(model, 'L4', ['SEL'], 'GBM_L4', scratch / f'fc_sel_{f}')
        point['predict_s'] = round(time.perf_counter() - t1, 1)
        point['rows_train'] = int(df.count())
        point['mase48_L4_SEL'], point['nmae_L4_SEL'] = sel_mase(fc, f'ev_frac_{int(f * 100)}')
        save_model(model, scratch / f'model_sel_{f}')
        best = (f, model, scratch / f'fc_sel_{f}', path)
    curve.append(point)
    print(point)
    pd.DataFrame(curve).to_csv(out / 'tables' / 'data_fraction_curve.csv', index=False)
    add_run(f'J8_fit_L4_f{f}', train_s, CONFIG['expected_households'], point.get('rows_train'), None, None,
            {'train_path': path, 'num_workers': NUM_WORKERS, 'errors': errors})
    if model is None:
        break
require('FRACTION_CURVE_HAS_A_MODEL', best is not None, curve)
F_STAR, model_sel_L4, fc_sel_L4_path, PATH_STAR = best
check('FULL_DATA_TRAINED', F_STAR == 1.0, f'mức lớn nhất chạy được = {F_STAR} ({PATH_STAR})')
check('DISTRIBUTED_TRAINING', PATH_STAR.startswith('spark_xgb'),
      f'GBM_L4 cuối train bằng {PATH_STAR}' + ('' if PATH_STAR.startswith('spark_xgb') else ' (dự phòng thiết kế mục 9: train một máy; dự báo vẫn phân tán)'))
display(pd.DataFrame(curve))
'''))

# ---------------------------------------------------------------- refits + agg
CELLS.append(md(r'''
## 4. Refit EVAL cho GBM_L4; fit và refit GBM_agg

- **GBM_L4:** refit trên 01/07/2012–31/10/2013, cùng siêu tham số, cùng tỷ lệ `F*`; dự báo 119 origin EVAL.
- **GBM_agg:** 100 chuỗi L0–L3 (khoảng 2,9 triệu dòng). Fit chọn mô hình dự báo SEL, refit dự báo EVAL, luôn dùng 100% dữ liệu.

Độ quan trọng đặc trưng (gain) của cả hai mô hình EVAL được ghi lại.
'''))

CELLS.append(code(r'''
model_eval_L4, path_refit, refit_s, err = fit_any(train_rows('L4', CONFIG['evaluation_train_end'], F_STAR), 'J8_refit_L4')
require('REFIT_L4', model_eval_L4 is not None, {'path': path_refit, 'errors': err})
add_run('J8_refit_L4', refit_s, CONFIG['expected_households'], None, None, None, {'fraction': F_STAR, 'train_path': path_refit, 'errors': err})
train_paths = {'GBM_L4_sel': PATH_STAR, 'GBM_L4_eval': path_refit}
MEAN_PARAMS = dict(CONFIG['xgb_params'], **CONFIG['xgb_params_mean'])
for tag, end, windows in (('sel', CONFIG['selection_train_end'], ['SEL']), ('eval', CONFIG['evaluation_train_end'], ['EVAL'])):
    m, path_m, m_s, err = fit_any(train_rows('L4', end, F_STAR), f'J8_mean_{tag}', MEAN_PARAMS, weighted=False)
    require(f'FIT_L4_MEAN_{tag.upper()}', m is not None, {'path': path_m, 'errors': err})
    train_paths[f'GBM_L4_mean_{tag}'] = path_m
    add_run(f'J8_fit_L4_mean_{tag}', m_s, CONFIG['expected_households'], None, None, None, {'fraction': F_STAR, 'train_path': path_m, 'errors': err})
    predict_and_write(m, 'L4', windows, 'GBM_L4_mean', scratch / f'fc_{tag}_L4_mean')
fc_eval_L4 = timed('J8_predict_eval_L4', lambda: predict_and_write(model_eval_L4, 'L4', ['EVAL'], 'GBM_L4', scratch / 'fc_eval_L4'))
save_model(model_eval_L4, out / 'models' / 'GBM_L4_eval')

agg_models = {}
for tag, end, windows in (('sel', CONFIG['selection_train_end'], ['SEL']), ('eval', CONFIG['evaluation_train_end'], ['EVAL'])):
    m, path_agg, agg_s, err = fit_any(train_rows('AGG', end, 1.0), f'J8_agg_{tag}')
    require(f'FIT_AGG_{tag.upper()}', m is not None, {'path': path_agg, 'errors': err})
    train_paths[f'GBM_agg_{tag}'] = path_agg
    add_run(f'J8_fit_agg_{tag}', agg_s, len(dims) - CONFIG['expected_households'], None, None, None, {'train_path': path_agg, 'errors': err})
    agg_models[tag] = m
    predict_and_write(m, 'AGG', windows, 'GBM_agg', scratch / f'fc_{tag}_agg')
save_model(agg_models['eval'], out / 'models' / 'GBM_agg_eval')
print('Đường train:', train_paths)

imp = []
for name, m in (('GBM_L4', model_eval_L4), ('GBM_agg', agg_models['eval'])):
    gain = m.get_booster().get_score(importance_type='gain')
    tot = sum(gain.values()) or 1.0
    for key, v in gain.items():
        idx = int(key[1:]) if key.startswith('f') and key[1:].isdigit() else None
        imp.append({'model': name, 'feature': GBM_FEATURES[idx] if idx is not None else key, 'gain_share': v / tot})
imp = pd.DataFrame(imp).sort_values(['model', 'gain_share'], ascending=[True, False])
imp.to_csv(out / 'tables' / 'feature_importance_gain.csv', index=False)
display(imp.groupby('model').head(8))
'''))

# ---------------------------------------------------------------- store + BU + audit
CELLS.append(md(r'''
## 5. J9 — Kho dự báo: GBM_L4, GBM_agg và bottom-up

`GBM_L4_BU` cộng dự báo hộ lên mọi tổ tiên (feeder, Tariff×ACORN, Tariff, Total) bằng một join với bảng ánh xạ đã broadcast và một `groupBy`. Đây là "BU(GBM-L4)" của thiết kế, và là đầu vào cho reconciliation ở NB23.

**Kiểm tra:**

- đủ dòng;
- khóa không trùng;
- `info_max_ds = origin` (mọi đặc trưng đọc dữ liệu tại hoặc trước origin);
- mỗi dòng BU cộng đúng `n_households` hộ.
'''))

CELLS.append(code(r'''
fc_path = store / 'forecasts'
spark.sparkContext.setJobGroup('J9', 'forecast store + bottom-up')
read = lambda p: spark.read.parquet(str(p)).select(*FORECAST_COLUMNS)
l4_all = read(fc_sel_L4_path).unionByName(read(scratch / 'fc_eval_L4'))
l4_mean = read(scratch / 'fc_sel_L4_mean').unionByName(read(scratch / 'fc_eval_L4_mean'))
agg_all = read(scratch / 'fc_sel_agg').unionByName(read(scratch / 'fc_eval_agg'))
bu = bottom_up(spark, l4_mean, hh, 'GBM_L4_BU')
bu_med = bottom_up(spark, l4_all, hh, 'GBM_L4_BU_med')
nh = F.broadcast(spark.createDataFrame(dims[['unique_id', 'n_households']]))
bu_bad = timed('J9_bu_check', lambda: bu.join(nh, 'unique_id').filter(F.col('n_children') != F.col('n_households')).count())
require('BU_SUMS_ALL_CHILDREN', bu_bad == 0, bu_bad)
J9_T0 = time.perf_counter()
timed('J9_write_store', lambda: write_forecasts(l4_all.unionByName(l4_mean).unionByName(agg_all).unionByName(bu.select(*FORECAST_COLUMNS))
                                                .unionByName(bu_med.select(*FORECAST_COLUMNS)), fc_path, CONFIG['forecast_write_partitions']))
fcs = spark.read.parquet(str(fc_path)).filter(F.col('horizon_type') == 'dayahead')
audit = timed('J9_audit', lambda: fcs.join(cal_s.select('origin', 'window'), 'origin').groupBy('model', 'level', 'window').agg(
    F.count('*').alias('rows'), F.countDistinct('unique_id').alias('series'),
    F.sum((F.col('info_max_ds') != F.col('origin')).cast('long')).alias('lookahead'),
    F.sum((F.col('ds') != F.expr('timestampadd(MINUTE, 30 * h, origin)')).cast('long')).alias('bad_ds'),
    F.sum(F.col('yhat').isNull().cast('long')).alias('null_yhat'), F.min('yhat').alias('min_yhat')).toPandas())
display(audit.sort_values(['model', 'level', 'window']))
audit.to_csv(out / 'tables' / 'forecast_audit.csv', index=False)
n_by_level = dims.groupby('level').size()
n_l4, n_agg = int(n_by_level[4]) * len(cal) * 48, int(n_by_level.loc[:3].sum()) * len(cal) * 48
expected = {'GBM_L4': n_l4, 'GBM_L4_mean': n_l4, 'GBM_agg': n_agg, 'GBM_L4_BU': n_agg, 'GBM_L4_BU_med': n_agg}
got_rows = audit.groupby('model')['rows'].sum().to_dict()
require('FORECAST_ROWS', got_rows == expected, {'got': got_rows, 'expected': expected})
dups = timed('J9_unique', lambda: fcs.groupBy('model', 'unique_id', 'origin', 'h').count().filter('count > 1').count())
require('FORECAST_KEY_UNIQUE', dups == 0, dups)
require('NO_LOOKAHEAD', int(audit[['lookahead', 'bad_ds']].to_numpy().sum()) == 0, audit[['lookahead', 'bad_ds']].sum().to_dict())
check('NO_NULL_OR_NEGATIVE', int(audit['null_yhat'].sum()) == 0 and float(audit['min_yhat'].min()) >= 0,
      {'null': int(audit['null_yhat'].sum()), 'min_yhat': float(audit['min_yhat'].min())})
FC_ROWS = sum(got_rows.values())
add_run('J9_store_bu', time.perf_counter() - J9_T0, len(dims), None, FC_ROWS)
'''))

# ---------------------------------------------------------------- scoring
CELLS.append(md(r'''
## 6. J10 — Chấm điểm và so với baseline và mô hình local

Cùng `scored_rows` / `aggregate_eval` như NB19–NB20. `eval` của NB21 được hợp với `eval` day-ahead của NB19 (mọi cấp) và NB20 (L0–L3, nếu được gắn), rồi tính chỉ số theo chuỗi và theo cấp.
'''))

CELLS.append(code(r'''
eval_path = store / 'eval'
spark.sparkContext.setJobGroup('J10', 'metrics job for GBM models')
ev = aggregate_eval(spark, scored_rows(fcs, series, cal, cal_s, CONFIG['windows']), 'eval_gbm')
timed('J10_metrics', lambda: write_eval(ev, eval_path, CONFIG['eval_write_partitions']))
ev21 = spark.read.parquet(str(eval_path))
evs = ev21.unionByName(spark.read.parquet(str(store19 / 'eval')).filter(F.col('horizon_type') == 'dayahead').select(*ev21.columns))
if store20 is not None:
    evs = evs.unionByName(spark.read.parquet(str(store20 / 'eval')).filter(F.col('horizon_type') == 'dayahead').select(*ev21.columns))
ev_counts = ev21.groupBy('model').agg(F.count('*').alias('rows'), F.sum(F.when(F.col('h_bucket') == 'all', F.col('n_missing_fc'))).alias('missing_all')).toPandas()
exp_rows = {m: v // 48 * 5 for m, v in expected.items()}
require('EVAL_ROWS', ev_counts.set_index('model')['rows'].to_dict() == exp_rows, {'got': ev_counts.set_index('model')['rows'].to_dict(), 'expected': exp_rows})
require('NO_MISSING_FORECASTS', int(ev_counts['missing_all'].sum()) == 0, ev_counts.to_dict('records'))

per = timed('T_series_metrics', lambda: series_metrics(evs, dims))
per.to_parquet(store / 'eval_series.parquet', index=False)
wide = level_metrics(per)
long = to_long(wide)
long.to_parquet(store / 'eval_level.parquet', index=False)
wide.to_csv(out / 'tables' / 'eval_level_wide.csv', index=False)

masked = pd.Timestamp(CONFIG['masked_origin'])
m_rows = ev21.filter(F.col('origin') == ntz(masked)).agg(F.count('*').alias('rows'), F.sum('n').alias('n')).first().asDict()
eff = wide[(wide['h_bucket'] == 'all') & (wide['window'] == 'EVAL') & wide['model'].isin(list(expected))].groupby('model')['n_origins'].max().to_dict()
check('MASKED_ORIGIN_UNSCORED', (m_rows['n'] or 0) == 0 and all(v == ORIGINS['EVAL'][2] - 1 for v in eff.values()), {'masked': m_rows, 'effective': eff})

top_fc = fcs.filter(F.col('level') <= 2).select('model', 'unique_id', 'origin', 'ds', 'yhat').toPandas()
top_y = series.filter((F.col('level') <= 2) & (F.col('ds') > ntz(first_origin))).select('unique_id', 'ds', 'y').toPandas()
rc = top_fc.merge(top_y, on=['unique_id', 'ds'], how='left').merge(cal[['origin', 'window']], on='origin')
rc = rc[rc['y'].notna()]
rc['ae'] = (rc['y'] - rc['yhat'].astype(float)).abs()
rc = rc.groupby(['model', 'window', 'unique_id'])['ae'].mean().rename('mae_pd').reset_index()
sp_ = per[per['model'].isin(['GBM_agg', 'GBM_L4_BU', 'GBM_L4_BU_med']) & (per['h_bucket'] == 'all') & (per['level'] <= 2)][['model', 'window', 'unique_id', 'mae']]
rc = rc.merge(sp_, on=['model', 'window', 'unique_id'], how='outer')
rel = (rc['mae_pd'] - rc['mae']).abs() / rc['mae_pd']
check('METRICS_RECOMPUTE_L0_L2', len(rc) == int((dims['level'] <= 2).sum()) * 3 * 2 and bool((rel < 1e-9).all()), {'rows': len(rc), 'max_rel_err': float(rel.max())})

ALL = [m for m in ['SN48', 'SN336', 'SWA7', 'AutoETS_ZZA', 'AutoTheta', 'GBM_L4', 'GBM_L4_mean', 'GBM_agg', 'GBM_L4_BU', 'GBM_L4_BU_med']
       if m in set(wide['model'])]
allw = wide[wide['h_bucket'] == 'all']
for metric in ['MASE48', 'nMAE', 'Skill_MAE_vs_SN48']:
    t = allw.pivot_table(index='level', columns=['window', 'model'], values=metric).reindex(columns=ALL, level=1).round(4)
    print(metric); display(t)
    t.to_csv(out / 'tables' / f'{metric.lower()}_by_level.csv')
best = allw.sort_values('MASE48').groupby(['window', 'level']).head(1)[['window', 'level', 'model', 'MASE48', 'Skill_MAE_vs_SN48']].sort_values(['window', 'level'])
print('Mô hình tốt nhất theo cấp:'); display(best)
best.to_csv(out / 'tables' / 'best_by_level.csv', index=False)
# Mean forecast error (y - yhat) per level: the sum-of-medians bias of BU_med shows up as a positive mean error.
me = (evs.filter((F.col('h_bucket') == 'all') & (F.col('level') <= 3) & (F.col('n') == 48))   # full days only
      .join(fcs.groupBy('model', 'unique_id', 'origin').agg(F.sum('yhat').alias('syhat')), ['model', 'unique_id', 'origin'])
      .groupBy('model', 'window', 'level').agg((F.sum('sy') - F.sum('syhat')).alias('sum_err'), F.sum('say').alias('say')).toPandas())
me['mean_error_pct_of_load'] = me['sum_err'] / me['say'] * 100
print('Sai số trung bình (y − ŷ) theo % tải, mô hình GBM:'); display(me.pivot_table(index='level', columns=['window', 'model'], values='mean_error_pct_of_load').round(2))
me.to_csv(out / 'tables' / 'gbm_mean_error_by_level.csv', index=False)
add_run('J10_metrics', query_seconds['J10_metrics'], len(dims), FC_ROWS, int(ev_counts['rows'].sum()))
'''))

# ---------------------------------------------------------------- figures
CELLS.append(md(r'''
## 7. Hình

- **G1:** MASE48 theo cấp của mọi mô hình, SEL và EVAL.
- **G2:** đường cong dữ liệu của GBM_L4: MASE48 trên SEL và thời gian train theo tỷ lệ dữ liệu.
- **G3:** độ quan trọng đặc trưng (gain) của GBM_L4 và GBM_agg.
- **G4:** nMAE từng ngày của chuỗi Total: SN48, SN336 và GBM tốt nhất ở L0 trên SEL.
'''))

CELLS.append(code(r'''
LEVEL_NAMES = ['L0 Tổng', 'L1 Tariff', 'L2 Tariff×ACORN', 'L3 Pseudo-feeder', 'L4 Hộ']
fig, axes = plt.subplots(1, 2, figsize=(10.5, 3.8), sharey=True, sharex=True)
for ax, win in zip(axes, ['SEL', 'EVAL']):
    for j, m in enumerate(ALL):
        g = allw[(allw['window'] == win) & (allw['model'] == m)].set_index('level').reindex(range(5))
        ax.scatter(g['MASE48'], np.arange(5) + (j - (len(ALL) - 1) / 2) * 0.1, s=30, color=MODEL_COLORS.get(m, INK2), label=m,
                   zorder=3, edgecolor='white', linewidth=0.8)
    ax.set_yticks(range(5), LEVEL_NAMES); ax.invert_yaxis()
    ax.set_xlabel('MASE48 (trung bình các chuỗi của cấp)')
    ax.set_title(f'G1 — Day-ahead, {win}', loc='left', fontsize=10)
fig.tight_layout()
h_, l_ = axes[0].get_legend_handles_labels()
fig.legend(h_, l_, loc='upper center', ncol=min(len(ALL), 8), frameon=False, bbox_to_anchor=(0.5, 1.09), fontsize=8.5)
fig.savefig(out / 'figures' / 'G1_mase_by_level.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

cv = pd.DataFrame(curve)
cv_ok = cv[cv['ok']]
fig, axes = plt.subplots(1, 2, figsize=(10.5, 3.2))
axes[0].plot(cv_ok['fraction'] * 100, cv_ok['mase48_L4_SEL'], marker='o', lw=2, color=MODEL_COLORS['GBM_L4'])
for _, r in cv_ok.iterrows():
    axes[0].annotate(f"{r['mase48_L4_SEL']:.3f}", (r['fraction'] * 100, r['mase48_L4_SEL']), xytext=(4, 4), textcoords='offset points', fontsize=8.5)
sn = allw[(allw['window'] == 'SEL') & (allw['level'] == 4)].set_index('model')['MASE48']
for m in ['SN48', 'SWA7']:
    if m in sn.index:
        axes[0].axhline(sn[m], color=MODEL_COLORS[m], lw=1, ls='--', label=f'{m} = {sn[m]:.3f}')
axes[0].set_xscale('log'); axes[0].set_xticks([10, 30, 100], ['10%', '30%', '100%'])
axes[0].set_xlabel('Tỷ lệ dòng train L4'); axes[0].set_ylabel('MASE48 cấp hộ, SEL'); axes[0].legend(frameon=False, fontsize=8.5)
axes[0].set_title('G2a — Đường cong dữ liệu', loc='left', fontsize=10)
axes[1].bar([f"{int(f * 100)}%" for f in cv['fraction']], cv['train_s'] / 60, color=[MODEL_COLORS['GBM_L4'] if o else '#c0392b' for o in cv['ok']], width=0.55)
for i, (s_, ok) in enumerate(zip(cv['train_s'], cv['ok'])):
    axes[1].text(i, s_ / 60, f' {s_ / 60:.1f} phút' + ('' if ok else ' (lỗi)'), ha='center', va='bottom', fontsize=8.5)
axes[1].set_ylabel('Thời gian train (phút)'); axes[1].set_title('G2b — Thời gian train: ' + ', '.join(sorted(set(cv['train_path']))), loc='left', fontsize=10)
fig.tight_layout()
fig.savefig(out / 'figures' / 'G2_data_fraction_curve.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

fig, axes = plt.subplots(1, 2, figsize=(10.5, 3.8))
for ax, name in zip(axes, ['GBM_L4', 'GBM_agg']):
    g = imp[imp['model'] == name].head(12).iloc[::-1]
    ax.barh(g['feature'], g['gain_share'] * 100, color=MODEL_COLORS[name], height=0.6)
    ax.set_xlabel('Tỷ trọng gain (%)'); ax.set_title(f'G3 — Đặc trưng quan trọng, {name}', loc='left', fontsize=10)
fig.tight_layout()
fig.savefig(out / 'figures' / 'G3_feature_importance.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

gbm_l0 = allw[(allw['window'] == 'SEL') & (allw['level'] == 0) & allw['model'].isin(['GBM_agg', 'GBM_L4_BU'])].sort_values('MASE48')['model'].iloc[0]
daily = (evs.filter((F.col('level') == 0) & (F.col('h_bucket') == 'all') & F.col('model').isin(['SN48', 'SN336', gbm_l0]))
         .select('model', 'origin', 'n', 'sae', 'say').toPandas())
daily['nMAE'] = np.where(daily['n'] > 0, daily['sae'] / daily['say'], np.nan)
fig, ax = plt.subplots(figsize=(10.5, 3.4))
for m in ['SN48', 'SN336', gbm_l0]:
    g = daily[daily['model'] == m].sort_values('origin')
    ax.plot(g['origin'], g['nMAE'] * 100, lw=1.5 if m != gbm_l0 else 2, color=MODEL_COLORS[m], label=m)
ax.axvline(pd.Timestamp(ORIGINS['EVAL'][0]), color=INK2, lw=0.8, ls='--')
ax.set_ylabel('nMAE ngày (%)'); ax.legend(frameon=False, ncol=3, loc='upper left')
ax.set_title(f'G4 — Chuỗi Total theo origin: SN48, SN336 và {gbm_l0}', loc='left', fontsize=10)
fig.savefig(out / 'figures' / 'G4_total_daily_nmae.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)
daily.to_csv(out / 'tables' / 'total_daily_dayahead.csv', index=False)
'''))

# ---------------------------------------------------------------- package
CELLS.append(md(r'''
## 8. Bảng `runs`, manifest và ZIP

`STORE/` của NB21 chứa kho dự báo và `eval` của ba mô hình GBM, cùng hai mô hình EVAL đã lưu (`models/`). NB23 đọc STORE của NB19, NB20 và NB21.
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
            'input_store20_manifest_sha256': m20['store_files_manifest_sha256'] if m20 else None,
            'num_workers': NUM_WORKERS, 'fraction_used': F_STAR, 'train_paths': train_paths, 'xgb_params': CONFIG['xgb_params'], 'features': GBM_FEATURES,
            'forecast_rows': FC_ROWS, 'files': files}
manifest['store_files_manifest_sha256'] = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()
(store / 'STORE_MANIFEST.json').write_text(json.dumps(manifest, indent=2, default=str), encoding='utf-8')
summary = {'run_id': run_id, 'notebook': '21_global_gbm_spark_cpu.ipynb', 'checks': checks, 'query_seconds': query_seconds,
           'num_workers': NUM_WORKERS, 'train_paths': train_paths, 'pilot': pilot_log, 'oom_shield': OOM_SHIELD_LOG, 'fraction_curve': curve, 'fraction_used': F_STAR, 'forecast_rows': FC_ROWS,
           'store_files_manifest_sha256': manifest['store_files_manifest_sha256'], 'store_bytes': sum(f['bytes'] for f in files),
           'headline': allw[['model', 'window', 'level', 'MASE48', 'nMAE', 'Skill_MAE_vs_SN48', 'n_origins']].to_dict('records')}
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
      {k: round(v / 60, 1) for k, v in query_seconds.items() if k.startswith('J')}, 'phút')
display(FileLink(str(archive)))
'''))

notebook = {'cells': CELLS,
            'metadata': {'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'},
                         'language_info': {'name': 'python'}},
            'nbformat': 4, 'nbformat_minor': 5}
for i, cell in enumerate(notebook['cells']):
    cell['id'] = f'nb21-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol commit', PROTOCOL_COMMIT, '| build commit', BUILD_COMMIT, '| harness', HARNESS_SHA256[:12])
