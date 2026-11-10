"""Build 19_backtest_harness_cpu.ipynb (V2 forecast factory, phase 2: backtest engine + baselines)."""

import hashlib
import json
import pprint
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '19_backtest_harness_cpu.ipynb'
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
NB18_DATA_SHA256 = '196a0b014bbbad8b092f115a30100962be8e34028c063bf7d26b3a3d7f958ac5'  # Kaggle dataset v2-hierarchy-data = NB18 run 141121Z (same content as 130633Z)


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


CELLS = []
CELLS.append(md(r'''
# NB19 — Harness backtest và baseline (chỉ CPU)

Notebook **Pha 2** của nhà máy dự báo V2 (`Thiết kế hệ thống dự báo.md`, mục 3.5 và 3.7). Đây là "động cơ" mà mọi mô hình về sau (NB20–NB23) đi qua: cùng một lịch origin, cùng một schema kho dự báo, cùng một job chấm điểm. Notebook chạy luôn bốn baseline trên **toàn bộ 4.467 chuỗi**, nên kết quả của nó là mốc so sánh cho mọi mô hình sau.

| Sản phẩm (`STORE/`) | Nội dung |
|---|---|
| `forecasts/` | Kho dự báo day-ahead, phân vùng `horizon_type / model / origin_month`. 3 baseline × 4.467 chuỗi × 180 origin × 48 bước ≈ 116 triệu dòng |
| `eval/` | *Tổng đủ* (n, Σ\|e\|, Σe², Σ\|y\|, …) theo `(mô hình, chuỗi, origin, nhóm h)`, cho cả day-ahead lẫn intraday |
| `eval_series.parquet` | Mỗi chuỗi × cửa sổ × nhóm h: MAE, nMAE, MASE48, RMSSE48 |
| `eval_level.parquet` | Chỉ số theo cấp, dạng dài (metric, value), đúng schema `eval_level` của thiết kế |
| `origins.parquet`, `runs.parquet`, `schemas.json` | Lịch origin, nhật ký đo J2–J4, schema 6 bảng lõi |

### Quy ước (từ `protocol_v2.json`)

- **Origin day-ahead** là D 00:00 GMT. Mô hình chỉ được đọc `ds ≤ D 00:00` và dự báo D 00:30 … D+1 00:00, h = 1..48. **SEL** có 61 origin (01/09–31/10/2013), **EVAL** có 119 origin (01/11/2013–27/02/2014).
- **Origin intraday** là mỗi nửa giờ o của các ngày trên; h = 1..4. Kho dự báo intraday của baseline **không** được ghi ra (≈ 150 triệu dòng tầm thường, tính lại được từ chuỗi); chỉ tổng đủ được ghi vào `eval`. Dòng `eval` intraday gộp 48 origin của cùng ngày D.
- **Baseline day-ahead:** SN48 = cùng khe hôm qua; SN336 = cùng khe tuần trước; SWA7 = trung bình cùng khe 7 ngày trước. **Baseline intraday:** Persistence = giá trị tại origin; SN48.
- **Dự phòng (R3):** thiếu đầu vào thì SN48 → SN336 → SWA7, SN336 → SN48 → SWA7, Persistence → SN48 → SN336. Cột `status` ghi lại mọi lần dự phòng.
- **Đầu vào trước cửa sổ panel (D8):** trước 01/09/2013, chuỗi tổng hợp có thể thiếu vài hộ. Giá trị đầu vào khi đó là `y · n_expected / n_meters` nếu có ≥ 95% hộ (cùng quy tắc D6), cờ `inputs_rescaled = true`. Chỉ ảnh hưởng vài origin SEL đầu; EVAL không bị ảnh hưởng. Chuỗi `y` trong bảng không đổi.
- **Chấm điểm:** join `forecasts` với `series_all_levels` theo `(unique_id, ds)`, rồi một lượt `GROUPING SETS` ra tổng đủ cho từng nhóm h và cho cả 48 bước. Mục tiêu bị che (19/01/2014) có `y` null nên không được chấm; dự báo thiếu khi `y` có giá trị được đếm riêng (`n_missing_fc`), không bị bỏ qua.
- **MASE48** = MAE / s48 của chuỗi (`dim_series`, D6). Hai hộ có s48 = 0 bị loại khỏi trung bình MASE48 (D7).
- **Khóa test:** hàm chấm từ chối mọi origin EVAL nếu tag `v2-protocol` không được phân giải thành commit lúc build notebook.

### Chạy trên Kaggle

Gắn **một** dataset: thư mục `DATA/` của NB18 (dataset `v2-hierarchy-data`, lượt `V2_18_HIERARCHY_20261109T141121Z`; notebook tự tìm theo hash manifest `196a0b01…` và kiểm hash từng tệp). Chỉ cần CPU, nên bật Internet để cài `statsforecast` cho phép kiểm chéo (không có thì kiểm tra đó ghi SKIP). Thời gian dự kiến 25–45 phút.
'''))

CELLS.append(code(r'''
import importlib.util, subprocess, sys
for package, spec in [('pyspark', 'pyspark==4.0.4'), ('pyarrow', 'pyarrow'), ('pandas', 'pandas'), ('scipy', 'scipy'),
                      ('matplotlib', 'matplotlib'), ('IPython', 'IPython')]:
    if importlib.util.find_spec(package) is None:
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', '-q', spec])
if importlib.util.find_spec('statsforecast') is None:   # optional: cross-check of baseline definitions
    try:
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', '-q', 'statsforecast'], timeout=600)
    except Exception as error:
        print('statsforecast not installed:', error)
print('Python', sys.version)
'''))

CELLS.append(md(r'''
## Cấu hình

`ORIGINS` và cửa sổ panel được chép từ `protocol_v2.json`. `protocol_commit` là commit của tag `v2-protocol` lúc build notebook; nó mở khóa EVAL. `expected_*` là các con số NB18 đã đo; notebook dừng nếu đầu vào khác.
'''))

CELLS.append(code('''
CONFIG = {
    'input_root': '/kaggle/input',
    'output_root': '/kaggle/working',
    'data_root': '',                            # để trống: tự tìm DATA NB18 theo hash manifest
    'verify_data_hashes': True,
    'expected_data_manifest_sha256': %r,
    'expected_series': 4467,
    'expected_households': 4367,
    'expected_mase_eligible': 4465,
    'spark_master': 'local[4]',
    'driver_memory': '12g',
    'shuffle_partitions': 64,
    'forecast_write_partitions': 24,
    'eval_write_partitions': 8,
    'windows': ['SEL', 'EVAL'],
    'dayahead_models': ['SN48', 'SN336', 'SWA7'],
    'intraday_horizon': 4,
    'input_min_present_share': 0.95,           # D8: đầu vào chuỗi tổng hợp trước cửa sổ panel
    'masked_origin': '2014-01-19',
    'reference_seed': 20131101,
    'reference_l3': 8,
    'reference_l4': 12,
    'reference_origins': ['2013-09-01', '2013-09-03', '2013-10-15', '2013-12-10', '2014-01-19', '2014-01-20',
                          '2014-01-26', '2014-02-27'],
    'statsforecast_origin': '2013-12-10',
    'protocol_tag': 'v2-protocol',
    'protocol_commit': %r,
    'build_commit': %r,
    'protocol_sha256': %r,
}
ORIGINS = %s
PANEL_WINDOW_TS_END = %r
''' % (NB18_DATA_SHA256, PROTOCOL_COMMIT, BUILD_COMMIT, PROTOCOL_SHA256,
       pprint.pformat({k: PROTOCOL['origins'][k] for k in ('SEL', 'EVAL')}, width=110),
       PROTOCOL['panel']['window_ts_end'])))

CELLS.append(md(r'''
## Harness dùng chung (`v2_harness.py`)

Ô dưới đây là nguyên văn tệp `research_renewal/v2_harness.py`. NB20–NB23 dán đúng tệp này, nên mọi mô hình được chấm bằng cùng một đoạn mã.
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
import pyspark

run_id = 'V2_19_BACKTEST_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
out = Path(CONFIG['output_root']) / run_id
store = out / 'STORE'
for d in [out / 'tables', out / 'figures', store, out / 'eventlog']:
    d.mkdir(parents=True)
scratch = Path(CONFIG['output_root']) / (run_id + '_spark_scratch')
scratch.mkdir()
checks, query_seconds, runs_rows = [], {}, []


def check(label, ok, detail='', skip=False):
    status = 'SKIP' if skip else ('PASS' if ok else 'FAIL')
    checks.append({'check': label, 'status': status, 'detail': str(detail)})
    print(status, label, detail)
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


def locate_data():
    if CONFIG['data_root']:
        return Path(CONFIG['data_root'])
    found = []
    for manifest in Path(CONFIG['input_root']).rglob('DATA_MANIFEST.json'):
        try:
            value = json.loads(manifest.read_text(encoding='utf-8'))
        except (ValueError, OSError):
            continue
        if value.get('data_files_manifest_sha256') == CONFIG['expected_data_manifest_sha256'] and (manifest.parent / 'series_all_levels').is_dir():
            found.append(manifest.parent)
    if len(found) != 1:
        raise ValueError('Cần đúng một DATA NB18 đã nghiệm thu; tìm thấy: ' + str(found))
    return found[0]


data_root = locate_data()
data_manifest = json.loads((data_root / 'DATA_MANIFEST.json').read_text(encoding='utf-8'))
print('DATA NB18:', data_root, '|', data_manifest['run_id'])
recomputed = hashlib.sha256(json.dumps(data_manifest['files'], sort_keys=True).encode()).hexdigest()
require('DATA_MANIFEST_HASH', recomputed == CONFIG['expected_data_manifest_sha256'], recomputed)
if CONFIG['verify_data_hashes']:
    bad = [f['path'] for f in data_manifest['files'] if not (data_root / f['path']).is_file() or sha256(data_root / f['path']) != f['sha256']]
    require('DATA_FILES_INTACT', not bad, f"{len(data_manifest['files'])} tệp, lệch: {bad[:5]}")

spark = (SparkSession.builder.master(CONFIG['spark_master']).appName('NB19_backtest_harness')
         .config('spark.driver.memory', CONFIG['driver_memory'])
         .config('spark.sql.shuffle.partitions', str(CONFIG['shuffle_partitions']))
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.sql.sources.partitionOverwriteMode', 'dynamic')
         .config('spark.sql.sources.partitionColumnTypeInference.enabled', 'false')
         .config('spark.eventLog.enabled', 'true')
         .config('spark.eventLog.dir', (out / 'eventlog').resolve().as_uri())
         .config('spark.local.dir', str(scratch))
         .getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
print('Spark', spark.version, CONFIG['spark_master'])

dims = pd.read_parquet(data_root / 'dim_series.parquet')
require('SERIES_IN_DIMS', len(dims) == CONFIG['expected_series'] and (dims['level'] == 4).sum() == CONFIG['expected_households'],
        dims['level'].value_counts().sort_index().to_dict())
require('MASE_ELIGIBLE', int(dims['mase_eligible'].sum()) == CONFIG['expected_mase_eligible'], int(dims['mase_eligible'].sum()))
series = spark.read.parquet(str(data_root / 'series_all_levels'))

cal = origin_calendar(ORIGINS)
cal_s = calendar_sdf(spark, cal)
check('CALENDAR', cal.groupby('window').size().to_dict() == {'EVAL': ORIGINS['EVAL'][2], 'SEL': ORIGINS['SEL'][2]}
      and cal['last_target'].max() == pd.Timestamp(PANEL_WINDOW_TS_END[1])
      and cal['first_target'].min() == pd.Timestamp(PANEL_WINDOW_TS_END[0]),
      cal.groupby('window')['origin'].agg(['min', 'max', 'size']).astype(str).to_dict('index'))
cal.to_parquet(store / 'origins.parquet', index=False)
require('TEST_LOCK', assert_test_lock(CONFIG['windows'], CONFIG['protocol_commit'], CONFIG['protocol_tag']),
        f"{CONFIG['protocol_tag']} = {CONFIG['protocol_commit']}")
n_series, n_origins = len(dims), len(cal)

INK, INK2, GRID = '#1f2328', '#59636e', '#e6e8eb'
LEVEL_COLORS = ['#2a78d6', '#eb6834', '#2f9e6e', '#8a5cd1', '#59636e']
MODEL_COLORS = {'SN48': '#2a78d6', 'SN336': '#eb6834', 'SWA7': '#2f9e6e', 'Persistence': '#8a5cd1'}
plt.rcParams.update({'axes.spines.top': False, 'axes.spines.right': False, 'axes.edgecolor': INK2,
                     'axes.grid': True, 'grid.color': GRID, 'grid.linewidth': 0.8, 'font.size': 9.5})


def add_run(job, wall, rows_in, rows_out, forecasts=None, start_ts=None):
    runs_rows.append({
        'run_id': run_id, 'git_sha': CONFIG['build_commit'], 'protocol_tag': CONFIG['protocol_tag'], 'job': job, 'stage': 'all',
        'master': CONFIG['spark_master'], 'cores_logical': os.cpu_count(), 'cores_physical': None,
        'shuffle_partitions': CONFIG['shuffle_partitions'], 'input_partitions': None,
        'aqe_coalesce': spark.conf.get('spark.sql.adaptive.coalescePartitions.enabled', 'true') == 'true',
        'n_series': n_series, 'n_origins': n_origins, 'n_rows_in': rows_in, 'n_rows_out': rows_out, 'rep': 1, 'cold_warm': 'cold',
        'wall_s': round(wall, 2), 'series_per_s': n_series / wall, 'forecasts_per_s': (forecasts / wall) if forecasts else None,
        'start_ts': start_ts, 'env_json': json.dumps({'python': sys.version, 'spark': spark.version, 'pandas': pd.__version__,
                                                     'platform': platform.platform()}), 'event_log_path': 'eventlog/'})
'''))

# ---------------------------------------------------------------- J2
CELLS.append(md(r'''
## 1. J2 — Dự báo day-ahead của baseline cho mọi chuỗi

Một lượt Spark duy nhất: lọc chuỗi từ 8 ngày trước origin đầu tiên, `lag(x, 48·k)` với k = 1..7 trên cửa sổ `partitionBy(unique_id).orderBy(ds)` (một shuffle theo `unique_id`; lưới không có lỗ nhờ test FULL_GRID của NB18), rồi `explode` ra ba mô hình. Bảng hiệu chỉnh lịch origin được `broadcast`. Ghi theo `horizon_type / model / origin_month`, ZSTD, ghi đè động nên chạy lại chỉ thay đúng phân vùng.

**Kiểm tra trên toàn bộ kho** (không lấy mẫu):

- đủ dòng: mỗi mô hình có đúng `chuỗi × 180 × 48` dòng, khóa `(model, unique_id, origin, h)` không trùng;
- **không nhìn trước:** `info_max_ds ≤ origin`, `ds = origin + h·30 phút`, `h ∈ 1..48` ở mọi dòng;
- đầu vào co giãn (D8) chỉ xuất hiện ở các origin SEL đầu tiên;
- không có dòng `missing`; tỷ lệ dự phòng nhỏ.
'''))

CELLS.append(code(r'''
fc_path = store / 'forecasts'
spark.sparkContext.setJobGroup('J2', 'day-ahead baselines SN48/SN336/SWA7')
J2_TS = datetime.now(timezone.utc).isoformat()
fc = dayahead_baselines(series, cal, cal_s, run_id, CONFIG['input_min_present_share'], CONFIG['dayahead_models'])
timed('J2_dayahead_baselines', lambda: write_forecasts(fc, fc_path, CONFIG['forecast_write_partitions']))
fcs = spark.read.parquet(str(fc_path)).filter(F.col('horizon_type') == 'dayahead')

audit = timed('J2_audit', lambda: fcs.join(cal_s.select('origin', 'window'), 'origin').groupBy('model', 'window', 'status').agg(
    F.count('*').alias('rows'),
    F.sum((F.col('info_max_ds') > F.col('origin')).cast('long')).alias('lookahead'),
    F.sum((F.col('ds') != F.expr('timestampadd(MINUTE, 30 * h, origin)')).cast('long')).alias('bad_ds'),
    F.sum((~F.col('h').between(1, 48)).cast('long')).alias('bad_h'),
    F.sum(F.col('yhat').isNull().cast('long')).alias('null_yhat'),
    F.sum(F.col('inputs_rescaled').cast('long')).alias('rescaled'),
    F.max(F.when(F.col('inputs_rescaled'), F.col('origin'))).alias('last_rescaled_origin')).toPandas())
display(audit.sort_values(['model', 'window', 'status']))
audit.to_csv(out / 'tables' / 'forecast_status_audit.csv', index=False)
rows_per_model = audit.groupby('model')['rows'].sum()
require('FORECAST_ROWS', (rows_per_model == n_series * n_origins * 48).all() and set(rows_per_model.index) == set(CONFIG['dayahead_models']),
        rows_per_model.to_dict())
dups = timed('J2_unique', lambda: fcs.groupBy('model', 'unique_id', 'origin', 'h').count().filter('count > 1').count())
require('FORECAST_KEY_UNIQUE', dups == 0, dups)
require('NO_LOOKAHEAD', int(audit[['lookahead', 'bad_ds', 'bad_h']].to_numpy().sum()) == 0,
        audit[['lookahead', 'bad_ds', 'bad_h']].sum().to_dict())
check('NO_MISSING_STATUS', int(audit.loc[audit['status'] == 'missing', 'rows'].sum()) == 0 and int(audit['null_yhat'].sum()) == 0,
      int(audit.loc[audit['status'] == 'missing', 'rows'].sum()))
last_rescaled = audit['last_rescaled_origin'].dropna()
early_sel = pd.Timestamp(ORIGINS['SEL'][0]) + pd.Timedelta(days=7)
check('RESCALED_INPUTS_ONLY_EARLY_SEL', last_rescaled.empty or pd.Timestamp(last_rescaled.max()) <= early_sel,
      {'rows': int(audit['rescaled'].sum()), 'last_origin': str(last_rescaled.max()) if len(last_rescaled) else None})
tot = audit.groupby(['model', 'window'])['rows'].sum()
fb = (audit[audit['status'].str.startswith('fallback')].groupby(['model', 'window'])['rows'].sum() / tot).dropna()
check('FALLBACK_SHARE_BELOW_2PCT', fb.empty or float(fb.max()) < 0.02, fb.round(5).to_dict())
J2_ROWS = int(rows_per_model.sum())
add_run('J2_dayahead_baselines', query_seconds['J2_dayahead_baselines'], None, J2_ROWS, J2_ROWS, J2_TS)
'''))

# ---------------------------------------------------------------- reference tests
CELLS.append(md(r'''
## 2. Kiểm tra tương đương: Spark ↔ cài đặt tham chiếu ↔ `statsforecast`

**Tham chiếu pandas** (`reference_dayahead`) nhận **chỉ các dòng `ds ≤ origin`** của một chuỗi và tự tính ba baseline. Nếu kho Spark khớp với nó, thì các dự báo đó chắc chắn không dùng dữ liệu sau origin. Mẫu gồm cả 11 chuỗi L0–L2, 8 feeder và 12 hộ ngẫu nhiên, trên 8 origin chọn có chủ đích:

- 01/09 và 03/09/2013: đầu vào trước cửa sổ panel (D8);
- 19/01/2014: mục tiêu bị che;
- 20/01 và 26/01/2014: lag 48 và lag 336 rơi vào ngày bị che (dự phòng R3);
- 27/02/2014: origin cuối.

**`statsforecast`** (thư viện NB20 sẽ dùng) chạy `SeasonalNaive(48)`, `SeasonalNaive(336)`, `SeasonalWindowAverage(48, 7)` trên các chuỗi L0–L3 của mẫu ở origin 10/12/2013, nơi mọi đầu vào đầy đủ. Khớp nghĩa là định nghĩa baseline ở đây đúng với định nghĩa của thư viện.
'''))

CELLS.append(code(r'''
rng = np.random.default_rng(CONFIG['reference_seed'])
ids_top = dims.loc[dims['level'] <= 2, 'unique_id'].tolist()
ids_l3 = sorted(rng.choice(dims.loc[dims['level'] == 3, 'unique_id'].to_numpy(), CONFIG['reference_l3'], replace=False).tolist())
ids_l4 = sorted(rng.choice(dims.loc[dims['level'] == 4, 'unique_id'].to_numpy(), CONFIG['reference_l4'], replace=False).tolist())
ref_ids = ids_top + ids_l3 + ids_l4
ref_origins = [pd.Timestamp(o) for o in CONFIG['reference_origins']]
lo = min(ref_origins) - pd.Timedelta(days=SWA_K + 1)
hist_all = timed('T_reference_fetch', lambda: series.filter(F.col('unique_id').isin(ref_ids) & (F.col('ds') > ntz(lo)) & (F.col('ds') <= ntz(max(ref_origins))))
                 .select('unique_id', 'ds', 'y', 'n_meters', 'n_expected', 'is_masked', 'is_complete').toPandas())
parts = []
for uid, g in hist_all.groupby('unique_id'):
    for o in ref_origins:
        window = g[(g['ds'] <= o) & (g['ds'] > o - pd.Timedelta(days=SWA_K + 1))]
        parts.append(reference_dayahead(window, o, CONFIG['input_min_present_share']).assign(unique_id=uid))
ref = pd.concat(parts, ignore_index=True)
origin_text = [o.strftime('%Y-%m-%d %H:%M:%S') for o in ref_origins]
got = (fcs.filter(F.col('unique_id').isin(ref_ids) & F.col('origin').cast('string').isin(origin_text))
       .select('unique_id', 'origin', 'ds', 'h', 'model', 'yhat', 'status').toPandas())
cmp = ref.merge(got, on=['unique_id', 'origin', 'ds', 'h', 'model'], how='outer', indicator=True)
both = cmp['_merge'] == 'both'
a, b = cmp['yhat'].astype(float), cmp['yhat_ref'].astype(float)
value_ok = (np.isnan(a) & np.isnan(b)) | (np.abs(a - b) <= 1e-6 * np.maximum(1.0, np.abs(b)))
bad = cmp[~both | ~value_ok | (cmp['status'] != cmp['status_ref'])]
bad.head(50).to_csv(out / 'tables' / 'reference_mismatches.csv', index=False)
require('REFERENCE_EQUIVALENCE', len(bad) == 0 and both.sum() == len(ref_ids) * len(ref_origins) * 48 * len(CONFIG['dayahead_models']),
        {'compared': int(both.sum()), 'mismatches': len(bad), 'max_abs_diff': float(np.nanmax(np.abs(a - b)[both])) if both.any() else None,
         'statuses': cmp.loc[both, 'status'].value_counts().to_dict()})

try:
    from statsforecast import StatsForecast
    from statsforecast.models import SeasonalNaive, SeasonalWindowAverage
    has_sf = True
except Exception as error:
    has_sf, sf_error = False, repr(error)
if has_sf:
    o = pd.Timestamp(CONFIG['statsforecast_origin'])
    sf_ids = ids_top + ids_l3
    h_sf = hist_all[hist_all['unique_id'].isin(sf_ids) & (hist_all['ds'] <= o) & (hist_all['ds'] > o - pd.Timedelta(days=14))]
    h_sf = h_sf[['unique_id', 'ds', 'y']].copy()
    if h_sf['y'].isna().any() or h_sf.groupby('unique_id').size().min() < 14 * 48:
        check('STATSFORECAST_EQUIVALENCE', False, 'lịch sử không đầy đủ ở origin kiểm tra')
    else:
        sf = StatsForecast(models=[SeasonalNaive(season_length=48, alias='SN48'), SeasonalNaive(season_length=336, alias='SN336'),
                                   SeasonalWindowAverage(season_length=48, window_size=7, alias='SWA7')], freq='30min', n_jobs=1)
        fsf = sf.forecast(df=h_sf, h=48)
        fsf = fsf.reset_index() if 'unique_id' not in fsf.columns else fsf
        fsf = fsf.melt(id_vars=['unique_id', 'ds'], value_vars=['SN48', 'SN336', 'SWA7'], var_name='model', value_name='yhat_sf')
        c = fsf.merge(got[got['origin'] == o], on=['unique_id', 'ds', 'model'], how='left')
        diff = np.abs(c['yhat_sf'].astype(float) - c['yhat'].astype(float))
        check('STATSFORECAST_EQUIVALENCE', len(c) == len(sf_ids) * 48 * 3 and bool((diff <= 1e-5 * np.maximum(1.0, np.abs(c['yhat_sf']))).all()),
              {'compared': len(c), 'max_abs_diff': float(diff.max()), 'statsforecast': importlib.import_module('statsforecast').__version__})
else:
    check('STATSFORECAST_EQUIVALENCE', True, 'statsforecast không có: ' + sf_error, skip=True)
'''))

# ---------------------------------------------------------------- J3 / J4
CELLS.append(md(r'''
## 3. J3 — Job chấm điểm day-ahead; J4 — baseline intraday

**J3** là đường chấm chung cho mọi mô hình: `scored_rows` join kho dự báo với `series_all_levels` theo `(unique_id, ds)` (một sort-merge join, shuffle cả hai phía theo khóa), rồi `aggregate_eval` gom một lượt bằng `GROUPING SETS` thành tổng đủ theo `(mô hình, chuỗi, origin, nhóm h)` và `(…, 'all')`.

**J4** tính Persistence và SN48 intraday bằng `lag(x, 1..4)` và `lag(x, 48)` trên cùng cửa sổ theo chuỗi, `explode` theo h, rồi đi qua **cùng** hàm `aggregate_eval`. Kết quả ghi vào cùng bảng `eval`, phân vùng `horizon_type = intraday`.
'''))

CELLS.append(code(r'''
eval_path = store / 'eval'
spark.sparkContext.setJobGroup('J3', 'metrics job day-ahead (join + grouping sets)')
J3_TS = datetime.now(timezone.utc).isoformat()
ev_da = aggregate_eval(spark, scored_rows(fcs, series, cal, cal_s, CONFIG['windows']), 'eval_dayahead')
timed('J3_metrics_dayahead', lambda: write_eval(ev_da, eval_path, CONFIG['eval_write_partitions']))

spark.sparkContext.setJobGroup('J4', 'intraday baselines Persistence/SN48 h=1..4 -> eval')
J4_TS = datetime.now(timezone.utc).isoformat()
id_rows = intraday_baseline_rows(series, cal, cal_s, run_id, CONFIG['input_min_present_share'], CONFIG['intraday_horizon'])
ev_id = aggregate_eval(spark, id_rows.filter(F.col('window').isin(CONFIG['windows'])), 'eval_intraday')
timed('J4_intraday_baselines_eval', lambda: write_eval(ev_id, eval_path, CONFIG['eval_write_partitions']))

evs = spark.read.parquet(str(eval_path))
ev_counts = timed('J3_audit', lambda: evs.groupBy('horizon_type', 'model').agg(
    F.count('*').alias('rows'), F.sum('n').alias('n'), F.sum('n_missing_fc').alias('n_missing_fc'),
    F.sum('n_not_ok').alias('n_not_ok'), F.sum(F.when(F.col('h_bucket') == 'all', F.col('n'))).alias('n_all'),
    F.sum(F.when(F.col('h_bucket') == 'all', F.col('n_missing_fc'))).alias('missing_all'),
    F.sum(F.when(F.col('h_bucket') == 'all', F.col('n_not_ok'))).alias('not_ok_all')).toPandas())
display(ev_counts)
expected_rows = n_series * n_origins * 5
require('EVAL_ROWS', (ev_counts['rows'] == expected_rows).all() and len(ev_counts) == len(CONFIG['dayahead_models']) + 2,
        ev_counts[['horizon_type', 'model', 'rows']].to_dict('records'))
check('BUCKETS_SUM_TO_ALL', (ev_counts['n'] == 2 * ev_counts['n_all']).all(), ev_counts[['model', 'n', 'n_all']].to_dict('records'))
require('NO_MISSING_FORECASTS', int(ev_counts['missing_all'].sum()) == 0 and (ev_counts['n_missing_fc'] == 2 * ev_counts['missing_all']).all(),
        ev_counts[['horizon_type', 'model', 'missing_all', 'not_ok_all']].to_dict('records'))
add_run('J3_metrics_dayahead', query_seconds['J3_metrics_dayahead'], J2_ROWS, int(ev_counts.loc[ev_counts['horizon_type'] == 'dayahead', 'rows'].sum()), None, J3_TS)
n_id = int(ev_counts.loc[ev_counts['horizon_type'] == 'intraday', 'n_all'].sum())
add_run('J4_intraday_baselines_eval', query_seconds['J4_intraday_baselines_eval'], None,
        int(ev_counts.loc[ev_counts['horizon_type'] == 'intraday', 'rows'].sum()), n_id, J4_TS)
'''))

# ---------------------------------------------------------------- metrics
CELLS.append(md(r'''
## 4. Chỉ số theo chuỗi và theo cấp

Từ tổng đủ, mỗi chuỗi được gộp qua mọi origin của cửa sổ (`eval_series`), rồi gộp theo cấp (`eval_level`):

- **MAE, RMSE, nMAE, CV(RMSE)** gộp (pooled) trên mọi chuỗi của cấp;
- **MASE48** là trung bình đều của MASE48 từng chuỗi (thêm trung vị và WMASE theo năng lượng 28 ngày), **RMSSE48** tương tự;
- **MAPE** chỉ ở L0–L2;
- **Skill so với SN48** = 1 − chỉ số mô hình / chỉ số SN48, cùng cấp, cửa sổ và nhóm h.

Khoảng tin cậy và kiểm định (DM-HLN, bootstrap) để dành cho NB23.

**Kiểm tra:**

- origin 19/01/2014 không có mục tiêu nào được chấm, nên EVAL còn 118 origin hiệu dụng (D2);
- tính lại độc lập bằng pandas MAE và MASE48 của 11 chuỗi L0–L2, mọi mô hình, cả hai cửa sổ, từ chính kho dự báo và chuỗi gốc; kết quả phải khớp với đường Spark.
'''))

CELLS.append(code(r'''
per = timed('T_series_metrics', lambda: series_metrics(evs, dims))
per.to_parquet(store / 'eval_series.parquet', index=False)
wide = level_metrics(per)
long = to_long(wide)
long.to_parquet(store / 'eval_level.parquet', index=False)
wide.to_csv(out / 'tables' / 'eval_level_wide.csv', index=False)

masked = pd.Timestamp(CONFIG['masked_origin'])
m_rows = timed('T_masked', lambda: evs.filter((F.col('horizon_type') == 'dayahead') & (F.col('origin') == ntz(masked)))
               .agg(F.count('*').alias('rows'), F.sum('n').alias('n')).first().asDict())
l0_all = wide[(wide['horizon_type'] == 'dayahead') & (wide['level'] == 0) & (wide['h_bucket'] == 'all')]
eff = l0_all.set_index(['model', 'window'])['n_origins'].to_dict()
check('MASKED_ORIGIN_UNSCORED', (m_rows['n'] or 0) == 0 and m_rows['rows'] > 0
      and all(v == ORIGINS['EVAL'][2] - 1 for (m, w), v in eff.items() if w == 'EVAL'), {'masked_origin': m_rows, 'effective_origins': eff})

top_fc = fcs.filter(F.col('level') <= 2).select('model', 'unique_id', 'origin', 'ds', 'yhat').toPandas()
top_y = series.filter((F.col('level') <= 2) & (F.col('ds') > ntz(cal['origin'].min()))).select('unique_id', 'ds', 'y').toPandas()
rc = top_fc.merge(top_y, on=['unique_id', 'ds'], how='left').merge(cal[['origin', 'window']], on='origin')
rc = rc[rc['y'].notna()]
rc['ae'] = (rc['y'] - rc['yhat'].astype(float)).abs()
rc = rc.groupby(['model', 'window', 'unique_id'])['ae'].mean().rename('mae_pd').reset_index().merge(dims[['unique_id', 's48_mae']], on='unique_id')
rc['mase_pd'] = rc['mae_pd'] / rc['s48_mae']
sp_ = per[(per['horizon_type'] == 'dayahead') & (per['h_bucket'] == 'all') & (per['level'] <= 2)][['model', 'window', 'unique_id', 'mae', 'mase48']]
rc = rc.merge(sp_, on=['model', 'window', 'unique_id'], how='outer')
rel = (rc['mae_pd'] - rc['mae']).abs() / rc['mae_pd']
check('METRICS_RECOMPUTE_L0_L2', len(rc) == len(ids_top) * len(CONFIG['dayahead_models']) * 2 and bool((rel < 1e-9).all())
      and bool(((rc['mase_pd'] - rc['mase48']).abs() / rc['mase_pd'] < 1e-9).all()), {'rows': len(rc), 'max_rel_err': float(rel.max())})

show = wide[(wide['h_bucket'] == 'all')].pivot_table(index=['horizon_type', 'level'], columns=['window', 'model'], values='MASE48').round(3)
display(show)
show.to_csv(out / 'tables' / 'mase48_by_level.csv')
nmae = wide[(wide['h_bucket'] == 'all')].pivot_table(index=['horizon_type', 'level'], columns=['window', 'model'], values='nMAE').round(4)
display(nmae)
nmae.to_csv(out / 'tables' / 'nmae_by_level.csv')
'''))

# ---------------------------------------------------------------- figures
CELLS.append(md(r'''
## 5. Hình

- **B1:** MASE48 trung bình theo cấp của ba baseline day-ahead, SEL và EVAL.
- **B2:** MASE48 theo nhóm h (SN48 day-ahead) và theo h (Persistence intraday), mỗi đường một cấp.
- **B3:** nMAE từng ngày của chuỗi Total theo origin, SN48 và SWA7; khoảng trống là ngày bị che.
- **B4:** phân bố MASE48 của từng hộ (L4, EVAL).
'''))

CELLS.append(code(r'''
LEVEL_NAMES = ['L0 Tổng', 'L1 Tariff', 'L2 Tariff×ACORN', 'L3 Pseudo-feeder', 'L4 Hộ']
da = wide[(wide['horizon_type'] == 'dayahead') & (wide['h_bucket'] == 'all')]
fig, axes = plt.subplots(1, 2, figsize=(10.5, 3.4), sharey=True, sharex=True)
for ax, win in zip(axes, ['SEL', 'EVAL']):
    for j, m in enumerate(CONFIG['dayahead_models']):
        g = da[(da['window'] == win) & (da['model'] == m)].set_index('level').reindex(range(5))
        ax.scatter(g['MASE48'], np.arange(5) + (j - 1) * 0.18, s=36, color=MODEL_COLORS[m], label=m, zorder=3, edgecolor='white', linewidth=1)
    ax.set_yticks(range(5), LEVEL_NAMES)
    ax.invert_yaxis()
    ax.axvline(1, color=INK2, lw=0.8, ls='--')
    ax.set_xlabel('MASE48 (trung bình các chuỗi của cấp)')
    ax.set_title(f'B1 — Baseline day-ahead, {win}', loc='left', fontsize=10)
fig.tight_layout()
h_, l_ = axes[0].get_legend_handles_labels()
fig.legend(h_, l_, loc='upper center', ncol=3, frameon=False, bbox_to_anchor=(0.5, 1.08))
fig.savefig(out / 'figures' / 'B1_mase_by_level.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

fig, axes = plt.subplots(1, 2, figsize=(10.5, 3.4))
b = wide[(wide['horizon_type'] == 'dayahead') & (wide['model'] == 'SN48') & (wide['window'] == 'EVAL') & (wide['h_bucket'] != 'all')]
i = wide[(wide['horizon_type'] == 'intraday') & (wide['model'] == 'Persistence') & (wide['window'] == 'EVAL') & (wide['h_bucket'] != 'all')]
for lvl in range(5):
    g = b[b['level'] == lvl].sort_values('h_bucket')
    axes[0].plot(g['h_bucket'], g['MASE48'], marker='o', ms=4, lw=2, color=LEVEL_COLORS[lvl], label=LEVEL_NAMES[lvl])
    g = i[i['level'] == lvl].assign(hh=lambda d: d['h_bucket'].astype(int)).sort_values('hh')
    axes[1].plot(g['hh'], g['MASE48'], marker='o', ms=4, lw=2, color=LEVEL_COLORS[lvl], label=LEVEL_NAMES[lvl])
axes[0].set_xlabel('Nhóm bước h'); axes[0].set_ylabel('MASE48'); axes[0].set_title('B2a — SN48 day-ahead theo h, EVAL', loc='left', fontsize=10)
axes[1].set_xlabel('h (nửa giờ)'); axes[1].set_xticks([1, 2, 3, 4]); axes[1].set_title('B2b — Persistence intraday theo h, EVAL', loc='left', fontsize=10)
axes[1].legend(frameon=False, fontsize=8.5)
fig.tight_layout()
fig.savefig(out / 'figures' / 'B2_mase_by_horizon.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

daily = (evs.filter((F.col('horizon_type') == 'dayahead') & (F.col('level') == 0) & (F.col('h_bucket') == 'all'))
         .select('model', 'origin', 'n', 'sae', 'say').toPandas())
daily['nMAE'] = np.where(daily['n'] > 0, daily['sae'] / daily['say'], np.nan)
fig, ax = plt.subplots(figsize=(10.5, 3.4))
for m in ['SN48', 'SWA7']:
    g = daily[daily['model'] == m].sort_values('origin')
    ax.plot(g['origin'], g['nMAE'] * 100, lw=1.6, color=MODEL_COLORS[m], label=m)
ax.axvline(pd.Timestamp(ORIGINS['EVAL'][0]), color=INK2, lw=0.8, ls='--')
ax.annotate('EVAL →', (pd.Timestamp(ORIGINS['EVAL'][0]), 1.0), xycoords=('data', 'axes fraction'), xytext=(4, -2), textcoords='offset points', fontsize=8.5, color=INK2, va='top')
ax.set_ylabel('nMAE ngày (%)')
ax.set_title('B3 — Sai số day-ahead của chuỗi Total theo origin', loc='left', fontsize=10)
ax.legend(frameon=False, ncol=2, loc='upper left')
fig.savefig(out / 'figures' / 'B3_total_daily_nmae.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)
daily.to_csv(out / 'tables' / 'total_daily_dayahead.csv', index=False)

fig, ax = plt.subplots(figsize=(6.5, 3.4))
l4 = per[(per['horizon_type'] == 'dayahead') & (per['level'] == 4) & (per['window'] == 'EVAL') & (per['h_bucket'] == 'all')]
for m in CONFIG['dayahead_models']:
    v = np.sort(l4.loc[l4['model'] == m, 'mase48'].dropna().to_numpy())
    ax.plot(v, np.arange(1, len(v) + 1) / len(v), lw=2, color=MODEL_COLORS[m], label=f'{m} (trung vị {np.median(v):.2f})')
ax.axvline(1, color=INK2, lw=0.8, ls='--')
ax.set_xlim(0.95 * np.nanpercentile(l4['mase48'], 0.5), 1.05 * np.nanpercentile(l4['mase48'], 99.5))
ax.set_xlabel('MASE48 của từng hộ'); ax.set_ylabel('Tỷ lệ hộ (tích lũy)')
ax.set_title('B4 — Phân bố MASE48 cấp hộ, EVAL', loc='left', fontsize=10)
ax.legend(frameon=False, loc='upper left')
fig.savefig(out / 'figures' / 'B4_household_mase_ecdf.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)
'''))

# ---------------------------------------------------------------- runs + package
CELLS.append(md(r'''
## 6. Bảng `runs`, schema, manifest và ZIP

`runs` có một dòng cho mỗi job J2–J4, gồm thời gian, số dòng và throughput (dự báo mỗi giây); thời gian các bước con nằm trong `summary.json`. Thư mục `STORE/` là dataset đầu vào cho NB20 trở đi (mô hình mới so với baseline) và NB23 (chọn mô hình, reconcile). Bạn tải lên Kaggle **nguyên thư mục này**, kèm `STORE_MANIFEST.json`.
'''))

CELLS.append(code(r'''
runs = pd.DataFrame(runs_rows)
runs.to_parquet(store / 'runs.parquet', index=False)
display(runs[['job', 'wall_s', 'n_rows_in', 'n_rows_out', 'forecasts_per_s']])
schemas = {
    'forecasts': {c: str(t) for c, t in spark.read.parquet(str(fc_path)).dtypes},
    'eval': {c: str(t) for c, t in evs.dtypes},
    'eval_series': {c: str(t) for c, t in per.dtypes.items()},
    'eval_level': {c: str(t) for c, t in long.dtypes.items()},
    'selection': ['run_id', 'unique_id', 'level', 'horizon_type', 'chosen_model', 'score_mase48', 'runner_up', 'sn48_score', 'rule', 'flag_review', 'flag_date'],
    'reconcile_diag': ['run_id', 'origin', 'reconciler', 'max_coherence_err', 'base_incoh_L0', 'base_incoh_L1', 'base_incoh_L2', 'base_incoh_L3', 'wall_s'],
    'agg_curve': ['run_id', 'seed', 'N', 'draw_id', 'model', 'W_mean_kwh', 'cv_rmse', 'nmae', 'mase48'],
    'runs': list(runs.columns),
}
(store / 'schemas.json').write_text(json.dumps(schemas, ensure_ascii=False, indent=2), encoding='utf-8')

files = []
for p in sorted(store.rglob('*')):
    if p.is_file() and not p.name.startswith(('.', '_')):
        files.append({'path': p.relative_to(store).as_posix(), 'bytes': p.stat().st_size, 'sha256': sha256(p)})
manifest = {'run_id': run_id, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
            'build_commit': CONFIG['build_commit'], 'protocol_sha256': CONFIG['protocol_sha256'],
            'input_data_manifest_sha256': CONFIG['expected_data_manifest_sha256'], 'n_series': n_series, 'n_origins': n_origins,
            'forecast_rows': J2_ROWS, 'models_dayahead': CONFIG['dayahead_models'], 'models_intraday': ['Persistence', 'SN48'], 'files': files}
manifest['store_files_manifest_sha256'] = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()
(store / 'STORE_MANIFEST.json').write_text(json.dumps(manifest, indent=2), encoding='utf-8')
summary = {'run_id': run_id, 'notebook': '19_backtest_harness_cpu.ipynb', 'checks': checks, 'query_seconds': query_seconds,
           'forecast_rows': J2_ROWS, 'eval_counts': ev_counts.to_dict('records'),
           'store_files_manifest_sha256': manifest['store_files_manifest_sha256'], 'store_bytes': sum(f['bytes'] for f in files),
           'headline': wide[(wide['h_bucket'] == 'all')][['horizon_type', 'model', 'window', 'level', 'MASE48', 'nMAE', 'n_origins']].to_dict('records')}
(out / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
(out / 'config.json').write_text(json.dumps(CONFIG, ensure_ascii=False, indent=2), encoding='utf-8')
pd.DataFrame(checks).to_csv(out / 'checks.csv', index=False)
archive = out.with_name(run_id + '_EVIDENCE.zip')
small = {'STORE_MANIFEST.json', 'eval_level.parquet', 'eval_series.parquet', 'origins.parquet', 'runs.parquet', 'schemas.json'}
with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as bundle:   # evidence only; forecasts/ and eval/ stay folders
    for p in sorted(out.rglob('*')):
        rel = p.relative_to(out)
        if p.is_file() and (rel.parts[0] != 'STORE' or (len(rel.parts) == 2 and rel.name in small)):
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
    cell['id'] = f'nb19-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol commit', PROTOCOL_COMMIT, '| build commit', BUILD_COMMIT)
