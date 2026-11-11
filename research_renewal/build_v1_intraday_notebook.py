"""Build 22_v1_intraday_component_cpu.ipynb (V2 forecast factory: the V1 deep-learning intraday component in the V2 schema)."""

import hashlib
import json
import pprint
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '22_v1_intraday_component_cpu.ipynb'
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
# NB22 — Thành phần intraday V1 (LSTM, gate) trong schema V2 (chỉ CPU)

Thiết kế mục 3.4: "họ intraday V1" dùng lại dự báo TEST của V1, **không train lại**. NB10 (V1) đã chấm 14 mô hình trên 27.697.598 cửa sổ h = 1 của 5.193 công tơ, tháng 11/2013–02/2014. Notebook này:

1. **Kiểm và tái tạo.** Kiểm sha256 của `keys.npy`, `predictions.npy`, `target.npy` theo manifest của từng tháng. Tính lại MAE và RMSE của cả 14 mô hình và so với `test_metrics.csv` của NB10; gate (Phối hợp thích nghi LSTM–LightGBM) là **0,07395329** kWh.
2. **Giải mã khóa** `uint64` (32 bit cao = số MAC, 32 bit thấp = giây của nhãn nguồn) và đối chiếu với `prediction_examples.csv`.
3. **Kiểm chứng ánh xạ thời gian.** V1 để ngỏ ngữ nghĩa nhãn (`time_policy.json`). NB17 của V2 đã chốt nhãn nguồn = `ts_end` = `ds`. Hai phép kiểm khép lại câu hỏi này: `target` của V1 phải bằng `y` của V2 tại `ds`, và Persistence của V1 phải bằng x(ds − 30 phút) của V2.
4. **So cặp ở cấp hộ, h = 1, trên đúng cùng tập khóa:** gate, LSTM gốc, LightGBM của V1 so với Persistence và SN48 của V2, và `GBM_ID` của NB21b (nếu gắn output NB21b). Kèm sign test theo hộ.
5. **BU lên L0–L3** (`V1_gate_BU`, `V1_LSTM_BU`). V1 chỉ có dự báo ở các cửa sổ đủ điều kiện, nên khe thiếu của một hộ được thay bằng Persistence rồi SN48 (quy tắc R3); tỷ lệ thay được báo theo cấp.

V1 chỉ có dự báo cho cửa sổ EVAL (TEST của V1), không có SEL. Vì vậy các mô hình V1 **không tham gia chọn mô hình** theo SEL ở NB23; chúng được báo như thành phần so sánh (D13).

### Chạy trên Kaggle
Gắn `v2-hierarchy-data` (DATA NB18), output NB19, **output NB10 của V1** (gồm `test_prediction_manifest.json`, `test_metrics.csv` và 4 thư mục tháng có `.npy`) và, tùy chọn, output NB21b (cần `STORE/forecasts` và `STORE/eval`). Chỉ cần CPU. Dự kiến dưới 1 giờ.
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
    'data_root': '',
    'store19_root': '',
    'v1_root': '',                              # thư mục chứa test_prediction_manifest.json của NB10
    'store21b_root': '',                        # tùy chọn
    'verify_input_hashes': True,
    'expected_data_manifest_sha256': %r,
    'expected_series': 4467,
    'expected_households': 4367,
    'v1_test_rows': 27697598,
    'v1_gate_mae': 0.07395329407805246,
    'v1_models': {'Persistence': 'V1_Persistence', 'Seasonal Naïve 48': 'V1_SN48', 'LightGBM': 'V1_LightGBM',
                  'LSTM gốc': 'V1_LSTM', 'Phối hợp thích nghi LSTM–LightGBM': 'V1_gate'},
    'bu_models': ['V1_gate', 'V1_LSTM'],
    'spark_master': 'local[4]',
    'cores': 4,
    'driver_memory': '8g',
    'shuffle_partitions': 64,
    'forecast_write_partitions': 8,
    'eval_write_partitions': 8,
    'windows': ['EVAL'],
    'input_min_present_share': 0.95,
    'match_tol': 1e-6,
    'min_match_share': 0.99,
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
import matplotlib
import matplotlib.pyplot as plt
import pyarrow as pa, pyarrow.parquet as pq
from scipy import stats
from IPython.display import display, FileLink
from pyspark.sql import SparkSession

run_id = 'V2_22_V1ID_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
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
    return found


def verify(root, manifest_name, key, label, expected=None, only_prefix=None):
    manifest = json.loads((root / manifest_name).read_text(encoding='utf-8'))
    recomputed = hashlib.sha256(json.dumps(manifest['files'], sort_keys=True).encode()).hexdigest()
    require(label + '_MANIFEST_HASH', recomputed == (expected or manifest[key]), recomputed)
    if CONFIG['verify_input_hashes']:
        fs = [f for f in manifest['files'] if only_prefix is None or f['path'].startswith(only_prefix)]
        bad = [f['path'] for f in fs if not (root / f['path']).is_file() or sha256(root / f['path']) != f['sha256']]
        require(label + '_FILES_INTACT', bool(fs) and not bad, f'{len(fs)} tệp, lệch: {bad[:5]}')
    c = root.parent / 'checks.csv'
    if c.is_file():
        c = pd.read_csv(c)
        bad = c[~c['status'].isin(['PASS', 'SKIP']) & ~c['check'].isin(INFO_CHECKS)]
        require(label + '_RUN_ALL_PASS', bad.empty, {'counts': c['status'].value_counts().to_dict(), 'blocking': bad['check'].tolist()})
    return manifest


# Checks that only report HOW something ran (training path, fraction reached); they never affect forecast correctness.
INFO_CHECKS = {'DISTRIBUTED_TRAINING', 'PILOT_NUM_WORKERS', 'OOM_SHIELD', 'ID_LARGEST_FRACTION_TRAINED', 'FULL_DATA_TRAINED'}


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
v1_root = Path(CONFIG['v1_root']) if CONFIG['v1_root'] else None
if v1_root is None:
    hits = find_manifests('test_prediction_manifest.json', lambda v: v.get('rows') == CONFIG['v1_test_rows'], 'test_metrics.csv')
    require('V1_FOUND', len(hits) >= 1, hits)
    v1_root = hits[0]
store21b = Path(CONFIG['store21b_root']) if CONFIG['store21b_root'] else None
if store21b is None:
    hits = find_manifests('STORE_MANIFEST.json', same_data('V2_21B_GBMID_'), 'forecasts')
    store21b = hits[-1] if hits else None
print('DATA NB18 :', data_root, '\nSTORE NB19:', store19, '\nV1 NB10   :', v1_root, '\nSTORE 21b :', store21b)
verify(data_root, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', 'DATA', DATA_HASH)
m19 = verify(store19, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', 'STORE19')
m21b = verify(store21b, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', 'STORE21B') if store21b else None
if store21b is None:
    check('STORE21B_FOUND', True, 'không gắn output NB21b: bảng so cặp không có GBM_ID', skip=True)

# V1 month files: located by month manifest (month + key hash), verified by sha256.
v1_manifest = read_json(v1_root / 'test_prediction_manifest.json')
MODEL_ORDER = v1_manifest['months'][0]['model_order']
months = {}
# NB10 writes the arrays to <run>_DATA/<month>/predictions/ next to PREDICTION_MANIFEST.json (the evidence copy has no .npy)
npy_dirs = sorted({p.parent for p in Path(CONFIG['input_root']).rglob('predictions.npy')})
def month_manifest(d):
    for name in ('PREDICTION_MANIFEST.json', 'prediction_manifest.json'):
        if (d / name).is_file():
            return read_json(d / name) or {}
    return {}
def sizes_match(d, m):
    return all((d / f['path']).is_file() and (d / f['path']).stat().st_size == f['bytes'] for f in m['files'])
print('thư mục có predictions.npy:', [str(d) for d in npy_dirs])
for m in v1_manifest['months']:
    require(f"V1_MODEL_ORDER_{m['month']}", m['model_order'] == MODEL_ORDER, m['model_order'])
    cands = [d for d in npy_dirs if sizes_match(d, m) and month_manifest(d).get('key_sha256', m['key_sha256']) == m['key_sha256']
             and month_manifest(d).get('month', m['month']) == m['month']]
    require(f"V1_MONTH_FOUND_{m['month']}", len(cands) >= 1,
            {'found': [str(c) for c in cands], 'dirs_with_predictions_npy': [str(d) for d in npy_dirs],
             'hint': 'gắn thư mục <run>_DATA của NB10 (chứa <tháng>/predictions/*.npy)'})
    d = cands[0]
    if CONFIG['verify_input_hashes']:
        bad = [f['path'] for f in m['files'] if sha256(d / f['path']) != f['sha256']]
        require(f"V1_MONTH_FILES_INTACT_{m['month']}", not bad, f"{d}: lệch {bad}")
    months[m['month']] = (d, m['rows'])
print({k: str(v[0]) for k, v in months.items()})

spark = (SparkSession.builder.master(CONFIG['spark_master']).appName('NB22_v1_intraday')
         .config('spark.driver.memory', CONFIG['driver_memory'])
         .config('spark.sql.shuffle.partitions', str(CONFIG['shuffle_partitions']))
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.sql.sources.partitionOverwriteMode', 'dynamic')
         .config('spark.sql.sources.partitionColumnTypeInference.enabled', 'false')
         .config('spark.sql.autoBroadcastJoinThreshold', str(64 * 1024 * 1024))
         .config('spark.eventLog.enabled', 'true')
         .config('spark.eventLog.dir', (out / 'eventlog').resolve().as_uri())
         .config('spark.local.dir', str(scratch / 'spark'))
         .getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
dims = pd.read_parquet(data_root / 'dim_series.parquet')
hh = pd.read_parquet(data_root / 'dim_household.parquet')
require('SERIES_IN_DIMS', len(dims) == CONFIG['expected_series'] and len(hh) == CONFIG['expected_households'], dims['level'].value_counts().sort_index().to_dict())
series = spark.read.parquet(str(data_root / 'series_all_levels'))
cal = origin_calendar(ORIGINS)
cal_s = calendar_sdf(spark, cal)
require('TEST_LOCK', assert_test_lock(CONFIG['windows'], CONFIG['protocol_commit'], CONFIG['protocol_tag']),
        f"{CONFIG['protocol_tag']} = {CONFIG['protocol_commit']}")
INK, INK2, GRID = '#1f2328', '#59636e', '#e6e8eb'
MODEL_COLORS = {'V1_gate': '#c2408a', 'V1_LSTM': '#8a5cd1', 'V1_LightGBM': '#2f9e6e', 'V1_Persistence': '#b3b3b3',
                'Persistence': '#8a5cd1', 'SN48': '#2a78d6', 'GBM_ID': '#1f2328', 'GBM_ID_agg': '#d4a017', 'GBM_ID_kwh_BU': '#7a7a7a',
                'V1_gate_BU': '#c2408a', 'V1_LSTM_BU': '#8a5cd1'}
plt.rcParams.update({'axes.spines.top': False, 'axes.spines.right': False, 'axes.edgecolor': INK2,
                     'axes.grid': True, 'grid.color': GRID, 'grid.linewidth': 0.8, 'font.size': 9.5})


def add_run(job, wall, n_series_job, rows_in, rows_out, extra=None):
    runs_rows.append({'run_id': run_id, 'git_sha': CONFIG['build_commit'], 'protocol_tag': CONFIG['protocol_tag'], 'job': job,
                      'stage': 'all', 'master': CONFIG['spark_master'], 'cores_logical': os.cpu_count(), 'cores_physical': None,
                      'shuffle_partitions': CONFIG['shuffle_partitions'], 'input_partitions': None, 'aqe_coalesce': True,
                      'n_series': n_series_job, 'n_origins': int((cal['window'] == 'EVAL').sum()), 'n_rows_in': rows_in,
                      'n_rows_out': rows_out, 'rep': 1, 'cold_warm': 'cold', 'wall_s': round(wall, 2),
                      'series_per_s': n_series_job / wall if wall else None, 'forecasts_per_s': None, 'start_ts': None,
                      'env_json': json.dumps({'python': sys.version, 'spark': spark.version, 'pandas': pd.__version__,
                                              'platform': platform.platform(), **(extra or {})}, default=str),
                      'event_log_path': 'eventlog/'})
    pd.DataFrame(runs_rows).to_csv(out / 'tables' / 'runs_progress.csv', index=False)
'''))

# ---------------------------------------------------------------- reproduce + decode
CELLS.append(md(r'''
## 1. Tái tạo MAE/RMSE của NB10 và giải mã khóa

Mỗi tháng được đọc bằng `np.load(mmap_mode='r')`, cộng dồn tổng |e| và e² bằng float64 cho cả 14 mô hình, rồi ghi ra Parquet: `meter_id`, giây của nhãn, `target` và 5 cột dự báo cần dùng. Khóa được giải mã: `meter = 'MAC' + 6 chữ số của (key >> 32)`, `giây = key & 0xFFFFFFFF`.
'''))

CELLS.append(code(r'''
v1_path = scratch / 'v1_test'
v1_path.mkdir()
use = {name: MODEL_ORDER.index(name) for name in CONFIG['v1_models']}
sae, sse, n_all = np.zeros(len(MODEL_ORDER)), np.zeros(len(MODEL_ORDER)), 0
examples = []
T0 = time.perf_counter()
for month, (d, rows) in months.items():
    keys = np.load(d / 'keys.npy', mmap_mode='r')
    pred = np.load(d / 'predictions.npy', mmap_mode='r')
    tgt = np.load(d / 'target.npy', mmap_mode='r')
    require(f'V1_SHAPES_{month}', keys.shape == (rows,) and pred.shape == (rows, len(MODEL_ORDER)) and tgt.shape == (rows,),
            {'keys': keys.shape, 'pred': pred.shape, 'target': tgt.shape, 'dtypes': [str(keys.dtype), str(pred.dtype), str(tgt.dtype)]})
    for a in range(0, rows, 2_000_000):
        b = min(rows, a + 2_000_000)
        e = pred[a:b].astype(np.float64) - np.asarray(tgt[a:b], dtype=np.float64)[:, None]
        sae += np.abs(e).sum(axis=0)
        sse += (e * e).sum(axis=0)
        k = np.asarray(keys[a:b], dtype=np.uint64)
        tbl = pa.table({'meter_num': (k >> np.uint64(32)).astype(np.int64), 'secs': (k & np.uint64(0xFFFFFFFF)).astype(np.int64),
                        'target': np.asarray(tgt[a:b], dtype=np.float64),
                        **{CONFIG['v1_models'][name]: np.asarray(pred[a:b, i], dtype=np.float32) for name, i in use.items()}})
        pq.write_table(tbl, v1_path / f'{month}_{a:09d}.parquet', compression='zstd')
    n_all += rows
    ex_path = next((x for x in (d / 'prediction_examples.csv', v1_root / month / 'prediction_examples.csv') if x.is_file()), d / 'prediction_examples.csv')
    if ex_path.is_file():
        ex = pd.read_csv(ex_path, encoding='utf-8-sig')
        kk = np.asarray(keys, dtype=np.uint64)
        num = ex['meter'].str[3:].astype(np.int64).to_numpy().astype(np.uint64)
        secs = ((pd.to_datetime(ex['timestamp']) - pd.Timestamp('1970-01-01')) // pd.Timedelta(seconds=1)).to_numpy().astype(np.uint64)
        want = (num << np.uint64(32)) | secs
        order = np.argsort(kk)
        pos = np.searchsorted(kk[order], want)
        pos = np.minimum(pos, len(order) - 1)
        hit = kk[order][pos] == want
        idx = order[pos]
        diff_t = np.where(hit, np.abs(np.asarray(tgt)[idx] - ex['actual_kwh'].to_numpy()), np.inf)
        diff_p = np.where(hit[:, None], np.abs(np.asarray(pred)[idx] - ex[MODEL_ORDER].to_numpy(dtype=np.float64)), np.inf)
        examples.append({'month': month, 'examples': len(ex), 'found': int(hit.sum()), 'max_target_diff': float(diff_t.max()),
                         'max_pred_diff': float(diff_p.max())})
    del keys, pred, tgt
add_run('V1_load', time.perf_counter() - T0, 0, n_all, n_all)
ref = pd.read_csv(v1_root / 'test_metrics.csv', encoding='utf-8-sig')
ref = ref[ref['scope'] == 'TEST'].set_index('model')
repro = pd.DataFrame({'model': MODEL_ORDER, 'rows': n_all, 'MAE_kwh': sae / n_all, 'RMSE_kwh': np.sqrt(sse / n_all)})
repro['MAE_NB10'] = repro['model'].map(ref['MAE_kwh'])
repro['RMSE_NB10'] = repro['model'].map(ref['RMSE_kwh'])
repro['abs_diff_MAE'] = (repro['MAE_kwh'] - repro['MAE_NB10']).abs()
repro['abs_diff_RMSE'] = (repro['RMSE_kwh'] - repro['RMSE_NB10']).abs()
display(repro)
repro.to_csv(out / 'tables' / 'v1_reproduction.csv', index=False)
gate = repro.set_index('model').loc['Phối hợp thích nghi LSTM–LightGBM']
require('V1_ROWS', n_all == CONFIG['v1_test_rows'], n_all)
require('V1_MAE_REPRODUCED', float(repro[['abs_diff_MAE', 'abs_diff_RMSE']].max().max()) < 1e-6
        and abs(gate['MAE_kwh'] - CONFIG['v1_gate_mae']) < 1e-6,
        {'gate_MAE': float(gate['MAE_kwh']), 'max_abs_diff': float(repro[['abs_diff_MAE', 'abs_diff_RMSE']].max().max())})
check('V1_KEYS_DECODE_MATCH_EXAMPLES', bool(examples) and all(e['found'] == e['examples'] and e['max_target_diff'] < 1e-9
                                                               and e['max_pred_diff'] < 1e-6 for e in examples), examples, skip=not examples)
'''))

# ---------------------------------------------------------------- align to V2
CELLS.append(md(r'''
## 2. Ánh xạ sang V2 và kiểm chứng thời gian

`ds = timestamp_seconds(giây)` (UTC, kiểu NTZ); `unique_id` = `l4_id` của hộ có `meter_id` trùng, nên chỉ hộ trong panel V2 được giữ. Lưới đối chiếu là mọi (hộ, khe) có ngày origin `to_date(ds − 30 phút)` thuộc EVAL; trên lưới có Persistence x(ds−1) và SN48 x(ds−48) của V2 (giá trị đầu vào D8).

**Kiểm tra:**
- `target` của V1 = `y` của V2 (sai lệch ≤ 1e−6) trên phần lớn số khóa. Nếu nhãn bị lệch nửa giờ, tỷ lệ này sẽ sụp, nên notebook cũng báo tỷ lệ khớp khi dịch ±30 phút để đối chứng;
- Persistence của V1 = x(ds−1) của V2;
- tỷ lệ phủ: phần trăm khe EVAL có `y` mà V1 có dự báo.
'''))

CELLS.append(code(r'''
T1 = time.perf_counter()
mp = F.broadcast(spark.createDataFrame(hh[['meter_id', 'l4_id']]).withColumnRenamed('l4_id', 'unique_id'))
V1M = list(CONFIG['v1_models'].values())
v1 = (spark.read.parquet(str(v1_path))
      .withColumn('meter_id', F.format_string('MAC%06d', F.col('meter_num')))
      .withColumn('ds', F.timestamp_seconds('secs').cast('timestamp_ntz')))
v1p = v1.join(mp, 'meter_id')
eval_days = cal.loc[cal['window'] == 'EVAL', 'origin']
lo, hi = eval_days.min(), eval_days.max() + pd.Timedelta(days=1)
x, _ = input_value(CONFIG['input_min_present_share'])
w = Window.partitionBy('unique_id').orderBy('ds')
grid = (series.filter((F.col('level') == 4) & (F.col('ds') > ntz(lo - pd.Timedelta(days=8))) & (F.col('ds') <= ntz(hi + pd.Timedelta(hours=1))))
        .select('unique_id', 'ds', 'y', x.alias('x'))
        .withColumn('p1', F.lag('x', 1).over(w)).withColumn('s48', F.lag('x', SLOTS_PER_DAY).over(w))
        .withColumn('s336', F.lag('x', SLOTS_PER_DAY * SWA_K).over(w))
        .withColumn('y_prev', F.lag('y', 1).over(w)).withColumn('y_next', F.lead('y', 1).over(w))
        .filter((F.col('ds') > ntz(lo)) & (F.col('ds') <= ntz(hi)))
        .withColumn('origin', F.to_date(F.col('ds') - F.expr('INTERVAL 30 MINUTES')).cast('timestamp_ntz')))
l4_path = scratch / 'l4_eval'
timed('V1_align', lambda: grid.join(v1p.select('unique_id', 'ds', 'target', *V1M), ['unique_id', 'ds'], 'left')
      .write.mode('overwrite').parquet(str(l4_path)))
l4 = spark.read.parquet(str(l4_path))
tol = CONFIG['match_tol']
a = l4.agg(F.count('*').alias('grid_rows'), F.sum(F.col('y').isNotNull().cast('long')).alias('grid_with_y'),
           F.sum(F.col('target').isNotNull().cast('long')).alias('v1_rows'),
           F.sum((F.col('target').isNotNull() & F.col('y').isNotNull()).cast('long')).alias('v1_with_y'),
           F.sum((F.col('target').isNotNull() & F.col('y').isNull()).cast('long')).alias('v1_where_y_null'),
           F.sum((F.abs(F.col('target') - F.col('y')) <= tol).cast('long')).alias('match_ds'),
           F.sum((F.abs(F.col('target') - F.col('y_prev')) <= tol).cast('long')).alias('match_ds_minus_30'),
           F.sum((F.abs(F.col('target') - F.col('y_next')) <= tol).cast('long')).alias('match_ds_plus_30'),
           F.sum((F.col('V1_Persistence').isNotNull() & F.col('p1').isNotNull()).cast('long')).alias('pers_pairs'),
           F.sum((F.abs(F.col('V1_Persistence') - F.col('p1')) <= tol).cast('long')).alias('pers_match')).first().asDict()
v1_counts = v1.agg(F.count('*').alias('rows'), F.countDistinct('meter_id').alias('meters')).first().asDict()
v1p_counts = v1p.agg(F.count('*').alias('rows'), F.countDistinct('unique_id').alias('households')).first().asDict()
outside = v1p_counts['rows'] - a['v1_rows']
align = {**{f'v1_{k}': v for k, v in v1_counts.items()}, **{f'panel_{k}': v for k, v in v1p_counts.items()}, **a,
         'v1_panel_rows_outside_EVAL_grid': outside}
for k in ('match_ds', 'match_ds_minus_30', 'match_ds_plus_30'):
    align[k + '_share'] = a[k] / max(a['v1_with_y'], 1)
align['pers_match_share'] = a['pers_match'] / max(a['pers_pairs'], 1)
align['coverage_share'] = a['v1_with_y'] / max(a['grid_with_y'], 1)
pd.Series(align).to_csv(out / 'tables' / 'v1_alignment.csv')
display(pd.Series(align))
require('V1_HOUSEHOLDS_IN_PANEL', v1p_counts['households'] > 0.9 * CONFIG['expected_households'], v1p_counts)
require('V1_TARGET_MATCHES_V2_Y', align['match_ds_share'] >= CONFIG['min_match_share']
        and align['match_ds_share'] > max(align['match_ds_minus_30_share'], align['match_ds_plus_30_share']) + 0.2,
        {k: round(align[k], 6) for k in ('match_ds_share', 'match_ds_minus_30_share', 'match_ds_plus_30_share')})
require('V1_PERSISTENCE_MATCHES_V2', align['pers_match_share'] >= CONFIG['min_match_share'], round(align['pers_match_share'], 6))
check('V1_ROWS_OUTSIDE_EVAL_GRID', outside >= 0, f'{outside} dòng V1 của hộ panel nằm ngoài lưới EVAL (vd. 01/11 00:00 thuộc ngày origin 31/10)')
cov = (l4.filter(F.col('y').isNotNull()).groupBy('unique_id')
       .agg((F.sum(F.col('target').isNotNull().cast('long')) / F.count('*')).alias('coverage')).toPandas())
cov.to_csv(out / 'tables' / 'v1_coverage_by_household.csv', index=False)
print(cov['coverage'].describe())
add_run('V1_align', time.perf_counter() - T1, CONFIG['expected_households'], v1_counts['rows'], a['grid_rows'])
'''))

# ---------------------------------------------------------------- paired comparison L4
CELLS.append(md(r'''
## 3. So cặp ở cấp hộ, h = 1, trên cùng tập khóa

Tập chung: mọi khóa (hộ, ds) mà V1 có dự báo, V2 có `y`, và mọi mô hình so sánh đều có dự báo. `GBM_ID` (h = 1) lấy từ kho của NB21b nếu được gắn. Với mỗi mô hình: MAE gộp, nMAE, MASE48 trung bình và trung vị theo hộ. **Sign test** theo hộ: số hộ mà gate V1 có MAE thấp hơn từng đối thủ, với p-value của kiểm định nhị thức hai phía.
'''))

CELLS.append(code(r'''
T2 = time.perf_counter()
cmp_df = l4.filter(F.col('target').isNotNull() & F.col('y').isNotNull()).select(
    'unique_id', 'ds', 'y', *[F.col(m).cast('double').alias(m) for m in V1M],
    F.col('p1').alias('Persistence'), F.col('s48').alias('SN48'))
CMP = V1M + ['Persistence', 'SN48']
# NB21b builds before 2b143f5 did not store household GBM_ID; then compare per household through its eval_series (D13d')
gid_stored = store21b is not None and (store21b / 'forecasts' / 'horizon_type=intraday' / 'model=GBM_ID').is_dir()
if store21b is not None and not gid_stored:
    check('GBM_ID_H1_IN_STORE21B', True, 'kho NB21b không có GBM_ID cấp hộ: so qua eval_series (MAE theo hộ, khóa không chung)', skip=True)
if gid_stored:
    gid = (spark.read.parquet(str(store21b / 'forecasts'))
           .filter((F.col('horizon_type') == 'intraday') & (F.col('model') == 'GBM_ID') & (F.col('h') == 1))
           .select('unique_id', 'ds', F.col('yhat').cast('double').alias('GBM_ID')))
    cmp_df = cmp_df.join(gid, ['unique_id', 'ds'], 'left')
    CMP.append('GBM_ID')
common = cmp_df.filter(sum(F.col(m).isNull().cast('int') for m in CMP) == 0)
per_hh = timed('L4_common', lambda: common.groupBy('unique_id').agg(
    F.count('*').alias('n'), F.sum(F.abs('y')).alias('say'),
    *[F.sum(F.abs(F.col('y') - F.col(m))).alias(f'sae_{m}') for m in CMP]).toPandas())
n_v1_with_y = align['v1_with_y']
check('COMMON_SET_SIZE', int(per_hh['n'].sum()) > 0.9 * n_v1_with_y,
      {'common_rows': int(per_hh['n'].sum()), 'v1_rows_with_y': n_v1_with_y, 'models': CMP})
per_hh = per_hh.merge(dims[['unique_id', 's48_mae', 'mase_eligible']], on='unique_id', how='left')
rows = []
elig = per_hh['mase_eligible'].fillna(False).astype(bool)
for m in CMP:
    mae_h = per_hh[f'sae_{m}'] / per_hh['n']
    mase = (mae_h / per_hh['s48_mae'])[elig]
    rows.append({'model': m, 'rows': int(per_hh['n'].sum()), 'households': len(per_hh),
                 'MAE_kwh': per_hh[f'sae_{m}'].sum() / per_hh['n'].sum(), 'nMAE': per_hh[f'sae_{m}'].sum() / per_hh['say'].sum(),
                 'MASE48_mean': float(mase.mean()), 'MASE48_median': float(mase.median())})
l4_tab = pd.DataFrame(rows).sort_values('MAE_kwh')
display(l4_tab)
l4_tab.to_csv(out / 'tables' / 'l4_h1_common_set.csv', index=False)
signs = []
for m in [c for c in CMP if c != 'V1_gate']:
    d = per_hh['sae_V1_gate'] - per_hh[f'sae_{m}']
    wins, losses = int((d < 0).sum()), int((d > 0).sum())
    p = stats.binomtest(wins, wins + losses, 0.5).pvalue if wins + losses else np.nan
    signs.append({'reference': m, 'gate_better_households': wins, 'gate_worse_households': losses, 'ties': int((d == 0).sum()),
                  'share_gate_better': wins / max(wins + losses, 1), 'sign_test_p': p})
if store21b is not None and not gid_stored:
    esg = pd.read_parquet(store21b / 'eval_series.parquet')
    esg = esg[(esg['model'] == 'GBM_ID') & (esg['window'] == 'EVAL') & (esg['h_bucket'] == '1') & (esg['level'] == 4)]
    gx = per_hh[['unique_id', 'n', 'sae_V1_gate']].merge(esg[['unique_id', 'n', 'sae']].rename(columns={'n': 'n_gbm', 'sae': 'sae_gbm'}),
                                                        on='unique_id', how='inner')
    d = gx['sae_V1_gate'] / gx['n'] - gx['sae_gbm'] / gx['n_gbm']
    wins, lossesg = int((d < 0).sum()), int((d > 0).sum())
    signs.append({'reference': 'GBM_ID (eval_series, MAE theo hộ, khóa không chung)', 'gate_better_households': wins,
                  'gate_worse_households': losses, 'ties': int((d == 0).sum()), 'share_gate_better': wins / max(wins + losses, 1),
                  'sign_test_p': stats.binomtest(wins, wins + losses, 0.5).pvalue if wins + losses else np.nan})
    approx = pd.DataFrame([{'model': 'V1_gate (khóa V1)', 'rows': int(gx['n'].sum()), 'households': len(gx),
                            'MAE_kwh': gx['sae_V1_gate'].sum() / gx['n'].sum()},
                           {'model': 'GBM_ID (mọi khóa EVAL)', 'rows': int(gx['n_gbm'].sum()), 'households': len(gx),
                            'MAE_kwh': gx['sae_gbm'].sum() / gx['n_gbm'].sum()}])
    display(approx)
    approx.to_csv(out / 'tables' / 'l4_h1_vs_gbm_id_eval_series.csv', index=False)
    check('GBM_ID_EVAL_SERIES_HOUSEHOLDS', len(gx) > 0.9 * len(per_hh), {'households': len(gx), 'v1_households': len(per_hh)})
signs = pd.DataFrame(signs)
display(signs)
signs.to_csv(out / 'tables' / 'l4_h1_sign_tests.csv', index=False)
add_run('L4_common', time.perf_counter() - T2, len(per_hh), int(per_hh['n'].sum()), len(per_hh))
'''))

# ---------------------------------------------------------------- BU + eval + store
CELLS.append(md(r'''
## 4. BU intraday lên L0–L3, chấm điểm và kho

Với mỗi hộ và mỗi khe EVAL: dự báo V1 nếu có, nếu không thì Persistence x(ds−1), rồi SN48 x(ds−48), rồi SN336 (R3). Nếu một hộ không có giá trị nào (chỉ xảy ra sát ngày bị che), dự báo của cấp cha để trống (`status = missing`) chứ không cộng thiếu; kiểm tra bảo đảm điều này chỉ xảy ra ở khe không có `y`. Tổng lên feeder rồi lên L2, L1, Total. Mỗi dòng phải cộng đúng `n_households` hộ; tỷ lệ khe dùng dự phòng được ghi theo cấp.

`eval` (h = 1, khóa origin = ngày origin như NB19):
- L4: `V1_gate`, `V1_LSTM`, `V1_LightGBM` **chỉ trên khóa V1 có dự báo** (phủ < 100%; bảng so cặp ở mục 3 là phép so công bằng);
- L0–L3: `V1_gate_BU`, `V1_LSTM_BU`.

Kho ghi dự báo BU L0–L3 (origin = ds − 30 phút).
'''))

CELLS.append(code(r'''
T3 = time.perf_counter()
m3 = F.broadcast(spark.createDataFrame(hh[['l4_id', 'l3_id']].rename(columns={'l4_id': 'unique_id'})))
up = hh[['l3_id', 'l2_id', 'l1_id']].drop_duplicates()
m_up = F.broadcast(spark.createDataFrame(pd.concat(
    [pd.DataFrame({'l3_id': up['l3_id'], 'anc': up['l3_id'], 'anc_level': 3}),
     pd.DataFrame({'l3_id': up['l3_id'], 'anc': up['l2_id'], 'anc_level': 2}),
     pd.DataFrame({'l3_id': up['l3_id'], 'anc': up['l1_id'], 'anc_level': 1}),
     pd.DataFrame({'l3_id': up['l3_id'], 'anc': 'Total', 'anc_level': 0})], ignore_index=True)))
filled = l4.select('unique_id', 'ds', 'origin',
                   *[F.coalesce(F.col(m).cast('double'), F.col('p1'), F.col('s48'), F.col('s336')).alias(m) for m in CONFIG['bu_models']],
                   F.col(CONFIG['bu_models'][0]).isNull().alias('fb'))
feeder = (filled.join(m3, 'unique_id').groupBy('l3_id', 'ds', 'origin')
          .agg(*[F.sum(m).alias(m) for m in CONFIG['bu_models']], F.count('*').alias('n_children'),
               F.sum(F.col('fb').cast('long')).alias('n_fallback'),
               F.sum(sum(F.col(m).isNull().cast('int') for m in CONFIG['bu_models'])).alias('n_null')))
bu = (feeder.join(m_up, 'l3_id').groupBy('anc', 'anc_level', 'ds', 'origin')
      .agg(*[F.sum(m).alias(m) for m in CONFIG['bu_models']], F.sum('n_children').alias('n_children'),
           F.sum('n_fallback').alias('n_fallback'), F.sum('n_null').alias('n_null'))
      .withColumnRenamed('anc', 'unique_id').withColumnRenamed('anc_level', 'level'))
# A child with no forecast at all (only next to the masked day) makes the parent missing, never a partial sum.
bu = bu.select('unique_id', 'level', 'ds', 'origin', 'n_children', 'n_fallback', 'n_null',
               *[F.when(F.col('n_null') == 0, F.col(m)).alias(m) for m in CONFIG['bu_models']])
act = series.filter((F.col('level') <= 3) & (F.col('ds') > ntz(lo)) & (F.col('ds') <= ntz(hi))).select('unique_id', 'ds', 'y')
bu_path = scratch / 'bu'
timed('BU', lambda: bu.join(act, ['unique_id', 'ds'], 'left').write.mode('overwrite').parquet(str(bu_path)))
bu = spark.read.parquet(str(bu_path))
nh = F.broadcast(spark.createDataFrame(dims[['unique_id', 'n_households']]))
bad = bu.join(nh, 'unique_id').filter(F.col('n_children') != F.col('n_households')).count()
require('BU_SUMS_ALL_CHILDREN', bad == 0, bad)
fb = bu.groupBy('level').agg((F.sum('n_fallback') / F.sum('n_children')).alias('fallback_share'),
                             F.sum((F.col('n_null') > 0).cast('long')).alias('rows_missing'),
                             F.sum(((F.col('n_null') > 0) & F.col('y').isNotNull()).cast('long')).alias('rows_missing_with_y')).toPandas().sort_values('level')
display(fb)
fb.to_csv(out / 'tables' / 'bu_fallback_share.csv', index=False)
require('BU_COMPLETE_WHERE_SCORED', int(fb['rows_missing_with_y'].sum()) == 0, fb.to_dict('records'))

ev_rows = None
for m in V1M:
    if m == 'V1_Persistence' or m == 'V1_SN48':
        continue
    r = intraday_eval_rows(l4.filter(F.col('target').isNotNull()).select('unique_id', F.lit(4).alias('level'), 'origin', 'ds',
                                                                        F.lit(1).alias('h'), 'y', m), run_id, m, cal_s, m)
    ev_rows = r if ev_rows is None else ev_rows.unionByName(r)
for m in CONFIG['bu_models']:
    ev_rows = ev_rows.unionByName(intraday_eval_rows(bu.select('unique_id', 'level', 'origin', 'ds', F.lit(1).alias('h'), 'y', m),
                                                     run_id, f'{m}_BU', cal_s, m))
eval_path = store / 'eval'
ev = aggregate_eval(spark, ev_rows, 'eval_22')
timed('EVAL', lambda: write_eval(ev, eval_path, CONFIG['eval_write_partitions']))
ev22 = spark.read.parquet(str(eval_path))
me = (ev_rows.filter(F.col('y').isNotNull() & F.col('yhat').isNotNull()).groupBy('model', 'level')
      .agg((F.sum(F.col('y') - F.col('yhat')) / F.sum(F.abs('y')) * 100).alias('mean_error_pct_of_load')).toPandas())
me.to_csv(out / 'tables' / 'v1_mean_error_by_level.csv', index=False)
display(me.pivot_table(index='level', columns='model', values='mean_error_pct_of_load').round(2))

fc = None
for m in CONFIG['bu_models']:
    r = bu.select(F.lit(run_id).alias('run_id'), F.lit('intraday').alias('horizon_type'), F.lit(f'{m}_BU').alias('model'),
                  F.lit('base').alias('reconciler'), F.col('level').cast('tinyint').alias('level'), 'unique_id',
                  F.expr('ds - INTERVAL 30 MINUTES').alias('origin'), 'ds', F.lit(1).cast('smallint').alias('h'),
                  F.col(m).cast('float').alias('yhat'), *[F.lit(None).cast('float').alias(c) for c in ('lo80', 'hi80', 'lo95', 'hi95')],
                  F.lit(None).cast('string').alias('interval_method'),
                  F.when(F.col('n_null') > 0, 'missing').when(F.col('n_fallback') == 0, 'ok').otherwise(F.concat(F.lit('fallback_children_'), F.col('n_fallback').cast('string'))).alias('status'),
                  F.expr('ds - INTERVAL 30 MINUTES').alias('info_max_ds'), F.lit(False).alias('inputs_rescaled'),
                  F.date_format(F.expr('ds - INTERVAL 30 MINUTES'), 'yyyy-MM').alias('origin_month'))
    fc = r if fc is None else fc.unionByName(r)
fc_path = store / 'forecasts'
timed('STORE', lambda: write_forecasts(fc.select(*FORECAST_COLUMNS), fc_path, CONFIG['forecast_write_partitions']))
fcs = spark.read.parquet(str(fc_path))
n_agg = int((dims['level'] <= 3).sum())
n_slots = int((cal['window'] == 'EVAL').sum()) * 48
got = fcs.groupBy('model').count().toPandas().set_index('model')['count'].to_dict()
require('FORECAST_ROWS', got == {f'{m}_BU': n_agg * n_slots for m in CONFIG['bu_models']}, {'got': got, 'expected_each': n_agg * n_slots})
dups = fcs.groupBy('model', 'unique_id', 'origin', 'h').count().filter('count > 1').count()
require('FORECAST_KEY_UNIQUE', dups == 0, dups)
look = fcs.filter((F.col('ds') != F.expr('timestampadd(MINUTE, 30, origin)')) | (F.col('info_max_ds') != F.col('origin'))).count()
require('NO_LOOKAHEAD', look == 0, look)
add_run('BU_eval_store', time.perf_counter() - T3, len(dims), None, sum(got.values()))
'''))

CELLS.append(md(r'''
## 5. So với baseline (NB19) và GBM intraday (NB21b) ở h = 1, theo cấp

`eval` của NB22 hợp với `eval` intraday của NB19 và (nếu gắn) NB21b; chỉ số tính ở `h_bucket = '1'` trên EVAL. Ở L4, mô hình V1 được chấm trên khóa có dự báo V1 (phủ < 100%), còn các mô hình khác trên toàn lưới; phép so công bằng ở L4 là bảng mục 3.
'''))

CELLS.append(code(r'''
evs = ev22.unionByName(spark.read.parquet(str(store19 / 'eval')).filter(F.col('horizon_type') == 'intraday').select(*ev22.columns))
if store21b is not None:
    evs = evs.unionByName(spark.read.parquet(str(store21b / 'eval')).filter(F.col('horizon_type') == 'intraday').select(*ev22.columns))
evs = evs.filter(F.col('window') == 'EVAL')
per = series_metrics(evs, dims)
per.to_parquet(store / 'eval_series.parquet', index=False)
wide = level_metrics(per)
to_long(wide).to_parquet(store / 'eval_level.parquet', index=False)
h1 = wide[wide['h_bucket'] == '1']
ORDER = [m for m in ['Persistence', 'SN48', 'V1_LightGBM', 'V1_LSTM', 'V1_gate', 'GBM_ID', 'GBM_ID_agg', 'GBM_ID_kwh_BU', 'V1_LSTM_BU', 'V1_gate_BU']
         if m in set(h1['model'])]
for metric in ['MASE48', 'nMAE', 'Skill_MAE_vs_SN48']:
    t = h1.pivot_table(index='level', columns='model', values=metric).reindex(columns=ORDER).round(4)
    print(metric, '(EVAL, h = 1)'); display(t)
    t.to_csv(out / 'tables' / f'h1_{metric.lower()}_by_level.csv')
ec = ev22.groupBy('model').agg(F.count('*').alias('rows')).toPandas().set_index('model')['rows'].to_dict()
check('EVAL_HAS_ALL_MODELS', set(ec) == {'V1_LightGBM', 'V1_LSTM', 'V1_gate', 'V1_gate_BU', 'V1_LSTM_BU'}, ec)
'''))

CELLS.append(md(r'''
## 6. Hình

- **G1:** MAE trên tập chung ở cấp hộ (h = 1).
- **G2:** phân bố tỷ lệ phủ của V1 theo hộ.
- **G3:** MASE48 theo cấp ở h = 1 (EVAL).
'''))

CELLS.append(code(r'''
fig, ax = plt.subplots(figsize=(7.5, 3.2))
t = l4_tab.sort_values('MAE_kwh', ascending=False)
ax.barh(t['model'], t['MAE_kwh'], color=[MODEL_COLORS.get(m, INK2) for m in t['model']], height=0.6)
for i, v in enumerate(t['MAE_kwh']):
    ax.text(v, i, f' {v:.5f}', va='center', fontsize=8.5)
ax.set_xlabel('MAE (kWh), cấp hộ, h = 1, tập khóa chung'); ax.set_title('G1 — V1 và V2 trên cùng khóa', loc='left', fontsize=10)
fig.tight_layout(); fig.savefig(out / 'figures' / 'G1_l4_common_mae.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

fig, ax = plt.subplots(figsize=(7.5, 3.0))
ax.hist(cov['coverage'] * 100, bins=40, color=MODEL_COLORS['V1_gate'])
ax.set_xlabel('% khe EVAL có dự báo V1'); ax.set_ylabel('Số hộ'); ax.set_title('G2 — Độ phủ của V1 theo hộ', loc='left', fontsize=10)
fig.tight_layout(); fig.savefig(out / 'figures' / 'G2_v1_coverage.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

LEVEL_NAMES = ['L0 Tổng', 'L1 Tariff', 'L2 Tariff×ACORN', 'L3 Pseudo-feeder', 'L4 Hộ']
fig, ax = plt.subplots(figsize=(8.5, 3.6))
for j, m in enumerate(ORDER):
    g = h1[h1['model'] == m].set_index('level').reindex(range(5))
    ax.scatter(g['MASE48'], np.arange(5) + (j - (len(ORDER) - 1) / 2) * 0.08, s=30, color=MODEL_COLORS.get(m, INK2), label=m,
               zorder=3, edgecolor='white', linewidth=0.8)
ax.set_yticks(range(5), LEVEL_NAMES); ax.invert_yaxis(); ax.set_xscale('log')
ax.set_xlabel('MASE48 (thang log), EVAL, h = 1'); ax.set_title('G3 — Intraday h = 1 theo cấp', loc='left', fontsize=10)
ax.legend(frameon=False, fontsize=8, ncol=2, loc='lower right')
fig.tight_layout(); fig.savefig(out / 'figures' / 'G3_h1_by_level.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)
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
            'input_data_manifest_sha256': DATA_HASH, 'input_store19_manifest_sha256': m19['store_files_manifest_sha256'],
            'input_store21b_manifest_sha256': m21b['store_files_manifest_sha256'] if m21b else None,
            'input_v1_month_key_sha256': {m['month']: m['key_sha256'] for m in v1_manifest['months']}, 'files': files}
manifest['store_files_manifest_sha256'] = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()
(store / 'STORE_MANIFEST.json').write_text(json.dumps(manifest, indent=2, default=str), encoding='utf-8')
summary = {'run_id': run_id, 'notebook': '22_v1_intraday_component_cpu.ipynb', 'checks': checks, 'query_seconds': query_seconds,
           'reproduction': repro.to_dict('records'), 'alignment': align, 'l4_common': l4_tab.to_dict('records'),
           'sign_tests': signs.to_dict('records'), 'bu_fallback': fb.to_dict('records'),
           'store_files_manifest_sha256': manifest['store_files_manifest_sha256']}
(out / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
(out / 'config.json').write_text(json.dumps(CONFIG, ensure_ascii=False, indent=2), encoding='utf-8')
pd.DataFrame(checks).to_csv(out / 'checks.csv', index=False)
archive = out.with_name(run_id + '_EVIDENCE.zip')
small = {'STORE_MANIFEST.json', 'eval_level.parquet', 'eval_series.parquet', 'runs.parquet'}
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
    cell['id'] = f'nb22-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol commit', PROTOCOL_COMMIT, '| build commit', BUILD_COMMIT, '| harness', HARNESS_SHA256[:12])
