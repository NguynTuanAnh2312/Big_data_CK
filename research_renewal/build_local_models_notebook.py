"""Build 20_local_models_cpu.ipynb (V2 forecast factory, phase 2: local statistical models)."""

import hashlib
import json
import pprint
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '20_local_models_cpu.ipynb'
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
NB19_STORE_SHA256 = None   # any NB19 STORE built from NB18_DATA_SHA256 whose run passed every check; its hash is recorded


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


CELLS = []
CELLS.append(md(r'''
# NB20 — Mô hình thống kê local (chỉ CPU)

Notebook **Pha 2** của nhà máy dự báo V2 (`Thiết kế hệ thống dự báo.md`, mục 5 và 9). Ba mô hình `statsforecast` được fit **riêng cho từng chuỗi**, chạy song song bằng `groupBy(unique_id).applyInPandas`, ghi vào kho dự báo cùng schema với NB19 và chấm bằng **cùng harness** (`v2_harness.py`).

| Mô hình | Cấu hình |
|---|---|
| `AutoETS(season_length=48, model='ZZA')` = **AutoETS_ZZA** | Cửa sổ 8 tuần, refit hằng tuần, `forward()` hằng ngày; mùa vụ cộng bắt buộc (D10) |
| `AutoTheta(season_length=48)` | như trên |
| `MSTL(season_length=[48, 336], trend_forecaster=AutoETS(model='ZZN'))` | như trên; **chỉ giữ nếu chi phí ≤ 2× AutoETS** |

**Vì sao `model='ZZA'` (độ lệch D10).** Lượt NB20 đầu (`V2_20_LOCAL_20261110T170212Z`) dùng đúng đặc tả thiết kế `AutoETS(season_length=48)`. Với chu kỳ 48, bước tự chọn của `statsforecast` chọn mô hình **không mùa vụ** (`ETS(A,N,N)`, `ETS(M,A,N)`), nên dự báo phẳng hoặc kéo theo xu hướng; nMAE ở L0 là 40%. Điều này kiểm được mà không cần nhìn độ chính xác: chỉ cần đọc mô hình được chọn. Bằng chứng chọn cách sửa lấy từ một chuỗi tải thật **ngoài LCL** (`MT_062`): `ZZA` cho nMAE 0,082, đặc tả gốc 0,264, SN48 0,090. Kết quả của lượt đầu được giữ trong hồ sơ và báo cáo. Lượt này thêm kiểm tra **`SEASONAL_COMPONENT`**: mọi lần fit ETS phải có thành phần mùa vụ.

### Pilot trước, quyết định theo quy tắc đã đăng ký

Pilot chạy trên driver: 12 chuỗi × 7 origin đầu SEL. Nó đo thời gian fit và forward của từng mô hình, rồi ngoại suy chi phí cho toàn bộ. Hai quy tắc trong bản thiết kế (mục 9) được áp tự động:

1. MSTL tốn hơn 2× AutoETS thì **bỏ MSTL**.
2. AutoETS cho 4.367 hộ ước tính quá **6 giờ** trên `local[4]` thì **không chạy L4**; L4 giữ các baseline (và GBM-L4 ở NB21).

### Cách dự báo một chuỗi

- **Refit hằng tuần:** ngày refit là origin đầu tiên, mỗi 7 ngày sau đó, và 01/11/2013 (đầu EVAL). Ở ngày refit, mô hình fit trên 8 tuần kết thúc tại origin. Các ngày khác gọi `forward()` trên 8 tuần kết thúc tại origin của ngày đó (cập nhật trạng thái, giữ tham số).
- **Không nhìn trước:** mọi dòng đọc `ds ≤ origin`, nên `info_max_ds = origin`. Test cắt dữ liệu tại origin rồi chạy lại phải cho kết quả trùng khớp.
- **Khoảng dự báo:** khoảng giải tích của `statsforecast`, `level = [80, 95]`.
- **Đầu vào thiếu (D9):** mô hình trạng thái cần chuỗi liền mạch. Khe thiếu (ngày bị che 19/01/2014, hoặc khe tổng hợp < 95% hộ trước cửa sổ panel) được điền **nhân quả** bằng giá trị cùng khe tuần trước, nếu không có thì hôm trước. Chỉ áp cho đầu vào của mô hình; dự báo dùng đầu vào đã điền có `status = imputed_inputs`.
- **Lỗi fit** (R3): phát SN48 với `status = fallback_sn48`.
- **Chi phí:** cột `cost_s` là core-giây trên mỗi dòng dự báo, đo trong chính hàm dự báo. Tổng của nó là chi phí tính toán thật của mô hình, dùng cho quy tắc hòa R2 ở NB23.

### Chạy trên Kaggle

Gắn **hai** dataset:

1. `DATA/` của NB18 (`v2-hierarchy-data`, hash `196a0b01…`);
2. Output của NB19 (gắn bằng *Add Input → Notebook Output*, hoặc dataset chứa nguyên thư mục lượt NB19). Notebook tự tìm `STORE/` dựng từ đúng DATA ở trên, kiểm hash từng tệp theo manifest của chính nó, và đòi `checks.csv` của lượt NB19 đó PASS hết. Hash STORE được ghi vào manifest của NB20.

Chỉ cần CPU. **Phải bật Internet** để cài `statsforecast`. Thời gian dự kiến 1,5–3 giờ (đo ở pilot, in ra trước khi chạy toàn bộ).
'''))

CELLS.append(code(r'''
import importlib.util, subprocess, sys
for package, spec in [('pyspark', 'pyspark==4.0.4'), ('pyarrow', 'pyarrow'), ('pandas', 'pandas'), ('scipy', 'scipy'),
                      ('matplotlib', 'matplotlib'), ('IPython', 'IPython'), ('statsforecast', 'statsforecast==2.1.1')]:
    if importlib.util.find_spec(package) is None:
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', '-q', spec])
import statsforecast
print('Python', sys.version, '| statsforecast', statsforecast.__version__)
'''))

CELLS.append(md(r'''
## Cấu hình

`expected_*` là các con số NB18 và NB19 đã đo. `debug_origin_ranges` chỉ dùng khi chạy thử; khác `None` thì kiểm tra `FULL_CALENDAR` sẽ FAIL, nên không thể nhầm một lượt rút gọn với lượt thật.
'''))

CELLS.append(code('''
CONFIG = {
    'input_root': '/kaggle/input',
    'output_root': '/kaggle/working',
    'data_root': '',                            # để trống: tự tìm DATA NB18 theo hash manifest
    'store19_root': '',                         # để trống: tự tìm STORE NB19 dựng từ đúng DATA NB18
    'verify_input_hashes': True,
    'expected_data_manifest_sha256': %r,
    'expected_store19_manifest_sha256': %r,     # None: chấp nhận mọi lượt NB19 từ đúng DATA, mọi check PASS
    'expected_series': 4467,
    'expected_households': 4367,
    'spark_master': 'local[4]',
    'cores': 4,
    'driver_memory': '12g',
    'shuffle_partitions': 64,
    'max_local_partitions': 400,
    'forecast_write_partitions': 8,
    'eval_write_partitions': 4,
    'windows': ['SEL', 'EVAL'],
    'candidate_models': ['AutoETS_ZZA', 'AutoTheta', 'MSTL'],
    'ets_model': 'AutoETS_ZZA',                 # D10
    'max_level_default': 3,                     # L0-L3; L4 only if the pilot rule allows AutoETS there
    'l4_models': ['AutoETS_ZZA'],
    'mstl_max_cost_ratio': 2.0,                 # thiết kế mục 9: MSTL > 2x AutoETS -> bỏ MSTL
    'l4_max_wall_hours': 6.0,                   # thiết kế mục 9: AutoETS L4 > 6 giờ trên local[4] -> không chạy L4
    'cost_overhead': 2.0,                       # đo ở lượt 170212Z: thực tế / ước tính = 2,42 h / 1,29 h = 1,88 (4 task trên 2 lõi vật lý)
    'pilot_l3': 6,
    'pilot_origins': 7,
    'history_start': '2013-06-28 00:30',        # 8 tuần trước origin đầu + đệm cho phép điền theo tuần
    'input_min_present_share': 0.95,
    'masked_origin': '2014-01-19',
    'reference_origins': ['2013-09-03', '2014-01-22'],
    'seed': 20131101,
    'debug_origin_ranges': None,                # chỉ chạy thử, vd. [['2013-09-01', '2013-09-10']]
    'protocol_tag': 'v2-protocol',
    'protocol_commit': %r,
    'build_commit': %r,
    'protocol_sha256': %r,
    'harness_sha256': %r,
}
ORIGINS = %s
''' % (NB18_DATA_SHA256, NB19_STORE_SHA256, PROTOCOL_COMMIT, BUILD_COMMIT, PROTOCOL_SHA256, HARNESS_SHA256,
       pprint.pformat({k: PROTOCOL['origins'][k] for k in ('SEL', 'EVAL')}, width=110))))

CELLS.append(md(r'''
## Harness dùng chung (`v2_harness.py`)

Nguyên văn `research_renewal/v2_harness.py`; hash được ghi trong `config.json`.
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

run_id = 'V2_20_LOCAL_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
out = Path(CONFIG['output_root']) / run_id
store = out / 'STORE'
for d in [out / 'tables', out / 'figures', store, out / 'eventlog']:
    d.mkdir(parents=True)
scratch = Path(CONFIG['output_root']) / (run_id + '_spark_scratch')
scratch.mkdir()
checks, query_seconds, runs_rows = [], {}, []
# Python workers inherit these: one numba thread per task, compiled kernels cached on disk.
os.environ.update({'NIXTLA_NUMBA_CACHE': '1', 'NUMBA_CACHE_DIR': str(scratch / 'numba'), 'OMP_NUM_THREADS': '1',
                   'OPENBLAS_NUM_THREADS': '1', 'MKL_NUM_THREADS': '1', 'NUMBA_NUM_THREADS': '1'})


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


def locate(manifest_name, key, expected, must_have, override):
    if override:
        return Path(override)
    found = []
    for manifest in Path(CONFIG['input_root']).rglob(manifest_name):
        try:
            value = json.loads(manifest.read_text(encoding='utf-8'))
        except (ValueError, OSError):
            continue
        if value.get(key) == expected and (manifest.parent / must_have).is_dir():
            found.append(manifest.parent)
    if len(found) != 1:
        raise ValueError(f'Cần đúng một thư mục có {manifest_name} = {expected[:8]}…; tìm thấy: {found}')
    return found[0]


def verify(root, manifest_name, key, expected, label):
    manifest = json.loads((root / manifest_name).read_text(encoding='utf-8'))
    recomputed = hashlib.sha256(json.dumps(manifest['files'], sort_keys=True).encode()).hexdigest()
    require(label + '_MANIFEST_HASH', recomputed == expected, recomputed)
    if CONFIG['verify_input_hashes']:
        bad = [f['path'] for f in manifest['files'] if not (root / f['path']).is_file() or sha256(root / f['path']) != f['sha256']]
        require(label + '_FILES_INTACT', not bad, f"{len(manifest['files'])} tệp, lệch: {bad[:5]}")
    return manifest


data_root = locate('DATA_MANIFEST.json', 'data_files_manifest_sha256', CONFIG['expected_data_manifest_sha256'], 'series_all_levels', CONFIG['data_root'])
def locate_store19():
    if CONFIG['store19_root']:
        return Path(CONFIG['store19_root'])
    expected, found = CONFIG['expected_store19_manifest_sha256'], []
    for manifest in Path(CONFIG['input_root']).rglob('STORE_MANIFEST.json'):
        try:
            value = json.loads(manifest.read_text(encoding='utf-8'))
        except (ValueError, OSError):
            continue
        ok = (value.get('store_files_manifest_sha256') == expected) if expected else (
            str(value.get('run_id', '')).startswith('V2_19_') and value.get('input_data_manifest_sha256') == CONFIG['expected_data_manifest_sha256'])
        if ok and (manifest.parent / 'eval').is_dir():
            found.append(manifest.parent)
    if len(found) != 1:
        raise ValueError(f'Cần đúng một STORE NB19 dựng từ DATA {CONFIG["expected_data_manifest_sha256"][:8]}…; tìm thấy: {found}')
    return found[0]


store19 = locate_store19()
print('DATA NB18 :', data_root, '\nSTORE NB19:', store19)
verify(data_root, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', CONFIG['expected_data_manifest_sha256'], 'DATA')
store19_raw = json.loads((store19 / 'STORE_MANIFEST.json').read_text(encoding='utf-8'))
STORE19_SHA256 = CONFIG['expected_store19_manifest_sha256'] or store19_raw['store_files_manifest_sha256']
require('STORE19_FROM_SAME_DATA', store19_raw.get('input_data_manifest_sha256') == CONFIG['expected_data_manifest_sha256'],
        {'run_id': store19_raw.get('run_id'), 'input_data': store19_raw.get('input_data_manifest_sha256')})
store19_manifest = verify(store19, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', STORE19_SHA256, 'STORE19')
run19_checks = store19.parent / 'checks.csv'
if run19_checks.is_file():
    c19 = pd.read_csv(run19_checks)
    require('STORE19_RUN_ALL_PASS', (c19['status'] == 'PASS').all(), c19['status'].value_counts().to_dict())
else:
    check('STORE19_RUN_ALL_PASS', True, 'checks.csv của lượt NB19 không được gắn kèm', skip=True)

spark = (SparkSession.builder.master(CONFIG['spark_master']).appName('NB20_local_models')
         .config('spark.driver.memory', CONFIG['driver_memory'])
         .config('spark.sql.shuffle.partitions', str(CONFIG['shuffle_partitions']))
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.sql.sources.partitionOverwriteMode', 'dynamic')
         .config('spark.sql.sources.partitionColumnTypeInference.enabled', 'false')
         .config('spark.sql.adaptive.enabled', 'false')          # keep one task per series group in the UDF stage
         .config('spark.python.worker.reuse', 'true')
         .config('spark.eventLog.enabled', 'true')
         .config('spark.eventLog.dir', (out / 'eventlog').resolve().as_uri())
         .config('spark.local.dir', str(scratch))
         .getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
print('Spark', spark.version, CONFIG['spark_master'])

dims = pd.read_parquet(data_root / 'dim_series.parquet')
require('SERIES_IN_DIMS', len(dims) == CONFIG['expected_series'] and (dims['level'] == 4).sum() == CONFIG['expected_households'],
        dims['level'].value_counts().sort_index().to_dict())
series = spark.read.parquet(str(data_root / 'series_all_levels'))

cal = origin_calendar(ORIGINS)
first = cal['origin'].min()
cal['refit'] = ((cal['origin'] - first).dt.days % 7 == 0) | (cal['origin'] == pd.Timestamp(ORIGINS['EVAL'][0]))
if CONFIG['debug_origin_ranges']:
    keep = np.zeros(len(cal), bool)
    for a, b in CONFIG['debug_origin_ranges']:
        keep |= cal['origin'].between(pd.Timestamp(a), pd.Timestamp(b)).to_numpy()
    cal = cal[keep].reset_index(drop=True)
    cal.loc[cal.groupby('window').head(1).index, 'refit'] = True
check('FULL_CALENDAR', not CONFIG['debug_origin_ranges'] and len(cal) == ORIGINS['SEL'][2] + ORIGINS['EVAL'][2],
      cal.groupby('window').agg(origins=('origin', 'size'), refits=('refit', 'sum')).to_dict('index'))
cal_s = calendar_sdf(spark, cal)
cal.to_parquet(store / 'origins.parquet', index=False)
require('TEST_LOCK', assert_test_lock(CONFIG['windows'], CONFIG['protocol_commit'], CONFIG['protocol_tag']),
        f"{CONFIG['protocol_tag']} = {CONFIG['protocol_commit']}")
ORIGIN_LIST, REFIT_LIST = cal['origin'].tolist(), cal.loc[cal['refit'], 'origin'].tolist()
n_origins = len(cal)

INK, INK2, GRID = '#1f2328', '#59636e', '#e6e8eb'
LEVEL_COLORS = ['#2a78d6', '#eb6834', '#2f9e6e', '#8a5cd1', '#59636e']
MODEL_COLORS = {'SN48': '#2a78d6', 'SN336': '#eb6834', 'SWA7': '#2f9e6e', 'AutoETS_ZZA': '#8a5cd1', 'AutoTheta': '#c2408a', 'MSTL': '#a37a00'}
plt.rcParams.update({'axes.spines.top': False, 'axes.spines.right': False, 'axes.edgecolor': INK2,
                     'axes.grid': True, 'grid.color': GRID, 'grid.linewidth': 0.8, 'font.size': 9.5})
SERIES_COLS = ['unique_id', 'level', F.col('ds').cast('string').alias('ds'), 'y', 'n_meters', 'n_expected', 'is_masked', 'is_complete']


def add_run(job, wall, n_series_job, rows_in, rows_out, forecasts=None, start_ts=None, extra=None):
    runs_rows.append({
        'run_id': run_id, 'git_sha': CONFIG['build_commit'], 'protocol_tag': CONFIG['protocol_tag'], 'job': job, 'stage': 'all',
        'master': CONFIG['spark_master'], 'cores_logical': os.cpu_count(), 'cores_physical': None,
        'shuffle_partitions': spark.conf.get('spark.sql.shuffle.partitions'), 'input_partitions': None, 'aqe_coalesce': False,
        'n_series': n_series_job, 'n_origins': n_origins, 'n_rows_in': rows_in, 'n_rows_out': rows_out, 'rep': 1, 'cold_warm': 'cold',
        'wall_s': round(wall, 2), 'series_per_s': n_series_job / wall, 'forecasts_per_s': (forecasts / wall) if forecasts else None,
        'start_ts': start_ts, 'env_json': json.dumps({'python': sys.version, 'spark': spark.version, 'pandas': pd.__version__,
                                                     'statsforecast': statsforecast.__version__, 'platform': platform.platform(),
                                                     **(extra or {})}), 'event_log_path': 'eventlog/'})
'''))

# ---------------------------------------------------------------- pilot
CELLS.append(md(r'''
## 1. Pilot và quyết định chi phí

Pilot chạy `local_forecasts` (đúng hàm dùng cho lượt chính) trên driver, một lõi: 12 chuỗi (Total, 2 L1, 3 L2, 6 L3 ngẫu nhiên) × 7 origin đầu SEL. Trước đó một lần fit "khởi động" được bỏ khỏi số đo, vì `statsforecast` biên dịch numba ở lần gọi đầu.

Từ `cost_s`, mỗi mô hình có hai con số: **fit** (origin refit trừ forward) và **forward** (các origin còn lại). Chi phí toàn bộ của một chuỗi = số ngày refit × fit + số origin × forward. Thời gian tường = số chuỗi × chi phí / số lõi × 2,0. Hệ số 2,0 lấy từ lượt NB20 đầu: thực tế 2,42 giờ so với ước tính 1,29 giờ, vì 4 task chạy trên 2 lõi vật lý.
'''))

CELLS.append(code(r'''
rng = np.random.default_rng(CONFIG['seed'])
l2_ids = sorted(dims.loc[dims['level'] == 2, 'unique_id'])
pilot_ids = (['Total'] + sorted(dims.loc[dims['level'] == 1, 'unique_id']) + sorted(rng.choice(l2_ids, 3, replace=False).tolist())
             + sorted(rng.choice(dims.loc[dims['level'] == 3, 'unique_id'].to_numpy(), CONFIG['pilot_l3'], replace=False).tolist()))
pilot_origins = ORIGIN_LIST[:CONFIG['pilot_origins']]
pilot_hist = (series.filter(F.col('unique_id').isin(pilot_ids) & (F.col('ds') >= ntz(CONFIG['history_start']))
                            & (F.col('ds') <= ntz(pilot_origins[-1]))).select(*SERIES_COLS).toPandas())
warm = pilot_hist[pilot_hist['unique_id'] == 'Total']
local_forecasts(warm, pilot_origins[:1], pilot_origins[:1], CONFIG['candidate_models'], CONFIG['input_min_present_share'])   # numba warm-up
t0 = time.perf_counter()
pilot = pd.concat([local_forecasts(g, pilot_origins, pilot_origins[:1], CONFIG['candidate_models'], CONFIG['input_min_present_share'])
                   for _, g in pilot_hist.groupby('unique_id')], ignore_index=True)
query_seconds['P_pilot'] = round(time.perf_counter() - t0, 2)
per_origin = pilot.groupby(['model', 'unique_id', 'origin'])['cost_s'].sum().reset_index()   # seconds of one origin (48 rows)
per_origin['refit'] = per_origin['origin'] == pd.Timestamp(pilot_origins[0]).strftime('%Y-%m-%d %H:%M:%S')
fwd = per_origin[~per_origin['refit']].groupby('model')['cost_s'].mean()
fit = (per_origin[per_origin['refit']].groupby('model')['cost_s'].mean() - fwd).clip(lower=0)
n_refit_full = int(origin_calendar(ORIGINS).pipe(lambda c: (((c['origin'] - c['origin'].min()).dt.days % 7 == 0)
                                                          | (c['origin'] == pd.Timestamp(ORIGINS['EVAL'][0]))).sum()))
n_orig_full = ORIGINS['SEL'][2] + ORIGINS['EVAL'][2]
cost = pd.DataFrame({'fit_s': fit, 'forward_s': fwd})
cost['core_s_per_series'] = n_refit_full * cost['fit_s'] + n_orig_full * cost['forward_s']
n_by_level = dims.groupby('level').size()
cost['wall_h_L0_L3'] = n_by_level.loc[:3].sum() * cost['core_s_per_series'] / CONFIG['cores'] / 3600 * CONFIG['cost_overhead']
cost['wall_h_L4'] = n_by_level.loc[4] * cost['core_s_per_series'] / CONFIG['cores'] / 3600 * CONFIG['cost_overhead']
cost['pilot_status'] = pilot.groupby('model')['status'].agg(lambda s: s.value_counts().to_dict())
display(cost.round(3))
cost.to_csv(out / 'tables' / 'pilot_cost.csv')

ETS = CONFIG['ets_model']
ets_specs = pilot.loc[pilot['model'] == ETS, 'fitted_spec']
ets_specs = ets_specs[ets_specs != '']
require('SEASONAL_COMPONENT_PILOT', len(ets_specs) > 0 and ets_specs.str.match(r'^ETS\(.,.+,[AM]\)$').all(), ets_specs.value_counts().to_dict())
ratio = float(cost.loc['MSTL', 'core_s_per_series'] / cost.loc[ETS, 'core_s_per_series']) if 'MSTL' in cost.index else None
models_main = [m for m in CONFIG['candidate_models'] if m != 'MSTL' or (ratio is not None and ratio <= CONFIG['mstl_max_cost_ratio'])]
l4_hours = float(cost.loc[ETS, 'wall_h_L4'])
run_l4 = l4_hours <= CONFIG['l4_max_wall_hours']
decisions = {'mstl_cost_ratio_vs_autoets': ratio, 'keep_mstl': 'MSTL' in models_main, 'models_L0_L3': models_main,
             'autoets_L4_wall_hours': l4_hours, 'run_L4': run_l4,
             'expected_wall_hours': float(cost.loc[models_main, 'wall_h_L0_L3'].sum() + (l4_hours if run_l4 else 0.0)) * n_origins / n_orig_full}
check('PILOT_DECISIONS', True, decisions)
MAX_LEVEL = 4 if run_l4 else CONFIG['max_level_default']
MODELS_BY_LEVEL = {lvl: (models_main if lvl <= 3 else CONFIG['l4_models']) for lvl in range(MAX_LEVEL + 1)}
(out / 'tables' / 'pilot_decisions.json').write_text(json.dumps(decisions, indent=2), encoding='utf-8')
'''))

# ---------------------------------------------------------------- J5
CELLS.append(md(r'''
## 2. J5 — Dự báo local cho mọi chuỗi đã chọn

`series.filter(level ≤ cấp tối đa).groupBy('unique_id').applyInPandas(...)`: mỗi nhóm là một chuỗi đầy đủ từ 28/06/2013, khoảng 11 nghìn dòng. Spark shuffle một lần theo `unique_id`; số partition bằng số chuỗi (tối đa 400) để các task cân bằng. Hàm trong nhóm là `local_forecasts`, cùng hàm đã dùng ở pilot. Kết quả ghi vào `STORE/forecasts`, phân vùng như NB19.

**Kiểm tra trên toàn bộ kho:** đủ dòng, khóa không trùng, `info_max_ds = origin`, không có dòng `missing`, tỷ lệ dự phòng < 5%, và khoảng dự báo có thứ tự `lo95 ≤ lo80 ≤ yhat ≤ hi80 ≤ hi95`.
'''))

CELLS.append(code(r'''
fc_path = store / 'forecasts'
sel_ids = dims.loc[dims['level'] <= MAX_LEVEL, 'unique_id']
n_series_run = len(sel_ids)
parts = int(min(n_series_run, CONFIG['max_local_partitions']))
spark.conf.set('spark.sql.shuffle.partitions', str(parts))
share, origins_b, refits_b, models_b = CONFIG['input_min_present_share'], ORIGIN_LIST, REFIT_LIST, MODELS_BY_LEVEL


def udf_local(pdf):
    return local_forecasts(pdf, origins_b, refits_b, models_b[int(pdf['level'].iloc[0])], share)


inp = series.filter((F.col('level') <= MAX_LEVEL) & (F.col('ds') >= ntz(CONFIG['history_start'])) & (F.col('ds') <= ntz(cal['origin'].max())))
spark.sparkContext.setJobGroup('J5', f'local models {models_main} on L0-L{MAX_LEVEL}')
J5_TS = datetime.now(timezone.utc).isoformat()
fc = to_store(inp.select(*SERIES_COLS).groupBy('unique_id').applyInPandas(udf_local, LOCAL_OUT_SCHEMA), run_id)
timed('J5_local_models', lambda: write_forecasts(fc, fc_path, CONFIG['forecast_write_partitions']))
spark.conf.set('spark.sql.shuffle.partitions', str(CONFIG['shuffle_partitions']))
fcs = spark.read.parquet(str(fc_path)).filter(F.col('horizon_type') == 'dayahead')

tol = F.lit(1e-6) * F.greatest(F.lit(1.0), F.abs(F.col('yhat')))
bad_order = ~((F.col('lo95') <= F.col('lo80') + tol) & (F.col('lo80') <= F.col('yhat') + tol)
              & (F.col('yhat') <= F.col('hi80') + tol) & (F.col('hi80') <= F.col('hi95') + tol))
audit = timed('J5_audit', lambda: fcs.join(cal_s.select('origin', 'window'), 'origin').groupBy('model', 'level', 'window', 'status').agg(
    F.count('*').alias('rows'), F.countDistinct('unique_id').alias('series'),
    F.sum((F.col('info_max_ds') != F.col('origin')).cast('long')).alias('lookahead'),
    F.sum((F.col('ds') != F.expr('timestampadd(MINUTE, 30 * h, origin)')).cast('long')).alias('bad_ds'),
    F.sum(F.col('yhat').isNull().cast('long')).alias('null_yhat'),
    F.sum(F.when(F.col('lo80').isNotNull(), bad_order.cast('long')).otherwise(0)).alias('bad_interval_order'),
    F.sum(F.col('lo80').isNull().cast('long')).alias('no_interval'),
    F.sum(F.col('inputs_rescaled').cast('long')).alias('rescaled'),
    F.sum('cost_s').alias('core_s')).toPandas())
display(audit.sort_values(['model', 'level', 'window', 'status']))
audit.to_csv(out / 'tables' / 'forecast_status_audit.csv', index=False)
expected = {m: sum(int((dims['level'] == lvl).sum()) for lvl, ms in MODELS_BY_LEVEL.items() if m in ms) * n_origins * 48
            for m in set(sum(MODELS_BY_LEVEL.values(), []))}
rows_per_model = audit.groupby('model')['rows'].sum()
require('FORECAST_ROWS', rows_per_model.to_dict() == expected, {'got': rows_per_model.to_dict(), 'expected': expected})
dups = timed('J5_unique', lambda: fcs.groupBy('model', 'unique_id', 'origin', 'h').count().filter('count > 1').count())
require('FORECAST_KEY_UNIQUE', dups == 0, dups)
require('NO_LOOKAHEAD', int(audit[['lookahead', 'bad_ds']].to_numpy().sum()) == 0, audit[['lookahead', 'bad_ds']].sum().to_dict())
check('NO_MISSING_STATUS', int(audit.loc[audit['status'] == 'missing', 'rows'].sum()) == 0 and int(audit['null_yhat'].sum()) == 0,
      int(audit.loc[audit['status'] == 'missing', 'rows'].sum()))
fb = audit.assign(fb=audit['status'].eq('fallback_sn48') * audit['rows']).groupby('model')[['fb', 'rows']].sum()
errors = (fcs.filter(F.col('status') == 'fallback_sn48').groupBy('model', 'interval_method').count().orderBy(F.desc('count')).limit(10).toPandas())
errors.to_csv(out / 'tables' / 'fallback_reasons.csv', index=False)
check('FALLBACK_SHARE_BELOW_5PCT', bool((fb['fb'] / fb['rows'] < 0.05).all()),
      {'share': (fb['fb'] / fb['rows']).round(5).to_dict(), 'reasons': errors.head(3).to_dict('records')})
spec_counts = (fcs.filter((F.col('model') == ETS) & (F.col('h') == 1)).groupBy('fitted_spec').count().toPandas())
spec_counts.to_csv(out / 'tables' / 'ets_fitted_specs.csv', index=False)
fitted_only = spec_counts[spec_counts['fitted_spec'] != '']
require('SEASONAL_COMPONENT', len(fitted_only) > 0 and fitted_only['fitted_spec'].str.match(r'^ETS\(.,.+,[AM]\)$').all(),
        spec_counts.set_index('fitted_spec')['count'].to_dict())
check('INTERVALS_ORDERED', int(audit['bad_interval_order'].sum()) == 0,
      {'bad': int(audit['bad_interval_order'].sum()), 'rows_without_interval': int(audit['no_interval'].sum())})
J5_ROWS = int(rows_per_model.sum())
core_s = audit.groupby('model')['core_s'].sum()
add_run('J5_local_models', query_seconds['J5_local_models'], n_series_run, None, J5_ROWS, J5_ROWS, J5_TS,
        {'models_by_level': {str(k): v for k, v in MODELS_BY_LEVEL.items()}, 'core_s_by_model': core_s.round(1).to_dict(),
         'partitions': parts})
'''))

# ---------------------------------------------------------------- truncated equivalence
CELLS.append(md(r'''
## 3. Kiểm tra không nhìn trước: chạy lại với dữ liệu cắt tại origin

Với 3 chuỗi (Total, một L2, một L3) và 2 origin (03/09/2013 sau một lần refit; 22/01/2014 khi cửa sổ chứa ngày bị che đã được điền), notebook gọi lại `local_forecasts` trên driver với **chỉ các dòng `ds ≤ origin`**, gồm ngày refit gần nhất và chính origin đó. Kết quả phải trùng với kho Spark. Nếu trùng, các dự báo đó không dùng dữ liệu sau origin, và việc gọi `forward()` hằng ngày không làm thay đổi tham số đã fit.
'''))

CELLS.append(code(r'''
ref_ids = ['Total', sorted(dims.loc[dims['level'] == 2, 'unique_id'])[0], sorted(dims.loc[dims['level'] == 3, 'unique_id'])[0]]
ref_origins = [pd.Timestamp(o) for o in CONFIG['reference_origins'] if pd.Timestamp(o) in set(ORIGIN_LIST)]
hist = (series.filter(F.col('unique_id').isin(ref_ids) & (F.col('ds') >= ntz(CONFIG['history_start']))
                      & (F.col('ds') <= ntz(max(ref_origins)))).select(*SERIES_COLS).toPandas())
hist['ds'] = pd.to_datetime(hist['ds'])
parts_ref = []
for uid, g in hist.groupby('unique_id'):
    for o in ref_origins:
        r = max(x for x in REFIT_LIST if x <= o)
        sub = g[g['ds'] <= o]
        f_ = local_forecasts(sub, sorted({r, o}), [r], models_main, CONFIG['input_min_present_share'])
        parts_ref.append(f_[f_['origin'] == o.strftime('%Y-%m-%d %H:%M:%S')])
ref = pd.concat(parts_ref, ignore_index=True)
ref['origin'], ref['ds'] = pd.to_datetime(ref['origin']), pd.to_datetime(ref['ds'])
got = (fcs.filter(F.col('unique_id').isin(ref_ids) & F.col('origin').cast('string').isin([o.strftime('%Y-%m-%d %H:%M:%S') for o in ref_origins])
                  & F.col('model').isin(models_main))
       .select('model', 'unique_id', 'origin', 'ds', 'yhat', 'lo80', 'hi95', 'status').toPandas())
cmp = ref.merge(got, on=['model', 'unique_id', 'origin', 'ds'], how='outer', suffixes=('_ref', ''), indicator=True)
diffs = {c: float(np.nanmax(np.abs(cmp[c].astype(float) - cmp[c + '_ref'].astype(np.float32).astype(float)) / np.maximum(1.0, np.abs(cmp[c + '_ref']))))
         for c in ('yhat', 'lo80', 'hi95')}
require('TRUNCATED_EQUIVALENCE', (cmp['_merge'] == 'both').all() and len(cmp) == len(ref_ids) * len(ref_origins) * 48 * len(models_main)
        and max(diffs.values()) < 1e-6 and (cmp['status'] == cmp['status_ref']).all(),
        {'rows': len(cmp), 'max_rel_diff': diffs, 'statuses': cmp['status'].value_counts().to_dict()})
'''))

# ---------------------------------------------------------------- J6 scoring + metrics
CELLS.append(md(r'''
## 4. J6 — Chấm điểm và so với baseline

Kho dự báo đi qua **đúng** `scored_rows` và `aggregate_eval` của NB19. Bảng `eval` của NB20 được hợp với `eval` của NB19 (SN48, SN336, SWA7, cùng cấp, cùng origin), rồi tính chỉ số theo chuỗi và theo cấp. Như vậy skill so với SN48 được tính trên cùng tập mục tiêu.

Bảng chỉ số thêm **coverage 80/95%**, **Winkler80/s48** và **pinball/s48** cho các mô hình có khoảng dự báo.

**Kiểm tra:** đủ dòng eval; không có dự báo thiếu; origin 19/01/2014 không được chấm; tính lại MAE và MASE48 bằng pandas cho L0–L2.
'''))

CELLS.append(code(r'''
eval_path = store / 'eval'
spark.sparkContext.setJobGroup('J6', 'metrics job for local models')
J6_TS = datetime.now(timezone.utc).isoformat()
ev = aggregate_eval(spark, scored_rows(fcs, series, cal, cal_s, CONFIG['windows']), 'eval_local')
timed('J6_metrics', lambda: write_eval(ev, eval_path, CONFIG['eval_write_partitions']))
ev20 = spark.read.parquet(str(eval_path))
ev19 = (spark.read.parquet(str(store19 / 'eval')).filter((F.col('horizon_type') == 'dayahead') & (F.col('level') <= MAX_LEVEL))
        .join(cal_s.select('origin'), 'origin').select(*ev20.columns))
evs = ev20.unionByName(ev19)

ev_counts = timed('J6_audit', lambda: ev20.groupBy('model').agg(
    F.count('*').alias('rows'), F.sum(F.when(F.col('h_bucket') == 'all', F.col('n'))).alias('n_all'),
    F.sum(F.when(F.col('h_bucket') == 'all', F.col('n_missing_fc'))).alias('missing_all'),
    F.sum(F.when(F.col('h_bucket') == 'all', F.col('n_int'))).alias('n_int_all')).toPandas())
display(ev_counts)
exp_rows = {m: v // 48 * 5 for m, v in expected.items()}
require('EVAL_ROWS', ev_counts.set_index('model')['rows'].to_dict() == exp_rows, {'got': ev_counts.set_index('model')['rows'].to_dict(), 'expected': exp_rows})
require('NO_MISSING_FORECASTS', int(ev_counts['missing_all'].sum()) == 0, ev_counts[['model', 'missing_all']].to_dict('records'))

per = timed('T_series_metrics', lambda: series_metrics(evs, dims))
per.to_parquet(store / 'eval_series.parquet', index=False)
wide = level_metrics(per)
long = to_long(wide)
long.to_parquet(store / 'eval_level.parquet', index=False)
wide.to_csv(out / 'tables' / 'eval_level_wide.csv', index=False)

masked = pd.Timestamp(CONFIG['masked_origin'])
m_rows = ev20.filter(F.col('origin') == ntz(masked)).agg(F.count('*').alias('rows'), F.sum('n').alias('n')).first().asDict()
l0 = wide[(wide['level'] == 0) & (wide['h_bucket'] == 'all') & (wide['window'] == 'EVAL')].set_index('model')['n_origins'].to_dict()
exp_eff = int((cal['window'] == 'EVAL').sum()) - int(masked in set(ORIGIN_LIST))
check('MASKED_ORIGIN_UNSCORED', (m_rows['n'] or 0) == 0 and all(v == exp_eff for v in l0.values()),
      {'masked_origin': m_rows, 'effective_EVAL_origins': l0, 'expected': exp_eff})

top_ids = dims.loc[dims['level'] <= 2, 'unique_id'].tolist()
top_fc = fcs.filter(F.col('level') <= 2).select('model', 'unique_id', 'origin', 'ds', 'yhat').toPandas()
top_y = series.filter((F.col('level') <= 2) & (F.col('ds') > ntz(cal['origin'].min()))).select('unique_id', 'ds', 'y').toPandas()
rc = top_fc.merge(top_y, on=['unique_id', 'ds'], how='left').merge(cal[['origin', 'window']], on='origin')
rc = rc[rc['y'].notna()]
rc['ae'] = (rc['y'] - rc['yhat'].astype(float)).abs()
rc = rc.groupby(['model', 'window', 'unique_id'])['ae'].mean().rename('mae_pd').reset_index().merge(dims[['unique_id', 's48_mae']], on='unique_id')
rc['mase_pd'] = rc['mae_pd'] / rc['s48_mae']
sp_ = per[(per['model'].isin(models_main)) & (per['h_bucket'] == 'all') & (per['level'] <= 2)][['model', 'window', 'unique_id', 'mae', 'mase48']]
rc = rc.merge(sp_, on=['model', 'window', 'unique_id'], how='outer')
rel = (rc['mae_pd'] - rc['mae']).abs() / rc['mae_pd']
check('METRICS_RECOMPUTE_L0_L2', len(rc) == len(top_ids) * len(models_main) * cal['window'].nunique() and bool((rel < 1e-9).all())
      and bool(((rc['mase_pd'] - rc['mase48']).abs() / rc['mase_pd'] < 1e-9).all()), {'rows': len(rc), 'max_rel_err': float(rel.max())})

ALL_MODELS = ['SN48', 'SN336', 'SWA7'] + models_main
allw = wide[wide['h_bucket'] == 'all']
for metric in ['MASE48', 'nMAE', 'Skill_MAE_vs_SN48']:
    t = allw.pivot_table(index='level', columns=['window', 'model'], values=metric).reindex(columns=ALL_MODELS, level=1).round(4)
    print(metric); display(t)
    t.to_csv(out / 'tables' / f'{metric.lower()}_by_level.csv')
cov = allw[allw['model'].isin(models_main)].pivot_table(index='level', columns=['window', 'model'], values=['Coverage80', 'Coverage95']).round(3)
print('Coverage'); display(cov)
cov.to_csv(out / 'tables' / 'coverage_by_level.csv')
best_sel = (allw[allw['window'] == 'SEL'].sort_values('MASE48').groupby('level').head(1)[['level', 'model', 'MASE48', 'Skill_MASE48_vs_SN48']]
            .sort_values('level'))
print('Mô hình tốt nhất trên SEL theo cấp (chỉ để xem; chọn thật ở NB23 theo R1-R5):'); display(best_sel)
best_sel.to_csv(out / 'tables' / 'best_on_sel_by_level.csv', index=False)

n_scored = int(ev_counts['n_all'].sum())
add_run('J6_metrics', query_seconds['J6_metrics'], n_series_run, J5_ROWS, int(ev_counts['rows'].sum()), None, J6_TS)
'''))

# ---------------------------------------------------------------- figures
CELLS.append(md(r'''
## 5. Hình

- **C1:** MASE48 theo cấp (L0–L3) của baseline và mô hình local, SEL và EVAL.
- **C2:** coverage thực tế của khoảng 80% và 95% theo cấp, EVAL; đường đứt là mức danh nghĩa.
- **C3:** chi phí tính toán, core-giây cho 1.000 dự báo (trục log); baseline lấy từ bảng `runs` của NB19.
- **C4:** nMAE từng ngày của chuỗi Total: SN48 và mô hình local tốt nhất trên SEL ở L0.
'''))

CELLS.append(code(r'''
LEVEL_NAMES = ['L0 Tổng', 'L1 Tariff', 'L2 Tariff×ACORN', 'L3 Pseudo-feeder', 'L4 Hộ']
lv = list(range(min(MAX_LEVEL, 3) + 1))
fig, axes = plt.subplots(1, 2, figsize=(10.5, 3.6), sharey=True, sharex=True)
for ax, win in zip(axes, ['SEL', 'EVAL']):
    for j, m in enumerate(ALL_MODELS):
        g = allw[(allw['window'] == win) & (allw['model'] == m)].set_index('level').reindex(lv)
        ax.scatter(g['MASE48'], np.arange(len(lv)) + (j - (len(ALL_MODELS) - 1) / 2) * 0.12, s=34, color=MODEL_COLORS[m],
                   label=m, zorder=3, edgecolor='white', linewidth=1)
    ax.set_yticks(range(len(lv)), [LEVEL_NAMES[i] for i in lv]); ax.invert_yaxis()
    ax.set_xlabel('MASE48 (trung bình các chuỗi của cấp)')
    ax.set_title(f'C1 — Day-ahead, {win}', loc='left', fontsize=10)
fig.tight_layout()
h_, l_ = axes[0].get_legend_handles_labels()
fig.legend(h_, l_, loc='upper center', ncol=len(ALL_MODELS), frameon=False, bbox_to_anchor=(0.5, 1.08))
fig.savefig(out / 'figures' / 'C1_mase_by_level.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

fig, axes = plt.subplots(1, 2, figsize=(10.5, 3.2), sharey=True)
for ax, (col, nominal) in zip(axes, [('Coverage80', 0.8), ('Coverage95', 0.95)]):
    for j, m in enumerate(models_main):
        g = allw[(allw['window'] == 'EVAL') & (allw['model'] == m)].set_index('level').reindex(lv)
        ax.scatter(g[col] * 100, np.arange(len(lv)) + (j - (len(models_main) - 1) / 2) * 0.15, s=34, color=MODEL_COLORS[m], label=m,
                   zorder=3, edgecolor='white', linewidth=1)
    ax.axvline(nominal * 100, color=INK2, lw=0.8, ls='--')
    ax.set_yticks(range(len(lv)), [LEVEL_NAMES[i] for i in lv]); ax.invert_yaxis()
    ax.set_xlabel(f'Coverage thực tế (%), danh nghĩa {int(nominal * 100)}%')
    ax.set_title(f'C2 — Khoảng {int(nominal * 100)}%, EVAL', loc='left', fontsize=10)
fig.tight_layout()
h_, l_ = axes[0].get_legend_handles_labels()
fig.legend(h_, l_, loc='upper center', ncol=len(models_main), frameon=False, bbox_to_anchor=(0.5, 1.08))
fig.savefig(out / 'figures' / 'C2_interval_coverage.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

r19 = pd.read_parquet(store19 / 'runs.parquet')
j2 = r19[r19['job'] == 'J2_dayahead_baselines'].iloc[0]
cost_rows = [{'model': 'SN48+SN336+SWA7 (NB19)', 'core_s_per_1000': j2['wall_s'] * j2['cores_logical'] / j2['n_rows_out'] * 1000}]
for m in models_main:
    rows_m = int(audit.loc[audit['model'] == m, 'rows'].sum())
    cost_rows.append({'model': m, 'core_s_per_1000': float(core_s[m]) / rows_m * 1000})
cost_tbl = pd.DataFrame(cost_rows)
display(cost_tbl.round(4)); cost_tbl.to_csv(out / 'tables' / 'cost_core_seconds.csv', index=False)
fig, ax = plt.subplots(figsize=(6.5, 2.8))
colors = [INK2] + [MODEL_COLORS[m] for m in models_main]
ax.barh(cost_tbl['model'], cost_tbl['core_s_per_1000'], color=colors, height=0.55)
for y, v in enumerate(cost_tbl['core_s_per_1000']):
    ax.text(v, y, f' {v:.3g}', va='center', fontsize=8.5, color=INK)
ax.set_xscale('log'); ax.invert_yaxis()
ax.set_xlabel('Core-giây cho 1.000 dự báo (trục log)')
ax.set_title('C3 — Chi phí tính toán', loc='left', fontsize=10)
fig.savefig(out / 'figures' / 'C3_cost.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

best_l0 = allw[(allw['window'] == 'SEL') & (allw['level'] == 0) & allw['model'].isin(models_main)].sort_values('MASE48')['model'].iloc[0]
daily = (evs.filter((F.col('level') == 0) & (F.col('h_bucket') == 'all') & F.col('model').isin(['SN48', best_l0]))
         .select('model', 'origin', 'n', 'sae', 'say').toPandas())
daily['nMAE'] = np.where(daily['n'] > 0, daily['sae'] / daily['say'], np.nan)
fig, ax = plt.subplots(figsize=(10.5, 3.4))
for m in ['SN48', best_l0]:
    g = daily[daily['model'] == m].sort_values('origin')
    ax.plot(g['origin'], g['nMAE'] * 100, lw=1.6, color=MODEL_COLORS[m], label=m)
ax.axvline(pd.Timestamp(ORIGINS['EVAL'][0]), color=INK2, lw=0.8, ls='--')
ax.set_ylabel('nMAE ngày (%)')
ax.set_title(f'C4 — Chuỗi Total: SN48 và {best_l0} theo origin', loc='left', fontsize=10)
ax.legend(frameon=False, ncol=2, loc='upper left')
fig.savefig(out / 'figures' / 'C4_total_daily_nmae.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)
daily.to_csv(out / 'tables' / 'total_daily_dayahead.csv', index=False)
'''))

# ---------------------------------------------------------------- package
CELLS.append(md(r'''
## 6. Bảng `runs`, manifest và ZIP

`STORE/` của NB20 chứa kho dự báo và `eval` của các mô hình local (không chép lại baseline). NB23 đọc cả STORE NB19 và STORE NB20. Bạn tải lên Kaggle **nguyên thư mục `STORE/`**.
'''))

CELLS.append(code(r'''
runs = pd.DataFrame(runs_rows)
runs.to_parquet(store / 'runs.parquet', index=False)
display(runs[['job', 'wall_s', 'n_series', 'n_rows_out', 'forecasts_per_s']])
files = []
for p in sorted(store.rglob('*')):
    if p.is_file() and not p.name.startswith(('.', '_')):
        files.append({'path': p.relative_to(store).as_posix(), 'bytes': p.stat().st_size, 'sha256': sha256(p)})
manifest = {'run_id': run_id, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
            'build_commit': CONFIG['build_commit'], 'protocol_sha256': CONFIG['protocol_sha256'], 'harness_sha256': CONFIG['harness_sha256'],
            'input_data_manifest_sha256': CONFIG['expected_data_manifest_sha256'],
            'input_store19_manifest_sha256': STORE19_SHA256, 'input_store19_run_id': store19_raw.get('run_id'),
            'models_by_level': {str(k): v for k, v in MODELS_BY_LEVEL.items()}, 'decisions': decisions,
            'n_origins': n_origins, 'forecast_rows': J5_ROWS, 'files': files}
manifest['store_files_manifest_sha256'] = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()
(store / 'STORE_MANIFEST.json').write_text(json.dumps(manifest, indent=2, default=str), encoding='utf-8')
summary = {'run_id': run_id, 'notebook': '20_local_models_cpu.ipynb', 'checks': checks, 'query_seconds': query_seconds,
           'decisions': decisions, 'forecast_rows': J5_ROWS, 'core_s_by_model': core_s.to_dict(),
           'store_files_manifest_sha256': manifest['store_files_manifest_sha256'], 'store_bytes': sum(f['bytes'] for f in files),
           'headline': allw[['model', 'window', 'level', 'MASE48', 'nMAE', 'Skill_MAE_vs_SN48', 'Coverage80', 'Coverage95', 'n_origins']].to_dict('records')}
(out / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
(out / 'config.json').write_text(json.dumps(CONFIG, ensure_ascii=False, indent=2), encoding='utf-8')
pd.DataFrame(checks).to_csv(out / 'checks.csv', index=False)
archive = out.with_name(run_id + '_EVIDENCE.zip')
small = {'STORE_MANIFEST.json', 'eval_level.parquet', 'eval_series.parquet', 'origins.parquet', 'runs.parquet'}
with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as bundle:   # evidence only; forecasts/ and eval/ stay folders
    for p in sorted(out.rglob('*')):
        rel = p.relative_to(out)
        if p.is_file() and (rel.parts[0] != 'STORE' or (len(rel.parts) == 2 and rel.name in small)):
            bundle.write(p, run_id + '/' + rel.as_posix())
spark.stop()
shutil.rmtree(scratch, ignore_errors=True)
print(pd.DataFrame(checks)['status'].value_counts().to_dict(), '| STORE:', round(summary['store_bytes'] / 1e6, 1), 'MB |',
      {k: round(v / 60, 1) for k, v in query_seconds.items() if k[0] in 'JP'}, 'phút')
display(FileLink(str(archive)))
'''))

notebook = {'cells': CELLS,
            'metadata': {'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'},
                         'language_info': {'name': 'python'}},
            'nbformat': 4, 'nbformat_minor': 5}
for i, cell in enumerate(notebook['cells']):
    cell['id'] = f'nb20-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol commit', PROTOCOL_COMMIT, '| build commit', BUILD_COMMIT, '| harness', HARNESS_SHA256[:12])
