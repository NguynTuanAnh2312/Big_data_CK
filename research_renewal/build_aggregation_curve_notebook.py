"""Build 24_aggregation_curve_cpu.ipynb (V2: error vs aggregation size, Sevlian-Rajagopal curve on LCL, hypothesis H1)."""

import hashlib
import json
import pprint
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '24_aggregation_curve_cpu.ipynb'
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
# NB24 — Đường cong sai số theo cỡ tổng hợp (Sevlian–Rajagopal trên LCL), giả thuyết H1 (chỉ CPU)

Sai số dự báo cấp hộ rất lớn, nhưng giảm nhanh khi cộng nhiều hộ lại. Notebook đo quy luật đó trên chính panel 4.367 hộ, theo D15 đã đăng ký trước:

1. **Lấy mẫu nhóm:** 19 cỡ N từ 1 đến 4.000, mỗi cỡ R = 50 nhóm hộ ngẫu nhiên (950 nhóm), không phân tầng.
2. **Cộng nhóm bằng Spark:** mỗi ngày một tác vụ `groupBy(ngày).applyInPandas` nhân ma trận thành viên thưa với ma trận hộ. 100 nút của phân cấp đi cùng đường này làm **đối chứng** và phải tái tạo đúng dữ liệu, s48 và điểm đã lưu của NB18/NB19/NB21b. Một phép `explode`–`join`–`groupBy` nguyên văn trên hai ngày kiểm tra phép nhân ma trận.
3. **Dự báo và chấm:** SN48 (harness) và `GBM_L4_kwh_BU` (tổng dự báo cấp hộ của NB21b), trên 180 origin; chỉ số gộp theo nhóm: CV(RMSE), nMAE, MASE48 và tải trung bình W.
4. **Fit** CV(W) = √(α₀/W^p + α₁) trên log CV, **bootstrap** B = 1.000 theo nhóm, phân tầng theo N. **H1:** cận trên 97,5% của p < 1 và cận dưới 2,5% của √α₁ > 0 (mô hình `GBM_L4_kwh_BU`, EVAL).

Chuỗi tải của các nhóm ngẫu nhiên chỉ nằm trong thư mục tạm, không bao giờ được ghi vào kho hay công bố; kho chỉ chứa thống kê sai số.

### Chạy trên Kaggle
Gắn `v2-hierarchy-data`, output NB19 và output NB21b. Chỉ cần CPU.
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
    'data_root': '', 'store19_root': '', 'store21b_root': '',
    'verify_input_hashes': True,
    'expected_data_manifest_sha256': %r,
    'expected_series': 4467,
    'expected_households': 4367,
    'grid': [1, 2, 3, 5, 7, 10, 20, 30, 50, 70, 100, 200, 300, 500, 700, 1000, 2000, 3000, 4000],
    'reps': 50,
    'sample_seed': 2024,
    'bootstrap_B': 1000,
    'bootstrap_seed': 24,
    'primary_model': 'GBM_L4_kwh_BU',
    'household_model': 'GBM_L4_kwh',
    'explode_check_days': ['2013-11-01', '2014-01-20'],
    'input_min_present_share': 0.95,
    'scale_min_present_share': 0.95,
    'max_dropped_share': 0.01,
    'sevlian_dayahead': {'alpha0': 3562.0, 'alpha1': 41.9, 'p': 1.0},
    'spark_master': 'local[4]',
    'cores': 4,
    'driver_memory': '10g',
    'shuffle_partitions': 64,
    'eval_write_partitions': 8,
    'windows': ['SEL', 'EVAL'],
    'protocol_tag': 'v2-protocol',
    'protocol_commit': %r,
    'build_commit': %r,
    'protocol_sha256': %r,
    'harness_sha256': %r,
}
ORIGINS = %s
SCALE_WINDOW_TS_END = %r
''' % (NB18_DATA_SHA256, PROTOCOL_COMMIT, BUILD_COMMIT, PROTOCOL_SHA256, HARNESS_SHA256,
       pprint.pformat({k: PROTOCOL['origins'][k] for k in ('SEL', 'EVAL')}, width=110), PROTOCOL['scale_window_ts_end'])))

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
import scipy.sparse as sp
from scipy.optimize import least_squares
from IPython.display import display, FileLink
from pyspark.sql import SparkSession

run_id = 'V2_24_AGGCURVE_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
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


def locate(key, prefix, label, must=None):
    if CONFIG[key]:
        return Path(CONFIG[key])
    hits = [h for h in find_manifests('STORE_MANIFEST.json', same_data(prefix), 'eval') if must is None or has_model(h, must)]
    require(label + '_FOUND', len(hits) >= 1, [str(h) for h in hits])
    return hits[-1]


if CONFIG['data_root']:
    data_root = Path(CONFIG['data_root'])
else:
    hits = find_manifests('DATA_MANIFEST.json', lambda v: v.get('data_files_manifest_sha256') == DATA_HASH, 'series_all_levels')
    require('DATA_FOUND', len(hits) == 1, hits)
    data_root = hits[0]
HM, BU = CONFIG['household_model'], CONFIG['primary_model']
store19 = locate('store19_root', 'V2_19_', 'STORE19')
store21b = locate('store21b_root', 'V2_21B_GBMID_', 'STORE21B', must=HM)
print('DATA   :', data_root, '\nSTORE19:', store19, '\nSTORE21B:', store21b)
verify(data_root, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', 'DATA', DATA_HASH)
MANIFESTS = {'19': verify(store19, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', 'STORE19'),
             '21b': verify(store21b, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', 'STORE21B')}

spark = (SparkSession.builder.master(CONFIG['spark_master']).appName('NB24_aggregation_curve')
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
hh = pd.read_parquet(data_root / 'dim_household.parquet').sort_values('l4_id').reset_index(drop=True)
require('SERIES_IN_DIMS', len(dims) == CONFIG['expected_series'] and len(hh) == CONFIG['expected_households'],
        dims['level'].value_counts().sort_index().to_dict())
series = spark.read.parquet(str(data_root / 'series_all_levels'))
cal = origin_calendar(ORIGINS)
cal_s = calendar_sdf(spark, cal)
require('TEST_LOCK', assert_test_lock(CONFIG['windows'], CONFIG['protocol_commit'], CONFIG['protocol_tag']),
        f"{CONFIG['protocol_tag']} = {CONFIG['protocol_commit']}")
N_O = len(cal)
INK, INK2, GRID = '#1f2328', '#59636e', '#e6e8eb'
PALETTE = ['#2a78d6', '#d4a017', '#2f9e6e', '#c2408a', '#8a5cd1', '#e0662f', '#5c6b7a', '#1f2328']
plt.rcParams.update({'axes.spines.top': False, 'axes.spines.right': False, 'axes.edgecolor': INK2,
                     'axes.grid': True, 'grid.color': GRID, 'grid.linewidth': 0.8, 'font.size': 9.5})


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

# ---------------------------------------------------------------- 1. groups
CELLS.append(md(r'''
## 1. Lấy mẫu nhóm và nút đối chứng (D15a)

Mỗi cỡ N trong lưới có R nhóm; trong một nhóm lấy không hoàn lại, các nhóm lấy độc lập bằng một bộ sinh `default_rng(2024)` chạy theo thứ tự lưới. Ngoài 950 nhóm ngẫu nhiên, ma trận thành viên có thêm 100 nút L0–L3 của phân cấp (đối chứng). `level = 9` đánh dấu nhóm ngẫu nhiên.
'''))

CELLS.append(code(r'''
GRID_N, R = [int(n) for n in CONFIG['grid']], int(CONFIG['reps'])
H = len(hh)
require('CURVE_GRID_FITS_POOL', max(GRID_N) <= H and len(set(GRID_N)) == len(GRID_N), {'max_N': max(GRID_N), 'pool': H})
rng = np.random.default_rng(CONFIG['sample_seed'])
g_rows, memb = [], []
for n in GRID_N:
    for r in range(R):
        gid = f'G{n:05d}_{r:02d}'
        pick = np.sort(rng.choice(H, size=n, replace=False))
        g_rows.append({'unique_id': gid, 'level': 9, 'N': n, 'rep': r})
        memb.append(pick)
for lvl, col in ((0, None), (1, 'l1_id'), (2, 'l2_id'), (3, 'l3_id')):
    keys = pd.Series('Total', index=hh.index) if col is None else hh[col]
    for uid, idx in keys.groupby(keys).groups.items():
        g_rows.append({'unique_id': uid, 'level': lvl, 'N': len(idx), 'rep': -1})
        memb.append(np.sort(np.asarray(idx)))
groups = pd.DataFrame(g_rows)
G = len(groups)
rows_i = np.concatenate([np.full(len(m), i) for i, m in enumerate(memb)])
cols_i = np.concatenate(memb)
M = sp.csr_matrix((np.ones(len(cols_i)), (rows_i, cols_i)), shape=(G, H))
ctrl = groups[groups['level'] <= 3]
ref = dims[dims['level'] <= 3].set_index('unique_id')['n_households']
require('GROUPS_SAMPLED', (groups['level'] == 9).sum() == len(GRID_N) * R and int(M.max()) == 1
        and np.array_equal(np.asarray(M.sum(axis=1)).ravel(), groups['N'].to_numpy()),
        {'random_groups': int((groups['level'] == 9).sum()), 'control_nodes': len(ctrl), 'memberships': int(M.nnz)})
require('CONTROL_NODES_MATCH_HIERARCHY', len(ctrl) == len(ref) and (ctrl.set_index('unique_id')['N'].reindex(ref.index) == ref).all(),
        len(ctrl))
membership = pd.DataFrame({'unique_id': groups['unique_id'].to_numpy()[rows_i], 'member_id': hh['l4_id'].to_numpy()[cols_i]})
membership = membership.merge(groups, on='unique_id')
membership[membership['level'] == 9].to_parquet(store / 'agg_groups.parquet', index=False)
GIDS = groups['unique_id'].to_numpy().astype(object)
GLEVEL = groups['level'].to_numpy().astype('int32')
GN = groups['N'].to_numpy().astype('int32')
print(groups.groupby('level').size().to_dict(), 'memberships', M.nnz)
'''))

# ---------------------------------------------------------------- 2. aggregation
CELLS.append(md(r'''
## 2. Cộng nhóm bằng Spark (D15b)

Dữ liệu hộ (L4) từ đầu cửa sổ thang đo đến hết panel được chia theo ngày (khe D 00:30 … D+1 00:00). Mỗi tác vụ dựng ma trận hộ × 48 khe của một ngày rồi nhân với ma trận thành viên thưa M (được gửi kèm hàm UDF). Kết quả theo đúng lược đồ `series_all_levels` của NB18, chỉ ghi vào thư mục tạm.
'''))

CELLS.append(code(r'''
T1 = time.perf_counter()
s0, s1 = [pd.Timestamp(x) for x in SCALE_WINDOW_TS_END]
lo = s0 - pd.Timedelta(days=1)
hi = cal['origin'].max() + pd.Timedelta(days=1)
hidx = F.broadcast(spark.createDataFrame(pd.DataFrame({'unique_id': hh['l4_id'].astype(object), 'idx': np.arange(H, dtype='int32')})))
ds_s = F.col('ds').cast('timestamp').cast('long')
hh_rows = (series.filter((F.col('level') == 4) & (F.col('ds') >= ntz(lo)) & (F.col('ds') <= ntz(hi)))
           .join(hidx, 'unique_id')
           .select('idx', ds_s.alias('ds_s'), 'y', 'is_masked')
           .withColumn('day_s', F.floor((F.col('ds_s') - 1800) / 86400).cast('long') * 86400)
           .withColumn('slot', ((F.col('ds_s') - F.col('day_s')) / 1800).cast('int')))
AGG_SCHEMA = ('unique_id string, level int, ds_s long, y double, n_meters int, n_expected int, is_masked boolean, '
              'is_complete boolean')


def agg_day(pdf):
    """One day: (households x 48) -> (groups x 48) by the sparse membership product; NB18 aggregate rules."""
    day = int(pdf['day_s'].iloc[0])
    i, s = pdf['idx'].to_numpy(), pdf['slot'].to_numpy() - 1
    Y = np.full((H, 48), np.nan)
    K = np.zeros((H, 48))
    Y[i, s] = pdf['y'].to_numpy(float)
    K[i, s] = pdf['is_masked'].to_numpy(float)
    P = ~np.isnan(Y)
    ysum = M @ np.where(P, Y, 0.0)
    nm = np.rint(M @ P.astype(float)).astype('int32')
    mk = (M @ K) > 0
    y = np.where(nm > 0, ysum, np.nan)
    ne = np.repeat(GN[:, None], 48, axis=1)
    return pd.DataFrame({'unique_id': np.repeat(GIDS, 48), 'level': np.repeat(GLEVEL, 48),
                         'ds_s': (day + 1800 * np.tile(np.arange(1, 49), G)).astype('int64'), 'y': y.ravel(),
                         'n_meters': nm.ravel(), 'n_expected': ne.ravel(), 'is_masked': mk.ravel(),
                         'is_complete': ((nm == ne) & ~mk).ravel()}).astype({'unique_id': object})


gs_path = scratch / 'group_series'
n_hh_rows = hh_rows.count()
timed('AGGREGATE_GROUPS', lambda: hh_rows.groupBy('day_s').applyInPandas(agg_day, AGG_SCHEMA)
      .withColumn('ds', F.col('ds_s').cast('timestamp').cast('timestamp_ntz')).drop('ds_s')
      .write.mode('overwrite').parquet(str(gs_path)))
gs = spark.read.parquet(str(gs_path))
n_gs = gs.count()
require('AGG_ROWS', n_hh_rows % H == 0 and n_gs == G * (n_hh_rows // H), {'household_rows': n_hh_rows, 'group_rows': n_gs, 'G': G})

# Control: the 100 hierarchy nodes must reproduce the stored NB18 series exactly
mine = gs.filter(F.col('level') <= 3).alias('a')
theirs = series.filter((F.col('level') <= 3) & (F.col('ds') >= ntz(lo)) & (F.col('ds') <= ntz(hi))).alias('b')
cmp_ = mine.join(theirs, ['unique_id', 'ds'], 'full')
bad = cmp_.filter(
    (F.col('a.y').isNull() != F.col('b.y').isNull()) | (F.abs(F.col('a.y') - F.col('b.y')) > 1e-6 * F.greatest(F.lit(1.0), F.abs(F.col('b.y'))))
    | (F.col('a.n_meters') != F.col('b.n_meters')) | (F.col('a.n_expected') != F.col('b.n_expected'))
    | (F.col('a.is_masked') != F.col('b.is_masked')) | (F.col('a.is_complete') != F.col('b.is_complete'))
    | F.col('a.level').isNull() | F.col('b.level').isNull())
n_bad, n_ctrl = timed('CONTROL_SERIES', lambda: (bad.count(), mine.count()))
require('CONTROL_SERIES_MATCH', n_bad == 0 and n_ctrl > 0, {'control_rows': n_ctrl, 'mismatches': n_bad})

# Literal Spark explode-join-groupBy on two days must equal the matrix path
days = [pd.Timestamp(d) for d in CONFIG['explode_check_days']]
lists = (membership[membership['level'] == 9].groupby('unique_id')['member_id'].apply(lambda s: list(s.astype(str))).reset_index())
gl = spark.createDataFrame(lists.rename(columns={'member_id': 'members'}).astype({'unique_id': object}))
day_filter = None
for d in days:
    c = (F.col('ds') > ntz(d)) & (F.col('ds') <= ntz(d + pd.Timedelta(days=1)))
    day_filter = c if day_filter is None else (day_filter | c)
hh_days = series.filter((F.col('level') == 4) & day_filter).select(F.col('unique_id').alias('member_id'), 'ds', 'y')
lit_sum = (gl.select('unique_id', F.explode('members').alias('member_id')).join(hh_days, 'member_id')
           .groupBy('unique_id', 'ds').agg(F.sum('y').alias('y_lit'), F.count('y').alias('nm_lit'), F.count('*').alias('ne_lit')))
cmp2 = lit_sum.join(gs.filter((F.col('level') == 9) & day_filter), ['unique_id', 'ds'], 'full')
bad2 = cmp2.filter((F.col('y_lit').isNull() != F.col('y').isNull())
                   | (F.abs(F.col('y_lit') - F.col('y')) > 1e-6 * F.greatest(F.lit(1.0), F.abs(F.col('y'))))
                   | ~F.col('nm_lit').eqNullSafe(F.col('n_meters')) | ~F.col('ne_lit').eqNullSafe(F.col('n_expected')))
n_bad2, n_lit = timed('EXPLODE_JOIN_CHECK', lambda: (bad2.count(), lit_sum.count()))
require('EXPLODE_JOIN_MATCHES_MATRIX', n_bad2 == 0 and n_lit == (groups['level'] == 9).sum() * 48 * len(days),
        {'rows': n_lit, 'mismatches': n_bad2, 'days': CONFIG['explode_check_days']})
add_run('aggregate_groups', time.perf_counter() - T1, G, n_hh_rows, n_gs, {'memberships': int(M.nnz)})
'''))

# ---------------------------------------------------------------- 3. scale, forecasts, scoring
CELLS.append(md(r'''
## 3. Thang đo s48, dự báo và chấm điểm (D15c–d)

- **s48:** đúng quy tắc NB18 trên cửa sổ thang đo (trung bình mỗi hộ có mặt ở các khe có ≥ 95% hộ). Nút đối chứng phải khớp `dim_series`.
- **SN48:** `dayahead_baselines` của harness trên chuỗi nhóm.
- **`GBM_L4_kwh_BU`:** mỗi origin một tác vụ `applyInPandas` cộng dự báo `GBM_L4_kwh` của NB21b theo M; một khe chỉ được tính khi mọi thành viên có dự báo.
- **Chấm:** `scored_rows` + `aggregate_eval` của harness. Nút đối chứng phải khớp tổng `eval` đã lưu của NB19 (SN48) và NB21b (`GBM_L4_kwh_BU`).
'''))

CELLS.append(code(r'''
T2 = time.perf_counter()
lagw = Window.partitionBy('unique_id').orderBy('ds')
SMP = CONFIG['scale_min_present_share']
scale = (gs.filter((F.col('ds') >= ntz(s0 - pd.Timedelta(days=1))) & (F.col('ds') <= ntz(s1)))
         .withColumn('ok', ~F.col('is_masked') & (F.col('n_meters') >= F.ceil(F.col('n_expected') * SMP)) & (F.col('n_meters') > 0))
         .withColumn('ybar', F.when(F.col('ok'), F.col('y') / F.col('n_meters')))
         .withColumn('ybar48', F.lag('ybar', 48).over(lagw))
         .filter(F.col('ds') >= ntz(s0)))
pair = F.col('ybar').isNotNull() & F.col('ybar48').isNotNull()
s48 = timed('SCALE', lambda: scale.groupBy('unique_id').agg(
    (F.first('n_expected') * F.avg(F.when(pair, F.abs(F.col('ybar') - F.col('ybar48'))))).alias('s48_mae'),
    F.sum(pair.cast('int')).alias('s48_pairs')).toPandas())
c = s48.merge(dims[['unique_id', 's48_mae']], on='unique_id', suffixes=('', '_nb18'))
rel = float((np.abs(c['s48_mae'] - c['s48_mae_nb18']) / c['s48_mae_nb18']).max())
require('CONTROL_S48_MATCH', len(c) == len(ctrl) and rel < 1e-9, {'nodes': len(c), 'max_rel': rel})

# Forecasts: SN48 (harness) and the bottom-up of the household kWh model (NB21b store)
fc_sn = dayahead_baselines(gs, cal, cal_s, run_id, CONFIG['input_min_present_share'], ('SN48',))
fh = (spark.read.parquet(str(store21b / 'forecasts')).filter((F.col('horizon_type') == 'dayahead') & (F.col('model') == HM))
      .join(hidx, 'unique_id').select('idx', F.col('origin').cast('timestamp').cast('long').alias('origin_s'), 'h', 'yhat'))
BU_SCHEMA = 'unique_id string, level int, origin_s long, h int, yhat double, n_fc int'


def bu_origin(pdf):
    """One origin: household forecasts (H x 48) -> group forecasts (G x 48); a slot counts only if every member has one."""
    o = int(pdf['origin_s'].iloc[0])
    i, s = pdf['idx'].to_numpy(), pdf['h'].to_numpy() - 1
    Y = np.full((H, 48), np.nan)
    Y[i, s] = pdf['yhat'].to_numpy(float)
    P = ~np.isnan(Y)
    ysum = M @ np.where(P, Y, 0.0)
    nf = np.rint(M @ P.astype(float)).astype('int32')
    yhat = np.where(nf == GN[:, None], ysum, np.nan)
    return pd.DataFrame({'unique_id': np.repeat(GIDS, 48), 'level': np.repeat(GLEVEL, 48), 'origin_s': np.int64(o),
                         'h': np.tile(np.arange(1, 49, dtype='int32'), G), 'yhat': yhat.ravel(), 'n_fc': nf.ravel()}
                        ).astype({'unique_id': object})


bu_path = scratch / 'bu'
timed('BU_GROUPS', lambda: fh.groupBy('origin_s').applyInPandas(bu_origin, BU_SCHEMA).write.mode('overwrite').parquet(str(bu_path)))
bu = spark.read.parquet(str(bu_path))
bu_stats = bu.agg(F.count('*').alias('rows'), F.countDistinct('origin_s').alias('origins'),
                  F.sum(F.col('yhat').isNull().cast('int')).alias('incomplete')).first().asDict()
require('BU_FORECASTS_COMPLETE', bu_stats['rows'] == G * N_O * 48 and bu_stats['origins'] == N_O and bu_stats['incomplete'] == 0, bu_stats)
fc_bu = bu.select(F.lit(run_id).alias('run_id'), F.lit('dayahead').alias('horizon_type'), F.lit(BU).alias('model'),
                  F.lit('base').alias('reconciler'), F.col('level').cast('tinyint').alias('level'), 'unique_id',
                  F.col('origin_s').cast('timestamp').cast('timestamp_ntz').alias('origin'), F.col('h').cast('smallint').alias('h'),
                  F.col('yhat').cast('float').alias('yhat'))
fc_bu = fc_bu.withColumn('ds', F.expr('timestampadd(MINUTE, 30 * h, origin)'))
COLS = ['run_id', 'horizon_type', 'model', 'reconciler', 'level', 'unique_id', 'origin', 'ds', 'h', 'yhat', 'lo80', 'hi80', 'lo95',
        'hi95', 'status']
fc_bu = fc_bu.select(*[F.col(c) for c in COLS[:10]], *[F.lit(None).cast('float').alias(c) for c in ('lo80', 'hi80', 'lo95', 'hi95')],
                     F.lit('ok').alias('status'))
fc_all = fc_sn.select(*COLS).unionByName(fc_bu.select(*COLS))
ev = aggregate_eval(spark, scored_rows(fc_all, gs, cal, cal_s, CONFIG['windows']), 'curve_rows')
ev_path = scratch / 'curve_eval'
timed('SCORE', lambda: ev.write.mode('overwrite').parquet(str(ev_path)))
ev = spark.read.parquet(str(ev_path))
n_ev = ev.filter(F.col('h_bucket') == 'all').groupBy('model').agg(F.count('*').alias('rows'), F.sum('n').alias('n')).toPandas()
require('CURVE_EVAL_ROWS', len(n_ev) == 2 and (n_ev['rows'] == G * N_O).all(), n_ev.to_dict('records'))

# Control: pooled sums of the hierarchy nodes must equal the stored eval of NB19 (SN48) and NB21b (BU)
def node_sums(df, model):
    return (df.filter((F.col('h_bucket') == 'all') & (F.col('model') == model) & (F.col('level') <= 3))
            .groupBy('unique_id', 'window').agg(F.sum('sae').alias('sae'), F.sum('sse').alias('sse'), F.sum('n').alias('n')).toPandas())


for label, model, src in (('CONTROL_EVAL_SN48_MATCH', 'SN48', store19), ('CONTROL_EVAL_BU_MATCH', BU, store21b)):
    a = node_sums(ev, model)
    b = node_sums(spark.read.parquet(str(src / 'eval')).filter(F.col('horizon_type') == 'dayahead'), model)
    j = a.merge(b, on=['unique_id', 'window'], suffixes=('', '_stored'))
    r1 = float((np.abs(j['sae'] - j['sae_stored']) / j['sae_stored']).max())
    r2 = float((np.abs(j['sse'] - j['sse_stored']) / j['sse_stored']).max())
    require(label, len(j) == len(a) == len(b) == len(ctrl) * len(CONFIG['windows']) and (j['n'] == j['n_stored']).all()
            and max(r1, r2) < 1e-5, {'rows': len(j), 'max_rel_sae': r1, 'max_rel_sse': r2})
add_run('forecast_score_groups', time.perf_counter() - T2, G, None, int(G * N_O * 48 * 2))
'''))

# ---------------------------------------------------------------- 4. metrics per group
CELLS.append(md(r'''
## 4. Chỉ số theo nhóm

Gộp qua mọi origin của từng cửa sổ: CV(RMSE) = √(sse/n)/(sy/n), nMAE = sae/say, MASE48 = (sae/n)/s48, và W = sy/n (kWh mỗi nửa giờ). Đây là thứ duy nhất của nhóm ngẫu nhiên được ghi vào kho (`agg_curve.parquet`).
'''))

CELLS.append(code(r'''
pg = (ev.filter(F.col('h_bucket') == 'all').groupBy('model', 'window', 'unique_id')
      .agg(*[F.sum(c).alias(c) for c in ('n', 'sae', 'sse', 'say', 'sy')]).toPandas())
pg = pg.merge(groups, on='unique_id').merge(s48[['unique_id', 's48_mae']], on='unique_id', how='left')
pg['W'] = pg['sy'] / pg['n']
pg['cv_rmse'] = np.sqrt(pg['sse'] / pg['n']) / pg['W']
pg['nmae'] = pg['sae'] / pg['say']
pg['mase48'] = (pg['sae'] / pg['n']) / pg['s48_mae'].where(pg['s48_mae'] > 0)
rnd = pg[pg['level'] == 9]
dropped = rnd[~(rnd['W'] > 0) | ~np.isfinite(rnd['cv_rmse'])]
check('GROUPS_POSITIVE_LOAD', len(dropped) <= CONFIG['max_dropped_share'] * len(rnd),
      {'dropped': len(dropped), 'of': len(rnd), 'ids': dropped['unique_id'].unique().tolist()[:10]})
curve = rnd[(rnd['W'] > 0) & np.isfinite(rnd['cv_rmse'])].copy()
nodes = pg[pg['level'] <= 3].copy()
keep = ['unique_id', 'level', 'N', 'rep', 'model', 'window', 'n', 'W', 'cv_rmse', 'nmae', 'mase48', 's48_mae']
pg[keep].to_parquet(store / 'agg_curve.parquet', index=False)
q = lambda x, a: np.nanquantile(x, a)
byN = (curve.groupby(['model', 'window', 'N'])
       .agg(groups=('unique_id', 'size'), W_median=('W', 'median'), cv_median=('cv_rmse', 'median'),
            cv_p05=('cv_rmse', lambda x: q(x, .05)), cv_p95=('cv_rmse', lambda x: q(x, .95)), nmae_median=('nmae', 'median'),
            mase48_median=('mase48', 'median'), mase48_p05=('mase48', lambda x: q(x, .05)), mase48_p95=('mase48', lambda x: q(x, .95)))
       .reset_index())
byN.to_csv(out / 'tables' / 'curve_by_N.csv', index=False)
paired = curve.pivot_table(index=['window', 'unique_id', 'N'], columns='model', values='cv_rmse').reset_index()
paired['skill_cv_vs_sn48'] = 1 - paired[BU] / paired['SN48']
skillN = (paired.groupby(['window', 'N'])['skill_cv_vs_sn48'].agg(median='median', p05=lambda x: q(x, .05), p95=lambda x: q(x, .95))
          .reset_index())
skillN.to_csv(out / 'tables' / 'skill_by_N.csv', index=False)
display(byN[byN['window'] == 'EVAL'].pivot_table(index='N', columns='model', values=['cv_median', 'mase48_median']).round(4))
'''))

# ---------------------------------------------------------------- 5. fit + bootstrap + H1
CELLS.append(md(r'''
## 5. Fit, bootstrap và H1 (D15e–f)

CV(W) = √(α₀/W^p + α₁), fit bằng bình phương tối thiểu trên log CV (mỗi nhóm một điểm), p ∈ [0,01; 3], α₀, α₁ ≥ 0. Bootstrap B = 1.000: lấy lại nhóm có hoàn lại trong từng N rồi fit lại. W* = (α₀/α₁)^{1/p} là tải mà tại đó phần giảm được và phần sàn bằng nhau. p = 1 ứng với sai số các hộ độc lập (CV ∝ W^−½ khi chưa chạm sàn).
'''))

CELLS.append(code(r'''
A1_ZERO = 1e-10


def cv_curve(W, a0, p, a1):
    return np.sqrt(a0 * np.power(W, -p) + a1)


def fit_curve(W, y, starts=None):
    """Least squares on log CV; returns dict(a0, p, a1, cost, ok). Starts: a small grid unless given."""
    lw, ly = np.log(W), np.log(y)
    res = lambda x: 0.5 * np.log(x[0] * np.exp(-x[1] * lw) + x[2]) - ly
    if starts is None:
        lo_w = W <= np.quantile(W, 0.1)
        hi_w = W >= np.quantile(W, 0.9)
        floor = float(np.median(y[hi_w]) ** 2)
        starts = []
        for p0 in (0.6, 1.0, 1.4):
            for f in (0.01, 0.3, 0.8):
                a0 = max(float(np.median(y[lo_w] ** 2 * W[lo_w] ** p0)) - f * floor * float(np.median(W[lo_w] ** p0)), 1e-8)
                starts.append([a0, p0, f * floor])
    best = None
    for x0 in starts:
        try:
            r = least_squares(res, x0, bounds=([1e-12, 0.01, 0.0], [np.inf, 3.0, np.inf]), x_scale='jac', max_nfev=3000)
        except (ValueError, FloatingPointError):
            continue
        if r.success and np.isfinite(r.cost) and (best is None or r.cost < best.cost):
            best = r
    if best is None:
        return {'a0': np.nan, 'p': np.nan, 'a1': np.nan, 'cost': np.nan, 'ok': False}
    a0, p, a1 = best.x
    a1 = 0.0 if a1 < A1_ZERO else a1          # D15(f) amendment: numerical zero on the bound
    return {'a0': a0, 'p': p, 'a1': a1, 'cost': best.cost, 'ok': True}


def w_star(a0, p, a1):
    return (a0 / a1) ** (1 / p) if a1 > 0 else np.inf


def boot_fit(d, col, point, B, seed):
    rng_b = np.random.default_rng(seed)
    Nv = d['N'].to_numpy()
    by = [np.flatnonzero(Nv == n) for n in np.unique(Nv)]
    W, y = d['W'].to_numpy(), d[col].to_numpy()
    x0 = [[point['a0'], point['p'], point['a1']]]
    rows = []
    for b in range(B):
        take = np.concatenate([rng_b.choice(g, size=len(g), replace=True) for g in by])
        f = fit_curve(W[take], y[take], starts=x0 + [[point['a0'], 1.0, point['a1'] * 0.5 + 1e-8]])
        rows.append({'b': b, **f})
    return pd.DataFrame(rows)


T3 = time.perf_counter()
w1 = float(nodes.loc[(nodes['level'] == 0) & (nodes['window'] == 'EVAL') & (nodes['model'] == BU), 'W'].iloc[0]) / H
fits, boots = [], []
for model in ('SN48', BU):
    for window in CONFIG['windows']:
        for metric in ('cv_rmse', 'nmae'):
            d = curve[(curve['model'] == model) & (curve['window'] == window)].reset_index(drop=True)
            f = fit_curve(d['W'].to_numpy(), d[metric].to_numpy())
            row = {'model': model, 'window': window, 'metric': metric, 'groups': len(d), **f,
                   'sqrt_a1': np.sqrt(f['a1']), 'W_star': w_star(f['a0'], f['p'], f['a1'])}
            if window == 'EVAL' and f['ok']:
                bt = boot_fit(d, metric, f, CONFIG['bootstrap_B'], CONFIG['bootstrap_seed'])
                bt = bt.assign(model=model, window=window, metric=metric)
                bt['sqrt_a1'] = np.sqrt(bt['a1'])
                bt['W_star'] = [w_star(a, p_, b_) for a, p_, b_ in zip(bt['a0'], bt['p'], bt['a1'])]
                okb = bt[bt['ok']]
                qs = lambda c, a: float(np.quantile(okb[c].to_numpy(), a, method='inverted_cdf'))
                row.update({'boot_ok': int(bt['ok'].sum()), 'B': len(bt),
                            **{f'{c}_lo': qs(c, 0.025) for c in ('p', 'sqrt_a1', 'W_star')},
                            **{f'{c}_hi': qs(c, 0.975) for c in ('p', 'sqrt_a1', 'W_star')}})
                boots.append(bt)
            fits.append(row)
fit = pd.DataFrame(fits)
fit['W_star_kwh_per_h'] = 2 * fit['W_star']
fit['W_star_households'] = fit['W_star'] / w1
for c in ('W_star_lo', 'W_star_hi'):
    fit[c.replace('W_star', 'households')] = fit[c] / w1
fit.to_csv(out / 'tables' / 'curve_fit_params.csv', index=False)
boot = pd.concat(boots, ignore_index=True)
boot.to_parquet(store / 'curve_bootstrap.parquet', index=False)
query_seconds['FIT_BOOTSTRAP'] = round(time.perf_counter() - T3, 2)
require('FIT_CONVERGED', fit['ok'].all(), fit[['model', 'window', 'metric', 'ok']].to_dict('records'))
evb = fit[fit['window'] == 'EVAL']
check('BOOTSTRAP_FITS_OK', (evb['boot_ok'] >= 0.99 * evb['B']).all(), evb[['model', 'metric', 'boot_ok', 'B']].to_dict('records'))
prim = fit[(fit['model'] == BU) & (fit['window'] == 'EVAL') & (fit['metric'] == 'cv_rmse')].iloc[0]
h1 = {'model': BU, 'window': 'EVAL', 'metric': 'CV(RMSE)', 'p': prim['p'], 'p_lo': prim['p_lo'], 'p_hi': prim['p_hi'],
      'sqrt_a1': prim['sqrt_a1'], 'sqrt_a1_lo': prim['sqrt_a1_lo'], 'sqrt_a1_hi': prim['sqrt_a1_hi'],
      'W_star_kwh_per_h': prim['W_star_kwh_per_h'], 'W_star_households': prim['W_star_households'],
      'households_lo': prim['households_lo'], 'households_hi': prim['households_hi'],
      'p_below_1': bool(prim['p_hi'] < 1), 'floor_positive': bool(prim['sqrt_a1_lo'] > 0)}
h1['supported'] = h1['p_below_1'] and h1['floor_positive']
pd.DataFrame([h1]).to_csv(out / 'tables' / 'h1.csv', index=False)
check('H1_EVALUATED', True, h1)
show = ['model', 'window', 'metric', 'p', 'p_lo', 'p_hi', 'sqrt_a1', 'sqrt_a1_lo', 'sqrt_a1_hi', 'W_star_kwh_per_h', 'W_star_households']
display(fit[show].round(4))
print('H1 được ủng hộ:', h1['supported'], '| p =', round(h1['p'], 3), f"[{h1['p_lo']:.3f}, {h1['p_hi']:.3f}]",
      '| sàn √α₁ =', f"{100 * h1['sqrt_a1']:.2f}%", f"[{100 * h1['sqrt_a1_lo']:.2f}, {100 * h1['sqrt_a1_hi']:.2f}]")
add_run('fit_bootstrap', query_seconds['FIT_BOOTSTRAP'], len(curve), len(curve), len(boot))
'''))

# ---------------------------------------------------------------- 6. robustness L3
CELLS.append(md(r'''
## 6. Độ vững: pseudo-feeder L3 so với nhóm ngẫu nhiên (D15g)

Mỗi feeder L3 được xếp hạng theo CV(RMSE) so với 50 nhóm ngẫu nhiên ở cỡ N gần nhất (theo log) trong lưới. Nếu phần lớn feeder nằm trong dải 5–95%, việc phân tầng theo tariff và ACORN không làm L3 dễ hay khó hơn tổ hợp ngẫu nhiên.
'''))

CELLS.append(code(r'''
rob = []
for model in ('SN48', BU):
    cm = curve[(curve['model'] == model) & (curve['window'] == 'EVAL')]
    for _, r in nodes[(nodes['model'] == model) & (nodes['window'] == 'EVAL') & (nodes['level'] == 3)].iterrows():
        n_near = min(GRID_N, key=lambda n: abs(np.log(n) - np.log(r['N'])))
        ref_cv = cm.loc[cm['N'] == n_near, 'cv_rmse'].to_numpy()
        lo5, hi95 = np.quantile(ref_cv, [0.05, 0.95])
        rob.append({'model': model, 'unique_id': r['unique_id'], 'N': r['N'], 'grid_N': n_near, 'cv_rmse': r['cv_rmse'],
                    'band_p05': lo5, 'band_p95': hi95, 'inside': bool(lo5 <= r['cv_rmse'] <= hi95),
                    'pct_rank': float((ref_cv < r['cv_rmse']).mean())})
rob = pd.DataFrame(rob)
rob.to_csv(out / 'tables' / 'robustness_l3_vs_random.csv', index=False)
rob_sum = rob.groupby('model').agg(feeders=('unique_id', 'size'), inside_share=('inside', 'mean'), median_pct_rank=('pct_rank', 'median'),
                                   below_band=('cv_rmse', lambda s: int((s < rob.loc[s.index, 'band_p05']).sum())),
                                   above_band=('cv_rmse', lambda s: int((s > rob.loc[s.index, 'band_p95']).sum()))).reset_index()
rob_sum.to_csv(out / 'tables' / 'robustness_l3_summary.csv', index=False)
display(rob_sum)
'''))

# ---------------------------------------------------------------- 7. figures
CELLS.append(md(r'''
## 7. Hình

- **G1:** đường cong chính (`GBM_L4_kwh_BU`, EVAL), log–log: mỗi nhóm một điểm mờ, trung vị theo N, dải 5–95%, đường fit, đường độ dốc −½, đường day-ahead của Sevlian & Rajagopal (PG&E) và vị trí các nút L0–L3. Trục trên quy đổi W sang số hộ.
- **G2:** SN48 so với `GBM_L4_kwh_BU` theo N, và mức lợi CV của mô hình so với SN48 trên cùng nhóm.
- **G3:** MASE48 theo N.
'''))

CELLS.append(code(r'''
from matplotlib.ticker import FuncFormatter, NullFormatter
C_BU, C_SN = PALETTE[0], PALETTE[1]
PLAIN = FuncFormatter(lambda v, _: f'{v:g}')


def plain_log(ax, axes='xy'):
    for a in axes:
        axis = ax.xaxis if a == 'x' else ax.yaxis
        axis.set_major_formatter(PLAIN)
        axis.set_minor_formatter(NullFormatter())


NODE_STYLE = {3: ('s', PALETTE[2], 'L3 pseudo-feeder', 22), 2: ('^', PALETTE[3], 'L2 Tariff×ACORN', 42),
              1: ('D', PALETTE[4], 'L1 Tariff', 42), 0: ('*', PALETTE[5], 'L0 Tổng', 110)}
OVERLAP = ('Cảnh báo chồng lấn: ở N ≥ 1.000, các nhóm lấy từ pool 4.367 hộ chồng lấn rất nhiều (hai nhóm 3.000 hộ chung trung bình '
           'khoảng 2.060 hộ), nên dải ở đầu lớn đánh giá thấp biến thiên của quần thể và không được đọc là bất định của quần thể.')


def curve_panel(ax, model, color, window='EVAL', points=True, fit_line=True):
    d = curve[(curve['model'] == model) & (curve['window'] == window)]
    b = byN[(byN['model'] == model) & (byN['window'] == window)].sort_values('W_median')
    if points:
        ax.scatter(2 * d['W'], 100 * d['cv_rmse'], s=7, color=color, alpha=0.18, linewidths=0, label='Một nhóm ngẫu nhiên')
    ax.fill_between(2 * b['W_median'], 100 * b['cv_p05'], 100 * b['cv_p95'], color=color, alpha=0.16, linewidth=0, label='Dải 5–95% theo N')
    ax.plot(2 * b['W_median'], 100 * b['cv_median'], '-o', color=color, ms=3.5, lw=1.6, label=f'Trung vị theo N ({model})')
    if fit_line:
        f = fit[(fit['model'] == model) & (fit['window'] == window) & (fit['metric'] == 'cv_rmse')].iloc[0]
        wg = np.logspace(np.log10(d['W'].min()), np.log10(d['W'].max() * 1.5), 200)
        lab = f"Fit: p = {f['p']:.2f}" + (f" [{f['p_lo']:.2f}; {f['p_hi']:.2f}]" if 'p_lo' in f and np.isfinite(f.get('p_lo', np.nan)) else '')
        lab += f", sàn √α₁ = {100 * f['sqrt_a1']:.1f}%"
        ax.plot(2 * wg, 100 * cv_curve(wg, f['a0'], f['p'], f['a1']), color=INK, lw=1.4, label=lab)
    return d, b


fig, ax = plt.subplots(figsize=(9, 5.4))
d, b = curve_panel(ax, BU, C_BU)
w0, c0 = float(b['W_median'].iloc[0]), float(b['cv_median'].iloc[0])
wg = np.logspace(np.log10(d['W'].min()), np.log10(d['W'].max() * 1.5), 50)
ax.plot(2 * wg, 100 * c0 * (wg / w0) ** -0.5, ls='--', color=INK2, lw=1, label='Độ dốc −½ (p = 1, sai số các hộ độc lập)')
sv = CONFIG['sevlian_dayahead']
ax.plot(2 * wg, np.sqrt(sv['alpha0'] / (2 * wg) ** sv['p'] + sv['alpha1']), ls=':', color=PALETTE[6], lw=1.4,
        label='Sevlian & Rajagopal, day-ahead (PG&E)')
for lvl, (mk, col, lab, size) in NODE_STYLE.items():
    nd = nodes[(nodes['model'] == BU) & (nodes['window'] == 'EVAL') & (nodes['level'] == lvl)]
    ax.scatter(2 * nd['W'], 100 * nd['cv_rmse'], marker=mk, s=size, color=col, edgecolor='white', linewidth=0.6, zorder=4, label=lab)
ax.set_xscale('log'); ax.set_yscale('log'); plain_log(ax)
ax.set_xlabel('Tải trung bình W (kWh/h, EVAL)'); ax.set_ylabel('CV(RMSE) day-ahead (%)')
top = ax.secondary_xaxis('top', functions=(lambda w: w / (2 * w1), lambda n: n * 2 * w1))
top.xaxis.set_major_formatter(PLAIN)
top.set_xlabel('Số hộ tương đương (W chia cho tải trung bình mỗi hộ)', fontsize=8.5, color=INK2)
ax.set_title(f'G1 — CV(RMSE) theo cỡ tổng hợp, {BU}, EVAL', loc='left', fontsize=10)
ax.legend(frameon=False, fontsize=7.8, loc='upper left', bbox_to_anchor=(1.01, 1.0))
fig.text(0.01, -0.04, OVERLAP, fontsize=7.8, color=INK2, wrap=True)
fig.tight_layout(); fig.savefig(out / 'figures' / 'G1_aggregation_curve.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

fig, axes = plt.subplots(1, 2, figsize=(10.5, 3.8))
for model, col in (('SN48', C_SN), (BU, C_BU)):
    b = byN[(byN['model'] == model) & (byN['window'] == 'EVAL')]
    axes[0].fill_between(b['N'], 100 * b['cv_p05'], 100 * b['cv_p95'], color=col, alpha=0.16, linewidth=0)
    axes[0].plot(b['N'], 100 * b['cv_median'], '-o', color=col, ms=3.2, lw=1.5, label=model)
axes[0].set_xscale('log'); axes[0].set_yscale('log'); plain_log(axes[0]); axes[0].set_xlabel('Số hộ N'); axes[0].set_ylabel('CV(RMSE) (%)')
axes[0].set_title('Trung vị và dải 5–95% theo N, EVAL', loc='left', fontsize=9.5); axes[0].legend(frameon=False, fontsize=8)
s_ = skillN[skillN['window'] == 'EVAL']
axes[1].fill_between(s_['N'], 100 * s_['p05'], 100 * s_['p95'], color=C_BU, alpha=0.16, linewidth=0)
axes[1].plot(s_['N'], 100 * s_['median'], '-o', color=C_BU, ms=3.2, lw=1.5)
axes[1].axhline(0, color=INK2, lw=0.8)
axes[1].set_xscale('log'); plain_log(axes[1], 'x'); axes[1].set_xlabel('Số hộ N'); axes[1].set_ylabel('1 − CV(GBM) / CV(SN48)  (%)')
axes[1].set_title(f'Mức lợi của {BU} so với SN48 trên cùng nhóm', loc='left', fontsize=9.5)
fig.suptitle('G2 — Mô hình so với SN48 theo cỡ tổng hợp', x=0.01, ha='left', fontsize=10)
fig.tight_layout(); fig.savefig(out / 'figures' / 'G2_model_vs_sn48_by_N.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

fig, ax = plt.subplots(figsize=(7, 3.6))
for model, col in (('SN48', C_SN), (BU, C_BU)):
    b = byN[(byN['model'] == model) & (byN['window'] == 'EVAL')]
    ax.fill_between(b['N'], b['mase48_p05'], b['mase48_p95'], color=col, alpha=0.16, linewidth=0)
    ax.plot(b['N'], b['mase48_median'], '-o', color=col, ms=3.2, lw=1.5, label=model)
ax.axhline(1, color=INK2, lw=0.8, ls='--')
ax.set_xscale('log'); plain_log(ax, 'x'); ax.set_xlabel('Số hộ N'); ax.set_ylabel('MASE48')
ax.set_title('G3 — MASE48 theo cỡ tổng hợp, EVAL (trung vị, dải 5–95%)', loc='left', fontsize=10)
ax.legend(frameon=False, fontsize=8)
fig.tight_layout(); fig.savefig(out / 'figures' / 'G3_mase48_by_N.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)
'''))

# ---------------------------------------------------------------- 8. manifest
CELLS.append(md(r'''
## 8. Kho, manifest và gói bằng chứng

Kho chỉ chứa thống kê sai số: `agg_groups.parquet` (thành viên các nhóm), `agg_curve.parquet` (chỉ số theo nhóm), `curve_bootstrap.parquet`, `runs.parquet`. Chuỗi tải của nhóm nằm trong thư mục tạm và bị xóa khi xong.
'''))

CELLS.append(code(r'''
runs = pd.DataFrame(runs_rows)
runs.to_parquet(store / 'runs.parquet', index=False)
leak = [p.name for p in store.glob('*.parquet') if {'y', 'ds'} <= set(pd.read_parquet(p).columns)]
require('NO_GROUP_LOAD_PUBLISHED', not leak, leak)
files = []
for p in sorted(store.rglob('*')):
    if p.is_file() and not p.name.startswith(('.', '_')):
        files.append({'path': p.relative_to(store).as_posix(), 'bytes': p.stat().st_size, 'sha256': sha256(p)})
manifest = {'run_id': run_id, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
            'build_commit': CONFIG['build_commit'], 'protocol_sha256': CONFIG['protocol_sha256'], 'harness_sha256': CONFIG['harness_sha256'],
            'input_data_manifest_sha256': DATA_HASH,
            **{f'input_store{k}_manifest_sha256': MANIFESTS[k]['store_files_manifest_sha256'] for k in MANIFESTS},
            'h1': h1, 'files': files}
manifest['store_files_manifest_sha256'] = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()
(store / 'STORE_MANIFEST.json').write_text(json.dumps(manifest, indent=2, default=str), encoding='utf-8')
summary = {'run_id': run_id, 'notebook': '24_aggregation_curve_cpu.ipynb', 'checks': checks, 'query_seconds': query_seconds,
           'h1': h1, 'fit': fit.to_dict('records'), 'robustness_l3': rob_sum.to_dict('records'),
           'store_files_manifest_sha256': manifest['store_files_manifest_sha256']}
(out / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
(out / 'config.json').write_text(json.dumps(CONFIG, ensure_ascii=False, indent=2), encoding='utf-8')
pd.DataFrame(checks).to_csv(out / 'checks.csv', index=False)
archive = out.with_name(run_id + '_EVIDENCE.zip')
with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as bundle:
    for p in sorted(out.rglob('*')):
        if p.is_file():
            bundle.write(p, run_id + '/' + p.relative_to(out).as_posix())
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
    cell['id'] = f'nb24-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol commit', PROTOCOL_COMMIT, '| build commit', BUILD_COMMIT, '| harness', HARNESS_SHA256[:12])
