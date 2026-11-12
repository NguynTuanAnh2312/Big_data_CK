"""Build 26_serving_dashboard_cpu.ipynb (V2: public serve/ extract with k = 5, the Streamlit app, privacy and page tests)."""

import hashlib
import json
import pprint
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '26_serving_dashboard_cpu.ipynb'
PROTOCOL_PATH = HERE / 'protocol_v2.json'
PROTOCOL = json.loads(PROTOCOL_PATH.read_text(encoding='utf-8'))
HARNESS = (HERE / 'v2_harness.py').read_text(encoding='utf-8')
APP_DIR = HERE / 'v2_app'
APP_FILES = {p.relative_to(APP_DIR).as_posix(): p.read_text(encoding='utf-8')
             for p in sorted(APP_DIR.rglob('*')) if p.is_file() and p.suffix in ('.py', '.txt', '.toml', '.md')
             and not any(part in ('__pycache__', 'serve', 'tests', '.streamlit_local', '.stream_work') for part in p.relative_to(APP_DIR).parts)}
try:
    PROTOCOL_COMMIT = subprocess.run(['git', 'rev-list', '-n', '1', 'v2-protocol'], cwd=HERE, capture_output=True,
                                     text=True, check=True).stdout.strip()
    BUILD_COMMIT = subprocess.run(['git', 'rev-parse', 'HEAD'], cwd=HERE, capture_output=True, text=True, check=True).stdout.strip()
except (OSError, subprocess.CalledProcessError):
    PROTOCOL_COMMIT = BUILD_COMMIT = 'unknown'
PROTOCOL_SHA256 = hashlib.sha256(PROTOCOL_PATH.read_bytes()).hexdigest()
HARNESS_SHA256 = hashlib.sha256(HARNESS.encode('utf-8')).hexdigest()
APP_SHA256 = hashlib.sha256(json.dumps(APP_FILES, sort_keys=True).encode('utf-8')).hexdigest()
NB18_DATA_SHA256 = '196a0b014bbbad8b092f115a30100962be8e34028c063bf7d26b3a3d7f958ac5'


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


CELLS = []
CELLS.append(md(r'''
# NB26 — Bản trích phục vụ (k = 5) và dashboard Streamlit (chỉ CPU)

Tầng T8 của thiết kế. Notebook làm ba việc:

1. **Dựng `serve/`** từ các kho NB18–NB25: chỉ chuỗi **L0–L3 có ≥ 5 hộ**, chỉ hệ thống cuối D18 (NB23b) và vài phương án so sánh (D14g của NB23, BU, bản gốc `RB_GBM`, SN48) trên EVAL, cùng các bảng chỉ số đã gộp, đường cong NB24 (chỉ thống kê sai số) và số đo NB25.
2. **Kiểm tra:**
   - quy tắc riêng tư, dùng đúng hàm chặn của app, kể cả phép thử cố tình cài một dòng L4 để chắc rằng hàm chặn bắt được;
   - số dòng;
   - tính lại sai số từ chính bản trích bằng DuckDB phải khớp `eval` của NB23b;
   - kích thước dưới 100 MB.
3. **Chạy app** (8 trang, `st.navigation`, DuckDB, Plotly) bằng `streamlit.testing` trên chính bản trích: mọi trang phải chạy không lỗi, có đo thời gian tải trang và bộ nhớ.

Đầu ra gồm `<run_id>_APP.zip` (thư mục app có sẵn `serve/`, sẵn sàng đẩy lên GitHub và deploy Streamlit Community Cloud) và gói bằng chứng.

### Chạy trên Kaggle
Gắn `v2-hierarchy-data` và output NB19, NB23, NB23b, NB24, NB25. NB25 có thể thiếu; khi đó trang Throughput báo "chưa có". Chỉ cần CPU.
'''))

CELLS.append(code(r'''
import importlib.util, subprocess, sys
for package, spec in [('pyspark', 'pyspark==4.0.4'), ('pyarrow', 'pyarrow'), ('pandas', 'pandas'), ('scipy', 'scipy'),
                      ('streamlit', 'streamlit'), ('duckdb', 'duckdb'), ('plotly', 'plotly'), ('IPython', 'IPython')]:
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
    'data_root': '', 'store19_root': '', 'store23_root': '', 'store23b_root': '', 'store24_root': '', 'store25_root': '',
    'verify_input_hashes': True,
    'expected_data_manifest_sha256': %r,
    'expected_series': 4467,
    'k_min': 5,
    'variants': {'final': None,
                 'd14g': None,
                 'rbgbm': {'model': 'RB_GBM', 'reconciler': 'base', 'store': '23', 'label': 'GBM gốc (RB_GBM)'},
                 'bu': {'model': 'RB_GBM', 'reconciler': 'BU', 'store': '23', 'label': 'Bottom-up (RB_GBM)'},
                 'sn48': {'model': 'SN48', 'reconciler': 'base', 'store': '19', 'label': 'SN48 (baseline)'}},
    'actuals_lookback_days': 29,
    'max_serve_mb': 100,
    'row_group_rows': 48 * 119,
    'app_page_timeout_s': 180,
    'spark_master': 'local[4]',
    'driver_memory': '10g',
    'shuffle_partitions': 16,
    'windows': ['SEL', 'EVAL'],
    'protocol_tag': 'v2-protocol',
    'protocol_commit': %r,
    'build_commit': %r,
    'protocol_sha256': %r,
    'harness_sha256': %r,
    'app_sha256': %r,
}
ORIGINS = %s
''' % (NB18_DATA_SHA256, PROTOCOL_COMMIT, BUILD_COMMIT, PROTOCOL_SHA256, HARNESS_SHA256, APP_SHA256,
       pprint.pformat({k: PROTOCOL['origins'][k] for k in ('SEL', 'EVAL')}, width=110))))

CELLS.append(md(r'''
## Harness dùng chung và mã nguồn app

Mã app (`v2_app/`) được nhúng nguyên văn vào notebook. Notebook ghi các tệp đó ra `app/` và chạy thử trên bản trích vừa dựng, nên app được kiểm chính là app được giao.
'''))

CELLS.append(code(HARNESS))

CELLS.append(code('APP_FILES = %s' % pprint.pformat(APP_FILES, width=200)))

CELLS.append(md(r'''
## Khởi tạo và kiểm đầu vào
'''))

CELLS.append(code(r'''
from datetime import datetime, timezone
from pathlib import Path
import hashlib, json, os, platform, shutil, sys, time, zipfile
from functools import reduce


def rss_max_mb():
    try:
        import resource
        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    except ImportError:
        try:
            import psutil
            return psutil.Process().memory_info().peak_wset / 2 ** 20
        except Exception:
            return float('nan')
import pyarrow as pa
import pyarrow.parquet as pq
from IPython.display import display, FileLink
from pyspark.sql import SparkSession

run_id = 'V2_26_SERVE_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
out = Path(CONFIG['output_root']) / run_id
serve = out / 'app' / 'serve'
for d in [out / 'tables', serve, out / 'eventlog']:
    d.mkdir(parents=True)
scratch = Path(CONFIG['scratch_root']) / (run_id + '_scratch')
scratch.mkdir(parents=True)
checks, query_seconds = [], {}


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


DATA_HASH = CONFIG['expected_data_manifest_sha256']
same_data = lambda prefix: (lambda v: str(v.get('run_id', '')).startswith(prefix) and v.get('input_data_manifest_sha256') == DATA_HASH)


def locate(key, prefix, label, must_have, optional=False):
    if CONFIG[key]:
        return Path(CONFIG[key])
    hits = find_manifests('STORE_MANIFEST.json', same_data(prefix), must_have)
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
store19 = locate('store19_root', 'V2_19_', 'STORE19', 'forecasts')
store23 = locate('store23_root', 'V2_23_SELREC_', 'STORE23', 'selection.parquet')
store23b = locate('store23b_root', 'V2_23B_FINAL_', 'STORE23B', 'final_system.json')
store24 = locate('store24_root', 'V2_24_AGGCURVE_', 'STORE24', 'agg_curve.parquet')
store25 = locate('store25_root', 'V2_25_SCALING_', 'STORE25', 'runs.parquet', optional=True)
STORES = {'19': store19, '23': store23, '23b': store23b, '24': store24, '25': store25}
for k, v in STORES.items():
    print(f'STORE {k:>3}:', v)
DATA_MAN = verify(data_root, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', 'DATA', DATA_HASH)
MANIFESTS = {k: verify(v, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', 'STORE' + k.upper()) for k, v in STORES.items() if v is not None}
if store25 is None:
    check('STORE25_FOUND', True, 'không gắn output NB25: trang Throughput sẽ báo "chưa có"', skip=True)
T23, T24 = store23.parent / 'tables', store24.parent / 'tables'
T25 = store25.parent / 'tables' if store25 is not None else None
spark = (SparkSession.builder.master(CONFIG['spark_master']).appName('NB26_serve')
         .config('spark.driver.memory', CONFIG['driver_memory'])
         .config('spark.sql.shuffle.partitions', str(CONFIG['shuffle_partitions']))
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.sql.sources.partitionColumnTypeInference.enabled', 'false')
         .config('spark.sql.execution.arrow.pyspark.enabled', 'true')
         .config('spark.eventLog.enabled', 'true')
         .config('spark.eventLog.dir', (out / 'eventlog').resolve().as_uri())
         .config('spark.local.dir', str(scratch / 'spark'))
         .getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
dims = pd.read_parquet(data_root / 'dim_series.parquet')
require('SERIES_IN_DIMS', len(dims) == CONFIG['expected_series'], len(dims))
series = spark.read.parquet(str(data_root / 'series_all_levels'))
cal = origin_calendar(ORIGINS)
EVAL_O = cal.loc[cal['window'] == 'EVAL', 'origin']
E0, E1 = EVAL_O.min(), EVAL_O.max()
FINAL = MANIFESTS['23b']['final_system']
D14G = MANIFESTS['23']['final_system']
VARIANTS = dict(CONFIG['variants'])
VARIANTS['final'] = {'model': FINAL['model'], 'reconciler': FINAL['reconciler'], 'store': '23b',
                     'label': 'Hệ thống cuối D18 (MinT-shrink coherent, khoảng trượt 28 ngày)'}
VARIANTS['d14g'] = {'model': D14G['model'], 'reconciler': D14G['reconciler'], 'store': '23',
                    'label': f"D14g: {D14G['model']}/{D14G['reconciler']} (NB23, khoảng tĩnh)"}
print('Hệ thống cuối (NB23b, D18):', FINAL, '| D14g (NB23):', D14G)
'''))

# ---------------------------------------------------------------- 1. series tables
CELLS.append(md(r'''
## 1. Bảng chuỗi công khai: `dim_public`, `agg_actuals`, `agg_forecasts`

- **Công khai** = `level ≤ 3` và `n_households ≥ 5` (`is_public` của NB18, kiểm lại ở đây).
- `agg_actuals`: số thực từ 29 ngày trước EVAL đến hết EVAL (ngưỡng cảnh báo cần 28 ngày lịch sử).
- `agg_forecasts`: các phương án trên 119 origin EVAL, có khoảng 80/95% (trừ SN48). Tệp được sort theo `unique_id, origin, ds`, mỗi row group bằng một chuỗi, để DuckDB bỏ qua row group bằng zonemap.
'''))

CELLS.append(code(r'''
T1 = time.perf_counter()
pub = dims[(dims['level'] <= 3) & (dims['n_households'] >= CONFIG['k_min'])].copy()
require('PUBLIC_FLAG_CONSISTENT', 'is_public' not in dims or set(pub['unique_id']) == set(dims.loc[dims['is_public'].astype(bool), 'unique_id']),
        {'public': len(pub)})
dim_public = pub[['unique_id', 'level', 'parent_id', 'tariff', 'acorn_grp', 'feeder_id', 'n_households', 'mean_load_scale', 's48_mae']]
dim_public = dim_public.sort_values(['level', 'unique_id']).reset_index(drop=True)
pub_ids = F.broadcast(spark.createDataFrame(dim_public[['unique_id']].astype(object)))


def write_sorted(df, name, sort_cols, row_group=None):
    t = pa.Table.from_pandas(df.sort_values(sort_cols).reset_index(drop=True), preserve_index=False)
    pq.write_table(t, serve / f'{name}.parquet', compression='zstd', coerce_timestamps='us', allow_truncated_timestamps=True, row_group_size=row_group or max(len(df), 1))
    return len(df)


write_sorted(dim_public, 'dim_public', ['level', 'unique_id'])
lo = E0 - pd.Timedelta(days=CONFIG['actuals_lookback_days'])
act = (series.filter((F.col('ds') > ntz(lo)) & (F.col('ds') <= ntz(E1 + pd.Timedelta(days=1)))).join(pub_ids, 'unique_id')
       .select('unique_id', F.col('level').cast('int').alias('level'), 'ds', F.col('y').cast('double').alias('y')).toPandas())
n_act = write_sorted(act, 'agg_actuals', ['unique_id', 'ds'], row_group=48 * 150)
parts = []
for v, spec in VARIANTS.items():
    st_ = STORES[spec['store']]
    f = (spark.read.parquet(str(st_ / 'forecasts')).filter((F.col('horizon_type') == 'dayahead') & (F.col('model') == spec['model'])
                                                           & (F.col('reconciler') == spec['reconciler'])
                                                           & (F.col('origin') >= ntz(E0)) & (F.col('origin') <= ntz(E1)))
         .join(pub_ids, 'unique_id')
         .select(F.lit(v).alias('variant'), 'unique_id', F.col('level').cast('int').alias('level'), 'origin', 'ds',
                 F.col('h').cast('int').alias('h'), *[F.col(c).cast('float').alias(c) for c in ('yhat', 'lo80', 'hi80', 'lo95', 'hi95')]))
    parts.append(f)
fc = timed('FORECASTS_TO_PANDAS', lambda: reduce(lambda a, b: a.unionByName(b), parts).toPandas())
n_fc = write_sorted(fc, 'agg_forecasts', ['unique_id', 'origin', 'ds', 'variant'], row_group=CONFIG['row_group_rows'] * len(VARIANTS))
per_v = fc.groupby('variant').size().to_dict()
require('SERVE_FORECAST_ROWS', all(per_v.get(v) == len(dim_public) * len(EVAL_O) * DA_H for v in VARIANTS),
        {'expected_each': len(dim_public) * len(EVAL_O) * DA_H, 'got': per_v})
require('SERVE_INTERVALS_PRESENT', fc.loc[fc['variant'] != 'sn48', ['lo80', 'hi80', 'lo95', 'hi95']].notna().all().all(),
        fc.loc[fc['variant'] != 'sn48', ['lo80', 'hi80']].isna().sum().to_dict())
query_seconds['SERIES_TABLES'] = round(time.perf_counter() - T1, 2)
'''))

# ---------------------------------------------------------------- 2. metric tables
CELLS.append(md(r'''
## 2. Bảng chỉ số: `eval_daily_level`, `eval_daily_series`, `eval_level` (đã sửa), lựa chọn, kiểm định

- `eval_daily_level`: tổng đủ (n, sae, say, sse, sy) theo cấp × origin, gộp mọi chuỗi của cấp (L4 chỉ ở dạng gộp).
- `eval_daily_series`: chỉ chuỗi công khai, theo origin, cho các phương án của `agg_forecasts`.
- `eval_level`: **tính lại** từ `eval_series` của NB23, gộp lại theo chuỗi mà bỏ qua `run_id`. Bước này áp bản sửa trong `CORRECTION.md` của NB23 (các dòng `SEL_*`). Kiểm tra: `SEL_DA` phải bằng `RB_SEL`/base ở mọi cấp.
'''))

CELLS.append(code(r'''
T2 = time.perf_counter()
KEYS = ['window', 'horizon_type', 'model', 'reconciler', 'level', 'origin']
SUMS = ['n', 'sae', 'say', 'sse', 'sy']
ev23 = (spark.read.parquet(str(store23 / 'eval')).filter(F.col('h_bucket') == 'all')
        .unionByName(spark.read.parquet(str(store23b / 'eval')).filter(F.col('h_bucket') == 'all')))
ev19 = spark.read.parquet(str(store19 / 'eval')).filter((F.col('h_bucket') == 'all') & F.col('model').isin(['SN48', 'Persistence']))
evs = ev23.select(*KEYS, 'unique_id', *SUMS).unionByName(ev19.select(*KEYS, 'unique_id', *SUMS))
edl = timed('EVAL_DAILY_LEVEL', lambda: evs.groupBy(*KEYS).agg(*[F.sum(c).alias(c) for c in SUMS]).toPandas())
edl['level'] = edl['level'].astype(int)
write_sorted(edl, 'eval_daily_level', ['horizon_type', 'model', 'reconciler', 'level', 'origin'])
vm = pd.DataFrame([{'variant': v, 'model': s['model'], 'reconciler': s['reconciler']} for v, s in VARIANTS.items()])
eds = (evs.filter((F.col('window') == 'EVAL') & (F.col('horizon_type') == 'dayahead')).join(pub_ids, 'unique_id')
       .join(F.broadcast(spark.createDataFrame(vm)), ['model', 'reconciler'])
       .select('variant', 'unique_id', F.col('level').cast('int').alias('level'), 'origin', *SUMS).toPandas())
write_sorted(eds, 'eval_daily_series', ['unique_id', 'variant', 'origin'])
require('EVAL_DAILY_SERIES_ROWS', eds.groupby('variant').size().eq(len(dim_public) * len(EVAL_O)).all() and eds['variant'].nunique() == len(VARIANTS),
        eds.groupby('variant').size().to_dict())

# eval_level, re-pooled per series ignoring run_id (NB23 CORRECTION.md), then the harness level metrics
es = pd.concat([pd.read_parquet(store23 / 'eval_series.parquet'), pd.read_parquet(store23b / 'eval_series.parquet')], ignore_index=True)
rk = ['horizon_type', 'model', 'reconciler', 'window', 'h_bucket', 'level', 'unique_id']
pooled = es.groupby(rk, as_index=False)[EVAL_SUMS + ['n_origins']].sum(min_count=1)
pooled = pooled.merge(dims[['unique_id', 'n_households', 's48_mae', 's48_mse', 'mase_eligible', 'energy_28d']], on='unique_id', how='left')
n_ = pooled['n'].where(pooled['n'] > 0)
pooled['mae'] = pooled['sae'] / n_
pooled['rmse'] = np.sqrt(pooled['sse'] / n_)
pooled['nmae'] = pooled['sae'] / pooled['say']
el_ = pooled['mase_eligible'].fillna(False).astype(bool)
pooled['mase48'] = (pooled['mae'] / pooled['s48_mae']).where(el_)
pooled['rmsse48'] = np.sqrt((pooled['sse'] / n_) / pooled['s48_mse']).where(el_)
ni = pooled['n_int'].where(pooled['n_int'] > 0)
pooled['winkler80_s48'] = (pooled['winkler80_sum'] / ni / pooled['s48_mae']).where(el_)
pooled['pinball_s48'] = (pooled['pinball_sum'] / (ni * len(QUANTILE_COLUMNS)) / pooled['s48_mae']).where(el_)
pooled['run_id'] = run_id
wide = level_metrics(pooled)
wide['level'] = wide['level'].astype(int)
write_sorted(wide.drop(columns=['run_id']), 'eval_level', ['horizon_type', 'window', 'h_bucket', 'model', 'reconciler', 'level'])
a = wide[(wide['model'] == 'SEL_DA') & (wide['h_bucket'] == 'all')].set_index(['window', 'level'])['MASE48']
b = wide[(wide['model'] == 'RB_SEL') & (wide['reconciler'] == 'base') & (wide['h_bucket'] == 'all')].set_index(['window', 'level'])['MASE48']
j = pd.concat([a.rename('SEL_DA'), b.rename('RB_SEL_base')], axis=1).dropna()
check('SEL_LEVEL_FIX_APPLIED', len(j) > 0 and float((np.abs(j['SEL_DA'] - j['RB_SEL_base']) / j['RB_SEL_base']).max()) < 1e-6,
      j.round(4).reset_index().to_dict('records'))

sel = pd.read_parquet(store23 / 'selection.parquet')
sp = sel[sel['unique_id'].isin(set(dim_public['unique_id']))][['unique_id', 'level', 'horizon_type', 'chosen_model', 'rule', 'flag_review', 'flag_share']]
write_sorted(sp.astype({'level': int}), 'selection_public', ['horizon_type', 'level', 'unique_id'])
share = pd.read_csv(T23 / 'selection_share_by_level.csv')
write_sorted(share, 'selection_share', ['horizon_type', 'level', 'chosen_model'])
t23 = pd.read_csv(T23 / 'tests_h2_h3_f1.csv')
h1 = pd.read_csv(T24 / 'h1.csv').iloc[0].to_dict()
tests = pd.concat([pd.DataFrame([{'test': 'H1', 'A': h1['model'], 'B': 'curve', 'level': np.nan, 'series': np.nan,
                                  'share_a_better': np.nan, 'mean_diff': h1['p'], 'boot_lo': h1['p_lo'], 'boot_hi': h1['p_hi'],
                                  'supported': bool(h1['supported']), 'p_holm': np.nan}]),
                   t23[['test', 'A', 'B', 'level', 'series', 'share_a_better', 'mean_diff', 'boot_lo', 'boot_hi', 'supported', 'p_holm']]],
                  ignore_index=True)
tests['supported'] = tests['supported'].map(lambda v: None if pd.isna(v) else ('True' if str(v) in ('True', '1', '1.0') else 'False'))
tests['note'] = np.where(tests['test'] == 'H1', 'mean_diff = p của đường cong; boot_lo/hi = CI95 của p (NB24)', '')
pq.write_table(pa.Table.from_pandas(tests, preserve_index=False), serve / 'tests.parquet', compression='zstd', coerce_timestamps='us', allow_truncated_timestamps=True)
write_sorted(pd.read_csv(T23 / 'reconciliation_delta_mase48_pct.csv'), 'recon_delta', ['window', 'base_model', 'reconciler', 'level'])
ic = pd.read_csv(store23b.parent / 'tables' / 'coverage_by_level_month.csv')
write_sorted(ic.astype({'level': int}), 'interval_calibration', ['model', 'level', 'window', 'month'])
query_seconds['METRIC_TABLES'] = round(time.perf_counter() - T2, 2)
'''))

# ---------------------------------------------------------------- 3. curve + scaling + lineage
CELLS.append(md(r'''
## 3. Đường cong (NB24), số đo throughput (NB25) và `lineage.json`

Đường cong chỉ mang thống kê sai số theo nhóm (W, CV, nMAE, MASE48), không có chuỗi tải của nhóm ngẫu nhiên nào.
'''))

CELLS.append(code(r'''
cg = pd.read_parquet(store24 / 'agg_curve.parquet')
write_sorted(cg[['unique_id', 'level', 'N', 'rep', 'model', 'window', 'n', 'W', 'cv_rmse', 'nmae', 'mase48']], 'curve_groups',
             ['model', 'window', 'N', 'unique_id'])
write_sorted(pd.read_csv(T24 / 'curve_fit_params.csv'), 'curve_fit', ['model', 'window', 'metric'])
write_sorted(pd.read_csv(T24 / 'curve_by_N.csv'), 'curve_by_N', ['model', 'window', 'N'])
SCALING = {}
if T25 is not None:
    for name, f in (('scaling_summary', 'bench_summary.csv'), ('scaling_strong', 'scaling_strong_karp_flatt.csv'), ('sizeup', 'sizeup_fit.csv'),
                    ('scaling_weak', 'scaling_weak.csv'), ('partition_sweep', 'partition_sweep.csv')):
        p = T25 / f
        if p.is_file() and p.stat().st_size > 2:
            df = pd.read_csv(p)
            if len(df):
                pq.write_table(pa.Table.from_pandas(df, preserve_index=False), serve / f'{name}.parquet', compression='zstd', coerce_timestamps='us', allow_truncated_timestamps=True)
                SCALING[name] = len(df)
    check('SCALING_TABLES', 'scaling_summary' in SCALING, SCALING)
runs_src = [(lbl, p) for lbl, p in (('NB18', data_root / 'runs.parquet'), ('NB23', store23 / 'runs.parquet'), ('NB24', store24 / 'runs.parquet'))
            if p.is_file()]
if T25 is not None and (T25 / 'runs_all_T9.csv').is_file():
    runs = pd.read_csv(T25 / 'runs_all_T9.csv')
else:
    runs = pd.concat([pd.read_parquet(p).assign(source=lbl) for lbl, p in runs_src], ignore_index=True)
runs = runs.drop(columns=[c for c in ('env_json',) if c in runs])           # drop first, then cast what is left
runs = runs.astype({c: 'string' for c in runs.columns if runs[c].dtype == object})
pq.write_table(pa.Table.from_pandas(runs, preserve_index=False), serve / 'runs.parquet', compression='zstd', coerce_timestamps='us', allow_truncated_timestamps=True)

tables = [{'table': p.stem, 'rows': pq.ParquetFile(p).metadata.num_rows, 'bytes': p.stat().st_size} for p in sorted(serve.glob('*.parquet'))]
RUNS = {'NB18': DATA_MAN.get('run_id', ''), **{f'NB{k}': MANIFESTS[k]['run_id'] for k in MANIFESTS}}
lineage = {
    'run_id': run_id, 'build_commit': CONFIG['build_commit'], 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
    'app_sha256': CONFIG['app_sha256'], 'runs': RUNS,
    'manifests': {'NB18': DATA_HASH, **{f'NB{k}': MANIFESTS[k]['store_files_manifest_sha256'] for k in MANIFESTS}},
    'variants': VARIANTS, 'final_system': FINAL, 'final_system_d14g': D14G, 'n_series_total': int(len(dims)), 'n_series_public': int(len(dim_public)),
    'eval_start': str(E0.date()), 'eval_end': str(E1.date()), 'k_min': CONFIG['k_min'],
    'curve_primary_model': h1['model'], 'h1': {k: (bool(v) if isinstance(v, (bool, np.bool_)) else v) for k, v in h1.items()},
    'scaling_env': MANIFESTS['25'].get('env', {}) if '25' in MANIFESTS else {},
    'source': {'name': 'SmartMeter Energy Consumption Data in London Households (Low Carbon London, UK Power Networks; London Datastore)',
               'note': 'dữ liệu công tơ nửa giờ 2011–2014; dùng theo điều khoản của trang nguồn (xem báo cáo, mục dữ liệu và giấy phép).'},
    'panel': (f"{int((dims['level'] == 4).sum())} hộ trong panel cố định 01/09/2013–28/02/2014; phân cấp 5 tầng (Total, Tariff, "
              "Tariff×ACORN, pseudo-feeder phân tầng ~50 hộ, hộ); SEL 01/09–31/10/2013 dùng để chọn, EVAL 01/11/2013–27/02/2014 để báo cáo."),
    'tables': tables,
}
(serve / 'lineage.json').write_text(json.dumps(lineage, ensure_ascii=False, indent=1, default=str), encoding='utf-8')
size_mb = sum(t['bytes'] for t in tables) / 1e6
display(pd.DataFrame(tables))
require('SERVE_SIZE_UNDER_LIMIT', size_mb < CONFIG['max_serve_mb'], {'MB': round(size_mb, 2), 'limit': CONFIG['max_serve_mb']})
'''))

# ---------------------------------------------------------------- 4. checks with the app's own guard + DuckDB recompute
CELLS.append(md(r'''
## 4. Kiểm tra bằng chính mã của app

- `PRIVACY_GUARD_PASSES`: hàm `open_db` của app nạp bản trích không lỗi.
- `PRIVACY_GUARD_TRIPS_*`: trên một bản sao đã cố tình cài (a) một dòng L4 và (b) một nút 3 hộ, hàm chặn phải dừng.
- `SERVE_EVAL_RECOMPUTE`: DuckDB tính lại tổng |y − ŷ| và số khe của hệ thống cuối từ `agg_forecasts` × `agg_actuals`; kết quả phải khớp `eval` của NB23b cho từng chuỗi công khai.
'''))

CELLS.append(code(r'''
spark.stop()
app_dir = out / 'app'
for rel, text in APP_FILES.items():
    p = app_dir / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(text, encoding='utf-8')
sys.path.insert(0, str(app_dir))
import importlib
import lib as app_lib
importlib.reload(app_lib)
import duckdb
con, present, lin = app_lib.open_db(serve)
check('PRIVACY_GUARD_PASSES', True, {'tables': present})
leak_cols = {t: sorted(set(con.execute(f'DESCRIBE {t}').df()['column_name']) & {'y', 'ds'}) for t in present if t.startswith('curve')}
require('SERVE_NO_RANDOM_GROUP_LOADS', not any(leak_cols.values()), leak_cols)
l4 = con.execute("SELECT count(*) FROM dim_public WHERE level = 4").fetchone()[0]
require('SERVE_NO_L4_SERIES', l4 == 0 and all(con.execute(f'SELECT count(*) FROM {t} WHERE level > 3').fetchone()[0] == 0
                                                 for t in ('agg_actuals', 'agg_forecasts', 'eval_daily_series', 'selection_public')), l4)


def tampered(kind):
    d = scratch / f'tamper_{kind}'
    shutil.copytree(serve, d)
    if kind == 'l4':
        a = pd.read_parquet(d / 'agg_actuals.parquet')
        a = pd.concat([a, a.head(1).assign(unique_id='Total/Std/Affluent/F001/MAC000000', level=4)])
        a.to_parquet(d / 'agg_actuals.parquet', index=False)
    else:
        dp = pd.read_parquet(d / 'dim_public.parquet')
        dp.loc[dp.index[-1], 'n_households'] = 3
        dp.to_parquet(d / 'dim_public.parquet', index=False)
    try:
        app_lib.open_db(d)
        return False
    except app_lib.PrivacyError:
        return True
    finally:
        shutil.rmtree(d, ignore_errors=True)


require('PRIVACY_GUARD_TRIPS_L4_ROW', tampered('l4'))
require('PRIVACY_GUARD_TRIPS_SMALL_NODE', tampered('small'))
rec = con.execute("""
SELECT f.unique_id, f.origin, sum(abs(a.y - f.yhat)) AS sae, count(*) AS n
FROM agg_forecasts f JOIN agg_actuals a USING (unique_id, ds)
WHERE f.variant = 'final' AND a.y IS NOT NULL AND f.yhat IS NOT NULL GROUP BY ALL""").df()
ref = eds[eds['variant'] == 'final'][['unique_id', 'origin', 'sae', 'n']]
j = rec.merge(ref, on=['unique_id', 'origin'], suffixes=('_duck', '_nb23'), how='outer')
empty = j['sae_duck'].isna() & (j['n_nb23'] == 0)          # fully masked days: no scored slot on either side
j.loc[empty, ['sae_duck', 'n_duck']] = 0
j.loc[j['n_nb23'] == 0, 'sae_nb23'] = j.loc[j['n_nb23'] == 0, 'sae_nb23'].fillna(0)
rel = float((np.abs(j['sae_duck'] - j['sae_nb23']) / j['sae_nb23'].clip(lower=1e-9)).max())
require('SERVE_EVAL_RECOMPUTE', j[['sae_duck', 'sae_nb23']].notna().all().all() and (j['n_duck'] == j['n_nb23']).all() and rel < 1e-5,
        {'series_origins': len(j), 'max_rel_sae': rel, 'masked_series_days': int(empty.sum()),
         'n_mismatch': int((j['n_duck'] != j['n_nb23']).sum())})
con.close()
'''))

# ---------------------------------------------------------------- 5. app tests
CELLS.append(md(r'''
## 5. Chạy thử 8 trang của app (`streamlit.testing.v1.AppTest`)

Mỗi trang được chạy trên bản trích; một trang đạt khi không có exception và có nội dung. Thời gian tải trang được đo hai lần: lần đầu (cache trống) và lần sau (cache DuckDB + `st.cache_data` đã ấm). RSS là bộ nhớ đỉnh của tiến trình notebook (Spark đã dừng).
'''))

CELLS.append(code(r'''
from streamlit.testing.v1 import AppTest
os.environ['V2_SERVE_DIR'] = str(serve)
PAGES = ['views/overview.py', 'views/drilldown.py', 'views/alerts.py', 'views/heatmap.py', 'views/monitoring.py', 'views/scale.py',
         'views/throughput.py', 'views/lineage.py']
rss0 = rss_max_mb()
rows = []
at = AppTest.from_file(str(app_dir / 'streamlit_app.py'), default_timeout=CONFIG['app_page_timeout_s'])
for rnd in ('cold', 'warm'):
    for page in PAGES:
        t0 = time.perf_counter()
        if page == PAGES[0] and rnd == 'cold':
            at.run()
        else:
            at.switch_page(page)
            at.run()
        dt = time.perf_counter() - t0
        exc = [str(e.value)[:300] for e in at.exception]
        rows.append({'page': page, 'round': rnd, 'seconds': round(dt, 3), 'exceptions': exc, 'n_elements': len(list(at.main)),
                     'rss_max_mb': rss_max_mb()})
pages_df = pd.DataFrame(rows)
pages_df.to_csv(out / 'tables' / 'app_page_tests.csv', index=False)
display(pages_df)
require('APP_PAGES_RUN', all(len(e) == 0 for e in pages_df['exceptions']) and (pages_df['n_elements'] > 0).all(),
        pages_df[pages_df['exceptions'].map(len) > 0][['page', 'round', 'exceptions']].to_dict('records'))
check('APP_PAGE_LOAD_SECONDS', True, pages_df.pivot_table(index='page', columns='round', values='seconds').round(2).to_dict())
check('APP_MEMORY', True, {'rss_start_mb': round(rss0, 1), 'rss_max_mb': round(float(pages_df['rss_max_mb'].max()), 1),
                           'note': 'RSS của tiến trình notebook (gồm pandas/pyarrow), là cận trên của RAM app'})
'''))

# ---------------------------------------------------------------- 6. packaging
CELLS.append(md(r'''
## 6. Đóng gói

- `<run_id>_APP.zip`: thư mục `app/` (mã + `serve/`). Giải nén vào repo (ví dụ `research_renewal/v2_app/`), đẩy lên GitHub rồi deploy trên Streamlit Community Cloud với main file `streamlit_app.py`. Chạy local: `streamlit run streamlit_app.py`.
- `<run_id>_EVIDENCE.zip`: checks, bảng, manifest, event log.
'''))

CELLS.append(code(r'''
files = [{'path': p.relative_to(serve).as_posix(), 'bytes': p.stat().st_size, 'sha256': sha256(p)} for p in sorted(serve.rglob('*')) if p.is_file()]
manifest = {'run_id': run_id, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
            'build_commit': CONFIG['build_commit'], 'protocol_sha256': CONFIG['protocol_sha256'], 'harness_sha256': CONFIG['harness_sha256'],
            'app_sha256': CONFIG['app_sha256'], 'input_data_manifest_sha256': DATA_HASH,
            **{f'input_store{k}_manifest_sha256': MANIFESTS[k]['store_files_manifest_sha256'] for k in MANIFESTS}, 'files': files}
manifest['store_files_manifest_sha256'] = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()
(serve / 'SERVE_MANIFEST.json').write_text(json.dumps(manifest, indent=2, default=str), encoding='utf-8')
(out / 'STORE_MANIFEST.json').write_text(json.dumps(manifest, indent=2, default=str), encoding='utf-8')
summary = {'run_id': run_id, 'notebook': '26_serving_dashboard_cpu.ipynb', 'checks': checks, 'query_seconds': query_seconds,
           'serve_tables': tables, 'serve_mb': round(size_mb, 2), 'pages': rows, 'final_system': FINAL,
           'serve_manifest_sha256': manifest['store_files_manifest_sha256']}
(out / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
(out / 'config.json').write_text(json.dumps(CONFIG, ensure_ascii=False, indent=2), encoding='utf-8')
pd.DataFrame(checks).to_csv(out / 'checks.csv', index=False)
app_zip = out.with_name(run_id + '_APP.zip')
with zipfile.ZipFile(app_zip, 'w', zipfile.ZIP_DEFLATED) as bundle:
    for p in sorted(app_dir.rglob('*')):
        if p.is_file() and '__pycache__' not in p.parts:
            bundle.write(p, 'v2_app/' + p.relative_to(app_dir).as_posix())
archive = out.with_name(run_id + '_EVIDENCE.zip')
with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as bundle:
    for p in sorted(out.rglob('*')):
        if p.is_file() and 'app' not in p.relative_to(out).parts[:1]:
            bundle.write(p, run_id + '/' + p.relative_to(out).as_posix())
shutil.rmtree(scratch, ignore_errors=True)
print(pd.DataFrame(checks)['status'].value_counts().to_dict(), 'serve', round(size_mb, 1), 'MB')
display(FileLink(str(app_zip)), FileLink(str(archive)))
'''))

notebook = {'cells': CELLS,
            'metadata': {'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'},
                         'language_info': {'name': 'python'}},
            'nbformat': 4, 'nbformat_minor': 5}
for i, cell in enumerate(notebook['cells']):
    cell['id'] = f'nb26-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol commit', PROTOCOL_COMMIT, '| build commit', BUILD_COMMIT, '| app files', len(APP_FILES), APP_SHA256[:12])
