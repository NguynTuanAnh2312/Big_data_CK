"""Build 31_data_curve_seeds_cpu.ipynb: protocol P3 (decision D22), the GBM_L4 data curve of NB21 repeated over three seeds.

GBM_L4 exactly as NB21 (absolute loss, weight norm/s48, 23 features, D11b hyper-parameters) trained on 10% / 30% / 100% of
the household rows of the NB21 selection fit, for seeds 20131102, 20131103 and finally 20131101 (the NB21 reproduction).
Only the 61 SEL origins are scored; the series table is filtered to ds <= 2013-11-01 00:00 when it is read.
"""

import hashlib
import json
import pprint
import subprocess
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
TARGET = HERE / '31_data_curve_seeds_cpu.ipynb'
HARNESS = (HERE / 'v2_harness.py').read_text(encoding='utf-8')
COMMON = (HERE / 'nb29_common.py').read_text(encoding='utf-8')
PROTOCOL_TAG = 'v2-ext-protocol'
TAGGED_FILES = ['00_README_QUY_UOC_CHUNG.md', 'P3_NB31_duong_cong_du_lieu_nhieu_seed.md']
LATER_FILES = ['P3_NB31_CACH_HIEU.md', 'AMENDMENTS.md']       # committed after the tag, before any NB31 run


def git(*args):
    return subprocess.run(['git', *args], cwd=HERE, capture_output=True, check=True).stdout


try:
    PROTOCOL_COMMIT = git('rev-list', '-n', '1', PROTOCOL_TAG).decode().strip()
    BUILD_COMMIT = git('rev-parse', 'HEAD').decode().strip()
    TAG_TIME = [l for l in (HERE / 'protocol_ext' / 'TAG_TIME.txt').read_text(encoding='utf-8').splitlines() if l.startswith('tagged_utc')][0].split()[1]
    PROTOCOL_SHA = {f: hashlib.sha256(git('show', f'{PROTOCOL_TAG}:./protocol_ext/{f}')).hexdigest() for f in TAGGED_FILES}
    for f in LATER_FILES:
        PROTOCOL_SHA[f] = hashlib.sha256(git('show', f'HEAD:./protocol_ext/{f}')).hexdigest()
    for f in TAGGED_FILES + LATER_FILES:
        assert hashlib.sha256((HERE / 'protocol_ext' / f).read_bytes()).hexdigest() == PROTOCOL_SHA[f], f'{f}: bản làm việc khác bản đã commit/tag'
except (OSError, subprocess.CalledProcessError, IndexError) as error:
    raise SystemExit(f'Không đọc được tag {PROTOCOL_TAG} hoặc tệp giao thức đã commit: {error}')
HARNESS_SHA256 = hashlib.sha256(HARNESS.encode('utf-8')).hexdigest()
COMMON_SHA256 = hashlib.sha256(COMMON.encode('utf-8')).hexdigest()

# NB21 evidence (committed run): the single-seed data curve, its feature list and its environment.
NB21_RUN = 'V2_21_GBM_20261111T075233Z'
_curve_path = HERE / NB21_RUN / 'tables' / 'data_fraction_curve.csv'
_curve = pd.read_csv(_curve_path)
_man = json.loads((HERE / NB21_RUN / 'STORE' / 'STORE_MANIFEST.json').read_text(encoding='utf-8'))
_env = json.loads(pd.read_parquet(HERE / NB21_RUN / 'STORE' / 'runs.parquet')['env_json'].iloc[0])
NB21_REF = {
    'run_id': NB21_RUN,
    'data_fraction_curve_sha256': hashlib.sha256(_curve_path.read_bytes()).hexdigest(),
    'points': {str(r.fraction): {'rows_train': int(r.rows_train), 'train_s': float(r.train_s), 'predict_s': float(r.predict_s),
                                 'train_path': r.train_path, 'mase48_L4_SEL': float(r.mase48_L4_SEL), 'nmae_L4_SEL': float(r.nmae_L4_SEL)}
               for r in _curve.itertuples()},
    'features': _man['features'],
    'env': {k: _env[k] for k in ('python', 'spark', 'pandas', 'xgboost', 'platform')},
}
assert len(NB21_REF['features']) == 23
NB21_XGB = _man['xgb_params']
P3_FROZEN = {
    'seed_order': [20131102, 20131103, 20131101], 'fractions': [0.1, 0.3, 1.0], 'priority_fractions': [0.1, 1.0],
    'hdc_margin': 0.005, 'repro_seed': 20131101, 'repro_expected': {'0.1': 0.7573697660, '1.0': 0.7581988020}, 'repro_tol': 1e-4,
    'rows_tolerance': 0.01, 'xgb_params': {k: v for k, v in NB21_XGB.items() if k != 'random_state'},
    'train_start': '2012-07-01 00:00', 'selection_train_end': '2013-09-01 00:00', 'num_workers': 4, 'input_min_present_share': 0.95,
    'curve_bootstrap_B': 1000, 'curve_seed': 20131101, 'protocol_tag': PROTOCOL_TAG,
}
# P3 says the repro values to 10 decimals; they must be the NB21 numbers.
for f, v in P3_FROZEN['repro_expected'].items():
    assert abs(NB21_REF['points'][f]['mase48_L4_SEL'] - v) < 1e-9, (f, v)
ORIGINS = {'SEL': ['2013-09-01', '2013-10-31', 61], 'EVAL': ['2013-11-01', '2014-02-27', 119]}


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


CELLS = []
CELLS.append(md(r'''
# NB31 — Đường cong lượng dữ liệu của GBM_L4 qua ba hạt giống (P3, quyết định D22)

NB21 cho thấy GBM_L4 huấn luyện trên 10%, 30% và 100% dòng cấp hộ có MASE48 trên SEL gần như bằng nhau: 0,7574 / 0,7574 / 0,7582. Kết quả đó chỉ dùng **một** hạt giống. Notebook này lặp lại thí nghiệm với ba hạt giống, để kiểm tra kết luận "10% dữ liệu đã đủ".

- **H-DC (chốt trước).** Với mọi s ∈ {20131101, 20131102, 20131103}: MASE48(10%, s) − MASE48(100%, s) ≤ 0,005.
- **Mô hình.** GBM_L4 đúng như NB21: mất mát tuyệt đối, trọng số ν/s48, 23 đặc trưng, siêu tham số D11b, SparkXGB 4 worker. Cùng một s dùng cho lấy mẫu và cho `random_state`.
- **Lấy mẫu** bằng đúng hàm của NB21, `xxhash64(unique_id, ds, s)` (sửa đổi A2).
- **Chỉ chấm SEL** (61 origin). Bảng chuỗi bị lọc `ds ≤ 01/11/2013 00:00` ngay khi đọc, nên notebook không đọc dòng nào của EVAL.
- **Thứ tự chạy.** s = 20131102 (10% → 30% → 100%), rồi s = 20131103, rồi s = 20131101; lượt cuối là check tái lập NB21. Nếu thiếu ngân sách phiên, điểm 30% bị bỏ trước.

Giao thức nằm ở `protocol_ext/P3_NB31_duong_cong_du_lieu_nhieu_seed.md`. Các cách hiểu đã chốt nằm ở `protocol_ext/P3_NB31_CACH_HIEU.md`.

### Chạy trên Kaggle

1. **Chạy thử FIXTURE trước.** Đặt `FIXTURE = True` rồi chọn *Run All*. Ô này sinh một phân cấp giả gồm 48 hộ và 10 origin, chạy đủ 9 điểm với 30 cây, và không đọc dữ liệu thật.
2. Lượt thật: giữ `FIXTURE = False`, gắn input `v2-hierarchy-data` (DATA NB18) và bật Internet. Chỉ cần CPU. Thời gian dự kiến khoảng 5 giờ: 10% mất ~10 phút, 30% ~20 phút, 100% ~60 phút mỗi seed, cộng ~13 phút dựng đặc trưng.
3. **Chạy tiếp.** Mỗi điểm xong ghi `stages/point_<seed>_<pct>.json`. Nếu phiên bị ngắt, gắn output của lượt dở làm input và đặt `CONFIG['resume_root']` trỏ tới thư mục run đó. Notebook bỏ qua các điểm đã xong.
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

Mọi tham số của P3 nằm trong `P3_FROZEN`, nhúng lúc dựng notebook. Ở lượt thật, notebook dừng nếu `CONFIG` khác `P3_FROZEN`. `NB21_REF` là số của run NB21 đã commit: đường cong một seed, danh sách đặc trưng và môi trường.
'''))

CELLS.append(code('''
CONFIG = {
    'input_root': '/kaggle/input',
    'output_root': '/kaggle/working',
    'scratch_root': '/tmp',                         # bảng đặc trưng + shuffle; lớn, không phải sản phẩm
    'data_root': '',                                # trống: tìm DATA_MANIFEST.json có hash dưới đây
    'resume_root': '',                              # thư mục run NB31 dở (đã gắn làm input) để chạy tiếp
    'verify_input_hashes': True,
    'expected_data_manifest_sha256': '196a0b014bbbad8b092f115a30100962be8e34028c063bf7d26b3a3d7f958ac5',
    'expected_series': 4467,
    'expected_households': 4367,
    'seed_order': [20131102, 20131103, 20131101],
    'fractions': [0.1, 0.3, 1.0],
    'priority_fractions': [0.1, 1.0],               # P3: hết ngân sách thì ưu tiên 10%% và 100%%; 30%% là phụ
    'hdc_margin': 0.005,
    'repro_seed': 20131101,
    'repro_expected': {'0.1': 0.7573697660, '1.0': 0.7581988020},
    'repro_tol': 1e-4,
    'rows_tolerance': 0.01,
    'xgb_params': %s,
    'train_start': '2012-07-01 00:00',
    'selection_train_end': '2013-09-01 00:00',      # nhãn cuối của ngày 31/08/2013, như NB21
    'num_workers': 4,
    'input_min_present_share': 0.95,
    'curve_bootstrap_B': 1000,
    'curve_seed': 20131101,
    'reference_origins': ['2013-09-01', '2013-10-15'],
    'spark_master': 'local[4]', 'cores': 4, 'driver_memory': '8g', 'shuffle_partitions': 64, 'feature_files': 64,
    'forecast_write_partitions': 16,
    'fit_timeout_s': 3 * 3600,
    'spark_max_rows_without_shield': 90_000_000,   # như NB21
    'session_budget_s': 11.5 * 3600,
    'nb21_time_factor': 1.25,
    'protocol_tag': %r,
    'protocol_commit': %r,
    'protocol_tag_time': %r,
    'protocol_files_sha256': %s,
    'build_commit': %r,
    'harness_sha256': %r,
    'common_sha256': %r,
    'fixture': False,
}
ORIGINS = %s
P3_FROZEN = %s
P3_FROZEN_ORIGINS = dict(ORIGINS)
NB21_REF = %s
''' % (pprint.pformat(P3_FROZEN['xgb_params'], width=110, sort_dicts=False), PROTOCOL_TAG, PROTOCOL_COMMIT, TAG_TIME,
       pprint.pformat(PROTOCOL_SHA, width=110), BUILD_COMMIT, HARNESS_SHA256, COMMON_SHA256,
       pprint.pformat(ORIGINS, width=110), pprint.pformat(P3_FROZEN, width=110, sort_dicts=False, compact=True),
       pprint.pformat(NB21_REF, width=130, sort_dicts=False))))

CELLS.append(md(r'''
## Harness dùng chung (`v2_harness.py`) và hàm chung NB29–NB36 (`nb29_common.py`), nguyên văn
'''))
CELLS.append(code(HARNESS))
CELLS.append(code(COMMON))

# ---------------------------------------------------------------- FIXTURE
CELLS.append(md(r'''
## FIXTURE — kiểm thử toàn notebook trên dữ liệu giả

Đặt `FIXTURE = True` rồi chọn *Run All*. Ô này sinh một DATA giả cùng định dạng DATA NB18: 48 hộ trong 2 tariff × 2 ACORN × 2 feeder, cùng các chuỗi tổng hợp. Dữ liệu giả kéo dài quá mốc SEL, để kiểm cả bộ lọc NO_EVAL_READ.

- SEL thu nhỏ còn 10 origin (22–31/10/2013); train từ 01/07/2013.
- 30 cây, `local[2]`, 1 worker SparkXGB.
- `REPRO_NB21_SEED` là SKIP, vì số NB21 chỉ đúng với dữ liệu thật.

Ô này không đọc dữ liệu thật.
'''))

CELLS.append(code(r'''
FIXTURE = False
FIXTURE_ROOT = '/tmp/nb31_fixture'


def make_fixture_31(root):
    """Synthetic DATA in the NB18 layout (series_all_levels, dim_series, dim_household, manifest). Nothing real is read."""
    import shutil
    root = Path(root)
    shutil.rmtree(root, ignore_errors=True)
    rng = np.random.default_rng(3101)
    d = root / 'input' / 'v2-hierarchy-data-fixture' / 'DATA'
    labels = pd.date_range('2013-06-01 00:30', '2013-11-20 00:00', freq='30min')     # runs past the SEL end on purpose
    hour = (labels - pd.Timedelta(minutes=30)).hour.to_numpy()
    dow = (labels - pd.Timedelta(minutes=30)).dayofweek.to_numpy()
    shape = (0.15 + 0.45 * np.exp(-((hour - 19) / 2.5) ** 2)) * np.where(dow >= 5, 1.15, 1.0)
    hh_rows = []
    for t in ('Std', 'ToU'):
        for a in ('Affluent', 'Adversity'):
            for f in range(2):
                for i in range(6):
                    mid = f'FIX{len(hh_rows):04d}'
                    fid = f'{t}/{a}/F{f:03d}'
                    hh_rows.append({'meter_id': mid, 'tariff': t, 'acorn_grp': a, 'feeder_idx': f, 'feeder_id': fid, 'l1_id': f'Total/{t}',
                                    'l2_id': f'Total/{t}/{a}', 'l3_id': f'Total/{fid}', 'l4_id': f'Total/{fid}/{mid}', 'seed_main': 20131101})
    hh = pd.DataFrame(hh_rows)
    Y = {r.l4_id: (0.5 + rng.random()) * shape * rng.lognormal(0, 0.35, len(labels)) for r in hh.itertuples()}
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
    acorn_of = {**dict(zip(hh['l2_id'], hh['acorn_grp'])), **dict(zip(hh['l3_id'], hh['acorn_grp'])), **dict(zip(hh['l4_id'], hh['acorn_grp']))}
    for lvl in range(5):
        p = d / 'series_all_levels' / f'level={lvl}'
        p.mkdir(parents=True)
        part = [pd.DataFrame({'unique_id': k, 'ds': labels.astype('datetime64[us]'), 'y': Y[k], 'n_meters': np.int32(nhh[k]),
                              'n_expected': np.int32(nhh[k]), 'is_masked': False, 'is_complete': True}) for k, l in level_of.items() if l == lvl]
        pd.concat(part).to_parquet(p / 'part-0.parquet', index=False)
    scale = labels <= pd.Timestamp('2013-09-01')
    dim = []
    for k, l in level_of.items():
        s = pd.Series(Y[k], index=labels)
        d48 = (s - s.shift(48)).abs()[scale]
        dim.append({'unique_id': k, 'level': l, 'parent_id': parent.get(k), 'n_households': nhh[k], 's48_mae': float(d48.mean()),
                    's48_mse': float((d48 ** 2).mean()), 's48_pairs': int(d48.notna().sum()), 'mean_load_scale': float(s[scale].mean()),
                    'energy_28d': float(s[scale].tail(28 * 48).sum()), 'acorn_grp': acorn_of.get(k)})
    dim = pd.DataFrame(dim)
    dim['tariff'] = dim['unique_id'].str.split('/').str[1]
    dim['mase_eligible'] = dim['s48_mae'].gt(0)
    dim.sort_values(['level', 'unique_id']).to_parquet(d / 'dim_series.parquet', index=False)
    hh.to_parquet(d / 'dim_household.parquet', index=False)
    man = write_manifest(d, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', {'run_id': 'V2_18_FIXTURE', 'fixture': True})
    return {'data_manifest_sha256': man['data_files_manifest_sha256'], 'series': len(level_of), 'households': len(hh)}


if FIXTURE:
    fx = make_fixture_31(FIXTURE_ROOT)
    print('FIXTURE:', fx)
    ORIGINS = {'SEL': ['2013-10-22', '2013-10-31', 10], 'EVAL': ['2013-11-01', '2013-11-10', 10]}
    CONFIG.update({'input_root': FIXTURE_ROOT + '/input', 'output_root': FIXTURE_ROOT + '/working', 'scratch_root': FIXTURE_ROOT + '/scratch',
                   'expected_data_manifest_sha256': fx['data_manifest_sha256'], 'expected_series': fx['series'],
                   'expected_households': fx['households'], 'xgb_params': dict(CONFIG['xgb_params'], n_estimators=30),
                   'train_start': '2013-07-01 00:00', 'selection_train_end': '2013-10-22 00:00', 'num_workers': 1,
                   'reference_origins': ['2013-10-22', '2013-10-31'], 'spark_master': 'local[2]', 'cores': 2, 'driver_memory': '3g',
                   'shuffle_partitions': 8, 'feature_files': 4, 'forecast_write_partitions': 2, 'fit_timeout_s': 1800, 'fixture': True})
'''))

# ---------------------------------------------------------------- setup
CELLS.append(md(r'''
## Khởi tạo: cấu hình, môi trường, tag, đầu vào, bộ lọc NO_EVAL_READ
'''))

CELLS.append(code(r'''
from datetime import datetime, timezone
import shutil, time, zipfile
import matplotlib
import matplotlib.pyplot as plt
from IPython.display import display
from pyspark.sql import SparkSession

NOTEBOOK = '31_data_curve_seeds_cpu.ipynb'
T0, T0_UTC = time.perf_counter(), utc_now()
run_id = 'V2_31_DATACURVE_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
out = Path(CONFIG['output_root']) / run_id
if CONFIG['resume_root']:
    shutil.copytree(CONFIG['resume_root'], out, ignore=shutil.ignore_patterns(
        'checks.json', 'checks.csv', 'summary.json', 'runs.parquet', 'README.md', 'inputs.json', '*_EVIDENCE.zip', 'eventlog'))
for d in [out / 'tables', out / 'figures', out / 'stages', out / 'eventlog']:
    d.mkdir(parents=True, exist_ok=True)
scratch = Path(CONFIG['scratch_root']) / (run_id + '_scratch')
scratch.mkdir(parents=True, exist_ok=True)
checks, query_seconds, STAGE_LOG, SCORE_LOG = Checks(out), {}, [], []
os.environ.update({'OMP_NUM_THREADS': '1', 'OPENBLAS_NUM_THREADS': '1', 'MKL_NUM_THREADS': '1'})
ENV = env_info()
print('run_id:', run_id, '| FIXTURE:', FIXTURE)
print('CONFIG =', json.dumps(jsonable(CONFIG), ensure_ascii=False, indent=1))
print('ORIGINS =', ORIGINS)
print('ENV =', json.dumps(ENV, ensure_ascii=False, indent=1))


def timed(name, action):
    start = time.perf_counter()
    result = action()
    query_seconds[name] = round(time.perf_counter() - start, 2)
    print(f'[{name}] {query_seconds[name]} s')
    return result


PROTO = assert_protocol_tag(CONFIG, CONFIG['input_root'])
checks.add('PROTOCOL_TAG', True, PROTO, rule='Tag v2-ext-protocol phải tồn tại (commit nhúng lúc dựng); TAG_TIME.txt đính kèm phải trùng commit')
dev = config_deviations(CONFIG, P3_FROZEN)
if ORIGINS != P3_FROZEN_ORIGINS:
    dev['ORIGINS'] = {'protocol': P3_FROZEN_ORIGINS, 'config': ORIGINS}
if FIXTURE:
    checks.add('CONFIG_MATCHES_PROTOCOL', True, {'fixture_overrides': sorted(dev)}, rule='Lượt thật: CONFIG trùng P3_FROZEN', skip=True)
else:
    checks.require('CONFIG_MATCHES_PROTOCOL', not dev, dev or 'trùng mọi khóa', rule='Không đổi tham số, ngưỡng, seed, cửa sổ đã ghi trong P3')

IR = Path(CONFIG['input_root'])
DATA_HASH = CONFIG['expected_data_manifest_sha256']
if CONFIG['data_root']:
    data_root = Path(CONFIG['data_root'])
else:
    hits = find_manifests(IR, 'DATA_MANIFEST.json', lambda v: v.get('data_files_manifest_sha256') == DATA_HASH, 'series_all_levels')
    checks.require('INPUT_DATA_FOUND', len(hits) == 1, [str(h) for h in hits], rule='Đúng một DATA NB18 có hash manifest đã chốt')
    data_root = hits[0]
dman, d_fp = verify_manifest(data_root, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', DATA_HASH, deep=CONFIG['verify_input_hashes'])
checks.require('INPUT_DATA_INTACT', d_fp['hash_ok'] and (d_fp['files_ok'] or not CONFIG['verify_input_hashes']), d_fp,
               rule='DATA NB18 (v2-hierarchy-data): hash manifest và sha256 từng tệp')
checks.require('INPUT_FIXTURE_MATCH', bool(dman.get('fixture')) == bool(FIXTURE), {'data_fixture': dman.get('fixture'), 'notebook_fixture': FIXTURE},
               rule='Lượt thật không được dùng DATA FIXTURE')
INPUTS = {'data': {'path': str(data_root), **d_fp}, 'protocol': PROTO, 'harness_sha256': CONFIG['harness_sha256'],
          'common_sha256': CONFIG['common_sha256'], 'nb21_reference': {k: NB21_REF[k] for k in ('run_id', 'data_fraction_curve_sha256', 'env')},
          'resume_root': CONFIG['resume_root'] or None, 'fixture': FIXTURE}
(out / 'inputs.json').write_text(json.dumps(jsonable(INPUTS), ensure_ascii=False, indent=2), encoding='utf-8')

spark = (SparkSession.builder.master(CONFIG['spark_master']).appName('NB31_data_curve_seeds')
         .config('spark.driver.memory', CONFIG['driver_memory'])
         .config('spark.driver.maxResultSize', '4g')
         .config('spark.sql.shuffle.partitions', str(CONFIG['shuffle_partitions']))
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.sql.sources.partitionOverwriteMode', 'dynamic')
         .config('spark.sql.sources.partitionColumnTypeInference.enabled', 'false')
         .config('spark.sql.autoBroadcastJoinThreshold', str(64 * 1024 * 1024))
         .config('spark.python.worker.reuse', 'false')     # như NB21: worker dùng lại từng bị timeout trong barrier stage
         .config('spark.eventLog.enabled', 'true')
         .config('spark.eventLog.dir', (out / 'eventlog').resolve().as_uri())
         .config('spark.local.dir', str(scratch / 'spark'))
         .getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
ENV['pyspark_session'] = spark.version
print('Spark', spark.version, CONFIG['spark_master'])

dims = pd.read_parquet(data_root / 'dim_series.parquet')
hh = pd.read_parquet(data_root / 'dim_household.parquet')
checks.require('SERIES_IN_DIMS', len(dims) == CONFIG['expected_series'] and (dims['level'] == 4).sum() == CONFIG['expected_households'] == len(hh),
               dims['level'].value_counts().sort_index().to_dict())
cal = origin_calendar(ORIGINS)
cal = cal[cal['window'] == 'SEL'].reset_index(drop=True)          # chỉ SEL: EVAL không có trong lịch
cal_s = calendar_sdf(spark, cal)
SEL_END = cal['origin'].max() + pd.Timedelta(days=1)               # 01/11/2013 00:00, nhãn cuối của origin SEL cuối
# NO_EVAL_READ: bộ lọc đặt ngay khi đọc; mọi bước sau chỉ thấy bảng đã lọc.
series = spark.read.parquet(str(data_root / 'series_all_levels')).filter(F.col('ds') <= ntz(SEL_END))
static = series_static(dims)
checks.require('TRAIN_BEFORE_SCORE', pd.Timestamp(CONFIG['selection_train_end']) <= cal['origin'].min(),
               {'selection_train_end': CONFIG['selection_train_end'], 'first_SEL_origin': str(cal['origin'].min()), 'sel_origins': len(cal)})
assert_test_lock(['SEL'], CONFIG['protocol_commit'], CONFIG['protocol_tag'])
figure_style(plt)
SEED_COLORS = dict(zip(CONFIG['seed_order'], ['#2a78d6', '#eb6834', '#2f9e6e']))
'''))

# ---------------------------------------------------------------- features
CELLS.append(md(r'''
## 1. Bảng đặc trưng day-ahead (J7 của NB21, dừng ở mốc SEL)

Bảng đặc trưng dùng `dayahead_features` của harness, cùng tham số với NB21, nhưng chỉ dựng tới 01/11/2013 00:00. Mọi đặc trưng chỉ đọc dữ liệu tại hoặc trước origin, nên các dòng trong khoảng train và SEL trùng với bảng của NB21.

**Kiểm tra:**

- `SAME_FEATURES`: 23 đặc trưng, đúng thứ tự của NB21.
- `FEATURE_ROWS`: đủ mọi chuỗi × mọi khe.
- `FEATURES_MATCH_REFERENCE`: khớp bản pandas `reference_features` trên 3 chuỗi × 2 origin SEL.
'''))

CELLS.append(code(r'''
checks.require('SAME_FEATURES', list(GBM_FEATURES) == list(NB21_REF['features']) and len(GBM_FEATURES) == 23,
               {'n': len(GBM_FEATURES), 'features': GBM_FEATURES}, rule='Đúng 23 cột như NB21, cùng thứ tự')
t0, s0 = time.perf_counter(), utc_now()
feat_path = scratch / 'features_dayahead'
spark.sparkContext.setJobGroup('J7', 'day-ahead feature table up to the SEL end')
fdf = dayahead_features(spark, series, static, CONFIG['train_start'], SEL_END, CONFIG['input_min_present_share'])
fdf = fdf.withColumn('grp', F.when(F.col('level') == 4, F.lit('L4')).otherwise(F.lit('AGG')))
timed('J7_features', lambda: fdf.repartition(CONFIG['feature_files'], 'grp', 'unique_id').write.mode('overwrite')
      .partitionBy('grp').option('compression', 'zstd').parquet(str(feat_path)))
feat = spark.read.parquet(str(feat_path))
n_slots = int((SEL_END - pd.Timestamp(CONFIG['train_start'])) / pd.Timedelta(minutes=30))
fa = feat.groupBy('grp').agg(F.count('*').alias('rows'), F.countDistinct('unique_id').alias('series'), F.max('ds').alias('max_ds'),
                             F.sum((F.col('label').isNull() != F.col('y').isNull()).cast('long')).alias('label_mismatch')).toPandas()
display(fa)
checks.require('FEATURE_ROWS', int(fa['rows'].sum()) == len(dims) * n_slots and int(fa['series'].sum()) == len(dims)
               and int(fa['label_mismatch'].sum()) == 0, {'rows': int(fa['rows'].sum()), 'expected': len(dims) * n_slots})
FEAT_MAX_DS = pd.Timestamp(fa['max_ds'].max())

ref_ids = ['Total', sorted(dims.loc[dims['level'] == 2, 'unique_id'])[0], sorted(dims.loc[dims['level'] == 4, 'unique_id'])[7]]
ref_origins = [pd.Timestamp(o) for o in CONFIG['reference_origins']]
hist = (series.filter(F.col('unique_id').isin(ref_ids) & (F.col('ds') > ntz(min(ref_origins) - pd.Timedelta(days=9))) & (F.col('ds') <= ntz(max(ref_origins))))
        .select('unique_id', 'ds', 'y', 'n_meters', 'n_expected', 'is_masked', 'is_complete').toPandas())
got = (feat.filter(F.col('unique_id').isin(ref_ids) & F.col('origin').cast('string').isin([o.strftime('%Y-%m-%d %H:%M:%S') for o in ref_origins]))
       .select('unique_id', 'origin', 'ds', *DATA_FEATURES).toPandas())
norm_of = static.set_index('unique_id')['norm']
worst, compared, nan_mismatch = 0.0, 0, 0
for uid in ref_ids:
    g = hist[hist['unique_id'] == uid]
    for o in ref_origins:
        ref = reference_features(g[g['ds'] <= o], o, float(norm_of[uid]), CONFIG['input_min_present_share'])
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
checks.require('FEATURES_MATCH_REFERENCE', nan_mismatch == 0 and worst < 1e-5 and compared > 0,
               {'values_compared': compared, 'nan_mismatch': nan_mismatch, 'max_rel_diff': worst},
               rule='Đặc trưng Spark = bản pandas chỉ nhận dữ liệu ds ≤ origin (3 chuỗi × 2 origin SEL)')
STAGE_LOG.append({'job': 'J7_features', 'start_utc': s0, 'end_utc': utc_now(), 'wall_s': round(time.perf_counter() - t0, 2), 'resumed_from': None})
'''))

# ---------------------------------------------------------------- points
CELLS.append(md(r'''
## 2. Chín điểm (seed × tỷ lệ): train, dự báo SEL, chấm

Mỗi điểm thực hiện ba bước:

1. lấy mẫu các dòng L4 của cửa sổ train bằng `xxhash64(unique_id, ds, s)`;
2. fit GBM_L4 với `random_state = s` qua `fit_any` (giống NB21: SparkXGB hai lần, rồi dự phòng D11h);
3. dự báo 61 origin SEL rồi chấm bằng `scored_rows` / `aggregate_eval` / `series_metrics` của harness, như `sel_mase` của NB21.

Mỗi lượt chấm đi qua `score_sel`, hàm này chỉ nhận cửa sổ SEL và ghi nhật ký. Kết quả từng điểm được ghi ngay vào `stages/`.

**Ngân sách:** trước mỗi điểm 30%, notebook ước lượng thời gian còn cần cho các điểm 10% và 100% chưa chạy. Nếu thiếu, điểm 30% bị bỏ và ghi SKIP.
'''))

CELLS.append(code(r'''
OOM_SHIELD_LOG = []


def train_rows(end, fraction, seed):
    """NB21 train_rows('L4', end, fraction, seed): the same deterministic hash sample (amendment A2)."""
    df = feat.filter((F.col('grp') == 'L4') & (F.col('ds') <= ntz(end)) & F.col('label').isNotNull())
    if fraction < 1.0:
        df = df.filter(F.abs(F.xxhash64('unique_id', 'ds', F.lit(seed))) % 100000 < int(round(fraction * 100000)))
    return assemble(df)


def fit_any(df, tag, params):
    """NB21 fit_any: SparkXGB (one retry for a transient barrier failure) -> D11h single-node XGBoost on Parquet."""
    errors, use_spark = [], True
    shield = protect_jvm_from_oom()
    if shield['status'] not in ('ok', 'not_linux'):
        n = df.count()
        if n > CONFIG['spark_max_rows_without_shield']:
            use_spark = False
            errors.append(f"spark skipped: {n} rows > {CONFIG['spark_max_rows_without_shield']} and no OOM shield ({shield})")
    if use_spark:
        for attempt in (1, 2):
            OOM_SHIELD_LOG.append({'fit': f'{tag}_a{attempt}', **protect_jvm_from_oom()})
            t0 = time.perf_counter()
            m, err = fit_xgb(spark, df, params, CONFIG['num_workers'], CONFIG['fit_timeout_s'], f'{tag}_a{attempt}', weighted=True)
            if m is not None:
                return m, f"spark_xgb_nw{CONFIG['num_workers']}", time.perf_counter() - t0, errors
            errors.append(err)
            if not jvm_alive(spark):
                raise RuntimeError(f'{tag}: JVM của Spark đã chết khi train SparkXGB ({err}); hãy chạy tiếp bằng resume_root')
            if str(err).startswith('timeout') or any(k in str(err) for k in WORKER_DIED):
                break
    t0 = time.perf_counter()
    try:
        m, _ = fit_xgb_local(df, params, CONFIG['cores'], scratch / f'train_{tag}', weighted=True)
        return m, 'single_node_xgb', time.perf_counter() - t0, errors
    except Exception as error:
        errors.append(f'{type(error).__name__}: {str(error)[:300]}')
        return None, 'failed', time.perf_counter() - t0, errors


def score_sel(fc, tag):
    """The only scoring path: SEL origins only, every call logged (NO_EVAL_READ)."""
    windows = ['SEL']
    SCORE_LOG.append({'utc': utc_now(), 'call': tag, 'windows': '+'.join(windows)})
    pd.DataFrame(SCORE_LOG).to_csv(out / 'tables' / 'NB31_scorer_log.csv', index=False)
    ev = aggregate_eval(spark, scored_rows(fc, series, cal, cal_s, windows), 'ev_' + tag).filter(F.col('h_bucket') == 'all')
    per = series_metrics(ev, dims)
    return float(per['mase48'].mean()), float(per['sae'].sum() / per['say'].sum()), int(per['unique_id'].nunique()), int(per['n_origins'].max())


def run_point(seed, fraction):
    tag = f'p{seed}_{int(round(fraction * 100))}'
    params = dict(CONFIG['xgb_params'], random_state=seed)
    df = train_rows(CONFIG['selection_train_end'], fraction, seed)
    model, path, train_s, errors = fit_any(df, tag, params)
    span = df.agg(F.count('*').alias('rows'), F.min('ds').alias('min_ds'), F.max('ds').alias('max_ds')).first().asDict()
    point = {'seed': seed, 'fraction': fraction, 'status': 'ok' if model is not None else 'failed', 'n_rows': int(span['rows']),
             'train_seconds': round(train_s, 2), 'train_path': path, 'errors': errors, 'train_min_ds': str(span['min_ds']),
             'train_max_ds': str(span['max_ds'])}
    if model is None:
        return point
    t1 = time.perf_counter()
    rows = feat.filter((F.col('grp') == 'L4') & (F.col('ds') > ntz(cal['origin'].min())) & (F.col('ds') <= ntz(SEL_END)))
    fc_path = scratch / f'fc_{tag}'
    write_forecasts(gbm_forecasts(model, rows, run_id, 'GBM_L4'), fc_path, CONFIG['forecast_write_partitions'])
    fc = spark.read.parquet(str(fc_path))
    point['predict_seconds'] = round(time.perf_counter() - t1, 2)
    fo = fc.agg(F.min('origin').alias('lo'), F.max('origin').alias('hi'), F.countDistinct('origin').alias('n'), F.count('*').alias('rows')).first()
    point.update({'fc_origin_min': str(fo['lo']), 'fc_origin_max': str(fo['hi']), 'fc_origins': int(fo['n']), 'fc_rows': int(fo['rows'])})
    t2 = time.perf_counter()
    point['mase48_L4_sel'], point['nmae_L4_sel'], point['households_scored'], point['origins_scored'] = score_sel(fc, tag)
    point['score_seconds'] = round(time.perf_counter() - t2, 2)
    point['point_seconds'] = round(time.perf_counter() - t1 + train_s, 2)
    shutil.rmtree(fc_path, ignore_errors=True)
    shutil.rmtree(scratch / f'train_{tag}', ignore_errors=True)
    return point


def projected_seconds(fraction, done):
    """Measured (train + predict + score) time of this fraction in earlier points, else NB21 time x factor."""
    seen = [p['point_seconds'] for p in done if p['fraction'] == fraction and p.get('point_seconds')]
    if seen:
        return float(np.mean(seen))
    ref = NB21_REF['points'][str(fraction)]
    return (ref['train_s'] + ref['predict_s'] + 120.0) * CONFIG['nb21_time_factor']


PLAN = [(s, f) for s in CONFIG['seed_order'] for f in CONFIG['fractions']]
POINTS = []
for i, (seed, fraction) in enumerate(PLAN):
    marker = out / 'stages' / f'point_{seed}_{int(round(fraction * 100))}.json'
    if marker.exists():
        saved = json.loads(marker.read_text(encoding='utf-8'))
        POINTS.append({**saved['point'], 'resumed_from': saved['run_id']})
        STAGE_LOG.append({**saved['timing'], 'resumed_from': saved['run_id']})
        print(f'[{marker.stem}] đã xong ở lượt {saved["run_id"]}: dùng lại')
        continue
    if fraction not in CONFIG['priority_fractions']:
        elapsed = time.perf_counter() - T0
        need = projected_seconds(fraction, POINTS) + sum(projected_seconds(f, POINTS) for s, f in PLAN[i + 1:] if f in CONFIG['priority_fractions'])
        if elapsed + need > CONFIG['session_budget_s']:
            POINTS.append({'seed': seed, 'fraction': fraction, 'status': 'skipped_budget',
                           'errors': [f'elapsed {elapsed:.0f} s + projected {need:.0f} s > budget {CONFIG["session_budget_s"]:.0f} s']})
            print('SKIP (ngân sách):', POINTS[-1])
            continue
    t0, s0 = time.perf_counter(), utc_now()
    point = run_point(seed, fraction)
    timing = {'job': f'point_{seed}_{int(round(fraction * 100))}', 'start_utc': s0, 'end_utc': utc_now(), 'wall_s': round(time.perf_counter() - t0, 2)}
    POINTS.append({**point, 'resumed_from': None})
    STAGE_LOG.append({**timing, 'resumed_from': None})
    if point['status'] == 'ok':
        marker.write_text(json.dumps(jsonable({'run_id': run_id, 'point': point, 'timing': timing}), ensure_ascii=False, indent=1), encoding='utf-8')
    print(point)
    pd.DataFrame(POINTS).to_csv(out / 'tables' / 'NB31_data_curve_runs_detail.csv', index=False)
pts = pd.DataFrame(POINTS)
pts.to_csv(out / 'tables' / 'NB31_data_curve_runs_detail.csv', index=False)
display(pts[[c for c in ['seed', 'fraction', 'status', 'n_rows', 'train_seconds', 'train_path', 'mase48_L4_sel', 'nmae_L4_sel', 'resumed_from'] if c in pts]])
'''))

# ---------------------------------------------------------------- results
CELLS.append(md(r'''
## 3. Bảng, H-DC, đường cong thời gian và các check

- `NB31_data_curve_seeds.csv`: đúng các cột của P3.
- `NB31_data_curve_summary.csv`: trung bình, độ lệch chuẩn, min và max theo fraction.
- `NB31_hdc_test.csv`: d(s) = MASE48(10%, s) − MASE48(100%, s) và quyết định cho từng seed.
- `NB31_train_time_fit.csv`: T = a + b·n bằng OLS, với khoảng bootstrap B = 1.000, seed 20131101.
'''))

CELLS.append(code(r'''
ok = pts[pts['status'] == 'ok'].copy()
seeds_tab = ok[['seed', 'fraction', 'n_rows', 'train_seconds', 'mase48_L4_sel', 'nmae_L4_sel']].sort_values(['seed', 'fraction']).reset_index(drop=True)
seeds_tab.to_csv(out / 'tables' / 'NB31_data_curve_seeds.csv', index=False)
agg = {}
for c in ['mase48_L4_sel', 'nmae_L4_sel', 'train_seconds', 'n_rows']:
    agg.update({f'{c}_mean': (c, 'mean'), f'{c}_std': (c, 'std'), f'{c}_min': (c, 'min'), f'{c}_max': (c, 'max')})
summary_tab = seeds_tab.groupby('fraction').agg(n_seeds=('seed', 'nunique'), **agg).reset_index()
summary_tab.to_csv(out / 'tables' / 'NB31_data_curve_summary.csv', index=False)
display(seeds_tab); display(summary_tab)

# ---- H-DC
m = seeds_tab.pivot_table(index='seed', columns='fraction', values='mase48_L4_sel')
hdc_rows = []
for s in CONFIG['seed_order']:
    a = m.loc[s, 0.1] if s in m.index and 0.1 in m.columns else np.nan
    b = m.loc[s, 1.0] if s in m.index and 1.0 in m.columns else np.nan
    d = a - b
    hdc_rows.append({'seed': s, 'mase48_10': a, 'mase48_100': b, 'diff_10_minus_100': d, 'margin': CONFIG['hdc_margin'],
                     'complete': bool(np.isfinite(d)), 'pass': bool(np.isfinite(d) and d <= CONFIG['hdc_margin'])})
hdc = pd.DataFrame(hdc_rows)
HDC_COMPLETE = bool(hdc['complete'].all())
HDC_SUPPORTED = HDC_COMPLETE and bool(hdc['pass'].all())
HDC_STATUS = 'supported' if HDC_SUPPORTED else ('not_supported' if (hdc['complete'] & ~hdc['pass']).any() else 'incomplete')
hdc.to_csv(out / 'tables' / 'NB31_hdc_test.csv', index=False)
display(hdc)
print('H-DC:', HDC_STATUS)

# ---- train time T = a + b n (OLS on the dominant train path; bootstrap over points)
path_counts = ok['train_path'].value_counts()
FIT_PATH = path_counts.index[0] if len(path_counts) else None
fit_pts = ok[ok['train_path'] == FIT_PATH][['n_rows', 'train_seconds']].to_numpy(float) if FIT_PATH else np.zeros((0, 2))


def ols(xy):
    X = np.column_stack([np.ones(len(xy)), xy[:, 0]])
    return np.linalg.lstsq(X, xy[:, 1], rcond=None)[0]


fit_row = {'train_path': FIT_PATH, 'n_points': len(fit_pts), 'n_distinct_rows': int(len(np.unique(fit_pts[:, 0]))) if len(fit_pts) else 0}
if fit_row['n_distinct_rows'] >= 2:
    a_hat, b_hat = ols(fit_pts)
    rng = np.random.default_rng(CONFIG['curve_seed'])
    boots = []
    for _ in range(CONFIG['curve_bootstrap_B']):
        sample = fit_pts[rng.integers(0, len(fit_pts), len(fit_pts))]
        if len(np.unique(sample[:, 0])) >= 2:
            boots.append(ols(sample))
    boots = np.array(boots)
    resid = fit_pts[:, 1] - (a_hat + b_hat * fit_pts[:, 0])
    fit_row.update({'a_seconds': a_hat, 'b_seconds_per_million_rows': b_hat * 1e6,
                    'a_ci95_lo': np.percentile(boots[:, 0], 2.5), 'a_ci95_hi': np.percentile(boots[:, 0], 97.5),
                    'b_ci95_lo_per_million': np.percentile(boots[:, 1], 2.5) * 1e6, 'b_ci95_hi_per_million': np.percentile(boots[:, 1], 97.5) * 1e6,
                    'bootstrap_B': CONFIG['curve_bootstrap_B'], 'bootstrap_valid': len(boots), 'seed': CONFIG['curve_seed'],
                    'r2': 1 - float((resid ** 2).sum() / ((fit_pts[:, 1] - fit_pts[:, 1].mean()) ** 2).sum())})
TIME_FIT = fit_row
pd.DataFrame([fit_row]).to_csv(out / 'tables' / 'NB31_train_time_fit.csv', index=False)
print('T = a + b·n:', fit_row)
t_by_f = seeds_tab.groupby('fraction')['train_seconds'].mean()
SPEED_RATIO = float(t_by_f[1.0] / t_by_f[0.1]) if {0.1, 1.0} <= set(t_by_f.index) else None

# ---- checks
N_FULL = ok.loc[ok['fraction'] == 1.0, 'n_rows']
N_FULL = int(N_FULL.iloc[0]) if len(N_FULL) else None
rows_bad, rows_val = [], []
for r in ok.itertuples():
    if N_FULL:
        target = r.fraction * N_FULL
        good = abs(r.n_rows - target) <= CONFIG['rows_tolerance'] * target
        rows_val.append({'seed': r.seed, 'fraction': r.fraction, 'n_rows': r.n_rows, 'target': round(target), 'rel_dev': (r.n_rows - target) / target})
        if not good:
            rows_bad.append(rows_val[-1])
full_same = sorted(set(ok.loc[ok['fraction'] == 1.0, 'n_rows']))
nb21_rows = {f: NB21_REF['points'][str(f)]['rows_train'] for f in CONFIG['fractions']}
repro_rows = {str(r.fraction): (int(r.n_rows), nb21_rows[r.fraction]) for r in ok[ok['seed'] == CONFIG['repro_seed']].itertuples()}
checks.add('TRAIN_ROWS_MATCH_FRACTION', N_FULL is not None and not rows_bad and len(full_same) == 1,
           {'n_full': N_FULL, 'n_full_values': full_same, 'n_full_equals_nb21': (N_FULL == nb21_rows[1.0]) if N_FULL else None,
            'repro_seed_rows_vs_nb21': repro_rows, 'outside_tolerance': rows_bad, 'points': rows_val},
           rule='|n_rows − fraction·N| ≤ 1% · fraction·N; N = số dòng 100% của cùng lượt', skip=N_FULL is None)

feat_ok = FEAT_MAX_DS <= SEL_END
series_max = pd.Timestamp(series.agg(F.max('ds')).first()[0])
fc_bad = ok[(pd.to_datetime(ok['fc_origin_max']) > cal['origin'].max()) | (pd.to_datetime(ok['fc_origin_min']) < cal['origin'].min())] if len(ok) else ok
score_bad = [c for c in SCORE_LOG if c['windows'] != 'SEL']
checks.add('NO_EVAL_READ', bool(feat_ok and series_max <= SEL_END and len(fc_bad) == 0 and not score_bad and (cal['window'] == 'SEL').all()),
           {'sel_end': str(SEL_END), 'max_ds_series_read': str(series_max), 'max_ds_features': str(FEAT_MAX_DS),
            'calendar_windows': sorted(cal['window'].unique()), 'forecast_origin_range': [str(ok['fc_origin_min'].min()) if len(ok) else None,
                                                                                          str(ok['fc_origin_max'].max()) if len(ok) else None],
            'score_calls': len(SCORE_LOG), 'score_calls_not_sel': score_bad},
           rule='Không đọc dòng nào có ds > 01/11/2013 00:00; chỉ dự báo và chấm 61 origin SEL')

rep = ok[ok['seed'] == CONFIG['repro_seed']].set_index('fraction')
rep_val, rep_ok = {}, True
for f, expected in CONFIG['repro_expected'].items():
    got_v = rep['mase48_L4_sel'].get(float(f)) if len(rep) else None
    rep_val[f] = {'got': got_v, 'expected': expected, 'abs_diff': None if got_v is None else abs(got_v - expected)}
    rep_ok &= got_v is not None and abs(got_v - expected) <= CONFIG['repro_tol']
REPRO_RAN = len(rep) > 0 and not FIXTURE
env_now = {'python': ENV.get('python'), 'spark': ENV.get('pyspark_session'), 'pandas': ENV.get('pandas'), 'xgboost': ENV.get('xgboost')}
env_nb21 = {k: (NB21_REF['env'][k].split()[0] if k == 'python' else NB21_REF['env'][k]) for k in ('python', 'spark', 'pandas', 'xgboost')}
REPRO_OK = bool(REPRO_RAN and rep_ok)
checks.add('REPRO_NB21_SEED', REPRO_OK, {'values': rep_val, 'tol': CONFIG['repro_tol'], 'env_now': env_now, 'env_nb21': env_nb21,
                                         'train_path': rep['train_path'].to_dict() if len(rep) else {},
                                         'note': None if REPRO_OK or not REPRO_RAN else 'so sánh với NB21 là "không cùng môi trường"'},
           rule='s = 20131101: MASE48 L4 SEL tái lập NB21 (10% và 100%) trong 1e-4; FAIL thì vẫn báo kết quả',
           skip=not REPRO_RAN, blocking=False)
checks.add('DISTRIBUTED_TRAINING', bool(len(ok)) and ok['train_path'].str.startswith('spark_xgb').all(),
           ok.groupby('train_path').size().to_dict(), rule='Thông tin: mọi fit dùng SparkXGB 4 worker; dự phòng D11h được ghi', blocking=False)
missing = pts[pts['status'] != 'ok'][['seed', 'fraction', 'status']].to_dict('records')
checks.add('ALL_POINTS_RUN', not missing, {'missing': missing, 'priority_complete': HDC_COMPLETE},
           rule='Thông tin: đủ 9 điểm; điểm 30% có thể bị bỏ vì ngân sách (P3 mục 3)', blocking=False)
'''))

# ---------------------------------------------------------------- figure
CELLS.append(md(r'''
## 4. Hình `NB31_data_curve_seeds.png`

- **Trái:** MASE48 cấp hộ trên SEL theo tỷ lệ dữ liệu. Mỗi seed là một đường mảnh; đường đậm màu đen là trung bình.
- **Phải:** thời gian huấn luyện theo số dòng, cả hai trục log, kèm đường T = a + b·n.
'''))

CELLS.append(code(r'''
fig, axes = plt.subplots(1, 2, figsize=(10.5, 3.8))
ax = axes[0]
for s in CONFIG['seed_order']:
    g = seeds_tab[seeds_tab['seed'] == s].sort_values('fraction')
    if len(g):
        ax.plot(g['fraction'] * 100, g['mase48_L4_sel'], lw=1.0, marker='o', ms=4, color=SEED_COLORS[s], label=f'seed {s}')
mean_c = summary_tab.sort_values('fraction')
ax.plot(mean_c['fraction'] * 100, mean_c['mase48_L4_sel_mean'], lw=2.6, color='black', marker='o', ms=6, label='trung bình các seed', zorder=4)
ax.set_xscale('log'); ax.set_xticks([10, 30, 100], ['10%', '30%', '100%']); ax.minorticks_off()
ax.set_xlabel('Tỷ lệ dòng huấn luyện L4'); ax.set_ylabel('MASE48 cấp hộ, SEL')
from matplotlib.ticker import FuncFormatter, LogLocator, NullFormatter
ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f'{v:.3f}'.replace('.', ',')))
ax = axes[1]
for s in CONFIG['seed_order']:
    g = seeds_tab[seeds_tab['seed'] == s]
    if len(g):
        ax.scatter(g['n_rows'], g['train_seconds'] / 60, s=36, color=SEED_COLORS[s], edgecolor='white', linewidth=0.8, zorder=3)
if 'a_seconds' in TIME_FIT:
    nn = np.geomspace(seeds_tab['n_rows'].min() * 0.8, seeds_tab['n_rows'].max() * 1.25, 50)
    ax.plot(nn, (TIME_FIT['a_seconds'] + TIME_FIT['b_seconds_per_million_rows'] * nn / 1e6) / 60, color='black', lw=1.4, ls='--',
            label=f"T = {TIME_FIT['a_seconds']:.0f} s + {TIME_FIT['b_seconds_per_million_rows']:.1f} s/triệu dòng".replace('.', ','))
ax.set_xscale('log'); ax.set_yscale('log')
plain = FuncFormatter(lambda v, _: f'{v:g}'.replace('.', ','))
ax.xaxis.set_major_locator(LogLocator(base=10, subs=(1.0, 2.0, 5.0)))
ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f'{v / 1e6:g}'.replace('.', ',')))
ax.xaxis.set_minor_formatter(NullFormatter())
ax.yaxis.set_major_locator(LogLocator(base=10, subs=(1.0, 2.0, 5.0)))
ax.yaxis.set_major_formatter(plain); ax.yaxis.set_minor_formatter(NullFormatter())
ax.set_xlabel('Số dòng huấn luyện (triệu)'); ax.set_ylabel('Thời gian huấn luyện (phút)')
h1, l1 = axes[0].get_legend_handles_labels()
h2, l2 = axes[1].get_legend_handles_labels()
fig.legend(h1 + h2, l1 + l2, loc='lower center', ncol=min(5, len(l1 + l2)), bbox_to_anchor=(0.5, -0.02), fontsize=8.5)
fig.tight_layout(rect=(0, 0.1, 1, 1))
fig.savefig(out / 'figures' / 'NB31_data_curve_seeds.png', dpi=300, bbox_inches='tight'); plt.show(); plt.close(fig)
'''))

# ---------------------------------------------------------------- package
CELLS.append(md(r'''
## 5. `runs.parquet`, `summary.json`, README, bảng check

Câu kết luận trong README là một trong hai câu đã chốt ở mục 6 của P3. Nếu chưa đủ điểm cho cả ba seed, README ghi "chưa đủ điểm" (cách hiểu 8).
'''))

CELLS.append(code(r'''
END_UTC, WALL = utc_now(), time.perf_counter() - T0
runs = pd.DataFrame([run_row(run_id, NOTEBOOK, s['job'], CONFIG, ENV, s['start_utc'], s['end_utc'], s['wall_s'], {'resumed_from': s.get('resumed_from')})
                     for s in STAGE_LOG]
                    + [run_row(run_id, NOTEBOOK, 'total', CONFIG, ENV, T0_UTC, END_UTC, WALL, {'query_seconds': query_seconds, 'oom_shield': OOM_SHIELD_LOG})])
runs.to_parquet(out / 'runs.parquet', index=False)
ct = checks.table()
counts = ct['status'].value_counts().to_dict()
num = lambda v, k=4: f'{v:.{k}f}'.replace('.', ',')
if HDC_STATUS == 'supported':
    dmax = float(hdc['diff_10_minus_100'].max())
    conclusion = (f"Qua ba hạt giống, MASE48 cấp hộ khi huấn luyện trên 10% dữ liệu chỉ chênh tối đa {num(dmax)} so với 100% dữ liệu"
                  f"{' (âm: mẫu 10% tốt hơn)' if dmax < 0 else ''}, trong khi thời gian huấn luyện thấp hơn khoảng {num(SPEED_RATIO, 1)} lần. "
                  "Kết luận '10% dữ liệu đã đủ cho cấu hình này' vững qua các hạt giống.")
elif HDC_STATUS == 'not_supported':
    bad = hdc[hdc['complete'] & ~hdc['pass']]
    conclusion = ("Với hạt giống " + ', '.join(str(s) for s in bad['seed']) + ", huấn luyện trên 10% dữ liệu kém hơn 100% dữ liệu "
                  + ', '.join(num(d) for d in bad['diff_10_minus_100']) + " MASE48 (ngưỡng 0,005); do đó lượng dữ liệu cần thiết phụ thuộc vào "
                  "mẫu được rút, và kết luận ở NB21 chỉ là một trường hợp.")
else:
    conclusion = ("Chưa đủ điểm 10% và 100% cho cả ba hạt giống (" + ', '.join(str(s) for s in hdc.loc[~hdc['complete'], 'seed'])
                  + " thiếu), nên H-DC chưa được kết luận; các điểm đã có được báo trong bảng.")
repro_note = ('Lượt s = 20131101 tái lập NB21 trong sai số 1e-4.' if REPRO_OK else
              ('Lượt s = 20131101 KHÔNG tái lập NB21 trong sai số 1e-4 (' + '; '.join(f"{k}: {num(v['got'], 6) if v['got'] is not None else '—'} so với {num(v['expected'], 6)}"
                                                                           for k, v in rep_val.items())
               + f'); so sánh với NB21 là "không cùng môi trường" (NB21: {env_nb21}; lượt này: {env_now}).') if REPRO_RAN else
              'Không có điểm s = 20131101 nào để so với NB21.')
summary = {
    'run_id': run_id, 'notebook': NOTEBOOK, 'fixture': FIXTURE, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
    'build_commit': CONFIG['build_commit'], 'start_utc': T0_UTC, 'end_utc': END_UTC, 'wall_s': round(WALL, 1),
    'hdc_status': HDC_STATUS, 'hdc_supported': HDC_SUPPORTED, 'hdc': jsonable(hdc.to_dict('records')),
    'max_diff_10_minus_100': float(hdc['diff_10_minus_100'].max()) if HDC_COMPLETE else None,
    'train_time_ratio_100_over_10': SPEED_RATIO, 'train_time_fit': jsonable(TIME_FIT),
    'curve': jsonable(seeds_tab.to_dict('records')), 'curve_summary': jsonable(summary_tab.to_dict('records')),
    'repro_nb21': {'ok': REPRO_OK, 'ran': REPRO_RAN, 'values': rep_val, 'env_now': env_now, 'env_nb21': env_nb21},
    'train_paths': ok.groupby('train_path').size().to_dict(), 'points_missing': missing, 'conclusion': conclusion,
    'checks': counts, 'blocking_failures': checks.blocking_failures(),
    'nonblocking_failures': ct[(ct['status'] == 'FAIL') & ~ct['blocking']]['name'].tolist(), 'stages': STAGE_LOG}
(out / 'summary.json').write_text(json.dumps(jsonable(summary), ensure_ascii=False, indent=2), encoding='utf-8')
mean10 = summary_tab.set_index('fraction')['mase48_L4_sel_mean'].get(0.1)
mean100 = summary_tab.set_index('fraction')['mase48_L4_sel_mean'].get(1.0)
readme = f"""# {run_id} — NB31, đường cong dữ liệu GBM_L4 qua ba hạt giống (P3, D22){' — FIXTURE (dữ liệu giả)' if FIXTURE else ''}

{conclusion}

MASE48 cấp hộ trên SEL ({len(cal)} origin), trung bình qua các seed: 10% {num(mean10) if mean10 is not None else '—'}, 100% {num(mean100) if mean100 is not None else '—'}. Thời gian huấn luyện theo số dòng: T ≈ {num(TIME_FIT.get('a_seconds', float('nan')), 0)} s + {num(TIME_FIT.get('b_seconds_per_million_rows', float('nan')), 1)} s mỗi triệu dòng (đường train {TIME_FIT.get('train_path')}). {repro_note} Đường train: {summary['train_paths']}. Check: {counts}.

Lấy mẫu dùng hàm băm của NB21 với seed s (sửa đổi A2). Notebook chỉ đọc dữ liệu tới 01/11/2013 00:00 và không chấm EVAL.
"""
(out / 'README.md').write_text(readme, encoding='utf-8')
archive = out.with_name(run_id + '_EVIDENCE.zip')
with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as z:
    for f in sorted(out.rglob('*')):
        rel = f.relative_to(out)
        if f.is_file() and rel.parts[0] != 'eventlog':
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
    cell['id'] = f'nb31-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol', PROTOCOL_COMMIT, '| build', BUILD_COMMIT)
