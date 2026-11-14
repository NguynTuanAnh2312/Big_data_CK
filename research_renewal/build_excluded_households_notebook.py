"""Build 36_excluded_households_cpu.ipynb: protocol P8 (decision D27), GBM_L4 and SN48 on the households left out of the panel.

The excluded households are rebuilt from the NB01 Silver with the NB25b e2 job (NB18 J1a, verbatim), scaled with the NB18 J1e code,
scored with the saved NB21 GBM_L4 EVAL-refit booster and the harness SN48 on the 119 EVAL origins, and tested (H2-ext) with the
NB23 sign test + paired bootstrap. 100 panel households go through the same path and must reproduce NB18 and NB21.
"""

import ast
import base64
import hashlib
import io
import json
import pprint
import subprocess
import zlib
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
TARGET = HERE / '36_excluded_households_cpu.ipynb'
HARNESS = (HERE / 'v2_harness.py').read_text(encoding='utf-8')
COMMON = (HERE / 'nb29_common.py').read_text(encoding='utf-8')
PROTOCOL_TAG = 'v2-ext-protocol'
TAGGED_FILES = ['00_README_QUY_UOC_CHUNG.md', 'P8_NB36_ho_bi_loai.md']
LATER_FILES = ['P8_NB36_CACH_HIEU.md', 'AMENDMENTS.md']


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


def assigned_string(path, name):
    tree = ast.parse(path.read_text(encoding='utf-8'))
    for node in tree.body:
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name) and node.targets[0].id == name:
            return node.value.value
    raise KeyError(name)


# NB25 job code (load_booster, BoosterRef, _long, KEEP) and the NB25b job that ran (e2 = NB18 J1a), both verbatim.
NB25_JOB = assigned_string(HERE / 'build_scaling_notebook.py', 'JOB_CODE')
NB25_JOB_SHA = hashlib.sha256(NB25_JOB.encode('utf-8')).hexdigest()
assert 'def load_booster(path):' in NB25_JOB and 'def _long(df, models):' in NB25_JOB and "KEEP = ['unique_id'" in NB25_JOB
NB25B_RUN = 'V2_25B_ETL_20261112T082157Z'
NB25B_TEXT = (HERE / NB25B_RUN / 'dataproc' / 'nb25b_etl_job.py').read_text(encoding='utf-8')
assert NB25B_TEXT == assigned_string(HERE / 'build_etl_throughput_notebook.py', 'JOB_CODE') + assigned_string(HERE / 'build_etl_throughput_notebook.py', 'RUNNER')
NB25B_BODY = NB25B_TEXT.split("\n\nif __name__ == '__main__':")[0]
NB25B_BODY_SHA = hashlib.sha256(NB25B_BODY.encode('utf-8')).hexdigest()
assert 'def e2(spark, J, w, t):' in NB25B_BODY
_c25b = json.loads((HERE / NB25B_RUN / 'config.json').read_text(encoding='utf-8'))
assert _c25b['max_fill_gap'] == 2 and _c25b['e23_shuffle_partitions'] == 64

# NB17 reason and household tables (committed run), verified against the NB17 MANIFEST, embedded compressed.
NB17_RUN = 'V2_17_AUDIT_PANEL_20261109T103746Z'
_m17 = {f['path']: f['sha256'] for f in json.loads((HERE / NB17_RUN / 'MANIFEST.json').read_text(encoding='utf-8'))['files']}
NB17_FILES = {}
for rel in ('tables/D_panel_by_household.csv', 'tables/household_dims.csv'):
    raw = (HERE / NB17_RUN / rel).read_bytes()
    NB17_FILES[rel] = hashlib.sha256(raw).hexdigest()
    assert NB17_FILES[rel] == _m17[rel], rel
_reason = pd.read_csv(HERE / NB17_RUN / 'tables' / 'D_panel_by_household.csv')[['meter_id', 'reason']]
_dims17 = pd.read_csv(HERE / NB17_RUN / 'tables' / 'household_dims.csv')[['meter_id', 'stdorToU', 'acorn_group_v2']]
_nb17 = _reason.merge(_dims17, on='meter_id', how='outer').sort_values('meter_id')
assert len(_nb17) == len(_reason) == len(_dims17) and _nb17.notna().all().all()
_buf = io.StringIO()
_nb17.to_csv(_buf, index=False, lineterminator='\n')
NB17_CSV = _buf.getvalue()
NB17_CSV_SHA = hashlib.sha256(NB17_CSV.encode('utf-8')).hexdigest()
NB17_B64 = base64.b64encode(zlib.compress(NB17_CSV.encode('utf-8'), 9)).decode('ascii')
NB17_COUNTS = _nb17['reason'].value_counts().to_dict()

_m21 = json.loads((HERE / 'V2_21_GBM_20261111T075233Z' / 'STORE' / 'STORE_MANIFEST.json').read_text(encoding='utf-8'))
_m23 = json.loads((HERE / 'V2_23_SELREC_20261111T195548Z' / 'STORE' / 'STORE_MANIFEST.json').read_text(encoding='utf-8'))
_p2 = json.loads((HERE / 'protocol_v2.json').read_text(encoding='utf-8'))
DATA_SHA = '196a0b014bbbad8b092f115a30100962be8e34028c063bf7d26b3a3d7f958ac5'
SILVER_SHA = '25bf7c8dc55a1b85e25f7a4098afb3d24c277141a5e05bfdce13433fb68d3566'
for m in (_m21, _m23):
    assert m['input_data_manifest_sha256'] == DATA_SHA
assert _p2['scale_window_ts_end'] == ['2013-03-01 00:30', '2013-09-01 00:00']

P8_FROZEN = {
    'scale_window': _p2['scale_window_ts_end'], 'scale_min_present_share': 0.95, 'scale_slots': 8832, 'mase_min_scale_share': 0.5,
    'history_start': '2013-02-27 00:30', 'max_fill_gap': 2, 'e23_shuffle_partitions': 64, 'input_min_present_share': 0.95,
    'model': 'GBM_L4', 'baseline': 'SN48', 'booster_dir': 'GBM_L4_eval', 'bootstrap_B': 2000, 'seed': 20131101,
    'min_reason_eligible': 30, 'panel_subset_n': 100, 'repro_rel_tol': 1e-6, 'series_tol': 1e-9, 'dims_rel_tol': 1e-9,
    'forecast_rel_tol': 1e-5, 'forecast_bad_share_max': 1e-4, 'gbm_features': _m21['features'], 'protocol_tag': PROTOCOL_TAG,
}
ORIGINS = {'SEL': ['2013-09-01', '2013-10-31', 61], 'EVAL': ['2013-11-01', '2014-02-27', 119]}


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


CELLS = []
CELLS.append(md(r'''
# NB36 — Dự báo cho các hộ bị loại khỏi tập hộ cố định (P8, quyết định D27)

Tập hộ cố định chỉ gồm 4.367 hộ có dữ liệu gần đầy đủ trên cửa sổ 09/2013–02/2014, nên kết quả cấp hộ có thể bị thiên lệch sống sót. Notebook chấm `GBM_L4` đã huấn luyện (booster EVAL-refit của NB21) và SN48 trên các hộ **bị loại**, ở những khe họ còn dữ liệu, trong 119 origin EVAL. Không mô hình nào được huấn luyện hay chọn trên các hộ này.

- **H2-ext:** trên các hộ bị loại đủ điều kiện MASE48, `GBM_L4` có MASE48 thấp hơn SN48. Tiêu chí: sign test p < 0,05 với đa số hộ GBM tốt hơn, **và** cận trên khoảng tin cậy 95% (bootstrap ghép cặp theo hộ, B = 2.000, seed 20131101) của chênh lệch MASE48 trung bình < 0.
- **So sánh mô tả:** trung vị MASE48 và nMAE gộp của tập cố định, của các hộ bị loại và của từng nhóm lý do loại.

Chuỗi của hộ bị loại được dựng lại từ Silver NB01 bằng hàm `e2` (NB18 J1a) của job NB25b, chép nguyên văn. 100 hộ của tập cố định đi cùng đường đó và phải tái lập chuỗi NB18, thang đo NB18 và tổng sai số NB21.

Giao thức nằm ở `protocol_ext/P8_NB36_ho_bi_loai.md`; các cách hiểu đã chốt ở `protocol_ext/P8_NB36_CACH_HIEU.md`.

### Chạy trên Kaggle

1. **Chạy thử FIXTURE trước:** đặt `FIXTURE = True` rồi *Run All*. Ô này sinh Silver, DATA, STORE21 và STORE23 giả, và không đọc dữ liệu thật.
2. **Lượt thật:** giữ `FIXTURE = False` và gắn bốn input. Chỉ cần CPU. Thời gian dự kiến 30–60 phút.
   - DATA NB01 (Silver)
   - `v2-hierarchy-data`
   - **toàn bộ** output NB21 (`V2_21_GBM_20261111T075233Z`, cả thư mục `models/`)
   - output NB23
'''))

CELLS.append(code(r'''
import importlib.util, subprocess, sys
for package, spec in [('pyspark', 'pyspark==4.0.4'), ('pyarrow', 'pyarrow'), ('pandas', 'pandas'), ('scipy', 'scipy'),
                      ('matplotlib', 'matplotlib'), ('IPython', 'IPython'), ('xgboost', 'xgboost'), ('psutil', 'psutil')]:
    if importlib.util.find_spec(package) is None:
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', '-q', spec])
print('Python', sys.version)
'''))

CELLS.append(md(r'''
## Cấu hình

Mọi tham số của P8 nằm trong `P8_FROZEN`, nhúng lúc dựng notebook. Ở lượt thật, notebook dừng nếu `CONFIG` khác `P8_FROZEN`.
'''))

CONFIG_TEXT = '''
CONFIG = {
    'input_root': '/kaggle/input',
    'output_root': '/kaggle/working',
    'scratch_root': '/tmp',
    'silver_root': '', 'data_root': '', 'store21_root': '', 'store23_root': '',   # trống: tìm theo hash manifest
    'verify_input_hashes': True,
    'silver_manifest_sha256': %r,
    'expected_data_manifest_sha256': %r,
    'expected_store21_manifest_sha256': %r,
    'expected_store23_manifest_sha256': %r,
    'expected_series': 4467,
    'expected_households': 4367,
    'nb21_run_id': %r,
%s
    'spark_master': 'local[4]', 'cores': 4, 'driver_memory': '12g', 'shuffle_partitions': 64,
    'protocol_tag': %r,
    'protocol_commit': %r,
    'protocol_tag_time': %r,
    'protocol_files_sha256': %s,
    'build_commit': %r,
    'harness_sha256': %r,
    'common_sha256': %r,
    'nb25_job_sha256': %r,
    'nb25b_job_sha256': %r,
    'nb17_run_id': %r,
    'nb17_files_sha256': %s,
    'nb17_table_sha256': %r,
    'fixture': False,
}
ORIGINS = %s
P8_FROZEN = %s
P8_FROZEN_ORIGINS = dict(ORIGINS)
''' % (SILVER_SHA, DATA_SHA, _m21['store_files_manifest_sha256'], _m23['store_files_manifest_sha256'], _m21['run_id'],
       '\n'.join(f'    {k!r}: {v!r},' for k, v in P8_FROZEN.items() if k != 'protocol_tag'),
       PROTOCOL_TAG, PROTOCOL_COMMIT, TAG_TIME, pprint.pformat(PROTOCOL_SHA, width=110), BUILD_COMMIT, HARNESS_SHA256, COMMON_SHA256,
       NB25_JOB_SHA, NB25B_BODY_SHA, NB17_RUN, pprint.pformat(NB17_FILES, width=110), NB17_CSV_SHA,
       pprint.pformat(ORIGINS, width=110), pprint.pformat(P8_FROZEN, width=110, sort_dicts=False, compact=True))
CELLS.append(code(CONFIG_TEXT))

CELLS.append(md(r'''
## Harness dùng chung (`v2_harness.py`), hàm chung NB29–NB36 (`nb29_common.py`) và JOB_CODE của NB25, nguyên văn

NB36 dùng ba hàm của JOB_CODE NB25: `load_booster`, `BoosterRef` và `_long`.
'''))
CELLS.append(code(HARNESS))
CELLS.append(code(COMMON))
CELLS.append(code(NB25_JOB))

CELLS.append(md(r'''
## Job NB25b (NB18 J1a: Silver → lưới L4, điền ≤ 2 khe) và bảng lý do loại của NB17

Job NB25b được giữ nguyên văn dưới dạng chuỗi và chạy trong một không gian tên riêng, để hàm `stage` của job không đè hàm cùng tên của notebook. Bảng NB17 gồm `meter_id`, lý do loại, `stdorToU` và `acorn_group_v2`. Nó được nén lúc dựng và kiểm sha256 khi giải nén.
'''))
CELLS.append(code('NB25B_JOB = ' + repr(NB25B_BODY) + '\n'
                  + 'NB17_TABLE_B64 = ' + repr(NB17_B64) + '\n'
                  + "NB17_COUNTS = " + repr(NB17_COUNTS)))

# ---------------------------------------------------------------- FIXTURE
CELLS.append(md(r'''
## FIXTURE — kiểm thử toàn notebook trên dữ liệu giả

Đặt `FIXTURE = True` rồi chọn *Run All*. Ô này sinh năm input giả:

- **Silver:** 30 hộ của tập cố định và 18 hộ bị loại, thuộc đủ các lý do. Có hộ bắt đầu muộn, hộ kết thúc sớm, hộ có khoảng trống dài, và một hộ không có dữ liệu trong cửa sổ thang đo.
- **DATA:** L0 và L4 của tập cố định, cùng `dim_series` và `dim_household`, tính bằng pandas.
- **STORE21:** một booster XGBoost nhỏ trong `models/GBM_L4_eval`, kèm dự báo và `eval_series`. Các số này tính bằng đường Spark của harness trên **DATA**, không qua Silver.
- **STORE23:** `eval_series` của GBM_L4 và SN48 tính bằng cùng đường đó.
- **Bảng NB17 giả.**

EVAL thu nhỏ còn 21 origin, có một ngày bị che; cửa sổ thang đo giữ nguyên. Ô này không đọc dữ liệu thật.
'''))

CELLS.append(code(r'''
FIXTURE = False
FIXTURE_ROOT = '/tmp/nb36_fixture'
import base64, io, zlib
from pyspark.sql import SparkSession, Window


def nb36_spark(master, memory, local_dir, eventlog_dir=None):
    b = (SparkSession.builder.master(master).appName('NB36_excluded').config('spark.driver.memory', memory)
         .config('spark.driver.maxResultSize', '4g')
         .config('spark.sql.shuffle.partitions', str(CONFIG['shuffle_partitions']))
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.sql.sources.partitionOverwriteMode', 'dynamic')
         .config('spark.sql.sources.partitionColumnTypeInference.enabled', 'false')
         .config('spark.sql.autoBroadcastJoinThreshold', str(64 * 1024 * 1024))
         .config('spark.sql.execution.arrow.pyspark.enabled', 'true')
         .config('spark.local.dir', str(local_dir)))
    if eventlog_dir:
        b = b.config('spark.eventLog.enabled', 'true').config('spark.eventLog.dir', eventlog_dir)
    s = b.getOrCreate()
    s.sparkContext.setLogLevel('ERROR')
    return s


def j1e_scale(sdf, s0, s1, share):
    """NB18 J1e (verbatim, as NB34): s48 on present-meter means, lag 48 slots, over [s0, s1]; plus present slots in [s0, s1]."""
    lag = Window.partitionBy('unique_id').orderBy('ds')
    scale = (sdf.filter((F.col('ds') >= ntz(s0 - pd.Timedelta(days=1))) &
                        (F.col('ds') <= ntz(s1)))
             .withColumn('ok', ~F.col('is_masked') & (F.col('n_meters') >= F.ceil(F.col('n_expected') * share)) & (F.col('n_meters') > 0))
             .withColumn('ybar', F.when(F.col('ok'), F.col('y') / F.col('n_meters')))
             .withColumn('ybar48', F.lag('ybar', 48).over(lag))
             .filter(F.col('ds') >= ntz(s0)))
    pair = F.col('ybar').isNotNull() & F.col('ybar48').isNotNull()
    d28 = s1 - pd.Timedelta(days=28)
    return scale.groupBy('unique_id').agg(
        (F.first('n_expected') * F.avg(F.when(pair, F.abs(F.col('ybar') - F.col('ybar48'))))).alias('s48_mae'),
        (F.first('n_expected') ** 2 * F.avg(F.when(pair, (F.col('ybar') - F.col('ybar48')) ** 2))).alias('s48_mse'),
        F.sum(pair.cast('int')).alias('s48_pairs'),
        (F.first('n_expected') * F.avg('ybar')).alias('mean_load_scale'),
        (F.first('n_expected') * F.avg(F.when(F.col('ds') > ntz(d28), F.col('ybar'))) * 28 * 48).alias('energy_28d'),
        F.sum(F.col('y').isNotNull().cast('int')).alias('scale_present'))


def gbm_store_rows(p, rid):
    """predict_boosters output -> forecast rows for scored_rows (yhat = max(p, 0) * norm as float, like gbm_forecasts)."""
    lg = _long(p, ['GBM_L4'])
    return lg.select(F.lit(rid).alias('run_id'), F.lit('dayahead').alias('horizon_type'), 'model', F.lit('base').alias('reconciler'),
                     F.col('level').cast('tinyint').alias('level'), 'unique_id', 'origin', 'ds', F.col('h').cast('smallint').alias('h'), 'yhat',
                     *[F.lit(None).cast('float').alias(c) for c in ('lo80', 'hi80', 'lo95', 'hi95')], F.lit('ok').alias('status'))


def make_fixture_36(root):
    """Synthetic Silver, DATA (L0 + panel L4), STORE21 (booster + DATA-path forecasts/eval_series), STORE23, NB17 table."""
    import shutil
    import xgboost as xgb
    root = Path(root)
    shutil.rmtree(root, ignore_errors=True)
    rng = np.random.default_rng(3601)
    h0, h1 = pd.Timestamp('2013-02-27 00:30'), pd.Timestamp('2013-11-22 00:00')
    grid = pd.date_range(h0, h1, freq='30min')
    mask = (grid > pd.Timestamp('2013-11-10')) & (grid <= pd.Timestamp('2013-11-11'))
    hour = (grid - pd.Timedelta(minutes=30)).hour.to_numpy()
    shape = 0.15 + 0.45 * np.exp(-((hour - 19) / 2.5) ** 2)
    pos = lambda ts: int((pd.Timestamp(ts) - h0) / pd.Timedelta(minutes=30))
    spec = [('IN_PANEL', None)] * 30 + [('GAP_LONGER_THAN_FILL', 'gap')] * 6 + [('COVERAGE_BELOW_MIN', 'sparse')] * 4 \
        + [('ENDS_BEFORE_WINDOW_END', 'end')] * 3 + [('STARTS_AFTER_WINDOW_START', 'start')] * 2 + [('NO_DATA_IN_WINDOW', 'dead')] * 2 \
        + [('COVERAGE_BELOW_MIN', 'noscale')]
    rows, sil, l4, nb17 = [], [], {}, []
    for i, (reason, kind) in enumerate(spec):
        mid = f'MAC9{i:05d}'
        t, a = ('Std', 'ToU')[i % 2], ('Affluent', 'Adversity', 'Comfortable', 'Unknown')[(i // 2) % 4]
        y = (0.3 + rng.random()) * shape * rng.lognormal(0, 0.4, len(grid))
        obs = rng.random(len(grid)) > 0.01
        if kind == 'gap':
            obs[pos('2013-05-10'):pos('2013-05-10') + 6] = False
            obs[pos('2013-11-05'):pos('2013-11-05') + 9] = False
        elif kind == 'sparse':
            obs &= rng.random(len(grid)) > 0.6
        elif kind == 'end':
            obs[pos('2013-11-15'):] = False
        elif kind == 'start':
            obs[:pos('2013-09-20')] = False
        elif kind == 'dead':
            obs[pos('2013-06-01'):] = False
        elif kind == 'noscale':
            obs[:pos('2013-09-05')] = False
        sil.append(pd.DataFrame({'meter_id': mid, 'source_timestamp': grid[obs], 'energy_kwh': y[obs], 'tariff': t}))
        nb17.append({'meter_id': mid, 'reason': reason, 'stdorToU': t, 'acorn_group_v2': a})
        if reason == 'IN_PANEL':
            s = pd.Series(np.where(obs & ~mask, y, np.nan), index=grid).ffill(limit=2)
            s[mask] = np.nan
            grp = a if a != 'Unknown' else 'Other-U'
            fid = f'{t}/{grp}/F000'
            uid = f'Total/{fid}/{mid}'
            l4[uid] = s.to_numpy()
            rows.append({'meter_id': mid, 'tariff': t, 'acorn_grp': grp, 'feeder_idx': 0, 'feeder_id': fid, 'l1_id': f'Total/{t}',
                         'l2_id': f'Total/{t}/{grp}', 'l3_id': f'Total/{fid}', 'l4_id': uid, 'seed_main': 20131101})
    hh = pd.DataFrame(rows).sort_values('l4_id').reset_index(drop=True)
    silver = pd.concat(sil, ignore_index=True)
    silver['source_timestamp'] = silver['source_timestamp'].astype('datetime64[us]')
    silver['raw_multiplicity'] = 1
    silver['year_month'] = silver['source_timestamp'].dt.strftime('%Y-%m')
    sd = root / 'input' / 'nb01' / 'DATA'
    (sd / 'silver').mkdir(parents=True)
    silver.to_parquet(sd / 'silver', partition_cols=['year_month'], index=False)
    sman = write_manifest(sd, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', {'run_id': 'RENEWAL_01_FIXTURE', 'fixture': True})

    d = root / 'input' / 'v2-hierarchy-data-fixture' / 'DATA'
    Y = np.vstack([l4[u] for u in hh['l4_id']])
    nm = (~np.isnan(Y)).sum(0).astype('int32')
    tot = np.where(nm > 0, np.nansum(Y, 0), np.nan)
    tot[mask] = np.nan
    frames = {0: [pd.DataFrame({'unique_id': 'Total', 'ds': grid.astype('datetime64[us]'), 'y': tot, 'n_meters': nm, 'n_expected': np.int32(len(hh)),
                                'is_masked': mask, 'is_complete': (nm == len(hh)) & ~mask})], 4: []}
    for u in hh['l4_id']:
        n1 = (~np.isnan(l4[u])).astype('int32')
        frames[4].append(pd.DataFrame({'unique_id': u, 'ds': grid.astype('datetime64[us]'), 'y': l4[u], 'n_meters': n1, 'n_expected': np.int32(1),
                                       'is_masked': mask, 'is_complete': (n1 == 1) & ~mask}))
    for lvl, parts in frames.items():
        p = d / 'series_all_levels' / f'level={lvl}'
        p.mkdir(parents=True)
        pd.concat(parts).to_parquet(p / 'part-0.parquet', index=False)
    spark_fx = nb36_spark('local[2]', '3g', root / 'spark_fx')
    ser = spark_fx.read.parquet(str(d / 'series_all_levels'))
    s0, s1 = [pd.Timestamp(x) for x in CONFIG['scale_window']]
    sc = j1e_scale(ser.filter(F.col('level') == 4), s0, s1, 0.95).toPandas()
    dim = hh[['l4_id', 'tariff', 'acorn_grp']].rename(columns={'l4_id': 'unique_id'}).merge(sc, on='unique_id')
    dim = dim.assign(level=4, n_households=1, parent_id=hh.set_index('l4_id').loc[dim['unique_id'], 'l3_id'].to_numpy())
    dim = pd.concat([pd.DataFrame([{'unique_id': 'Total', 'level': 0, 'n_households': len(hh), 's48_mae': 1.0, 's48_mse': 1.0, 's48_pairs': 1,
                                    'mean_load_scale': 1.0, 'energy_28d': 1.0}]), dim], ignore_index=True)
    dim['mase_eligible'] = dim['s48_mae'].gt(0)
    dim.drop(columns=['scale_present']).to_parquet(d / 'dim_series.parquet', index=False)
    hh.to_parquet(d / 'dim_household.parquet', index=False)
    dman = write_manifest(d, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', {'run_id': 'V2_18_FIXTURE', 'fixture': True,
                                                                                  'history': ['2013-02-27 00:30', '2013-11-22 00:00']})
    # STORE21 + STORE23: booster and the DATA-path forecasts / eval_series (not the Silver path the notebook uses)
    Xb = rng.random((800, len(GBM_FEATURES))).astype('float32')
    bst = xgb.train({'objective': 'reg:absoluteerror', 'max_depth': 3, 'eta': 0.3, 'nthread': 1},
                    xgb.DMatrix(Xb, label=0.6 + 0.6 * Xb[:, 0] + 0.1 * rng.random(800)), num_boost_round=20)
    s21 = root / 'input' / 'nb21-fixture' / 'V2_21_GBM_FIXTURE' / 'STORE'
    (s21.parent / 'models' / 'GBM_L4_eval').mkdir(parents=True)
    bst.save_model(str(s21.parent / 'models' / 'GBM_L4_eval' / 'booster.ubj'))
    cal_fx = origin_calendar({'SEL': ['2013-10-25', '2013-10-31', 7], 'EVAL': ['2013-11-01', '2013-11-21', 21]})
    cal_fx = cal_fx[cal_fx['window'] == 'EVAL'].reset_index(drop=True)
    cals = calendar_sdf(spark_fx, cal_fx)
    e0, e1 = cal_fx['origin'].min(), cal_fx['origin'].max() + pd.Timedelta(days=1)
    l4s = ser.filter(F.col('level') == 4)
    st = series_static(dim[dim['level'] == 4])
    feat = dayahead_features(spark_fx, l4s, st, e0, e1, 0.95)
    fc = gbm_store_rows(predict_boosters(feat, {'GBM_L4': BoosterRef(bst)}, GBM_FEATURES, KEEP), 'V2_21_GBM_FIXTURE')
    sn = dayahead_baselines(l4s, cal_fx, cals, 'V2_19_FIXTURE', 0.95, models=('SN48',)).select(*fc.columns)
    (s21 / 'forecasts').mkdir(parents=True)
    fcp = fc.withColumn('origin_month', F.date_format('origin', 'yyyy-MM')).toPandas()
    fcp['origin'] = fcp['origin'].astype('datetime64[us]')
    fcp['ds'] = fcp['ds'].astype('datetime64[us]')
    fcp.to_parquet(s21 / 'forecasts', partition_cols=['horizon_type', 'model', 'origin_month'], index=False)
    ev = aggregate_eval(spark_fx, scored_rows(fc.unionByName(sn), l4s, cal_fx, cals, ['EVAL']), 'fx_rows')
    per = series_metrics(ev, dim)
    per[per['model'] == 'GBM_L4'].to_parquet(s21 / 'eval_series.parquet', index=False)
    m21 = write_manifest(s21, 'STORE_MANIFEST.json', 'store_files_manifest_sha256',
                         {'run_id': 'V2_21_GBM_FIXTURE', 'input_data_manifest_sha256': dman['data_files_manifest_sha256'], 'features': GBM_FEATURES,
                          'fixture': True})
    s23 = root / 'input' / 'nb23-fixture' / 'V2_23_SELREC_FIXTURE' / 'STORE'
    (s23 / 'eval').mkdir(parents=True)
    per.to_parquet(s23 / 'eval_series.parquet', index=False)
    m23 = write_manifest(s23, 'STORE_MANIFEST.json', 'store_files_manifest_sha256',
                         {'run_id': 'V2_23_SELREC_FIXTURE', 'input_data_manifest_sha256': dman['data_files_manifest_sha256'], 'fixture': True})
    spark_fx.stop()
    tab = pd.DataFrame(nb17).sort_values('meter_id')
    b = io.StringIO()
    tab.to_csv(b, index=False, lineterminator='\n')
    return {'silver': sman['data_files_manifest_sha256'], 'data': dman['data_files_manifest_sha256'], 'store21': m21['store_files_manifest_sha256'],
            'store23': m23['store_files_manifest_sha256'], 'series': len(dim), 'households': len(hh), 'nb17_csv': b.getvalue()}


if FIXTURE:
    fx = make_fixture_36(FIXTURE_ROOT)
    print('FIXTURE:', {k: v for k, v in fx.items() if k != 'nb17_csv'})
    NB17_TABLE_B64 = base64.b64encode(zlib.compress(fx['nb17_csv'].encode('utf-8'), 9)).decode('ascii')
    ORIGINS = {'SEL': ['2013-10-25', '2013-10-31', 7], 'EVAL': ['2013-11-01', '2013-11-21', 21]}
    CONFIG.update({'input_root': FIXTURE_ROOT + '/input', 'output_root': FIXTURE_ROOT + '/working', 'scratch_root': FIXTURE_ROOT + '/scratch',
                   'silver_manifest_sha256': fx['silver'], 'expected_data_manifest_sha256': fx['data'],
                   'expected_store21_manifest_sha256': fx['store21'], 'expected_store23_manifest_sha256': fx['store23'],
                   'expected_series': fx['series'], 'expected_households': fx['households'], 'nb21_run_id': 'V2_21_GBM_FIXTURE',
                   'nb17_table_sha256': hashlib.sha256(fx['nb17_csv'].encode('utf-8')).hexdigest(), 'panel_subset_n': 12, 'bootstrap_B': 200,
                   'min_reason_eligible': 3, 'spark_master': 'local[2]', 'cores': 2, 'driver_memory': '3g', 'shuffle_partitions': 8,
                   'e23_shuffle_partitions': 4, 'fixture': True})
'''))

# ---------------------------------------------------------------- setup
CELLS.append(md(r'''
## Khởi tạo: cấu hình, môi trường, tag, đầu vào
'''))

CELLS.append(code(r'''
from datetime import datetime, timezone
import base64, io, os, re, shutil, time, zipfile, zlib
import matplotlib
import matplotlib.pyplot as plt
from scipy import stats
from IPython.display import display

NOTEBOOK = '36_excluded_households_cpu.ipynb'
T0, T0_UTC = time.perf_counter(), utc_now()
run_id = 'V2_36_EXCLUDED_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
out = Path(CONFIG['output_root']) / run_id
for d in [out / 'tables', out / 'figures', out / 'eventlog']:
    d.mkdir(parents=True, exist_ok=True)
scratch = Path(CONFIG['scratch_root']) / (run_id + '_scratch')
scratch.mkdir(parents=True, exist_ok=True)
checks, query_seconds, STAGE_LOG = Checks(out), {}, []
ENV = env_info()
print('run_id:', run_id, '| FIXTURE:', FIXTURE)
print('CONFIG =', json.dumps(jsonable(CONFIG), ensure_ascii=False, indent=1))
print('ORIGINS =', ORIGINS)
print('ENV =', json.dumps(ENV, ensure_ascii=False, indent=1))


def stage(name, action):
    t0, s0 = time.perf_counter(), utc_now()
    result = action()
    query_seconds[name] = round(time.perf_counter() - t0, 2)
    STAGE_LOG.append({'job': name, 'start_utc': s0, 'end_utc': utc_now(), 'wall_s': query_seconds[name]})
    print(f'[{name}] {query_seconds[name]} s')
    return result


PROTO = assert_protocol_tag(CONFIG, CONFIG['input_root'])
checks.add('PROTOCOL_TAG', True, PROTO, rule='Tag v2-ext-protocol phải tồn tại (commit nhúng lúc dựng); TAG_TIME.txt đính kèm phải trùng commit')
dev = config_deviations(CONFIG, P8_FROZEN)
if ORIGINS != P8_FROZEN_ORIGINS:
    dev['ORIGINS'] = {'protocol': P8_FROZEN_ORIGINS, 'config': ORIGINS}
if FIXTURE:
    checks.add('CONFIG_MATCHES_PROTOCOL', True, {'fixture_overrides': sorted(dev)}, rule='Lượt thật: CONFIG trùng P8_FROZEN', skip=True)
else:
    checks.require('CONFIG_MATCHES_PROTOCOL', not dev, dev or 'trùng mọi khóa', rule='Không đổi tham số, ngưỡng, seed, cửa sổ đã ghi trong P8')

# NB25b job (verbatim) in its own namespace; NB17 table
job_sha = hashlib.sha256(NB25B_JOB.encode('utf-8')).hexdigest()
checks.require('NB25B_JOB_INTACT', job_sha == CONFIG['nb25b_job_sha256'], job_sha, rule='Job NB25b (e2 = NB18 J1a) nguyên văn, đúng sha256 lúc dựng')
NB25B = {'__name__': 'nb25b_etl_job'}
exec(compile(NB25B_JOB, 'nb25b_etl_job.py', 'exec'), NB25B)
nb17_csv = zlib.decompress(base64.b64decode(NB17_TABLE_B64)).decode('utf-8')
checks.require('NB17_TABLE_INTACT', hashlib.sha256(nb17_csv.encode('utf-8')).hexdigest() == CONFIG['nb17_table_sha256'],
               {'rows': nb17_csv.count('\n') - 1, 'source_files_sha256': CONFIG['nb17_files_sha256']},
               rule='Bảng NB17 (D_panel_by_household + household_dims) giải nén đúng sha256 lúc dựng')
NB17 = pd.read_csv(io.StringIO(nb17_csv))
NB17['tariff'] = NB17['stdorToU']
NB17['acorn_grp'] = NB17['acorn_group_v2'].replace({'Unknown': 'Other-U'})          # quy tắc NB18

IR = Path(CONFIG['input_root'])
DATA_HASH = CONFIG['expected_data_manifest_sha256']


def locate(key, name, expected, must_have, label, mkey):
    if CONFIG[key]:
        return Path(CONFIG[key])
    hits = find_manifests(IR, name, lambda v: v.get(mkey) == expected, must_have)
    hits = sorted(hits, key=lambda h: (len(str(h)), str(h)))
    checks.require(label + '_FOUND', len(hits) >= 1, {'chosen': str(hits[0]) if hits else None, 'duplicates_same_hash': [str(h) for h in hits[1:]]},
                   rule=f'Ít nhất một {label} có hash manifest đã chốt; nhiều bản cùng hash (vd. thư mục gốc + bản giải nén ZIP) thì lấy đường dẫn ngắn nhất, rồi kiểm bản đó')
    return hits[0]


silver_root = locate('silver_root', 'DATA_MANIFEST.json', CONFIG['silver_manifest_sha256'], 'silver', 'INPUT_SILVER', 'data_files_manifest_sha256')
data_root = locate('data_root', 'DATA_MANIFEST.json', DATA_HASH, 'series_all_levels', 'INPUT_DATA', 'data_files_manifest_sha256')
store21 = locate('store21_root', 'STORE_MANIFEST.json', CONFIG['expected_store21_manifest_sha256'], 'eval_series.parquet', 'INPUT_STORE21',
                 'store_files_manifest_sha256')
store23 = locate('store23_root', 'STORE_MANIFEST.json', CONFIG['expected_store23_manifest_sha256'], 'eval_series.parquet', 'INPUT_STORE23',
                 'store_files_manifest_sha256')
deep = CONFIG['verify_input_hashes']
FP = {}
# NB01 Silver: its DATA_MANIFEST.json is a marker (no file list; data_files_manifest_sha256 = sha256 of data_files.json kept in the
# NB01 evidence folder), so only that field is compared, as NB33 did.
sman = json.loads((silver_root / 'DATA_MANIFEST.json').read_text(encoding='utf-8'))
sfp = {'data_files_manifest_sha256': sman.get('data_files_manifest_sha256'), 'hash_ok': sman.get('data_files_manifest_sha256') == CONFIG['silver_manifest_sha256'],
       'rows': sman.get('rows'), 'meters': sman.get('meters'), 'silver_dir': (silver_root / 'silver').is_dir(), 'deep': False}
FP['SILVER'] = {'path': str(silver_root), 'run_id': sman.get('run_id'), 'manifest': sman, **sfp}
checks.require('INPUT_SILVER_INTACT', sfp['hash_ok'] and sfp['silver_dir'], sfp,
               rule='DATA NB01: trường data_files_manifest_sha256 của DATA_MANIFEST.json = 25bf7c8d… và có thư mục silver (như NB33)')
for label, root, mname, key, exp, dp in (('DATA', data_root, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', DATA_HASH, deep),
                                         ('STORE21', store21, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', CONFIG['expected_store21_manifest_sha256'], deep),
                                         ('STORE23', store23, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', CONFIG['expected_store23_manifest_sha256'], deep)):
    man, fp = verify_manifest(root, mname, key, exp, deep=dp)
    FP[label] = {'path': str(root), 'run_id': man.get('run_id'), 'manifest': man, **fp}
    checks.require(f'INPUT_{label}_INTACT', fp['hash_ok'] and (fp['files_ok'] or not dp), fp, rule='Hash manifest và sha256 từng tệp')
dman = FP['DATA']['manifest']
checks.require('INPUT_LINEAGE', all(FP[k]['manifest'].get('input_data_manifest_sha256') == DATA_HASH for k in ('STORE21', 'STORE23')),
               {k: FP[k]['manifest'].get('input_data_manifest_sha256') for k in ('STORE21', 'STORE23')}, rule='STORE21, STORE23 dựng từ đúng DATA này')
checks.require('INPUT_FIXTURE_MATCH', bool(dman.get('fixture')) == bool(FIXTURE), {'data_fixture': dman.get('fixture'), 'notebook_fixture': FIXTURE},
               rule='Lượt thật không được dùng DATA FIXTURE')
silver_path = silver_root / 'silver'
booster_dir = store21.parent / 'models' / CONFIG['booster_dir']
booster_files = sorted(p for p in booster_dir.rglob('*') if p.is_file()) if booster_dir.is_dir() else []
checks.require('INPUT_BOOSTER_FOUND', bool(booster_files), str(booster_dir), rule='models/GBM_L4_eval của NB21 (gắn toàn bộ output NB21)')
BOOSTER_SHA = hashlib.sha256(b''.join(sha256_file(p).encode() for p in booster_files)).hexdigest()
INPUTS = {k: {kk: vv for kk, vv in v.items() if kk != 'manifest'} for k, v in FP.items()}
INPUTS.update({'booster_dir': str(booster_dir), 'booster_sha256': BOOSTER_SHA, 'protocol': PROTO, 'harness_sha256': CONFIG['harness_sha256'],
               'common_sha256': CONFIG['common_sha256'], 'nb25_job_sha256': CONFIG['nb25_job_sha256'], 'nb25b_job_sha256': job_sha,
               'nb17': {'run_id': CONFIG['nb17_run_id'], 'files_sha256': CONFIG['nb17_files_sha256'], 'table_sha256': CONFIG['nb17_table_sha256']},
               'fixture': FIXTURE})
(out / 'inputs.json').write_text(json.dumps(jsonable(INPUTS), ensure_ascii=False, indent=2), encoding='utf-8')

spark = nb36_spark(CONFIG['spark_master'], CONFIG['driver_memory'], scratch / 'spark', (out / 'eventlog').resolve().as_uri())
ENV['pyspark_session'] = spark.version
dims = pd.read_parquet(data_root / 'dim_series.parquet')
hh = pd.read_parquet(data_root / 'dim_household.parquet').sort_values('l4_id').reset_index(drop=True)
checks.require('SERIES_IN_DIMS', len(dims) == CONFIG['expected_series'] and len(hh) == CONFIG['expected_households'],
               dims['level'].value_counts().sort_index().to_dict())
cal = origin_calendar(ORIGINS)
cal = cal[cal['window'] == 'EVAL'].reset_index(drop=True)
cal_s = calendar_sdf(spark, cal)
N_O = len(cal)
E0, E1 = cal['origin'].min(), cal['origin'].max() + pd.Timedelta(days=1)
assert_test_lock(['EVAL'], CONFIG['protocol_commit'], CONFIG['protocol_tag'])
series = spark.read.parquet(str(data_root / 'series_all_levels'))
S0, S1 = [pd.Timestamp(x) for x in CONFIG['scale_window']]
H0 = pd.Timestamp(CONFIG['history_start'])
figure_style(plt)
hid = lambda m: hashlib.sha256(('NB36|' + str(m)).encode('utf-8')).hexdigest()[:16]
'''))

# ---------------------------------------------------------------- 1. excluded set
CELLS.append(md(r'''
## 1. Tập hộ đánh giá

- **Hộ bị loại:** mọi công tơ của Silver không thuộc 4.367 hộ và có ít nhất một dòng Silver trong EVAL (01/11/2013 00:30 – 28/02/2014 00:00). Lý do loại lấy từ bảng NB17.
- **100 hộ của tập cố định,** chọn bằng `default_rng(20131101)`. Nhóm này đi cùng đường mã, để kiểm tái lập NB18 và NB21.

**Kiểm tra:**

- `DISJOINT_FROM_PANEL`: không hộ bị loại nào thuộc tập cố định.
- `DIMS_RULE_MATCH_PANEL`: tariff/ACORN suy từ bảng NB17 trùng `dim_household` ở mọi hộ của tập cố định.
- `REASONS_FOUND`: mọi hộ bị loại có lý do trong bảng NB17.
'''))

CELLS.append(code(r'''
silver = spark.read.parquet(str(silver_path))
in_eval = stage('silver_eval_meters', lambda: silver.filter((F.col('source_timestamp') > ntz(E0)) & (F.col('source_timestamp') <= ntz(E1)))
                .groupBy('meter_id').agg(F.count('*').alias('silver_rows_eval')).toPandas())
panel_ids = set(hh['meter_id'])
excl = in_eval[~in_eval['meter_id'].isin(panel_ids)].merge(NB17[['meter_id', 'reason', 'tariff', 'acorn_grp']], on='meter_id', how='left')
excl['reason'] = excl['reason'].fillna('NOT_IN_NB17')
excl = excl.sort_values('meter_id').reset_index(drop=True)
excl['unique_id'] = 'X/' + excl['meter_id']
checks.require('DISJOINT_FROM_PANEL', not (set(excl['meter_id']) & panel_ids) and len(excl) > 0,
               {'excluded_households': len(excl), 'overlap': len(set(excl['meter_id']) & panel_ids), 'by_reason': excl['reason'].value_counts().to_dict()},
               rule='Không hộ nào của tập đánh giá thuộc tập hộ cố định')
nf = int((excl['reason'] == 'NOT_IN_NB17').sum())
checks.add('REASONS_FOUND', nf == 0, {'not_in_nb17': nf, 'in_panel_label_but_not_panel': int((excl['reason'] == 'IN_PANEL').sum())},
           rule='Mọi hộ bị loại có lý do trong bảng NB17', blocking=False)
chk = hh[['meter_id', 'tariff', 'acorn_grp']].merge(NB17[['meter_id', 'tariff', 'acorn_grp']], on='meter_id', how='left', suffixes=('', '_nb17'))
dims_bad = int(((chk['tariff'] != chk['tariff_nb17']) | (chk['acorn_grp'] != chk['acorn_grp_nb17'])).sum())
checks.require('DIMS_RULE_MATCH_PANEL', dims_bad == 0, {'panel_households': len(chk), 'mismatch': dims_bad},
               rule='stdorToU và acorn_group_v2 (Unknown → Other-U, quy tắc NB18) trùng tariff/acorn_grp của dim_household')
excl[['tariff', 'acorn_grp']] = excl[['tariff', 'acorn_grp']].fillna('Unknown')
ids_sorted = np.sort(hh['l4_id'].to_numpy())
sub = np.random.default_rng(CONFIG['seed']).choice(ids_sorted, size=min(CONFIG['panel_subset_n'], len(ids_sorted)), replace=False)
panel_sub = hh[hh['l4_id'].isin(sub)][['meter_id', 'l4_id', 'tariff', 'acorn_grp']].rename(columns={'l4_id': 'unique_id'}).reset_index(drop=True)
print('hộ bị loại:', len(excl), '| hộ tập cố định để kiểm:', len(panel_sub))
display(excl['reason'].value_counts())
'''))

# ---------------------------------------------------------------- 2. series
CELLS.append(md(r'''
## 2. Chuỗi cấp hộ từ Silver bằng `e2` của NB25b (NB18 J1a)

Lịch sử từ 27/02/2013 00:30 tới cuối EVAL; điền tối đa 2 khe; mặt nạ lấy từ các khe `is_masked` của L0 trong DATA. Dòng chuỗi theo phần bottom của `e3`.

**Kiểm tra `SERIES_MATCH_NB18`:** 100 hộ của tập cố định trùng chuỗi L4 của DATA trên [đầu cửa sổ thang đo − 1 ngày, cuối EVAL].
'''))

CELLS.append(code(r'''
mask_ds = sorted(r['ds'].strftime('%Y-%m-%d %H:%M:%S') for r in series.filter((F.col('level') == 0) & F.col('is_masked')
                                                                                & (F.col('ds') >= ntz(H0)) & (F.col('ds') <= ntz(E1))).select('ds').collect())
households = pd.concat([excl[['meter_id', 'unique_id']], panel_sub[['meter_id', 'unique_id']]], ignore_index=True).rename(columns={'unique_id': 'l4_id'})
J = {'households': households.astype(object).to_dict('list'), 'history': [str(H0), str(E1)], 'mask_ds': mask_ds,
     'max_fill_gap': CONFIG['max_fill_gap'], 'e23_shuffle_partitions': CONFIG['e23_shuffle_partitions']}
work = scratch / 'nb25b_work'
work.mkdir(parents=True, exist_ok=True)
try:
    os.symlink(silver_path, work / 'silver', target_is_directory=True)
    silver_link = 'symlink'
except OSError:
    shutil.copytree(silver_path, work / 'silver')
    silver_link = 'copy'
etimes = {}
n_slots = stage('e2_grid_fill', lambda: NB25B['e2'](spark, J, str(work), etimes))
spark.conf.set('spark.sql.shuffle.partitions', str(CONFIG['shuffle_partitions']))
l4 = spark.read.parquet(str(work / 'l4'))
sx_path = scratch / 'series_x'
stage('series_x', lambda: l4.select(F.col('l4_id').alias('unique_id'), F.lit(4).cast('tinyint').alias('level'), 'ds',
                                    F.when(F.col('is_masked'), F.lit(None)).otherwise(F.col('y')).cast('double').alias('y'),
                                    F.col('y').isNotNull().cast('int').alias('n_meters'), F.lit(1).alias('n_expected'), 'is_masked')
      .withColumn('is_complete', (F.col('n_meters') == F.col('n_expected')) & ~F.col('is_masked'))
      .write.mode('overwrite').parquet(str(sx_path)))
series_x = spark.read.parquet(str(sx_path))
n_rows = series_x.count()
checks.require('GRID_ROWS', n_rows == len(households) * n_slots, {'rows': n_rows, 'households': len(households), 'slots': n_slots, 'mask_slots': len(mask_ds),
                                                                   'silver_link': silver_link}, rule='Lưới đủ: mọi hộ × mọi khe của lịch sử')

lo = S0 - pd.Timedelta(days=1)
mine = series_x.filter(F.col('unique_id').isin(list(panel_sub['unique_id'])) & (F.col('ds') >= ntz(lo))).alias('a')
theirs = series.filter((F.col('level') == 4) & F.col('unique_id').isin(list(panel_sub['unique_id'])) & (F.col('ds') >= ntz(lo))
                       & (F.col('ds') <= ntz(E1))).alias('b')
cmp_ = mine.join(theirs, ['unique_id', 'ds'], 'full')
bad = cmp_.filter((F.col('a.y').isNull() != F.col('b.y').isNull())
                  | (F.abs(F.col('a.y') - F.col('b.y')) > CONFIG['series_tol'] * F.greatest(F.lit(1.0), F.abs(F.col('b.y'))))
                  | (F.col('a.n_meters') != F.col('b.n_meters')) | (F.col('a.is_masked') != F.col('b.is_masked'))
                  | (F.col('a.is_complete') != F.col('b.is_complete')) | F.col('a.level').isNull() | F.col('b.level').isNull())
n_bad, n_cmp = stage('control_series', lambda: (bad.count(), mine.count()))
checks.require('SERIES_MATCH_NB18', n_bad == 0 and n_cmp > 0, {'rows': n_cmp, 'mismatches': n_bad, 'households': len(panel_sub)},
               rule='Đường Silver → e2 cho lại chuỗi L4 của NB18 (y ≤ 1e-9; đếm và cờ trùng) trên 100 hộ của tập cố định')
'''))

# ---------------------------------------------------------------- 3. scale
CELLS.append(md(r'''
## 3. s48 và ν (mã J1e của NB18) và điều kiện MASE48

- Hộ đủ điều kiện MASE48 khi có y ở ≥ 50% trong 8.832 khe của cửa sổ thang đo, và s48 > 0.
- Hộ không có khe nào có y trong cửa sổ thang đo thì không có ν; GBM không chấm được hộ đó (`no_scale`).

**Kiểm tra `SCALE_MATCH_NB18`:** s48 và các thang đo khác của 100 hộ trùng `dim_series`.
'''))

CELLS.append(code(r'''
SC = ['s48_mae', 's48_mse', 's48_pairs', 'mean_load_scale', 'energy_28d']
scl = stage('scale', lambda: j1e_scale(series_x, S0, S1, CONFIG['scale_min_present_share']).toPandas())
attrs = pd.concat([excl[['unique_id', 'meter_id', 'tariff', 'acorn_grp', 'reason']], panel_sub.assign(reason='IN_PANEL')], ignore_index=True)
dx = attrs.merge(scl, on='unique_id', how='left')
dx['scale_present'] = dx['scale_present'].fillna(0).astype(int)
dx['level'], dx['n_households'] = 4, 1
dx['has_scale'] = dx['mean_load_scale'].notna()
dx['mase_eligible'] = (dx['scale_present'] >= CONFIG['mase_min_scale_share'] * CONFIG['scale_slots']) & dx['s48_mae'].fillna(0).gt(0)
c = dx[dx['reason'] == 'IN_PANEL'].merge(dims[dims['level'] == 4][['unique_id'] + SC], on='unique_id', suffixes=('', '_nb18'))
rels = {k: float((np.abs(c[k] - c[k + '_nb18']) / c[k + '_nb18'].abs().clip(lower=1e-300)).max()) for k in SC}
checks.require('SCALE_MATCH_NB18', len(c) == len(panel_sub) and max(rels.values()) <= CONFIG['dims_rel_tol'] and int(c['scale_present'].min()) > 0,
               {'households': len(c), 'max_rel': rels}, rule='s48, s48_mse, s48_pairs, mean_load_scale, energy_28d của 100 hộ = dim_series (1e-9)')
static = series_static(dx[dx['has_scale']][['unique_id', 'level', 'n_households', 's48_mae', 'mean_load_scale', 'tariff', 'acorn_grp']])
ex = dx[dx['reason'] != 'IN_PANEL']
print('hộ bị loại:', len(ex), '| có ν:', int(ex['has_scale'].sum()), '| đủ điều kiện MASE48:', int(ex['mase_eligible'].sum()))
'''))

# ---------------------------------------------------------------- 4. forecasts + scoring
CELLS.append(md(r'''
## 4. Dự báo GBM_L4 và SN48, rồi chấm

- **GBM_L4:** `dayahead_features` cho 119 origin EVAL, rồi `predict_boosters` với booster `GBM_L4_eval` của NB21; ŷ = max(p, 0)·ν. Hộ không có ν nhận dự báo thiếu.
- **SN48:** `dayahead_baselines` với quy tắc dự phòng R3.
- **Chấm:** `scored_rows` / `aggregate_eval` / `series_metrics` của harness, chỉ các khe có y.

**Kiểm tra:**

- `BOOSTER_IS_EVAL_REFIT`: (a) booster nằm cạnh STORE của NB21; (b) dự báo của 100 hộ trùng dự báo `GBM_L4` EVAL đã lưu của NB21.
- `PANEL_REPRO_SUBSET`: Σsae và Σn của 100 hộ trùng `eval_series` của NB21 (sai số tương đối 1e-6).
'''))

CELLS.append(code(r'''
booster = load_booster(booster_dir)
feat = dayahead_features(spark, series_x, static, E0, E1, CONFIG['input_min_present_share'])
fc_path = scratch / 'fc'
gbm = gbm_store_rows(predict_boosters(feat, {'GBM_L4': BoosterRef(booster)}, GBM_FEATURES, KEEP), run_id)
noscale = list(dx.loc[~dx['has_scale'], 'unique_id'])
miss = (series_x.filter(F.col('unique_id').isin(noscale) & (F.col('ds') > ntz(E0)) & (F.col('ds') <= ntz(E1)))
        .withColumn('origin', F.expr('timestampadd(MINUTE, -30, ds)').cast('date').cast('timestamp_ntz'))
        .select(F.lit(run_id).alias('run_id'), F.lit('dayahead').alias('horizon_type'), F.lit('GBM_L4').alias('model'), F.lit('base').alias('reconciler'),
                F.col('level').cast('tinyint').alias('level'), 'unique_id', 'origin', 'ds',
                (F.expr('timestampdiff(MINUTE, origin, ds)') / 30).cast('smallint').alias('h'), F.lit(None).cast('float').alias('yhat'),
                *[F.lit(None).cast('float').alias(c) for c in ('lo80', 'hi80', 'lo95', 'hi95')], F.lit('no_scale').alias('status')))
sn = dayahead_baselines(series_x, cal, cal_s, run_id, CONFIG['input_min_present_share'], models=('SN48',)).select(*gbm.columns)
stage('forecasts', lambda: gbm.unionByName(miss).unionByName(sn).write.mode('overwrite').parquet(str(fc_path)))
fc = spark.read.parquet(str(fc_path))
fstat = fc.groupBy('model', 'status').agg(F.count('*').alias('rows'), F.countDistinct('unique_id').alias('households')).toPandas()
display(fstat)
n_series_fc = fc.groupBy('model').agg(F.countDistinct('unique_id').alias('n'), F.count('*').alias('rows')).toPandas().set_index('model')
checks.require('FORECASTS_COMPLETE', all(int(n_series_fc.loc[m, 'rows']) == len(dx) * N_O * DA_H for m in ('GBM_L4', 'SN48')),
               n_series_fc.to_dict(), rule='Mọi hộ × origin EVAL × 48 bước có một dòng dự báo (giá trị có thể thiếu)')

# BOOSTER_IS_EVAL_REFIT
stored = (spark.read.parquet(str(store21 / 'forecasts')).filter((F.col('horizon_type') == 'dayahead') & (F.col('model') == 'GBM_L4')
                                                                  & F.col('unique_id').isin(list(panel_sub['unique_id'])))
          .join(cal_s.select('origin'), 'origin').select('unique_id', 'origin', 'h', F.col('yhat').alias('yhat_nb21')).toPandas())
mine_p = fc.filter((F.col('model') == 'GBM_L4') & F.col('unique_id').isin(list(panel_sub['unique_id']))).select('unique_id', 'origin', 'h', 'yhat').toPandas()
jj = mine_p.merge(stored, on=['unique_id', 'origin', 'h'], how='outer')
rel = (np.abs(jj['yhat'].astype(float) - jj['yhat_nb21'].astype(float)) / np.maximum(jj['yhat_nb21'].abs().astype(float), 1e-9)).fillna(np.inf)
bad_share = float((rel > CONFIG['forecast_rel_tol']).mean()) if len(jj) else 1.0
at_nb21 = (store21.parent / 'models' / CONFIG['booster_dir']) == booster_dir and FP['STORE21']['manifest'].get('run_id') == CONFIG['nb21_run_id']
checks.require('BOOSTER_IS_EVAL_REFIT', at_nb21 and len(jj) == len(panel_sub) * N_O * DA_H and bad_share <= CONFIG['forecast_bad_share_max'],
               {'booster_dir': str(booster_dir), 'nb21_run_id': FP['STORE21']['manifest'].get('run_id'), 'booster_sha256': BOOSTER_SHA, 'rows': len(jj),
                'share_rel_gt_tol': bad_share, 'max_rel': float(rel.replace(np.inf, np.nan).max()) if len(jj) else None},
               rule='(a) models/GBM_L4_eval cạnh STORE NB21 (d51c309d…), như NB25 đã nạp; (b) dự báo 100 hộ = GBM_L4 EVAL đã lưu của NB21 (lệch > 1e-5 ở ≤ 1e-4 số dòng)')

rows = scored_rows(fc, series_x, cal, cal_s, ['EVAL'])
ev = aggregate_eval(spark, rows, 'nb36_rows').filter(F.col('h_bucket') == 'all')
dmx = dx.assign(s48_mse=dx['s48_mse'], energy_28d=dx['energy_28d'])
per = stage('score', lambda: series_metrics(ev, dmx))
per = per.merge(dx[['unique_id', 'meter_id', 'reason', 'has_scale', 'scale_present']], on='unique_id', how='left')
n_y = (series_x.filter((F.col('ds') > ntz(E0)) & (F.col('ds') <= ntz(E1)) & F.col('y').isNotNull()).groupBy('unique_id')
       .agg(F.count('*').alias('n_slots_with_y')).toPandas())

# PANEL_REPRO_SUBSET
e21 = pd.read_parquet(store21 / 'eval_series.parquet')
e21 = e21[(e21['model'] == 'GBM_L4') & (e21['window'] == 'EVAL') & (e21['h_bucket'] == 'all') & (e21['level'] == 4)]
pr = per[(per['model'] == 'GBM_L4') & (per['reason'] == 'IN_PANEL')][['unique_id', 'sae', 'n']].merge(
    e21[['unique_id', 'sae', 'n']], on='unique_id', how='left', suffixes=('', '_nb21'))
tot_rel = float(abs(pr['sae'].sum() - pr['sae_nb21'].sum()) / abs(pr['sae_nb21'].sum())) if len(pr) and pr['sae_nb21'].notna().all() else np.inf
hh_rel = float((np.abs(pr['sae'] - pr['sae_nb21']) / pr['sae_nb21'].abs().clip(lower=1e-300)).max()) if len(pr) else np.inf
checks.require('PANEL_REPRO_SUBSET', len(pr) == len(panel_sub) and tot_rel <= CONFIG['repro_rel_tol'] and int(pr['n'].sum()) == int(pr['n_nb21'].sum()),
               {'households': len(pr), 'sum_sae': float(pr['sae'].sum()), 'sum_sae_nb21': float(pr['sae_nb21'].sum()), 'total_rel': tot_rel,
                'max_household_rel': hh_rel, 'sum_n': int(pr['n'].sum()), 'sum_n_nb21': int(pr['n_nb21'].fillna(-1).sum())},
               rule='Σsae của 100 hộ (đường Silver) lệch tương đối ≤ 1e-6 so với eval_series GBM_L4 EVAL của NB21; Σn bằng nhau')
e23 = pd.read_parquet(store23 / 'eval_series.parquet')
e23 = e23[(e23['horizon_type'] == 'dayahead') & (e23['reconciler'] == 'base') & (e23['window'] == 'EVAL') & (e23['h_bucket'] == 'all') & (e23['level'] == 4)]
ps = per[(per['model'] == 'SN48') & (per['reason'] == 'IN_PANEL')][['unique_id', 'sae', 'n']].merge(
    e23[e23['model'] == 'SN48'][['unique_id', 'sae', 'n']], on='unique_id', how='left', suffixes=('', '_nb23'))
sn_rel = float(abs(ps['sae'].sum() - ps['sae_nb23'].sum()) / abs(ps['sae_nb23'].sum())) if len(ps) and ps['sae_nb23'].notna().all() else np.inf
checks.add('SN48_PANEL_MATCH_NB23', len(ps) == len(panel_sub) and sn_rel <= CONFIG['repro_rel_tol'], {'households': len(ps), 'total_rel': sn_rel},
           rule='Phụ: Σsae SN48 của 100 hộ (đường Silver) = eval_series SN48 của STORE23 (1e-6)', blocking=False)
'''))

# ---------------------------------------------------------------- 5. metrics, tests
CELLS.append(md(r'''
## 5. Chỉ số theo hộ, so sánh mô tả và kiểm định H2-ext

- **Bảng hộ:** mã băm, lý do, số khe có y, số khe được chấm, điều kiện MASE48, MAE, nMAE, MASE48 của hai mô hình.
- **Nhóm:**
  - (a) tập cố định, từ STORE23;
  - (b) mọi hộ bị loại;
  - (c) từng lý do có ≥ 30 hộ đủ điều kiện; phần còn lại gộp thành `khác`.
- **H2-ext:** `sign_boot` của NB23, B = 2.000, `default_rng(20131101)`.
'''))

CELLS.append(code(r'''
def wide(model):
    g = per[per['model'] == model].set_index('unique_id')
    return g[['n', 'n_missing_fc', 'n_not_ok', 'sae', 'say', 'mae', 'nmae', 'mase48']].add_suffix('_' + model.lower())


tab = dx[dx['reason'] != 'IN_PANEL'][['unique_id', 'meter_id', 'reason', 'scale_present', 'has_scale', 'mase_eligible', 's48_mae']].set_index('unique_id')
tab = tab.join(n_y.set_index('unique_id')).join(wide('GBM_L4')).join(wide('SN48')).reset_index()
tab['n_slots_with_y'] = tab['n_slots_with_y'].fillna(0).astype(int)
counts = tab[tab['mase_eligible']].groupby('reason').size()
big = [r for r in counts.index if counts[r] >= CONFIG['min_reason_eligible']]
tab['reason_group'] = np.where(tab['reason'].isin(big), tab['reason'], 'khác')
tab['household_hash'] = tab['meter_id'].map(hid)
tab['gbm_status'] = np.where(tab['has_scale'], 'ok', 'no_scale')
pub = tab[['household_hash', 'reason', 'reason_group', 'n_slots_with_y', 'n_gbm_l4', 'n_missing_fc_gbm_l4', 'n_sn48', 'n_missing_fc_sn48',
           'scale_present', 'mase_eligible', 'gbm_status', 'mae_gbm_l4', 'mae_sn48', 'nmae_gbm_l4', 'nmae_sn48', 'mase48_gbm_l4', 'mase48_sn48']]
pub = pub.rename(columns={'n_gbm_l4': 'n_scored_gbm_l4', 'n_sn48': 'n_scored_sn48', 'mase_eligible': 'eligible'})
pub.sort_values('household_hash').to_csv(out / 'tables' / 'NB36_excluded_households.csv', index=False)

panel = e23[e23['model'].isin(['GBM_L4', 'SN48'])].pivot_table(index='unique_id', columns='model', values=['mase48', 'sae', 'say'])
panel.columns = [f'{a}_{b.lower()}' for a, b in panel.columns]
panel = panel.reset_index()


def group_row(name, g, kind):
    e = g[g['mase48_gbm_l4'].notna() & g['mase48_sn48'].notna()]
    return {'group': name, 'kind': kind, 'n_households': len(g), 'n_eligible': len(e),
            'gbm_mase48_median': float(e['mase48_gbm_l4'].median()) if len(e) else np.nan,
            'gbm_mase48_mean': float(e['mase48_gbm_l4'].mean()) if len(e) else np.nan,
            'sn48_mase48_median': float(e['mase48_sn48'].median()) if len(e) else np.nan,
            'sn48_mase48_mean': float(e['mase48_sn48'].mean()) if len(e) else np.nan,
            'gbm_nmae_pooled': float(g['sae_gbm_l4'].sum() / g['say_gbm_l4'].sum()) if g['say_gbm_l4'].sum() > 0 else np.nan,
            'sn48_nmae_pooled': float(g['sae_sn48'].sum() / g['say_sn48'].sum()) if g['say_sn48'].sum() > 0 else np.nan,
            'share_gbm_better': float((e['mase48_gbm_l4'] < e['mase48_sn48']).mean()) if len(e) else np.nan}


grp = [group_row('tap_co_dinh_4367 (STORE23)', panel, 'a'), group_row('ho_bi_loai', tab, 'b')]
grp += [group_row(r, tab[tab['reason_group'] == r], 'c') for r in big + (['khác'] if (tab['reason_group'] == 'khác').any() else [])]
grp = pd.DataFrame(grp)
ref_med = float(grp.loc[grp['kind'] == 'a', 'gbm_mase48_median'].iloc[0])
grp['gbm_median_minus_panel'] = grp['gbm_mase48_median'] - ref_med
grp.to_csv(out / 'tables' / 'NB36_metrics_by_group.csv', index=False)
display(grp.round(4))
SURV = float(grp.loc[grp['kind'] == 'b', 'gbm_median_minus_panel'].iloc[0])


def sign_boot(j, rng, B):
    """NB23 sign_boot: sign test + paired bootstrap of the mean difference (a - b)."""
    d = (j['a'] - j['b']).to_numpy()
    wins, losses = int((d < 0).sum()), int((d > 0).sum())
    p = stats.binomtest(wins, wins + losses, 0.5).pvalue if wins + losses else np.nan
    idx = rng.integers(0, len(d), (B, len(d)))
    bm = d[idx].mean(axis=1)
    return {'series': len(d), 'a_better': wins, 'a_worse': losses, 'share_a_better': wins / max(wins + losses, 1), 'sign_p': p,
            'mean_diff': float(d.mean()), 'boot_lo': float(np.percentile(bm, 2.5)), 'boot_hi': float(np.percentile(bm, 97.5)),
            'mean_a': float(j['a'].mean()), 'mean_b': float(j['b'].mean()), 'median_a': float(j['a'].median()), 'median_b': float(j['b'].median())}


el = tab[tab['mase_eligible']]
pair = pd.DataFrame({'a': el['mase48_gbm_l4'], 'b': el['mase48_sn48']}).dropna()
r = sign_boot(pair, np.random.default_rng(CONFIG['seed']), CONFIG['bootstrap_B'])
H2X = bool(r['sign_p'] < 0.05 and r['a_better'] > r['a_worse'] and r['boot_hi'] < 0)
h2 = pd.DataFrame([{'test': 'H2-ext', 'A': 'GBM_L4', 'B': 'SN48', 'level': 4, 'population': 'ho_bi_loai_du_dieu_kien', **r,
                    'bootstrap_B': CONFIG['bootstrap_B'], 'seed': CONFIG['seed'], 'supported': H2X}])
h2.to_csv(out / 'tables' / 'NB36_h2ext_test.csv', index=False)
display(h2.round(5))
print('H2-ext được ủng hộ:', H2X)
checks.add('NO_TRAINING', True, {'trained_models': 0, 'booster_sha256': BOOSTER_SHA, 'selected_on_excluded': 0},
           rule='Không huấn luyện, không chọn mô hình hay tham số trên các hộ bị loại')
'''))

# ---------------------------------------------------------------- 6. figure
CELLS.append(md(r'''
## 6. Hình `NB36_mase_ecdf.png`

ECDF của MASE48 `GBM_L4` cho tập cố định và cho các hộ bị loại đủ điều kiện. Đường dọc tại 1 là mức của SN48 theo thang đo s48.
'''))

CELLS.append(code(r'''
dec = lambda v, k=2: f'{v:.{k}f}'.replace('.', ',')
fig, ax = plt.subplots(figsize=(7, 3.8))
for vals, lab, col in ((panel['mase48_gbm_l4'].dropna().to_numpy(), f'Tập cố định ({panel["mase48_gbm_l4"].notna().sum()} hộ)', '#2a78d6'),
                       (el['mase48_gbm_l4'].dropna().to_numpy(), f'Hộ bị loại, đủ điều kiện ({el["mase48_gbm_l4"].notna().sum()} hộ)', '#eb6834')):
    v = np.sort(vals)
    ax.step(v, np.arange(1, len(v) + 1) / max(len(v), 1), where='post', color=col, lw=2, label=lab)
ax.axvline(1, color='#6e7781', lw=1, ls='--')
hi = np.nanpercentile(np.concatenate([panel['mase48_gbm_l4'].dropna(), el['mase48_gbm_l4'].dropna()]), 99) if len(el) else 2
ax.set_xlim(0, max(1.2, float(hi)))
ax.set_xlabel('MASE48 của GBM_L4 (EVAL)')
ax.set_ylabel('Tỷ lệ hộ tích lũy')
ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f'{v:g}'.replace('.', ',')))
ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f'{v:g}'.replace('.', ',')))
ax.legend(loc='lower right', fontsize=8.5)
fig.tight_layout()
fig.savefig(out / 'figures' / 'NB36_mase_ecdf.png', dpi=300, bbox_inches='tight'); plt.show(); plt.close(fig)
'''))

# ---------------------------------------------------------------- 7. package
CELLS.append(md(r'''
## 7. `PRIVACY`, `runs.parquet`, `summary.json`, README và bảng check

Câu kết luận là một trong hai câu đã chốt ở mục 7 của P8.
'''))

CELLS.append(code(r'''
spark.stop()
shutil.rmtree(scratch, ignore_errors=True)
pat = re.compile(r'MAC\d{6}')
leaks = []
for f in sorted((out / 'tables').glob('*.csv')):
    text = f.read_text(encoding='utf-8')
    head = text.split('\n', 1)[0].split(',')
    if pat.search(text) or 'ds' in head or 'meter_id' in head:
        leaks.append(f.name)
END_UTC, WALL = utc_now(), time.perf_counter() - T0
pc = lambda v: dec(100 * v, 1)
if H2X:
    conclusion = (f"Trên {r['series']} hộ bị loại khỏi tập hộ cố định, GBM toàn cục vẫn tốt hơn SN48 ở {pc(r['share_a_better'])}% số hộ "
                  f"(chênh lệch MASE48 {dec(r['mean_diff'], 4)}, khoảng tin cậy 95% [{dec(r['boot_lo'], 4)}; {dec(r['boot_hi'], 4)}]). "
                  f"Trung vị MASE48 của nhóm này {'cao' if SURV >= 0 else 'thấp'} hơn tập cố định {dec(abs(SURV), 3)}, cho thấy mức độ lạc quan "
                  f"của kết quả cấp hộ do thiên lệch sống sót.")
else:
    conclusion = (f"Trên các hộ bị loại, lợi thế của GBM toàn cục không được xác nhận ({r['a_better']}/{r['a_better'] + r['a_worse']} hộ GBM tốt hơn, "
                  f"p = {dec(r['sign_p'], 4)}, chênh lệch MASE48 {dec(r['mean_diff'], 4)}, khoảng tin cậy 95% [{dec(r['boot_lo'], 4)}; {dec(r['boot_hi'], 4)}]); "
                  "kết luận H2 chỉ áp dụng cho các hộ có dữ liệu gần đầy đủ.")
summary = {
    'run_id': run_id, 'notebook': NOTEBOOK, 'fixture': FIXTURE, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
    'build_commit': CONFIG['build_commit'], 'start_utc': T0_UTC, 'end_utc': END_UTC, 'wall_s': round(WALL, 1),
    'excluded_households': int(len(tab)), 'excluded_with_scale': int(tab['has_scale'].sum()), 'excluded_eligible': int(tab['mase_eligible'].sum()),
    'by_reason': tab['reason'].value_counts().to_dict(), 'reason_groups_reported': big, 'h2ext': jsonable(r), 'h2ext_supported': H2X,
    'survivorship_median_delta': SURV, 'groups': jsonable(grp.to_dict('records')), 'booster_sha256': BOOSTER_SHA, 'conclusion': conclusion,
    'stages': STAGE_LOG}
(out / 'summary.json').write_text(json.dumps(jsonable(summary), ensure_ascii=False, indent=2), encoding='utf-8')
readme = f"""# {run_id} — NB36, GBM_L4 và SN48 trên các hộ bị loại khỏi tập hộ cố định (P8, D27){' — FIXTURE (dữ liệu giả)' if FIXTURE else ''}

{conclusion}

Tập đánh giá: {len(tab)} hộ bị loại có dữ liệu trong EVAL ({tab['reason'].value_counts().to_dict()}); {int(tab['mase_eligible'].sum())} hộ đủ điều kiện MASE48, {int((~tab['has_scale']).sum())} hộ không có ν (GBM thiếu, được đếm). Chuỗi dựng lại từ Silver bằng e2 của NB25b (NB18 J1a); 100 hộ của tập cố định đi cùng đường và tái lập NB18/NB21. Booster `GBM_L4_eval` của NB21 (sha256 {BOOSTER_SHA[:16]}…). Đầu ra chỉ có chỉ số theo hộ với mã băm.
"""
(out / 'README.md').write_text(readme, encoding='utf-8')
checks.require('PRIVACY', not leaks and not pat.search((out / 'README.md').read_text(encoding='utf-8'))
               and not pat.search((out / 'summary.json').read_text(encoding='utf-8')),
               {'files_with_ids_or_slots': leaks}, rule='Không meter_id thô, không cột ds trong bảng; chỉ chỉ số theo hộ với mã băm')
runs = pd.DataFrame([run_row(run_id, NOTEBOOK, s['job'], CONFIG, ENV, s['start_utc'], s['end_utc'], s['wall_s']) for s in STAGE_LOG]
                    + [run_row(run_id, NOTEBOOK, 'total', CONFIG, ENV, T0_UTC, END_UTC, WALL, {'query_seconds': query_seconds})])
runs.to_parquet(out / 'runs.parquet', index=False)
ct = checks.table()
summary['checks'] = ct['status'].value_counts().to_dict()
summary['blocking_failures'] = checks.blocking_failures()
summary['nonblocking_failures'] = ct[(ct['status'] == 'FAIL') & ~ct['blocking']]['name'].tolist()
(out / 'summary.json').write_text(json.dumps(jsonable(summary), ensure_ascii=False, indent=2), encoding='utf-8')
archive = out.with_name(run_id + '_EVIDENCE.zip')
with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as z:
    for f in sorted(out.rglob('*')):
        rel_ = f.relative_to(out)
        if f.is_file() and rel_.parts[0] != 'eventlog':
            z.write(f, f'{run_id}/{rel_.as_posix()}')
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
    cell['id'] = f'nb36-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol', PROTOCOL_COMMIT, '| build', BUILD_COMMIT)
