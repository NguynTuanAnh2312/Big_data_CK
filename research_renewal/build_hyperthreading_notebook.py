"""Build 33_hyperthreading_pinning_cpu.ipynb: protocol P5 (decision D24), CPU pinning test of the hyper-threading explanation.

Four pinned configurations (A local[1] on one logical CPU, B local[2] on two physical cores, C local[2] on the two siblings of
one core, D local[4] on all four) x two workloads: W1 = the NB25b E2 step (Silver -> L4 grid) on 25% of the meters, W2 = the
NB25 J2 job (AutoETS_ZZA on the 100 aggregates at 27/02/2014). Every measurement is a fresh `taskset -c` process.
The job file = v2_harness + NB25 JOB_CODE (verbatim) + NB25b job body (verbatim evidence file) + the NB33 runner.
"""

import ast
import hashlib
import json
import pprint
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '33_hyperthreading_pinning_cpu.ipynb'
HARNESS = (HERE / 'v2_harness.py').read_text(encoding='utf-8')
COMMON = (HERE / 'nb29_common.py').read_text(encoding='utf-8')
PROTOCOL_TAG = 'v2-ext-protocol'
TAGGED_FILES = ['00_README_QUY_UOC_CHUNG.md', 'P5_NB33_sieu_phan_luong.md']
LATER_FILES = ['P5_NB33_CACH_HIEU.md', 'AMENDMENTS.md']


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
    """A module-level string constant of a builder, read with ast (the builder itself is not executed)."""
    tree = ast.parse(path.read_text(encoding='utf-8'))
    for node in tree.body:
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name) and node.targets[0].id == name:
            return node.value.value
    raise KeyError(name)


# NB25b job: the evidence file that ran (= committed builder JOB_CODE + RUNNER); its __main__ block is dropped.
NB25B_RUN = 'V2_25B_ETL_20261112T082157Z'
NB25B_TEXT = (HERE / NB25B_RUN / 'dataproc' / 'nb25b_etl_job.py').read_text(encoding='utf-8')
assert NB25B_TEXT == assigned_string(HERE / 'build_etl_throughput_notebook.py', 'JOB_CODE') + assigned_string(HERE / 'build_etl_throughput_notebook.py', 'RUNNER')
NB25B_SHA = hashlib.sha256(NB25B_TEXT.encode('utf-8')).hexdigest()
NB25B_BODY = NB25B_TEXT.split("\n\nif __name__ == '__main__':")[0]
assert 'def e2(spark, J, w, t):' in NB25B_BODY and 'def fingerprint(df):' in NB25B_BODY
# NB25 job code (committed builder, unchanged).
NB25_RUN = 'V2_25_SCALING_20261112T041015Z'
NB25_JOB = assigned_string(HERE / 'build_scaling_notebook.py', 'JOB_CODE')
NB25_JOB_SHA = hashlib.sha256(NB25_JOB.encode('utf-8')).hexdigest()
assert 'def j2_local(spark, J, work):' in NB25_JOB
_c25 = json.loads((HERE / NB25_RUN / 'config.json').read_text(encoding='utf-8'))
_c25b = json.loads((HERE / NB25B_RUN / 'config.json').read_text(encoding='utf-8'))
assert _c25['origin'] == '2014-02-27' and _c25['local_history_days'] == 57 and _c25['local_models'] == ['AutoETS_ZZA']
assert _c25b['max_fill_gap'] == 2 and _c25b['e23_shuffle_partitions'] == 64

P5_FROZEN = {
    'configs': {'A': {'master': 'local[1]', 'cpus': 'P0[0]'}, 'B': {'master': 'local[2]', 'cpus': 'P0[0]+P1[0]'},
                'C': {'master': 'local[2]', 'cpus': 'P0[0]+P0[1]'}, 'D': {'master': 'local[4]', 'cpus': 'all'}},
    'config_order': ['A', 'B', 'C', 'D'], 'warmup': 1, 'reps': 5, 'workloads': ['W1', 'W2'],
    'w1_seed': 20131101, 'w1_bucket': 0, 'w1_buckets': 4, 'max_fill_gap': 2, 'e23_shuffle_partitions': 64,
    'w2_origin': '2014-02-27', 'local_history_days': 57, 'local_models': ['AutoETS_ZZA'], 'input_min_present_share': 0.95,
    'w2_partitions': 8, 'expected_agg_series': 100, 'ht_w1_c_min': 1.15, 'freq_boost_max': 0.10, 'w2_tol': 1e-9,
    'expected_physical': 2, 'expected_logical': 4, 'session_budget_h': 11.0, 'protocol_tag': PROTOCOL_TAG,
}
SILVER_SHA = '25bf7c8dc55a1b85e25f7a4098afb3d24c277141a5e05bfdce13433fb68d3566'
DATA_SHA = '196a0b014bbbad8b092f115a30100962be8e34028c063bf7d26b3a3d7f958ac5'

# The process-side runner: one workload, one SparkSession, timings with absolute start/end for the sampler.
RUNNER33 = r'''

# =============================================================================== NB33 runner (protocol P5, D24)
def nb33_session(J, C, conf):
    from pyspark.sql import SparkSession
    b = SparkSession.builder.master(C['master']).appName(C['name'])
    for k, v in {**conf, **J['extra_conf'], 'spark.local.dir': C['local_dir'], 'spark.eventLog.dir': C['eventlog_uri']}.items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel('ERROR')
    return spark


def nb33_w1(J, C, res):
    """W1 = NB25b e2() on the 25% subset; then (untimed) the L4 rows in E3 form and the NB25b fingerprint."""
    spark = nb33_session(J, C, J['w1_conf'])
    try:
        res['boot_s'] = time.perf_counter() - res['_t0']
        res['default_parallelism'] = spark.sparkContext.defaultParallelism
        t, w = {}, C['work']
        a0 = time.time()
        res['n_slots'] = e2(spark, J['w1'], w, t)
        a1 = time.time()
        res.update(stages=t, wall_s=t['E2_l4_grid_fill'], window=[a0, a1])
        l4 = spark.read.parquet(w + '/l4')
        bottom = (l4.select(F.col('l4_id').alias('unique_id'), F.lit(4).cast('tinyint').alias('level'), 'ds', 'y',
                            F.col('y').isNotNull().cast('int').alias('n_meters'), F.lit(1).alias('n_expected'), 'is_masked')
                  .withColumn('is_complete', (F.col('n_meters') == F.col('n_expected')) & ~F.col('is_masked'))
                  .withColumn('y', F.when(F.col('is_masked'), F.lit(None)).otherwise(F.col('y'))))
        res['fingerprint'] = fingerprint(bottom).get('4')
    finally:
        spark.stop()


def nb33_w2(J, C, res):
    """W2 = NB25 j2_local(); the forecasts are left in <work>/local for the notebook to compare."""
    spark = nb33_session(J, C, J['w2_conf'])
    try:
        res['boot_s'] = time.perf_counter() - res['_t0']
        res['default_parallelism'] = spark.sparkContext.defaultParallelism
        a0 = time.time()
        info = j2_local(spark, J['w2'], C['work'])
        a1 = time.time()
        res.update(stages=info.pop('times'), info=info, window=[a0, a1])
        res['wall_s'] = res['stages']['S_local_fit']
    finally:
        spark.stop()


if __name__ == '__main__':
    J = json.loads(Path(sys.argv[1]).read_text(encoding='utf-8'))
    C = J['run']
    res = {'config': C, 'error': None, 'pid': os.getpid(), '_t0': time.perf_counter()}
    try:
        res['affinity_self'] = sorted(os.sched_getaffinity(0)) if hasattr(os, 'sched_getaffinity') else None
        {'W1': nb33_w1, 'W2': nb33_w2}[C['workload']](J, C, res)
    except Exception:
        res['error'] = traceback.format_exc()[-4000:]
    res['total_s'] = time.perf_counter() - res.pop('_t0')
    Path(C['result']).write_text(json.dumps(res, default=str, indent=1), encoding='utf-8')
    print('done', C['name'], 'error' if res['error'] else 'ok', round(res['total_s'], 1), 's')
'''
JOB33 = (HARNESS + '\n# =============================================================================== NB25 JOB_CODE (verbatim, sha256 '
         + NB25_JOB_SHA + ')\n' + NB25_JOB + '\n# =============================================================================== NB25b job '
         + NB25B_RUN + ' (verbatim, sha256 ' + NB25B_SHA + ', __main__ removed)\n' + NB25B_BODY + RUNNER33)
JOB33_SHA = hashlib.sha256(JOB33.encode('utf-8')).hexdigest()


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


CELLS = []
CELLS.append(md(r'''
# NB33 — Kiểm tra giả thuyết siêu phân luồng bằng ghim CPU (P5, quyết định D24)

ETL tăng tốc 2,20 lần trên `local[4]` dù máy chỉ có 2 lõi vật lý, nên Karp–Flatt theo lõi vật lý bị âm. Báo cáo hiện nêu siêu phân luồng là giả thuyết. Notebook ghim Spark vào những CPU logic cụ thể để tách ảnh hưởng của luồng thứ hai trên cùng một lõi vật lý.

| Mã | Spark | CPU logic được phép |
|---|---|---|
| A | local[1] | 1 CPU của P0 |
| B | local[2] | 1 CPU của P0 + 1 CPU của P1 |
| C | local[2] | 2 CPU anh em của P0 |
| D | local[4] | cả 4 CPU |

**Hai tải:**

- **W1 (nặng vào ra):** bước E2 của NB25b (Silver → lưới L4) trên 25% công tơ.
- **W2 (nặng tính toán):** J2 của NB25 (AutoETS_ZZA cho 100 chuỗi tổng tại 27/02/2014).

Mỗi lần đo là một tiến trình mới `taskset -c … python nb33_job.py`. Mỗi (cấu hình, tải) có 1 lượt khởi động bị bỏ và 5 lần đo, theo thứ tự xoay vòng A, B, C, D, D, C, B, A, … Mã job là mã của NB25 và NB25b, chép nguyên văn.

**H-HT** được ủng hộ khi cả ba điều sau đúng:

1. W1: T(A)/T(C) ≥ 1,15.
2. W2: T(A)/T(B) > T(A)/T(C).
3. W1: T(A)/T(D) > T(A)/T(B).

Giao thức nằm ở `protocol_ext/P5_NB33_sieu_phan_luong.md`; các cách hiểu đã chốt ở `protocol_ext/P5_NB33_CACH_HIEU.md`.

### Chạy trên Kaggle

1. **Chạy thử FIXTURE trước:** đặt `FIXTURE = True` rồi *Run All*. Ô này chạy trên dữ liệu và topo giả, không có `taskset`, nên chỉ kiểm tra đường ống, không phải phép đo.
2. **Lượt thật:** giữ `FIXTURE = False`, gắn input DATA NB01 (Silver) và `v2-hierarchy-data`. Chỉ cần CPU, máy 2 lõi vật lý / 4 CPU logic. Không chạy gì khác trong phiên. Thời gian dự kiến 2,5–3 giờ.
'''))

CELLS.append(code(r'''
import importlib.util, subprocess, sys
for package, spec in [('pyspark', 'pyspark==4.0.4'), ('pyarrow', 'pyarrow'), ('pandas', 'pandas'), ('scipy', 'scipy'),
                      ('matplotlib', 'matplotlib'), ('IPython', 'IPython'), ('psutil', 'psutil'), ('statsforecast', 'statsforecast')]:
    if importlib.util.find_spec(package) is None:
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', '-q', spec])
print('Python', sys.version)
'''))

CELLS.append(md(r'''
## Cấu hình

Mọi tham số của P5 nằm trong `P5_FROZEN`, nhúng lúc dựng notebook. Ở lượt thật, notebook dừng nếu `CONFIG` khác `P5_FROZEN`.
'''))

CELLS.append(code('''
CONFIG = {
    'input_root': '/kaggle/input',
    'output_root': '/kaggle/working',
    'scratch_root': '/tmp',
    'silver_root': '', 'data_root': '',                # trống: tìm theo hash manifest
    'verify_input_hashes': True,
    'silver_manifest_sha256': %r,
    'expected_data_manifest_sha256': %r,
    'expected_series': 4467,
    'expected_households': 4367,
%s
    'driver_memory': '10g',
    'run_timeout_s': 3600,
    'fixture_topology': None,
    'protocol_tag': %r,
    'protocol_commit': %r,
    'protocol_tag_time': %r,
    'protocol_files_sha256': %s,
    'build_commit': %r,
    'harness_sha256': %r,
    'common_sha256': %r,
    'job_sha256': %r,
    'nb25_job_sha256': %r,
    'nb25b_job_sha256': %r,
    'fixture': False,
}
P5_FROZEN = %s
JOB33 = %r
''' % (SILVER_SHA, DATA_SHA, '\n'.join(f'    {k!r}: {v!r},' for k, v in P5_FROZEN.items() if k != 'protocol_tag'),
       PROTOCOL_TAG, PROTOCOL_COMMIT, TAG_TIME, pprint.pformat(PROTOCOL_SHA, width=110), BUILD_COMMIT, HARNESS_SHA256, COMMON_SHA256,
       JOB33_SHA, NB25_JOB_SHA, NB25B_SHA, pprint.pformat(P5_FROZEN, width=110, sort_dicts=False, compact=True), JOB33)))

CELLS.append(md(r'''
## Harness dùng chung (`v2_harness.py`) và hàm chung NB29–NB36 (`nb29_common.py`), nguyên văn

Job đo (`JOB33`, in ở ô trên) cũng chứa harness. Notebook nạp thêm phần NB25b của job vào không gian tên `ETL_NS`, để dùng cùng hàm `fingerprint`.
'''))
CELLS.append(code(HARNESS))
CELLS.append(code(COMMON))

# ---------------------------------------------------------------- FIXTURE
CELLS.append(md(r'''
## FIXTURE — kiểm thử đường ống trên dữ liệu và topo giả

Đặt `FIXTURE = True` rồi chọn *Run All*. Ô này sinh hai input giả cùng định dạng thật:

- **Silver giả:** 40 công tơ từ 01/01 đến 28/02/2014, có khe thiếu.
- **DATA giả:** L0–L4. L4 được dựng bằng pandas theo quy tắc E2 (điền tối đa 2 khe, che ngày 19/01/2014).

Topo giả là {P0: 0, 1; P1: 2, 3}. Notebook chạy không có `taskset`, mỗi cấu hình 2 lần đo. Các check affinity, topo và perf ghi SKIP. Ô này không đọc dữ liệu thật.
'''))

CELLS.append(code(r'''
FIXTURE = False
FIXTURE_ROOT = '/tmp/nb33_fixture'


def make_fixture_33(root):
    """Synthetic NB01 Silver and NB18 DATA (L0-L4) consistent with the E2 rules. Nothing real is read."""
    import shutil
    root = Path(root)
    shutil.rmtree(root, ignore_errors=True)
    rng = np.random.default_rng(3301)
    h0, h1 = pd.Timestamp('2014-01-01 00:30'), pd.Timestamp('2014-02-28 00:00')
    grid = pd.date_range(h0, h1, freq='30min')
    mask = (grid > pd.Timestamp('2014-01-19')) & (grid <= pd.Timestamp('2014-01-20'))
    hour = (grid - pd.Timedelta(minutes=30)).hour.to_numpy()
    shape = 0.15 + 0.45 * np.exp(-((hour - 19) / 2.5) ** 2)
    hh_rows, sil, l4 = [], [], {}
    for t in ('Std', 'ToU'):
        for a in ('Affluent', 'Adversity'):
            for f in range(2):
                for i in range(5):
                    mid = f'MAC9{len(hh_rows):05d}'
                    fid = f'{t}/{a}/F{f:03d}'
                    hh_rows.append({'meter_id': mid, 'tariff': t, 'acorn_grp': a, 'feeder_idx': f, 'feeder_id': fid, 'l1_id': f'Total/{t}',
                                    'l2_id': f'Total/{t}/{a}', 'l3_id': f'Total/{fid}', 'l4_id': f'Total/{fid}/{mid}', 'seed_main': 20131101})
                    y = (0.4 + rng.random()) * shape * rng.lognormal(0, 0.4, len(grid))
                    obs = rng.random(len(grid)) > 0.03
                    if i == 0:
                        obs[: 48 * (5 + len(hh_rows) % 7)] = False                   # late start
                    if i == 1:
                        obs[1000:1010] = False                                         # a gap longer than the fill limit
                    sil.append(pd.DataFrame({'meter_id': mid, 'source_timestamp': grid[obs], 'energy_kwh': y[obs], 'tariff': t}))
                    s = pd.Series(np.where(obs & ~mask, y, np.nan), index=grid).ffill(limit=2)
                    s[mask] = np.nan
                    l4[f'Total/{fid}/{mid}'] = s.to_numpy()
    hh = pd.DataFrame(hh_rows)
    silver = pd.concat(sil, ignore_index=True)
    silver['source_timestamp'] = silver['source_timestamp'].astype('datetime64[us]')
    silver['raw_multiplicity'] = 1
    silver['year_month'] = silver['source_timestamp'].dt.strftime('%Y-%m')
    sd = root / 'input' / 'nb01' / 'DATA'
    (sd / 'silver').mkdir(parents=True)
    silver.to_parquet(sd / 'silver', partition_cols=['year_month'], index=False)
    sman = write_manifest(sd, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', {'run_id': 'RENEWAL_01_FIXTURE', 'fixture': True})

    d = root / 'input' / 'v2-hierarchy-data-fixture' / 'DATA'
    groups = {'Total': list(hh['l4_id'])}
    for col in ('l1_id', 'l2_id', 'l3_id'):
        for k, g in hh.groupby(col):
            groups[k] = list(g['l4_id'])
    level_of = {'Total': 0, **{k: 1 for k in hh['l1_id']}, **{k: 2 for k in hh['l2_id']}, **{k: 3 for k in hh['l3_id']}}
    for lvl in range(5):
        p = d / 'series_all_levels' / f'level={lvl}'
        p.mkdir(parents=True)
        parts = []
        if lvl == 4:
            for k, y in l4.items():
                nm = (~np.isnan(y)).astype('int32')
                parts.append(pd.DataFrame({'unique_id': k, 'ds': grid.astype('datetime64[us]'), 'y': y, 'n_meters': nm, 'n_expected': np.int32(1),
                                           'is_masked': mask, 'is_complete': (nm == 1) & ~mask}))
        else:
            for k, l in level_of.items():
                if l != lvl:
                    continue
                Y = np.vstack([l4[m] for m in groups[k]])
                nm = (~np.isnan(Y)).sum(0).astype('int32')
                y = np.where(nm > 0, np.nansum(Y, 0), np.nan)
                y[mask] = np.nan
                parts.append(pd.DataFrame({'unique_id': k, 'ds': grid.astype('datetime64[us]'), 'y': y, 'n_meters': nm,
                                           'n_expected': np.int32(len(groups[k])), 'is_masked': mask,
                                           'is_complete': (nm == len(groups[k])) & ~mask}))
        pd.concat(parts).to_parquet(p / 'part-0.parquet', index=False)
    dim = [{'unique_id': k, 'level': l, 'n_households': len(groups[k])} for k, l in level_of.items()]
    dim += [{'unique_id': k, 'level': 4, 'n_households': 1} for k in hh['l4_id']]
    pd.DataFrame(dim).to_parquet(d / 'dim_series.parquet', index=False)
    hh.to_parquet(d / 'dim_household.parquet', index=False)
    dman = write_manifest(d, 'DATA_MANIFEST.json', 'data_files_manifest_sha256',
                          {'run_id': 'V2_18_FIXTURE', 'fixture': True, 'history': [str(h0)[:16], str(h1)[:16]]})
    return {'silver': sman['data_files_manifest_sha256'], 'data': dman['data_files_manifest_sha256'], 'series': len(dim), 'households': len(hh),
            'agg_series': len(level_of)}


if FIXTURE:
    fx = make_fixture_33(FIXTURE_ROOT)
    print('FIXTURE:', fx)
    CONFIG.update({'input_root': FIXTURE_ROOT + '/input', 'output_root': FIXTURE_ROOT + '/working', 'scratch_root': FIXTURE_ROOT + '/scratch',
                   'silver_manifest_sha256': fx['silver'], 'expected_data_manifest_sha256': fx['data'], 'expected_series': fx['series'],
                   'expected_households': fx['households'], 'expected_agg_series': fx['agg_series'], 'reps': 2,
                   'driver_memory': '2g', 'e23_shuffle_partitions': 4, 'fixture_topology': {'P0': [0, 1], 'P1': [2, 3]}, 'fixture': True})
'''))

# ---------------------------------------------------------------- setup
CELLS.append(md(r'''
## Khởi tạo: cấu hình, môi trường, tag, đầu vào, topo
'''))

CELLS.append(code(r'''
from datetime import datetime, timezone
import shutil, time, zipfile
import matplotlib
import matplotlib.pyplot as plt
import psutil
from IPython.display import display
from pyspark.sql import SparkSession

NOTEBOOK = '33_hyperthreading_pinning_cpu.ipynb'
T0, T0_UTC = time.perf_counter(), utc_now()
run_id = 'V2_33_HTPIN_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
out = Path(CONFIG['output_root']) / run_id
for d in [out / 'tables', out / 'figures', out / 'eventlog', out / 'logs']:
    d.mkdir(parents=True, exist_ok=True)
scratch = Path(CONFIG['scratch_root']) / (run_id + '_scratch')
scratch.mkdir(parents=True, exist_ok=True)
checks, STAGE_LOG = Checks(out), []
ENV = env_info()
print('run_id:', run_id, '| FIXTURE:', FIXTURE)
print('CONFIG =', json.dumps(jsonable(CONFIG), ensure_ascii=False, indent=1))
print('ENV =', json.dumps(ENV, ensure_ascii=False, indent=1))

PROTO = assert_protocol_tag(CONFIG, CONFIG['input_root'])
checks.add('PROTOCOL_TAG', True, PROTO, rule='Tag v2-ext-protocol phải tồn tại (commit nhúng lúc dựng); TAG_TIME.txt đính kèm phải trùng commit')
dev = config_deviations(CONFIG, P5_FROZEN)
if FIXTURE:
    checks.add('CONFIG_MATCHES_PROTOCOL', True, {'fixture_overrides': sorted(dev)}, rule='Lượt thật: CONFIG trùng P5_FROZEN', skip=True)
else:
    checks.require('CONFIG_MATCHES_PROTOCOL', not dev, dev or 'trùng mọi khóa', rule='Không đổi tham số, ngưỡng, seed, cấu hình đã ghi trong P5')
job_sha = hashlib.sha256(JOB33.encode('utf-8')).hexdigest()
checks.require('JOB_CODE_INTACT', job_sha == CONFIG['job_sha256'], job_sha, rule='Job đo = harness + NB25 JOB_CODE + NB25b job (nguyên văn) + runner, đúng sha256 lúc dựng')

IR = Path(CONFIG['input_root'])
if CONFIG['silver_root']:
    silver_path = Path(CONFIG['silver_root'])
else:
    hits = find_manifests(IR, 'DATA_MANIFEST.json', lambda v: v.get('data_files_manifest_sha256') == CONFIG['silver_manifest_sha256'], 'silver')
    hits = sorted(hits, key=lambda h: (len(str(h)), str(h)))
    checks.require('INPUT_SILVER_FOUND', len(hits) >= 1, {'chosen': str(hits[0]) if hits else None, 'duplicates_same_hash': [str(h) for h in hits[1:]]},
                   rule='Ít nhất một DATA NB01 có hash manifest đã chốt; nhiều bản cùng hash thì lấy đường dẫn ngắn nhất')
    silver_path = hits[0] / 'silver'
DATA_HASH = CONFIG['expected_data_manifest_sha256']
if CONFIG['data_root']:
    data_root = Path(CONFIG['data_root'])
else:
    hits = find_manifests(IR, 'DATA_MANIFEST.json', lambda v: v.get('data_files_manifest_sha256') == DATA_HASH, 'series_all_levels')
    hits = sorted(hits, key=lambda h: (len(str(h)), str(h)))
    checks.require('INPUT_DATA_FOUND', len(hits) >= 1, {'chosen': str(hits[0]) if hits else None, 'duplicates_same_hash': [str(h) for h in hits[1:]]},
                   rule='Ít nhất một DATA NB18 có hash manifest đã chốt; nhiều bản cùng hash thì lấy đường dẫn ngắn nhất')
    data_root = hits[0]
dman, d_fp = verify_manifest(data_root, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', DATA_HASH, deep=CONFIG['verify_input_hashes'])
checks.require('INPUT_DATA_INTACT', d_fp['hash_ok'] and (d_fp['files_ok'] or not CONFIG['verify_input_hashes']), d_fp,
               rule='DATA NB18: hash manifest và sha256 từng tệp')
checks.require('INPUT_FIXTURE_MATCH', bool(dman.get('fixture')) == bool(FIXTURE), {'data_fixture': dman.get('fixture'), 'notebook_fixture': FIXTURE},
               rule='Lượt thật không được dùng DATA FIXTURE')
INPUTS = {'silver': {'path': str(silver_path), 'data_files_manifest_sha256': CONFIG['silver_manifest_sha256']},
          'data': {'path': str(data_root), **d_fp}, 'protocol': PROTO, 'harness_sha256': CONFIG['harness_sha256'],
          'common_sha256': CONFIG['common_sha256'], 'job_sha256': job_sha, 'fixture': FIXTURE}
(out / 'inputs.json').write_text(json.dumps(jsonable(INPUTS), ensure_ascii=False, indent=2), encoding='utf-8')


def parse_cpulist(text):
    cpus = set()
    for part in text.strip().split(','):
        if '-' in part:
            a, b = part.split('-')
            cpus.update(range(int(a), int(b) + 1))
        elif part:
            cpus.add(int(part))
    return sorted(cpus)


def read_topology():
    """Physical cores as groups of hyper-thread siblings, from sysfs; lscpu -e is recorded alongside."""
    allowed = sorted(os.sched_getaffinity(0)) if hasattr(os, 'sched_getaffinity') else list(range(os.cpu_count()))
    rows = []
    for c in allowed:
        base = Path(f'/sys/devices/system/cpu/cpu{c}/topology')
        rows.append({'cpu': c, 'core_id': int((base / 'core_id').read_text()), 'package_id': int((base / 'physical_package_id').read_text()),
                     'thread_siblings': ','.join(map(str, parse_cpulist((base / 'thread_siblings_list').read_text())))})
    return pd.DataFrame(rows)


try:
    LSCPU = subprocess.run(['lscpu', '-e'], capture_output=True, text=True, timeout=30).stdout
except Exception as error:
    LSCPU = f'unavailable ({type(error).__name__})'
if CONFIG['fixture_topology']:
    topo = pd.DataFrame([{'cpu': c, 'core_id': i, 'package_id': 0, 'thread_siblings': ','.join(map(str, cs))}
                         for i, (k, cs) in enumerate(CONFIG['fixture_topology'].items()) for c in cs])
else:
    topo = read_topology()
cores = sorted({tuple(int(x) for x in s.split(',')) for s in topo['thread_siblings']}, key=min)
topo.to_csv(out / 'tables' / 'NB33_topology.csv', index=False)
(out / 'tables' / 'NB33_lscpu.txt').write_text(LSCPU, encoding='utf-8')
display(topo)
print(LSCPU)
topo_ok = len(cores) == CONFIG['expected_physical'] and len(topo) == CONFIG['expected_logical'] and all(len(c) == 2 for c in cores)
checks.add('TOPOLOGY_2_PHYSICAL_4_LOGICAL', topo_ok, {'physical_cores': [list(c) for c in cores], 'logical': len(topo)},
           rule='Đúng 2 lõi vật lý, mỗi lõi 2 CPU logic; nếu khác thì dừng (B/C phải định nghĩa lại trong AMENDMENTS.md)', skip=FIXTURE)
if not topo_ok:
    raise RuntimeError(f'Topo không phải 2 lõi vật lý / 4 CPU logic: {cores}. Dừng trước khi đo (P5 mục 5).')
P0, P1 = cores
CPUSETS = {'A': [P0[0]], 'B': [P0[0], P1[0]], 'C': [P0[0], P0[1]], 'D': sorted(P0 + P1)}
PHYS_OF = {k: len({next(i for i, c in enumerate(cores) if x in c) for x in v}) for k, v in CPUSETS.items()}
MASTER = {k: v['master'] for k, v in CONFIG['configs'].items()}
TASKSET = shutil.which('taskset')
checks.add('TASKSET_AVAILABLE', bool(TASKSET), TASKSET, rule='Cần taskset để ghim CPU', skip=FIXTURE)
if not FIXTURE and not TASKSET:
    raise RuntimeError('taskset không có trên máy; không ghim được CPU.')
print('CPUSETS:', CPUSETS, '| lõi vật lý:', PHYS_OF)
figure_style(plt)
'''))

# ---------------------------------------------------------------- prep
CELLS.append(md(r'''
## 1. Chuẩn bị (không đo giờ)

Phần này chạy trên Spark của notebook. Spark của notebook được tắt trước khi đo.

- Tập 25% công tơ: `pmod(xxhash64(meter_id, 20131101), 4) = 0`.
- Khe bị che và khoảng lịch sử lấy từ DATA NB18.
- Dấu vân tay L4 NB18 của cùng tập hộ, tính bằng hàm `fingerprint` của NB25b.
- Số chuỗi L0–L3 cho W2.
- Viết job đo ra đĩa và tạo thư mục làm việc của W1, trong đó `silver` trỏ tới Silver NB01.
'''))

CELLS.append(code(r'''
t0, s0 = time.perf_counter(), utc_now()
ETL_NS = {}
exec(JOB33.split('# =============================================================================== NB25b job ')[1].split('\n', 1)[1].split(
    '# =============================================================================== NB33 runner')[0], ETL_NS)
spark = (SparkSession.builder.master('local[4]').appName('NB33_prep').config('spark.driver.memory', CONFIG['driver_memory'])
         .config('spark.sql.session.timeZone', 'UTC').config('spark.sql.sources.partitionColumnTypeInference.enabled', 'false')
         .config('spark.local.dir', str(scratch / 'spark_prep')).getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
dims = pd.read_parquet(data_root / 'dim_series.parquet')
hh = pd.read_parquet(data_root / 'dim_household.parquet')
checks.require('SERIES_IN_DIMS', len(dims) == CONFIG['expected_series'] and len(hh) == CONFIG['expected_households'],
               dims['level'].value_counts().sort_index().to_dict())
n_agg = int((dims['level'] < 4).sum())
checks.require('W2_AGG_SERIES', n_agg == CONFIG['expected_agg_series'], n_agg, rule='W2 = các chuỗi L0–L3 (100 chuỗi)')
hb = (spark.createDataFrame(hh[['meter_id', 'l4_id']].astype(object))
      .withColumn('bucket', F.pmod(F.xxhash64(F.col('meter_id'), F.lit(CONFIG['w1_seed'])), F.lit(CONFIG['w1_buckets']))).toPandas())
sub = hb[hb['bucket'] == CONFIG['w1_bucket']].sort_values('meter_id').reset_index(drop=True)
share = len(sub) / len(hh)
checks.add('W1_SUBSET_SIZE', abs(share - 1 / CONFIG['w1_buckets']) <= 0.05, {'households': len(sub), 'share': share},
           rule='Tập W1 xấp xỉ 25% số hộ (±5 điểm %)', blocking=False)
ref_series = spark.read.parquet(str(data_root / 'series_all_levels'))
mask_ds = sorted(r['ds'].strftime('%Y-%m-%d %H:%M:%S') for r in ref_series.filter((F.col('level') == 0) & F.col('is_masked')).select('ds').collect())
keep = F.broadcast(spark.createDataFrame(pd.DataFrame({'unique_id': sub['l4_id'].astype(object)})))
FP_NB18 = ETL_NS['fingerprint'](ref_series.filter(F.col('level') == 4).join(keep, 'unique_id')).get('4')
spark.stop()
print('W1 hộ:', len(sub), '| khe bị che:', len(mask_ds), '| lịch sử:', dman['history'], '| dấu vân tay NB18:', FP_NB18)

job_path = scratch / 'nb33_job.py'
job_path.write_text(JOB33, encoding='utf-8')
w1_work = scratch / 'w1'
w1_work.mkdir(parents=True, exist_ok=True)
try:
    os.symlink(silver_path, w1_work / 'silver', target_is_directory=True)
    silver_link = 'symlink'
except OSError:
    if not FIXTURE:
        raise
    shutil.copytree(silver_path, w1_work / 'silver')
    silver_link = 'copy (FIXTURE)'
SPARK_CONF_25B = {'spark.driver.memory': CONFIG['driver_memory'], 'spark.sql.session.timeZone': 'UTC', 'spark.sql.ansi.enabled': 'true',
                  'spark.sql.adaptive.enabled': 'true', 'spark.sql.parquet.compression.codec': 'snappy',
                  'spark.sql.sources.partitionOverwriteMode': 'static', 'spark.eventLog.enabled': 'true'}
SPARK_CONF_25 = {'spark.driver.memory': CONFIG['driver_memory'], 'spark.sql.shuffle.partitions': str(CONFIG['w2_partitions']),
                 'spark.python.worker.reuse': 'true', 'spark.sql.session.timeZone': 'UTC',
                 'spark.sql.sources.partitionColumnTypeInference.enabled': 'false',
                 'spark.sql.autoBroadcastJoinThreshold': str(64 * 1024 * 1024), 'spark.eventLog.enabled': 'true'}
J_BASE = {
    'w1': {'households': sub[['meter_id', 'l4_id']].astype(object).to_dict('list'), 'history': dman['history'], 'mask_ds': mask_ds,
           'max_fill_gap': CONFIG['max_fill_gap'], 'e23_shuffle_partitions': CONFIG['e23_shuffle_partitions']},
    'w2': {'run_id': run_id, 'origin': CONFIG['w2_origin'], 'series_path': str(data_root / 'series_all_levels'),
           'local_history_days': CONFIG['local_history_days'], 'local_models': CONFIG['local_models'],
           'input_min_present_share': CONFIG['input_min_present_share']},
    'w1_conf': SPARK_CONF_25B, 'w2_conf': SPARK_CONF_25,
    'extra_conf': {'spark.sql.adaptive.coalescePartitions.enabled': 'false', 'spark.sql.execution.arrow.pyspark.enabled': 'true'},
}
STAGE_LOG.append({'job': 'prep', 'start_utc': s0, 'end_utc': utc_now(), 'wall_s': round(time.perf_counter() - t0, 2)})
'''))

# ---------------------------------------------------------------- measurement
CELLS.append(md(r'''
## 2. Đo

Thứ tự: W1 rồi W2. Với mỗi tải, chạy một vòng khởi động A, B, C, D, rồi 5 vòng đo xen kẽ A–B–C–D và D–C–B–A.

Trong lúc tiến trình chạy, notebook lấy mẫu mỗi giây:

- affinity của mọi tiến trình java và python con cháu;
- `scaling_cur_freq` của các CPU được phép;
- `/proc/stat` của các CPU được phép, để tính iowait;
- RSS của JVM.

Nếu `perf stat` chạy được, mỗi lần đo được bọc bằng perf.
'''))

CELLS.append(code(r'''
def read_freq(cpus):
    vals = []
    for c in cpus:
        try:
            vals.append(int(Path(f'/sys/devices/system/cpu/cpu{c}/cpufreq/scaling_cur_freq').read_text()) / 1000.0)
        except (OSError, ValueError):
            return None
    return float(np.mean(vals)) if vals else None


def read_stat(cpus):
    """(iowait, total) jiffies summed over the allowed CPUs, or None without /proc/stat."""
    try:
        lines = Path('/proc/stat').read_text().splitlines()
    except OSError:
        return None
    io = tot = 0
    for line in lines:
        f = line.split()
        if f and f[0].startswith('cpu') and f[0] != 'cpu' and int(f[0][3:]) in cpus:
            v = [int(x) for x in f[1:]]
            io += v[4]
            tot += sum(v[:8])
    return io, tot


def perf_works():
    if FIXTURE or not shutil.which('perf'):
        return False, 'perf không có' if not FIXTURE else 'FIXTURE'
    r = subprocess.run(['perf', 'stat', '-e', 'cache-misses,instructions', '-x', ',', 'true'], capture_output=True, text=True)
    ok = r.returncode == 0 and 'not supported' not in r.stderr and '<not counted>' not in r.stderr
    return ok, r.stderr[-300:]


PERF_OK, PERF_INFO = perf_works()
print('perf:', PERF_OK, PERF_INFO)
env = dict(os.environ, PYSPARK_PYTHON=sys.executable, PYSPARK_DRIVER_PYTHON=sys.executable,
           OMP_NUM_THREADS='1', OPENBLAS_NUM_THREADS='1', MKL_NUM_THREADS='1')


def launch(cfg, workload, rep, rnd):
    name = f'{workload}_{cfg}_r{rep}'
    work = scratch / 'work' / name
    (work / 'tmp').mkdir(parents=True, exist_ok=True)
    (out / 'eventlog' / name).mkdir(parents=True, exist_ok=True)
    C = {'name': name, 'config': cfg, 'workload': workload, 'rep': rep, 'round': rnd, 'master': MASTER[cfg], 'cpus': CPUSETS[cfg],
         'work': str(w1_work if workload == 'W1' else work / 'data'), 'local_dir': str(work / 'tmp'),
         'eventlog_uri': (out / 'eventlog' / name).resolve().as_uri(), 'result': str(out / 'logs' / f'{name}.json')}
    cfg_path = work / 'config.json'
    cfg_path.write_text(json.dumps(dict(J_BASE, run=C)), encoding='utf-8')
    cmd = [sys.executable, str(job_path), str(cfg_path)]
    if not FIXTURE:
        cmd = [TASKSET, '-c', ','.join(map(str, CPUSETS[cfg]))] + cmd
    perf_out = out / 'logs' / f'{name}.perf.csv'
    if PERF_OK:
        cmd = ['perf', 'stat', '-e', 'cache-misses,instructions', '-x', ',', '-o', str(perf_out), '--'] + cmd
    samples, seen, mism, jvm_taskset = [], {}, [], None
    allowed = set(CPUSETS[cfg])
    t_start = time.time()
    with open(out / 'logs' / f'{name}.log', 'w', encoding='utf-8') as logf:
        proc = subprocess.Popen(cmd, stdout=logf, stderr=subprocess.STDOUT, env=env)
        prev = read_stat(allowed)
        while proc.poll() is None:
            time.sleep(1.0)
            now = time.time()
            if now - t_start > CONFIG['run_timeout_s']:
                proc.kill()
                break
            jvm_rss = 0
            try:
                procs = [psutil.Process(proc.pid)] + psutil.Process(proc.pid).children(recursive=True)
            except psutil.Error:
                procs = []
            for p in procs:
                try:
                    pname = p.name().lower()
                    kind = 'java' if 'java' in pname else ('python' if 'python' in pname else None)
                    if kind is None:
                        continue
                    if kind == 'python' and any('nb33_job.py' in a for a in p.cmdline()):
                        kind = 'driver'                                    # the job process itself, not a Python worker
                    aff = sorted(p.cpu_affinity())
                    seen.setdefault(kind, set()).add(p.pid)
                    if set(aff) != allowed:
                        mism.append({'pid': p.pid, 'kind': kind, 'affinity': aff})
                    if kind == 'java':
                        jvm_rss = max(jvm_rss, p.memory_info().rss)
                        if jvm_taskset is None and TASKSET:
                            jvm_taskset = subprocess.run([TASKSET, '-p', str(p.pid)], capture_output=True, text=True).stdout.strip()
                except (psutil.Error, OSError):
                    continue
            cur = read_stat(allowed)
            iow = (cur[0] - prev[0]) / max(cur[1] - prev[1], 1) if (cur and prev) else None
            prev = cur
            samples.append({'run': name, 't': now, 'freq_mhz': read_freq(sorted(allowed)), 'iowait': iow, 'jvm_rss_mb': jvm_rss / 2 ** 20})
        rc = proc.wait()
    r = read_json(C['result']) or {'error': f'no result (exit {rc})'}
    win = r.get('window') or [t_start, time.time()]
    smp = pd.DataFrame(samples)
    inw = smp[(smp['t'] >= win[0]) & (smp['t'] <= win[1])] if len(smp) else smp
    perf = {}
    if PERF_OK and perf_out.exists():
        for line in perf_out.read_text().splitlines():
            f = line.split(',')
            if len(f) > 2 and f[2] in ('cache-misses', 'instructions'):
                try:
                    perf[f[2].replace('-', '_')] = float(f[0])
                except ValueError:
                    pass
    mean = lambda c: float(inw[c].dropna().mean()) if len(inw) and inw[c].notna().any() else None
    row = {'config': cfg, 'workload': workload, 'rep': rep, 'round': rnd, 'warmup': rep == 0, 'cpus': ','.join(map(str, CPUSETS[cfg])),
           'master': MASTER[cfg], 'wall_s': r.get('wall_s'), 'boot_s': r.get('boot_s'), 'total_s': r.get('total_s'),
           'freq_mhz_mean': mean('freq_mhz'), 'iowait_mean': mean('iowait'),
           'jvm_rss_max_mb': float(inw['jvm_rss_mb'].max()) if len(inw) else None, 'samples': int(len(inw)),
           'cache_misses': perf.get('cache_misses'), 'instructions': perf.get('instructions'),
           'seen_java': len(seen.get('java', ())), 'seen_python': len(seen.get('python', ())), 'affinity_mismatches': len(mism),
           'affinity_self': r.get('affinity_self'), 'jvm_taskset_p': jvm_taskset, 'default_parallelism': r.get('default_parallelism'),
           'fingerprint': json.dumps(r.get('fingerprint')) if workload == 'W1' else None, 'error': (r.get('error') or '')[-400:] or None}
    w2_fc = None
    if workload == 'W2' and not r.get('error'):
        w2_fc = pd.read_parquet(Path(C['work']) / 'local').sort_values(['unique_id', 'ds']).reset_index(drop=True)[['unique_id', 'ds', 'yhat']]
    if workload == 'W2':
        shutil.rmtree(work, ignore_errors=True)
    else:
        shutil.rmtree(work, ignore_errors=True)
        shutil.rmtree(w1_work / 'l4', ignore_errors=True)
    return row, samples, mism[:5], w2_fc


ORDER = CONFIG['config_order']
PLAN = []
for wl in CONFIG['workloads']:
    PLAN += [(c, wl, 0, 0) for c in ORDER]                                  # warm-up round
    for k in range(1, CONFIG['reps'] + 1):
        PLAN += [(c, wl, k, k) for c in (ORDER if k % 2 == 1 else ORDER[::-1])]
TIMINGS, SAMPLES, MISMATCH, W2_FC = [], [], {}, {}
for cfg, wl, rep, rnd in PLAN:
    if (time.perf_counter() - T0) / 3600 > CONFIG['session_budget_h']:
        TIMINGS.append({'config': cfg, 'workload': wl, 'rep': rep, 'round': rnd, 'warmup': rep == 0, 'error': 'skipped_budget'})
        continue
    t1, s1 = time.perf_counter(), utc_now()
    row, smp, mm, fc = launch(cfg, wl, rep, rnd)
    TIMINGS.append(row)
    SAMPLES += smp
    if mm:
        MISMATCH[f'{wl}_{cfg}_r{rep}'] = mm
    if fc is not None:
        W2_FC[(cfg, rep)] = fc
    STAGE_LOG.append({'job': f'{wl}_{cfg}_r{rep}', 'start_utc': s1, 'end_utc': utc_now(), 'wall_s': round(time.perf_counter() - t1, 2)})
    print(f"{wl} {cfg} r{rep}: wall {row.get('wall_s')} s | f {row.get('freq_mhz_mean')} | iowait {row.get('iowait_mean')} | "
          f"java {row.get('seen_java')} py {row.get('seen_python')} lệch {row.get('affinity_mismatches')} | {row.get('error') or 'ok'}")
    pd.DataFrame(TIMINGS).to_csv(out / 'tables' / 'NB33_timings.csv', index=False)
pd.DataFrame(SAMPLES).to_csv(out / 'tables' / 'NB33_samples.csv', index=False)
'''))

# ---------------------------------------------------------------- analysis
CELLS.append(md(r'''
## 3. Tăng tốc, H-HT, xung nhịp và các check

- T(X) là median của các lần đo (bỏ lượt khởi động); bảng ghi kèm min và max.
- S(X) = T(A)/T(X).
- Karp–Flatt được tính cho B và D, với p là số CPU logic và số lõi vật lý được phép.
- S_f là tăng tốc chuẩn hóa theo tần số; chỉ tính khi đọc được tần số.
'''))

CELLS.append(code(r'''
tim = pd.DataFrame(TIMINGS)
tim.to_csv(out / 'tables' / 'NB33_timings.csv', index=False)
meas = tim[(~tim['warmup'].astype(bool)) & tim['error'].isna() & tim['wall_s'].notna()]


def kf(S, p):
    return (1 / S - 1 / p) / (1 - 1 / p) if (S and p and p > 1) else np.nan


sp_rows = []
for wl in CONFIG['workloads']:
    m = meas[meas['workload'] == wl]
    TA = m.loc[m['config'] == 'A', 'wall_s'].median()
    fA = m.loc[m['config'] == 'A', 'freq_mhz_mean'].astype(float).mean()
    for cfg in ORDER:
        g = m[m['config'] == cfg]
        T = g['wall_s'].median()
        f = g['freq_mhz_mean'].astype(float).mean()
        S = TA / T if len(g) and np.isfinite(TA) else np.nan
        sp_rows.append({'workload': wl, 'config': cfg, 'master': MASTER[cfg], 'cpus': ','.join(map(str, CPUSETS[cfg])),
                        'logical_cpus': len(CPUSETS[cfg]), 'physical_cores': PHYS_OF[cfg], 'n': len(g), 'T_median_s': T,
                        'T_min_s': g['wall_s'].min(), 'T_max_s': g['wall_s'].max(), 'speedup_vs_A': S,
                        'speedup_lo': TA / g['wall_s'].max() if len(g) else np.nan, 'speedup_hi': TA / g['wall_s'].min() if len(g) else np.nan,
                        'freq_mhz_mean': f, 'speedup_freq_norm': (TA * fA) / (T * f) if np.isfinite(f) and np.isfinite(fA) and len(g) else np.nan,
                        'iowait_mean': g['iowait_mean'].astype(float).mean(), 'jvm_rss_max_mb': g['jvm_rss_max_mb'].astype(float).max(),
                        'karp_flatt_logical': kf(S, len(CPUSETS[cfg])) if cfg in ('B', 'D') else np.nan,
                        'karp_flatt_physical': kf(S, PHYS_OF[cfg]) if cfg in ('B', 'D') else np.nan})
spd = pd.DataFrame(sp_rows)
spd.to_csv(out / 'tables' / 'NB33_speedups.csv', index=False)
display(spd.round(3))
Sx = lambda wl, c: float(spd.loc[(spd['workload'] == wl) & (spd['config'] == c), 'speedup_vs_A'].iloc[0])
cond = {'1_W1_SC_ge_1.15': {'value': Sx('W1', 'C'), 'threshold': CONFIG['ht_w1_c_min']},
        '2_W2_SB_gt_SC': {'S_B': Sx('W2', 'B'), 'S_C': Sx('W2', 'C')},
        '3_W1_SD_gt_SB': {'S_D': Sx('W1', 'D'), 'S_B': Sx('W1', 'B')}}
cond['1_W1_SC_ge_1.15']['ok'] = bool(cond['1_W1_SC_ge_1.15']['value'] >= CONFIG['ht_w1_c_min'])
cond['2_W2_SB_gt_SC']['ok'] = bool(cond['2_W2_SB_gt_SC']['S_B'] > cond['2_W2_SB_gt_SC']['S_C'])
cond['3_W1_SD_gt_SB']['ok'] = bool(cond['3_W1_SD_gt_SB']['S_D'] > cond['3_W1_SD_gt_SB']['S_B'])
complete = bool(np.isfinite(spd['speedup_vs_A']).all())
HHT_STATUS = 'incomplete' if not complete else ('supported' if all(v['ok'] for v in cond.values()) else 'not_supported')
pd.DataFrame([{'condition': k, **v} for k, v in cond.items()]).to_csv(out / 'tables' / 'NB33_hht_conditions.csv', index=False)
print('H-HT:', HHT_STATUS, json.dumps(jsonable(cond), ensure_ascii=False))

# ---- clock boost
freq = {}
for wl in CONFIG['workloads']:
    fa = spd.loc[(spd['workload'] == wl) & (spd['config'] == 'A'), 'freq_mhz_mean'].iloc[0]
    fd = spd.loc[(spd['workload'] == wl) & (spd['config'] == 'D'), 'freq_mhz_mean'].iloc[0]
    readable = bool(np.isfinite(fa) and np.isfinite(fd))
    freq[wl] = {'f_A_mhz': fa, 'f_D_mhz': fd, 'readable': readable,
                'A_over_D_minus_1': (fa / fd - 1) if readable else None,
                'boost_matters': bool(readable and fa / fd - 1 > CONFIG['freq_boost_max'])}
FREQ_READABLE = all(v['readable'] for v in freq.values())
checks.add('FREQ_READABLE', FREQ_READABLE, freq, rule='Đọc được scaling_cur_freq; nếu không, không loại trừ được yếu tố xung nhịp',
           skip=not FREQ_READABLE, blocking=False)
checks.add('PERF_COUNTERS', PERF_OK, {'perf': PERF_INFO}, rule='perf stat cache-misses, instructions nếu khả dụng', skip=not PERF_OK, blocking=False)

# ---- affinity
aff_bad = [r for r in TIMINGS if r.get('affinity_mismatches') or not r.get('seen_java') or (r['workload'] == 'W2' and not r.get('seen_python'))]
checks.add('AFFINITY_VERIFIED', not aff_bad and len(TIMINGS) > 0,
           {'runs': len(TIMINGS), 'bad': [{k: r.get(k) for k in ('config', 'workload', 'rep', 'affinity_mismatches', 'seen_java', 'seen_python')}
                                           for r in aff_bad][:10], 'examples': dict(list(MISMATCH.items())[:3]),
            'jvm_taskset_p': [r.get('jvm_taskset_p') for r in TIMINGS[:4]]},
           rule='Affinity của JVM và Python worker = tập CPU của cấu hình, mọi lần đo', skip=FIXTURE)

# ---- outputs identical
w1 = [r for r in TIMINGS if r['workload'] == 'W1' and not r.get('error')]
fps = {r['fingerprint'] for r in w1}
checks.add('W1_OUTPUT_IDENTICAL', len(fps) == 1 and len(w1) == sum(1 for r in TIMINGS if r['workload'] == 'W1'),
           {'runs': len(w1), 'distinct_fingerprints': len(fps), 'fingerprint': next(iter(fps)) if len(fps) == 1 else list(fps)[:3]},
           rule='Số dòng và dấu vân tay đầu ra W1 giống nhau ở mọi lần chạy')
w1_fp = json.loads(next(iter(fps))) if len(fps) == 1 else None
checks.add('W1_MATCHES_NB18', w1_fp == FP_NB18, {'w1': w1_fp, 'nb18_subset': FP_NB18},
           rule='Phụ: đầu ra W1 = L4 của cùng tập hộ trong DATA NB18', blocking=False)
w2_ok, w2_val = bool(W2_FC), {}
if W2_FC:
    ref_key = sorted(W2_FC, key=lambda k: (k[1], ORDER.index(k[0])))[0]
    ref = W2_FC[ref_key]
    for k, fc in W2_FC.items():
        same = len(fc) == len(ref) == CONFIG['expected_agg_series'] * DA_H and (fc['unique_id'].to_numpy() == ref['unique_id'].to_numpy()).all()
        diff = float(np.nanmax(np.abs(fc['yhat'].to_numpy(float) - ref['yhat'].to_numpy(float)))) if same else np.inf
        w2_val[f'{k[0]}_r{k[1]}'] = diff
        w2_ok &= same and diff <= CONFIG['w2_tol'] and not fc['yhat'].isna().any()
n_w2 = sum(1 for r in TIMINGS if r['workload'] == 'W2')
checks.add('W2_OUTPUT_IDENTICAL', w2_ok and len(W2_FC) == n_w2, {'runs': len(W2_FC), 'of': n_w2, 'rows_expected': CONFIG['expected_agg_series'] * DA_H,
                                                                 'max_abs_diff_vs_first': w2_val}, rule='Dự báo W2 giống nhau ở mọi cấu hình (1e-9)')
errs = [{k: r.get(k) for k in ('config', 'workload', 'rep', 'error')} for r in TIMINGS if r.get('error')]
checks.add('ALL_RUNS_DONE', not errs, errs[:10], rule='Thông tin: mọi lần đo chạy xong trong ngân sách', blocking=False)
'''))

# ---------------------------------------------------------------- figure
CELLS.append(md(r'''
## 4. Hình `NB33_ht_speedups.png`

Hai panel W1 và W2, mỗi panel có ba cột tăng tốc so với A: B, C và D. Vạch là khoảng min–max. Đường nét đứt là mốc 1. Ở W1 có thêm ngưỡng 1,15 của điều kiện 1.
'''))

CELLS.append(code(r'''
COL = {'B': '#2a78d6', 'C': '#eb6834', 'D': '#2f9e6e'}
LAB = {'B': 'B: 2 lõi vật lý', 'C': 'C: 2 luồng, 1 lõi', 'D': 'D: 4 CPU logic'}
TITLE = {'W1': 'W1 — Silver → lưới L4 (vào ra)', 'W2': 'W2 — AutoETS 100 chuỗi (tính toán)'}
dec = lambda v, k=2: f'{v:.{k}f}'.replace('.', ',')
fig, axes = plt.subplots(1, 2, figsize=(9.5, 3.6), sharey=True)
for ax, wl in zip(axes, CONFIG['workloads']):
    g = spd[(spd['workload'] == wl) & (spd['config'] != 'A')].set_index('config')
    for i, c in enumerate(['B', 'C', 'D']):
        v = g.loc[c, 'speedup_vs_A']
        if not np.isfinite(v):
            continue
        ax.bar(i, v, width=0.6, color=COL[c], edgecolor='white', linewidth=2)
        ax.errorbar(i, v, yerr=[[v - g.loc[c, 'speedup_lo']], [g.loc[c, 'speedup_hi'] - v]], color='black', lw=1, capsize=3)
        ax.annotate(dec(v), (i, g.loc[c, 'speedup_hi']), xytext=(0, 3), textcoords='offset points', ha='center', fontsize=8.5)
    ax.axhline(1, color='#6e7781', ls='--', lw=1)
    if wl == 'W1':
        ax.axhline(CONFIG['ht_w1_c_min'], color='#6e7781', ls=':', lw=1)
        ax.annotate('1,15', (2.45, CONFIG['ht_w1_c_min']), va='bottom', ha='right', fontsize=7.5, color='#6e7781')
    ax.set_xticks(range(3), [LAB[c] for c in ['B', 'C', 'D']], fontsize=8.5)
    ax.set_xlabel(TITLE[wl])
    ax.grid(axis='x', visible=False)
axes[0].set_ylabel('Tăng tốc so với A (median)')
axes[0].yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f'{v:g}'.replace('.', ',')))
fig.tight_layout()
fig.savefig(out / 'figures' / 'NB33_ht_speedups.png', dpi=300, bbox_inches='tight'); plt.show(); plt.close(fig)
'''))

# ---------------------------------------------------------------- package
CELLS.append(md(r'''
## 5. `runs.parquet`, `summary.json`, README và bảng check

Câu kết luận là một trong hai câu đã chốt ở mục 7 của P5.
'''))

CELLS.append(code(r'''
shutil.rmtree(scratch, ignore_errors=True)
END_UTC, WALL = utc_now(), time.perf_counter() - T0
runs = pd.DataFrame([run_row(run_id, NOTEBOOK, s['job'], CONFIG, ENV, s['start_utc'], s['end_utc'], s['wall_s']) for s in STAGE_LOG]
                    + [run_row(run_id, NOTEBOOK, 'total', CONFIG, ENV, T0_UTC, END_UTC, WALL, {'cpusets': CPUSETS, 'perf': PERF_OK})])
runs.to_parquet(out / 'runs.parquet', index=False)
ct = checks.table()
counts = ct['status'].value_counts().to_dict()
if HHT_STATUS == 'supported':
    conclusion = (f"Khi ghim tiến trình, hai luồng trên cùng một lõi vật lý tăng tốc tải nặng vào ra {dec(Sx('W1', 'C'))} lần nhưng chỉ "
                  f"{dec(Sx('W2', 'C'))} lần với tải tính toán, trong khi hai lõi vật lý riêng tăng tốc {dec(Sx('W2', 'B'))} lần. Kết quả ủng hộ "
                  "giải thích rằng tăng tốc vượt số lõi vật lý của ETL đến từ siêu phân luồng.")
elif HHT_STATUS == 'not_supported':
    failed = []
    if not cond['1_W1_SC_ge_1.15']['ok']:
        failed.append(f"W1: T(A)/T(C) = {dec(Sx('W1', 'C'))} < 1,15")
    if not cond['2_W2_SB_gt_SC']['ok']:
        failed.append(f"W2: T(A)/T(B) = {dec(Sx('W2', 'B'))} không lớn hơn T(A)/T(C) = {dec(Sx('W2', 'C'))}")
    if not cond['3_W1_SD_gt_SB']['ok']:
        failed.append(f"W1: T(A)/T(D) = {dec(Sx('W1', 'D'))} không lớn hơn T(A)/T(B) = {dec(Sx('W1', 'B'))}")
    conclusion = ("Phép ghim CPU không ủng hộ giải thích siêu phân luồng (" + '; '.join(failed)
                  + "); nguyên nhân của tăng tốc vượt số lõi vật lý vẫn chưa được xác định.")
else:
    conclusion = 'Chưa đủ phép đo cho cả bốn cấu hình và hai tải, nên H-HT chưa được kết luận; các phép đo đã có nằm trong bảng.'
detail = ' '.join(f"{wl}: " + ', '.join(f"S({c}) = {dec(Sx(wl, c))}" for c in ['B', 'C', 'D']) + '.' for wl in CONFIG['workloads'])
if FREQ_READABLE:
    boost = [wl for wl, v in freq.items() if v['boost_matters']]
    freq_note = ('Tần số trung bình ở A cao hơn ở D quá 10% với ' + ', '.join(boost) + '; xung nhịp tăng cường có ảnh hưởng. Tăng tốc chuẩn hóa theo tần số: '
                 + ' '.join(f"{wl}: " + ', '.join(f"S_f({c}) = {dec(float(spd.loc[(spd['workload'] == wl) & (spd['config'] == c), 'speedup_freq_norm'].iloc[0]))}"
                                                 for c in ['B', 'C', 'D']) + '.' for wl in boost)
                 if boost else 'Tần số trung bình ở A không cao hơn ở D quá 10%; xung nhịp tăng cường không giải thích được chênh lệch.')
else:
    freq_note = 'Không đọc được scaling_cur_freq trên máy này, nên không loại trừ được yếu tố xung nhịp.'
summary = {
    'run_id': run_id, 'notebook': NOTEBOOK, 'fixture': FIXTURE, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
    'build_commit': CONFIG['build_commit'], 'start_utc': T0_UTC, 'end_utc': END_UTC, 'wall_s': round(WALL, 1),
    'hht_status': HHT_STATUS, 'hht_supported': HHT_STATUS == 'supported', 'conditions': cond, 'speedups': jsonable(spd.to_dict('records')),
    'frequency': freq, 'frequency_note': freq_note, 'perf': {'ok': PERF_OK, 'info': PERF_INFO}, 'topology': {'cores': [list(c) for c in cores], 'cpusets': CPUSETS},
    'w1_households': len(sub), 'w1_fingerprint': w1_fp, 'nb18_subset_fingerprint': FP_NB18, 'silver_link': silver_link,
    'conclusion': conclusion, 'detail': detail, 'checks': counts, 'blocking_failures': checks.blocking_failures(),
    'nonblocking_failures': ct[(ct['status'] == 'FAIL') & ~ct['blocking']]['name'].tolist(), 'stages': STAGE_LOG}
(out / 'summary.json').write_text(json.dumps(jsonable(summary), ensure_ascii=False, indent=2), encoding='utf-8')
readme = f"""# {run_id} — NB33, kiểm tra siêu phân luồng bằng ghim CPU (P5, D24){' — FIXTURE (dữ liệu và topo giả, không ghim CPU)' if FIXTURE else ''}

{conclusion}

Tăng tốc so với A (median của {CONFIG['reps']} lần đo, mỗi lần một tiến trình mới): {detail} {freq_note} Lõi vật lý: {[list(c) for c in cores]}; tập CPU: {CPUSETS}. perf: {'có' if PERF_OK else 'không khả dụng'}. Check: {counts}.

W1 là bước E2 của NB25b trên {len(sub)} hộ (25%); W2 là J2 của NB25 ({CONFIG['expected_agg_series']} chuỗi tổng, AutoETS_ZZA, D = {CONFIG['w2_origin']}). Mã đo chép nguyên văn từ NB25/NB25b.
"""
(out / 'README.md').write_text(readme, encoding='utf-8')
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
    cell['id'] = f'nb33-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol', PROTOCOL_COMMIT, '| build', BUILD_COMMIT, '| job', JOB33_SHA[:12])
