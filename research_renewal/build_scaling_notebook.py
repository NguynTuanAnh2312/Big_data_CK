"""Build 25_scaling_throughput_cpu.ipynb (V2: "tomorrow for the whole system" J6, strong/weak/size-up scaling, Karp-Flatt)."""

import hashlib
import json
import pprint
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '25_scaling_throughput_cpu.ipynb'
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


# The job code runs twice: in the notebook (reference run + checks) and inside every measurement subprocess.
JOB_CODE = r'''
import json, os, sys, time, traceback
from functools import reduce
from pathlib import Path


def load_booster(path):
    """Saved EVAL-refit model of NB21/NB21b: a SparkXGB model directory, or booster.ubj of the single-node fallback."""
    import xgboost as xgb
    p = Path(path)
    if (p / 'booster.ubj').is_file():
        b = xgb.Booster()
        b.load_model(str(p / 'booster.ubj'))
        return b
    # xgboost.spark saves the booster JSON cut into 4 MiB chunks, one chunk per text line (saveAsTextFile), and its loader
    # joins the lines with ''. Doing the same here needs no SparkContext and rebuilds the identical booster.
    parts = sorted((p / 'model').glob('part-*'))
    text = ''.join(line for x in parts for line in x.read_text(encoding='utf-8').splitlines())
    if not text:
        raise FileNotFoundError(f'no booster under {p}')
    b = xgb.Booster()
    b.load_model(bytearray(text.encode('utf-8')))
    return b


class BoosterRef:
    def __init__(self, booster):
        self._b = booster

    def get_booster(self):
        return self._b


def one_origin_cal(D):
    c = pd.DataFrame({'origin': [pd.Timestamp(D)], 'window': ['EVAL']})
    c['origin_month'] = c['origin'].dt.strftime('%Y-%m')
    return c


def _stage(times, name, action):
    t0 = time.perf_counter()
    r = action()
    times[name] = time.perf_counter() - t0
    return r


def _long(df, models):
    parts = [df.select(F.lit(m).alias('model'), 'unique_id', F.col('level').cast('int').alias('level'), 'origin', 'ds',
                       F.col('h').cast('int').alias('h'), (F.greatest(F.col(f'p_{m}'), F.lit(0.0)) * F.col('norm')).cast('float').alias('yhat'))
             for m in models]
    return reduce(lambda a, b: a.unionByName(b), parts)


KEEP = ['unique_id', 'level', 'origin', 'ds', 'h', 'norm']


def j6_full(spark, J, boosters, work):
    """J6 'tomorrow': features -> GBM scoring -> baselines -> BU + final system -> MinT for one origin, all series."""
    D = pd.Timestamp(J['origin'])
    D1 = D + pd.Timedelta(days=1)
    mps = J['input_min_present_share']
    times = {}
    w = lambda name: str(Path(work) / name)
    series = spark.read.parquet(J['series_path'])
    dims = pd.read_parquet(J['dims_path'])
    hh = pd.read_parquet(J['hh_path'])
    static = series_static(dims)
    feat = dayahead_features(spark, series, static, D, D1, mps)
    _stage(times, 'S1_features', lambda: feat.write.mode('overwrite').parquet(w('feat')))
    feat = spark.read.parquet(w('feat'))
    pa = predict_boosters(feat.filter(F.col('level') < 4), {'GBM_agg': BoosterRef(boosters['GBM_agg'])}, GBM_FEATURES, KEEP)
    pl = predict_boosters(feat.filter(F.col('level') == 4), {m: BoosterRef(boosters[m]) for m in ('GBM_L4', 'GBM_L4_kwh')},
                          GBM_FEATURES, KEEP)
    gbm = _long(pa, ['GBM_agg']).unionByName(_long(pl, ['GBM_L4', 'GBM_L4_kwh']))
    _stage(times, 'S2_gbm_score', lambda: gbm.write.mode('overwrite').parquet(w('gbm')))
    cal1 = one_origin_cal(D)
    bl = (dayahead_baselines(series, cal1, calendar_sdf(spark, cal1), J['run_id'], mps, ('SN48', 'SN336', 'SWA7'))
          .select('model', 'unique_id', F.col('level').cast('int').alias('level'), 'origin', 'ds', F.col('h').cast('int').alias('h'), 'yhat'))
    _stage(times, 'S3_baselines', lambda: bl.write.mode('overwrite').parquet(w('baselines')))

    def s4():
        g = spark.read.parquet(w('gbm'))
        kwh = g.filter(F.col('model') == 'GBM_L4_kwh').select(
            'unique_id', 'origin', 'ds', 'h', 'yhat', F.lit(J['run_id']).alias('run_id'),
            F.date_format('origin', 'yyyy-MM').alias('origin_month'), F.col('origin').alias('info_max_ds'))
        bu = bottom_up(spark, kwh, hh, 'GBM_L4_kwh_BU').select('model', 'unique_id', F.col('level').cast('int').alias('level'), 'origin',
                                                              'ds', F.col('h').cast('int').alias('h'), 'yhat')
        cands = g.unionByName(spark.read.parquet(w('baselines'))).unionByName(bu)
        cands.write.mode('overwrite').parquet(w('cands'))
        c = spark.read.parquet(w('cands'))
        sel = pd.read_parquet(J['selection_path'])[['unique_id', 'chosen_model']].rename(columns={'chosen_model': 'model'}).astype(object)
        c.join(F.broadcast(spark.createDataFrame(sel)), ['unique_id', 'model']).write.mode('overwrite').parquet(w('final'))
        c.filter(((F.col('model') == 'GBM_agg') & (F.col('level') < 4)) | ((F.col('model') == 'GBM_L4_kwh') & (F.col('level') == 4))
                 ).write.mode('overwrite').parquet(w('rb_gbm'))
    _stage(times, 'S4_bu_assemble', s4)

    def s5():
        order, C, parent, level = hierarchy_arrays(dims, hh)
        NS = len(order)
        sid = pd.Series(np.arange(NS), index=order)
        prev = [D - pd.Timedelta(days=k) for k in range(J['resid_origins'], 0, -1)]
        months = sorted({p.strftime('%Y-%m') for p in prev})

        def hist(path, model, cond):
            return (spark.read.parquet(path).filter((F.col('horizon_type') == 'dayahead') & (F.col('model') == model)
                                                    & F.col('origin_month').isin(months) & (F.col('origin') >= ntz(prev[0]))
                                                    & (F.col('origin') <= ntz(prev[-1])) & cond)
                    .select('unique_id', 'origin', 'ds', 'h', 'yhat'))
        hf = (hist(J['store21_forecasts'], 'GBM_agg', F.col('level').cast('int') < 4)
              .unionByName(hist(J['store21b_forecasts'], 'GBM_L4_kwh', F.col('level').cast('int') == 4)))
        act = series.filter((F.col('ds') > ntz(prev[0])) & (F.col('ds') <= ntz(D))).select('unique_id', 'ds', 'y')
        hp = hf.join(act, ['unique_id', 'ds'], 'left').toPandas()
        oi = (pd.to_datetime(hp['origin']) - prev[0]).dt.days.to_numpy()
        si = sid.reindex(hp['unique_id']).to_numpy()
        hi = hp['h'].to_numpy().astype(int) - 1
        Yh = np.full((len(prev), NS, DA_H), np.nan)
        Y = np.full((len(prev), NS, DA_H), np.nan)
        Yh[oi, si, hi] = hp['yhat'].to_numpy(float)
        Y[oi, si, hi] = hp['y'].to_numpy(float)
        R = (Y - Yh).transpose(0, 2, 1).reshape(-1, NS)
        R = R[~np.isnan(R).any(axis=1)]
        X = R if len(R) else None
        today = spark.read.parquet(w('rb_gbm')).select('unique_id', 'h', 'yhat').toPandas()
        yh = np.full((NS, DA_H), np.nan)
        yh[sid.reindex(today['unique_id']).to_numpy(), today['h'].to_numpy().astype(int) - 1] = today['yhat'].to_numpy(float)
        missing = int(np.isnan(yh).sum())
        nhh = dims.set_index('unique_id').loc[order, 'n_households'].to_numpy()
        res, lam = reconcile_origin(np.nan_to_num(yh), C, parent, level, nhh, X=X, min_rows=DA_H * J['resid_min_origins'])
        P, status = res['MinT-shrink']
        pd.DataFrame({'unique_id': np.repeat(np.array(order, dtype=object), DA_H), 'level': np.repeat(level.astype(int), DA_H),
                      'h': np.tile(np.arange(1, DA_H + 1), NS), 'yhat': P.ravel(), 'status': status}).to_parquet(w('mint.parquet'), index=False)
        return {'lam': float(lam), 'resid_rows': 0 if X is None else int(len(X)), 'missing_today': missing, 'status': status}
    info = _stage(times, 'S5_reconcile', s5)
    return {'times': times, 'n_series': int(len(dims)), 'n_forecasts': int(len(dims) * DA_H), **info}


def j6_l4(spark, J, boosters, work, n):
    """Household pipeline for size-up / weak scaling: features + GBM_L4 scoring for the first n households of a fixed order."""
    D = pd.Timestamp(J['origin'])
    times = {}
    w = lambda name: str(Path(work) / name)
    sub = pd.read_parquet(J['subsets_path'])
    ids = sub.loc[sub['n'] == n, 'unique_id'].astype(object)
    keep_ids = F.broadcast(spark.createDataFrame(pd.DataFrame({'unique_id': ids})))
    series = spark.read.parquet(J['series_path']).filter(F.col('level') == 4).join(keep_ids, 'unique_id')
    dims = pd.read_parquet(J['dims_path'])
    static = series_static(dims)
    static = static[static['unique_id'].isin(set(ids))]
    feat = dayahead_features(spark, series, static, D, D + pd.Timedelta(days=1), J['input_min_present_share'])
    _stage(times, 'S1_features', lambda: feat.write.mode('overwrite').parquet(w('feat')))
    feat = spark.read.parquet(w('feat'))
    p = predict_boosters(feat, {'GBM_L4': BoosterRef(boosters['GBM_L4'])}, GBM_FEATURES, KEEP)
    _stage(times, 'S2_gbm_score', lambda: _long(p, ['GBM_L4']).write.mode('overwrite').parquet(w('gbm')))
    return {'times': times, 'n_series': int(len(ids)), 'n_forecasts': int(len(ids) * DA_H)}


def j2_input_pandas(J):
    D = pd.Timestamp(J['origin'])
    try:
        df = pd.read_parquet(J['series_path'], filters=[('level', 'in', [0, 1, 2, 3])])
    except Exception:
        df = pd.read_parquet(J['series_path'], filters=[('level', 'in', ['0', '1', '2', '3'])])
    df['level'] = df['level'].astype(int)
    df['ds'] = pd.to_datetime(df['ds'])
    return df[(df['ds'] > D - pd.Timedelta(days=J['local_history_days'])) & (df['ds'] <= D)]


def j2_local(spark, J, work):
    """J2: AutoETS_ZZA fitted fresh at D on the aggregates, one task per series (applyInPandas)."""
    D = pd.Timestamp(J['origin'])
    lo = D - pd.Timedelta(days=J['local_history_days'])
    mps = J['input_min_present_share']
    times = {}
    s = (spark.read.parquet(J['series_path']).filter((F.col('level').cast('int') <= 3) & (F.col('ds') > ntz(lo)) & (F.col('ds') <= ntz(D)))
         .select('unique_id', F.col('level').cast('int').alias('level'), 'ds', 'y', 'n_meters', 'n_expected', 'is_masked', 'is_complete'))
    fn = lambda pdf: local_forecasts(pdf, [D], [D], tuple(J['local_models']), mps)
    out = s.groupBy('unique_id').applyInPandas(fn, LOCAL_OUT_SCHEMA)
    _stage(times, 'S_local_fit', lambda: out.write.mode('overwrite').parquet(str(Path(work) / 'local')))
    n = int(s.select('unique_id').distinct().count())
    return {'times': times, 'n_series': n, 'n_forecasts': n * DA_H * len(J['local_models'])}


def j2_pandas(J, work):
    """Secondary baseline (Hoefler rule 1): the same fits in a plain pandas loop on the driver, no Spark."""
    D = pd.Timestamp(J['origin'])
    times = {}
    df = j2_input_pandas(J)

    def run():
        outs = [local_forecasts(g, [D], [D], tuple(J['local_models']), J['input_min_present_share'])
                for _, g in df.groupby('unique_id', sort=True)]
        pd.concat(outs, ignore_index=True).to_parquet(str(Path(work) / 'local_pandas.parquet'), index=False)
        return len(outs)
    n = _stage(times, 'S_local_fit', run)
    return {'times': times, 'n_series': int(n), 'n_forecasts': int(n) * DA_H * len(J['local_models'])}


def rank_ci(x):
    """Non-parametric CI95 of the median by ranks (Hoefler & Belli); None when n is too small (lower rank < 1)."""
    x = np.sort(np.asarray(x, float))
    n = len(x)
    lo = int(np.floor((n - 1.96 * np.sqrt(n)) / 2))
    hi = int(np.ceil(1 + (n + 1.96 * np.sqrt(n)) / 2))
    if lo < 1 or hi > n:
        return None
    return float(x[lo - 1]), float(x[hi - 1])


def run_config(J, C):
    """One measurement configuration: own SparkSession, 1 warm-up + repetitions until CI +/-5%, max reps or budget."""
    res = {'config': C, 'reps': [], 'warmup': None, 'error': None}
    t_start = time.perf_counter()
    spark = None
    try:
        if C['job'] == 'J2_pandas':
            once, clear = (lambda: j2_pandas(J, C['work'])), (lambda: None)
        else:
            from pyspark.sql import SparkSession
            spark = (SparkSession.builder.master(C['master']).appName(C['name'])
                     .config('spark.driver.memory', J['driver_memory'])
                     .config('spark.sql.shuffle.partitions', str(C['partitions']))
                     .config('spark.sql.adaptive.coalescePartitions.enabled', 'false')
                     .config('spark.sql.execution.arrow.pyspark.enabled', 'true')
                     .config('spark.python.worker.reuse', 'true')
                     .config('spark.sql.session.timeZone', 'UTC')
                     .config('spark.sql.sources.partitionColumnTypeInference.enabled', 'false')
                     .config('spark.sql.autoBroadcastJoinThreshold', str(64 * 1024 * 1024))
                     .config('spark.eventLog.enabled', 'true')
                     .config('spark.eventLog.dir', C['eventlog_uri'])
                     .config('spark.local.dir', C['local_dir'])
                     .getOrCreate())
            spark.sparkContext.setLogLevel('ERROR')
            res['boot_s'] = time.perf_counter() - t_start
            t0 = time.perf_counter()
            boosters = {m: load_booster(p) for m, p in J['models'].items()} if C['job'] in ('J6', 'J6_L4') else {}
            res['model_load_s'] = time.perf_counter() - t0
            jobs = {'J6': lambda: j6_full(spark, J, boosters, C['work']),
                    'J6_L4': lambda: j6_l4(spark, J, boosters, C['work'], C['n']),
                    'J2': lambda: j2_local(spark, J, C['work'])}
            once, clear = jobs[C['job']], spark.catalog.clearCache
        for i in range(1 + C['max_reps']):
            clear()
            t0 = time.perf_counter()
            info = once()
            rec = {'rep': i, 'wall_s': time.perf_counter() - t0, 'cold': i == 0, 'stages': info.pop('times'), 'info': info}
            if i == 0:
                res['warmup'] = rec
                continue
            res['reps'].append(rec)
            walls = [r['wall_s'] for r in res['reps']]
            if len(walls) >= C['min_reps']:
                ci, med = rank_ci(walls), float(np.median(walls))
                if ci is not None and ci[0] >= 0.95 * med and ci[1] <= 1.05 * med:
                    res['stop'] = 'ci_within_5pct'
                    break
                if time.perf_counter() - t_start > C['budget_s']:
                    res['stop'] = 'budget'
                    break
        res.setdefault('stop', 'max_reps')
    except Exception:
        res['error'] = traceback.format_exc()[-4000:]
    finally:
        if spark is not None:
            spark.stop()
    res['total_s'] = time.perf_counter() - t_start
    return res
'''

RUNNER = r'''

if __name__ == '__main__':
    J = json.loads(Path(sys.argv[1]).read_text(encoding='utf-8'))
    C = J['run']
    result = run_config(J, C)
    Path(C['result']).write_text(json.dumps(result, default=str, indent=1), encoding='utf-8')
    print('done', C['name'], 'error' if result['error'] else 'ok', round(result['total_s'], 1), 's')
'''

CELLS = []
CELLS.append(md(r'''
# NB25 — Throughput và scaling của nhà máy dự báo (chỉ CPU)

RQ4 của thiết kế: dự báo **"ngày mai cho cả hệ thống"** mất bao lâu, và scaling theo số lõi, số partition và số chuỗi ra sao. Notebook theo D16 đã đăng ký trước:

1. **J6 "ngày mai"**: một origin (27/02/2014), toàn bộ 4.467 chuỗi, năm bước: đặc trưng → chấm GBM bằng mô hình đã lưu → baseline → bottom-up và lắp hệ thống cuối (lựa chọn của NB23) → reconcile MinT. Một lượt tham chiếu trong notebook phải **tái tạo đúng các dự báo đã lưu** của NB19, NB21, NB21b và NB23 cho ngày đó.
2. **J2 local**: `AutoETS_ZZA` fit mới cho 100 chuỗi tổng bằng `applyInPandas`, cùng một vòng lặp pandas thuần làm mốc.
3. **Thiết kế scaling**: strong scaling `local[1/2/4]`, size-up theo số hộ, weak scaling, quét partition. Mỗi cấu hình chạy trong **một tiến trình Python và một SparkSession riêng**; 1 lần khởi động bị bỏ rồi lặp ≥ 5 lần, đến khi CI95 của median nằm trong ±5%.
4. **Báo cáo**: median và CI, series/s, forecasts/s, core-giây cho 1.000 dự báo, speedup, Karp–Flatt với p = lõi logic và p = lõi vật lý, cận Amdahl, a và b của size-up.

### Chạy trên Kaggle
Gắn `v2-hierarchy-data` và **toàn bộ output** (gồm thư mục `models/`) của NB19, NB21, NB21b, NB23. Chỉ cần CPU. Notebook tự giới hạn tổng thời gian đo ở 7 giờ; các cấu hình ưu tiên thấp bị bỏ (SKIP) nếu hết giờ.
'''))

CELLS.append(code(r'''
import importlib.util, subprocess, sys
for package, spec in [('pyspark', 'pyspark==4.0.4'), ('pyarrow', 'pyarrow'), ('pandas', 'pandas'), ('scipy', 'scipy'),
                      ('matplotlib', 'matplotlib'), ('IPython', 'IPython'), ('xgboost', 'xgboost'),
                      ('statsforecast', 'statsforecast==2.1.1')]:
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
    'data_root': '', 'store19_root': '', 'store21_root': '', 'store21b_root': '', 'store23_root': '',
    'verify_input_hashes': True,
    'expected_data_manifest_sha256': %r,
    'expected_series': 4467,
    'expected_households': 4367,
    'origin': '2014-02-27',
    'resid_origins': 28,
    'resid_min_origins': 7,
    'local_models': ['AutoETS_ZZA'],
    'local_history_days': 57,
    'input_min_present_share': 0.95,
    'match_tol': 1e-4,
    'strong_cores': [1, 2, 4],
    'strong_partitions': 8,
    'partition_sweep': [4, 16, 32],
    'sizeup_n': [500, 1000, 2500, 4367],
    'subset_seed': 25,
    'min_reps': 5,
    'max_reps': 10,
    'config_budget_min': 30,
    'total_budget_h': 7.0,
    'pandas_reps': 3,
    'design_target_j6_min': 60,
    'spark_master': 'local[4]',
    'driver_memory': '10g',
    'shuffle_partitions': 8,
    'windows': ['SEL', 'EVAL'],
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
## Harness dùng chung (`v2_harness.py`) và mã job

Mã job (`JOB_CODE`) chạy hai nơi: ngay trong notebook (lượt tham chiếu và kiểm tra) và trong mọi tiến trình đo. Tiến trình đo nhận đúng harness + `JOB_CODE`, nên phép đo và phép kiểm tra dùng chung một mã.
'''))

CELLS.append(code(HARNESS))

CELLS.append(code('HARNESS_SRC = %r\nJOB_CODE = %r\nRUNNER = %r\nexec(JOB_CODE)' % (HARNESS, JOB_CODE, RUNNER)))

CELLS.append(md(r'''
## Khởi tạo và kiểm đầu vào
'''))

CELLS.append(code(r'''
from datetime import datetime, timezone
import hashlib, platform, shutil, subprocess, zipfile
import matplotlib
import matplotlib.pyplot as plt
from IPython.display import display, FileLink
from pyspark.sql import SparkSession

run_id = 'V2_25_SCALING_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
out = Path(CONFIG['output_root']) / run_id
store = out / 'STORE'
for d in [out / 'tables', out / 'figures', store, out / 'eventlog', out / 'logs']:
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


def has_model(root, model):
    man = read_json(root / 'STORE_MANIFEST.json') or {}
    return any(f'model={model}/' in f['path'] for f in man.get('files', []))


DATA_HASH = CONFIG['expected_data_manifest_sha256']
same_data = lambda prefix: (lambda v: str(v.get('run_id', '')).startswith(prefix) and v.get('input_data_manifest_sha256') == DATA_HASH)


def locate(key, prefix, label, must=None, must_have='eval'):
    if CONFIG[key]:
        return Path(CONFIG[key])
    hits = [h for h in find_manifests('STORE_MANIFEST.json', same_data(prefix), must_have) if must is None or has_model(h, must)]
    require(label + '_FOUND', len(hits) >= 1, [str(h) for h in hits])
    return hits[-1]


if CONFIG['data_root']:
    data_root = Path(CONFIG['data_root'])
else:
    hits = find_manifests('DATA_MANIFEST.json', lambda v: v.get('data_files_manifest_sha256') == DATA_HASH, 'series_all_levels')
    require('DATA_FOUND', len(hits) == 1, hits)
    data_root = hits[0]
store19 = locate('store19_root', 'V2_19_', 'STORE19')
store21 = locate('store21_root', 'V2_21_GBM_', 'STORE21', must='GBM_L4')
store21b = locate('store21b_root', 'V2_21B_GBMID_', 'STORE21B', must='GBM_L4_kwh')
store23 = locate('store23_root', 'V2_23_SELREC_', 'STORE23', must='RB_SEL', must_have='selection.parquet')
STORES = {'19': store19, '21': store21, '21b': store21b, '23': store23}
for k, v in STORES.items():
    print(f'STORE {k:>3}:', v)
verify(data_root, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', 'DATA', DATA_HASH)
MANIFESTS = {k: verify(v, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', 'STORE' + k.upper()) for k, v in STORES.items()}
MODELS = {'GBM_L4': store21.parent / 'models' / 'GBM_L4_eval', 'GBM_agg': store21.parent / 'models' / 'GBM_agg_eval',
          'GBM_L4_kwh': store21b.parent / 'models' / 'GBM_L4_kwh_eval'}
require('MODELS_FOUND', all(p.is_dir() for p in MODELS.values()), {k: (str(p), p.is_dir()) for k, p in MODELS.items()})
dims = pd.read_parquet(data_root / 'dim_series.parquet')
hh = pd.read_parquet(data_root / 'dim_household.parquet')
H = len(hh)
require('SERIES_IN_DIMS', len(dims) == CONFIG['expected_series'] and H == CONFIG['expected_households'],
        dims['level'].value_counts().sort_index().to_dict())
require('TEST_LOCK', assert_test_lock(CONFIG['windows'], CONFIG['protocol_commit'], CONFIG['protocol_tag']),
        f"{CONFIG['protocol_tag']} = {CONFIG['protocol_commit']}")
D = pd.Timestamp(CONFIG['origin'])
require('ORIGIN_IS_EVAL', D in set(origin_calendar(ORIGINS).query("window == 'EVAL'")['origin']), str(D.date()))

sel = pd.read_parquet(store23 / 'selection.parquet')
sel = sel[sel['horizon_type'] == 'dayahead'][['unique_id', 'level', 'chosen_model']]
require('SELECTION_COMPLETE', sel['unique_id'].nunique() == len(dims) == len(sel), sel['chosen_model'].value_counts().to_dict())
sel.to_parquet(scratch / 'selection_da.parquet', index=False)
perm = np.random.default_rng(CONFIG['subset_seed']).permutation(np.sort(hh['l4_id'].to_numpy()))
WEAK_N = {k: int(round(H * k / max(CONFIG['strong_cores']))) for k in CONFIG['strong_cores']}
SUB_N = sorted(set(CONFIG['sizeup_n']) | set(WEAK_N.values()))
require('SUBSET_SIZES_FIT_POOL', max(SUB_N) <= H, {'sizes': SUB_N, 'pool': H})
pd.concat([pd.DataFrame({'n': n, 'unique_id': perm[:n].astype(object)}) for n in SUB_N]).to_parquet(scratch / 'subsets.parquet', index=False)

J_BASE = {'run_id': run_id, 'origin': CONFIG['origin'], 'series_path': str(data_root / 'series_all_levels'),
          'dims_path': str(data_root / 'dim_series.parquet'), 'hh_path': str(data_root / 'dim_household.parquet'),
          'selection_path': str(scratch / 'selection_da.parquet'), 'subsets_path': str(scratch / 'subsets.parquet'),
          'store21_forecasts': str(store21 / 'forecasts'), 'store21b_forecasts': str(store21b / 'forecasts'),
          'models': {k: str(v) for k, v in MODELS.items()}, 'input_min_present_share': CONFIG['input_min_present_share'],
          'resid_origins': CONFIG['resid_origins'], 'resid_min_origins': CONFIG['resid_min_origins'],
          'local_models': CONFIG['local_models'], 'local_history_days': CONFIG['local_history_days'],
          'driver_memory': CONFIG['driver_memory']}


def physical_cores():
    try:
        pairs, phys, core = set(), None, None
        for line in open('/proc/cpuinfo', encoding='utf-8'):
            if line.startswith('physical id'):
                phys = line.split(':')[1].strip()
            elif line.startswith('core id'):
                core = line.split(':')[1].strip()
            elif not line.strip():
                if core is not None:
                    pairs.add((phys, core))
                phys = core = None
        if core is not None:
            pairs.add((phys, core))
        return len(pairs) or None
    except OSError:
        return None


def env_info():
    info = {'python': sys.version, 'platform': platform.platform(), 'cores_logical': os.cpu_count(), 'cores_physical': physical_cores()}
    for mod in ('pyspark', 'pandas', 'pyarrow', 'numpy', 'scipy', 'xgboost', 'statsforecast'):
        try:
            info[mod] = __import__(mod).__version__
        except Exception as e:
            info[mod] = f'n/a ({type(e).__name__})'
    try:
        info['cpu_model'] = next(l.split(':', 1)[1].strip() for l in open('/proc/cpuinfo', encoding='utf-8') if l.startswith('model name'))
        info['ram_kb'] = next(int(l.split()[1]) for l in open('/proc/meminfo', encoding='utf-8') if l.startswith('MemTotal'))
    except (OSError, StopIteration):
        pass
    try:
        info['java'] = subprocess.run(['java', '-version'], capture_output=True, text=True).stderr.strip().splitlines()[0]
    except (OSError, IndexError):
        info['java'] = 'n/a'
    return info


ENV = env_info()
PHYS = ENV['cores_physical']
print(json.dumps(ENV, indent=1))
check('CORES_DETECTED', ENV['cores_logical'] is not None, {'logical': ENV['cores_logical'], 'physical': PHYS})
'''))

# ---------------------------------------------------------------- 1. reference run
CELLS.append(md(r'''
## 1. Lượt J6 tham chiếu và kiểm tra tái tạo (D16a)

Chạy J6 một lần ngay trong notebook (`local[4]`), rồi so từng mô hình với dự báo đã lưu cho cùng origin: baseline của NB19, GBM của NB21/NB21b, `GBM_L4_kwh_BU`, hệ thống cuối `RB_SEL`/base và `RB_GBM`/MinT-shrink của NB23 (L0–L3). Đây là bằng chứng rằng job "ngày mai" chính là hệ thống đã được đánh giá, không phải một bản sao gần đúng. Lượt này là lượt **cold** và không tính vào phép đo.
'''))

CELLS.append(code(r'''
spark = (SparkSession.builder.master(CONFIG['spark_master']).appName('NB25_reference')
         .config('spark.driver.memory', CONFIG['driver_memory'])
         .config('spark.sql.shuffle.partitions', str(CONFIG['shuffle_partitions']))
         .config('spark.sql.adaptive.coalescePartitions.enabled', 'false')
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.sql.sources.partitionColumnTypeInference.enabled', 'false')
         .config('spark.sql.execution.arrow.pyspark.enabled', 'true')
         .config('spark.eventLog.enabled', 'true')
         .config('spark.eventLog.dir', (out / 'eventlog').resolve().as_uri())
         .config('spark.local.dir', str(scratch / 'spark'))
         .getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
ref_dir = scratch / 'ref'
ref_dir.mkdir()
t0 = time.perf_counter()
boosters = {m: load_booster(p) for m, p in J_BASE['models'].items()}
query_seconds['REF_MODEL_LOAD'] = round(time.perf_counter() - t0, 2)
t0 = time.perf_counter()
ref = j6_full(spark, J_BASE, boosters, str(ref_dir))
query_seconds['REF_J6_COLD'] = round(time.perf_counter() - t0, 2)
print('J6 tham chiếu (cold):', query_seconds['REF_J6_COLD'], 's', {k: round(v, 1) for k, v in ref['times'].items()}, ref['lam'], ref['status'])

cands = spark.read.parquet(str(ref_dir / 'cands')).toPandas()
final = spark.read.parquet(str(ref_dir / 'final')).toPandas()
mint = pd.read_parquet(ref_dir / 'mint.parquet')
months = [D.strftime('%Y-%m')]


def stored(st, models, extra=None):
    df = (spark.read.parquet(str(st / 'forecasts')).filter((F.col('horizon_type') == 'dayahead') & F.col('model').isin(models)
                                                           & F.col('origin_month').isin(months) & (F.col('origin') == ntz(D))))
    if extra is not None:
        df = df.filter(extra)
    return df.select('model', 'unique_id', F.col('h').cast('int').alias('h'), F.col('yhat').cast('double').alias('stored')).toPandas()


def compare(mine, theirs, label, keys=('model', 'unique_id', 'h')):
    j = mine.merge(theirs, on=list(keys), how='outer', indicator=True)
    both = j[j['_merge'] == 'both']
    err = (np.abs(both['yhat'] - both['stored']) / np.maximum(np.abs(both['stored']), 1e-3))
    worst = both.assign(err=err).groupby(list(keys[:1]) if 'model' in keys else [lambda _: 'all'])['err'].max().to_dict()
    ok = len(both) == len(j) and len(both) > 0 and float(err.max()) <= CONFIG['match_tol']
    require(label, ok, {'rows': len(j), 'only_one_side': int((j['_merge'] != 'both').sum()), 'max_rel_err': worst})


ref_store = pd.concat([stored(store19, ['SN48', 'SN336', 'SWA7']), stored(store21, ['GBM_L4', 'GBM_agg']),
                       stored(store21b, ['GBM_L4_kwh', 'GBM_L4_kwh_BU'])], ignore_index=True)
compare(cands[['model', 'unique_id', 'h', 'yhat']].astype({'yhat': float}), ref_store, 'J6_CANDIDATES_MATCH_STORED')
f_ok = len(final) == len(dims) * DA_H and final['yhat'].notna().all() and final['unique_id'].nunique() == len(dims)
require('J6_FINAL_COMPLETE', f_ok, {'rows': len(final), 'series': final['unique_id'].nunique()})
s23 = (spark.read.parquet(str(store23 / 'forecasts')).filter((F.col('origin') == ntz(D)) & F.col('model').isin(['RB_SEL', 'RB_GBM']))
       .select('model', 'reconciler', 'unique_id', F.col('h').cast('int').alias('h'), F.col('yhat').cast('double').alias('stored')).toPandas())
fin = final[final['level'] < 4][['unique_id', 'h', 'yhat']].astype({'yhat': float})
compare(fin, s23[(s23['model'] == 'RB_SEL') & (s23['reconciler'] == 'base')][['unique_id', 'h', 'stored']], 'J6_FINAL_MATCHES_NB23',
        keys=('unique_id', 'h'))
mi = mint[mint['level'] < 4][['unique_id', 'h', 'yhat']].astype({'yhat': float})
compare(mi, s23[(s23['model'] == 'RB_GBM') & (s23['reconciler'] == 'MinT-shrink')][['unique_id', 'h', 'stored']],
        'J6_MINT_SHRINK_MATCHES_NB23', keys=('unique_id', 'h'))
check('J6_RECONCILE_USED_RESIDUALS', ref['status'] == 'ok' and ref['resid_rows'] >= DA_H * CONFIG['resid_min_origins'],
      {'status': ref['status'], 'resid_rows': ref['resid_rows'], 'lambda': ref['lam']})

t0 = time.perf_counter()
j2ref = j2_local(spark, J_BASE, str(ref_dir))
query_seconds['REF_J2_COLD'] = round(time.perf_counter() - t0, 2)
loc = spark.read.parquet(str(ref_dir / 'local')).toPandas()
require('J2_OUTPUT_OK', len(loc) == (dims['level'] < 4).sum() * DA_H * len(CONFIG['local_models']) and np.isfinite(loc['yhat']).all(),
        {'rows': len(loc), 'status': loc['status'].value_counts().to_dict()})
spark.stop()
shutil.rmtree(ref_dir, ignore_errors=True)
'''))

# ---------------------------------------------------------------- 2. measurement
CELLS.append(md(r'''
## 2. Đo (D16c–d)

Mỗi cấu hình chạy `python nb25_job.py <cấu hình>` trong một tiến trình riêng (Spark của notebook đã dừng). Script = harness + `JOB_CODE` + `RUNNER`, tức đúng mã vừa được kiểm ở mục 1. Kết quả từng lần lặp được ghi ra JSON; log của tiến trình nằm trong `logs/`.
'''))

CELLS.append(code(r'''
script = scratch / 'nb25_job.py'
script.write_text(HARNESS_SRC + '\n' + JOB_CODE + '\n' + RUNNER, encoding='utf-8')
budget_s = CONFIG['config_budget_min'] * 60
K = CONFIG['strong_cores']
P8 = CONFIG['strong_partitions']


def cfg(name, job, k, partitions, n=None, priority=0, reps=None):
    return {'name': name, 'job': job, 'k': k, 'master': f'local[{k}]' if k else 'pandas', 'partitions': partitions, 'n': n,
            'priority': priority, 'min_reps': reps or CONFIG['min_reps'], 'max_reps': reps or CONFIG['max_reps'], 'budget_s': budget_s}


CONFIGS = ([cfg(f'J6_k{k}_p{P8}', 'J6', k, P8, priority=1) for k in sorted(K, reverse=True)]
           + [cfg(f'J2_k{k}_p{P8}', 'J2', k, P8, priority=2) for k in sorted(K, reverse=True)]
           + [cfg('J2_pandas', 'J2_pandas', 0, 0, priority=2, reps=CONFIG['pandas_reps'])]
           + [cfg(f'J6L4_k{max(K)}_n{n}', 'J6_L4', max(K), P8, n=n, priority=3) for n in sorted(CONFIG['sizeup_n'], reverse=True)]
           + [cfg(f'J6L4_k{k}_n{WEAK_N[k]}', 'J6_L4', k, P8, n=WEAK_N[k], priority=4) for k in K
              if f'J6L4_k{k}_n{WEAK_N[k]}' not in {f'J6L4_k{max(K)}_n{n}' for n in CONFIG['sizeup_n']}]
           + [cfg(f'J6_k{max(K)}_p{p}', 'J6', max(K), p, priority=5) for p in CONFIG['partition_sweep']])
print(pd.DataFrame(CONFIGS)[['name', 'job', 'master', 'partitions', 'n', 'priority', 'max_reps']].to_string(index=False))
env = dict(os.environ, PYSPARK_PYTHON=sys.executable, PYSPARK_DRIVER_PYTHON=sys.executable)
results, T_ALL = [], time.perf_counter()
for C in CONFIGS:
    elapsed_h = (time.perf_counter() - T_ALL) / 3600
    if elapsed_h > CONFIG['total_budget_h']:
        check(f"CONFIG_{C['name']}", True, f'bỏ: hết tổng ngân sách ({elapsed_h:.2f} h)', skip=True)
        continue
    work = scratch / 'work' / C['name']
    (work / 'tmp').mkdir(parents=True, exist_ok=True)
    (out / 'eventlog' / C['name']).mkdir(parents=True, exist_ok=True)
    C = dict(C, work=str(work), local_dir=str(work / 'tmp'), eventlog_uri=(out / 'eventlog' / C['name']).resolve().as_uri(),
             result=str(out / 'logs' / f"{C['name']}.json"))
    cfg_path = work / 'config.json'
    cfg_path.write_text(json.dumps(dict(J_BASE, run=C), indent=1), encoding='utf-8')
    t0 = time.perf_counter()
    with open(out / 'logs' / f"{C['name']}.log", 'w', encoding='utf-8') as logf:
        proc = subprocess.run([sys.executable, str(script), str(cfg_path)], stdout=logf, stderr=subprocess.STDOUT, env=env,
                              timeout=budget_s * 4 + 1800)
    r = read_json(C['result']) or {'error': f'no result (exit {proc.returncode})', 'reps': []}
    r['config'] = C
    results.append(r)
    walls = [x['wall_s'] for x in r.get('reps', [])]
    check(f"CONFIG_{C['name']}", not r.get('error') and len(walls) >= min(C['min_reps'], 3),
          {'reps': len(walls), 'median_s': round(float(np.median(walls)), 2) if walls else None, 'stop': r.get('stop'),
           'wall_total_s': round(time.perf_counter() - t0, 1), 'error': (r.get('error') or '')[-300:]})
    shutil.rmtree(work, ignore_errors=True)
query_seconds['MEASUREMENT_TOTAL'] = round(time.perf_counter() - T_ALL, 2)
'''))

# ---------------------------------------------------------------- 3. analysis
CELLS.append(md(r'''
## 3. Tổng hợp: median, CI, throughput, speedup, Karp–Flatt (D16e)

- **CI của median** theo hạng (chỉ có từ n = 8); dưới đó báo min/median/max và ghi "không có CI".
- **Throughput** = tổng công việc / tổng thời gian của các lần lặp (tương đương trung bình điều hòa của tốc độ).
- **Core-giây cho 1.000 dự báo** = wall × k / (số dự báo / 1.000).
- **Karp–Flatt** e = (1/S − 1/p)/(1 − 1/p), tính với p = k (lõi logic) và p = min(k, lõi vật lý). e gần như không đổi theo p là phần tuần tự thật; e tăng theo p là overhead hoặc trần phần cứng.
'''))

CELLS.append(code(r'''
raw, summ, runs_rows = [], [], []
for r in results:
    C = r['config']
    for rec in ([r['warmup']] if r.get('warmup') else []) + r.get('reps', []):
        raw.append({'config': C['name'], 'job': C['job'], 'k': C['k'], 'partitions': C['partitions'], 'n': C['n'], 'rep': rec['rep'],
                    'cold': rec['cold'], 'wall_s': rec['wall_s'], **{f'stage_{s}': v for s, v in rec['stages'].items()},
                    'n_series': rec['info'].get('n_series'), 'n_forecasts': rec['info'].get('n_forecasts')})
        runs_rows.append({'run_id': run_id, 'git_sha': CONFIG['build_commit'], 'protocol_tag': CONFIG['protocol_tag'], 'job': C['job'],
                          'stage': 'all', 'master': C['master'], 'cores_logical': ENV['cores_logical'], 'cores_physical': PHYS,
                          'shuffle_partitions': C['partitions'], 'input_partitions': None, 'aqe_coalesce': False,
                          'n_series': rec['info'].get('n_series'), 'n_origins': 1, 'n_rows_in': None,
                          'n_rows_out': rec['info'].get('n_forecasts'), 'rep': rec['rep'], 'cold_warm': 'cold' if rec['cold'] else 'warm',
                          'wall_s': round(rec['wall_s'], 3),
                          'series_per_s': (rec['info'].get('n_series') or 0) / rec['wall_s'],
                          'forecasts_per_s': (rec['info'].get('n_forecasts') or 0) / rec['wall_s'], 'start_ts': None,
                          'env_json': json.dumps({**ENV, 'config': C['name'], 'boot_s': r.get('boot_s'), 'model_load_s': r.get('model_load_s')},
                                                 default=str),
                          'event_log_path': f"eventlog/{C['name']}/"})
raw = pd.DataFrame(raw)
raw.to_csv(out / 'tables' / 'bench_raw.csv', index=False)
pd.DataFrame(runs_rows).to_parquet(store / 'runs.parquet', index=False)
warm = raw[~raw['cold']]
for name, g in warm.groupby('config', sort=False):
    w_ = g['wall_s'].to_numpy()
    C = next(r['config'] for r in results if r['config']['name'] == name)
    ci = rank_ci(w_)
    med = float(np.median(w_))
    nf, ns = float(g['n_forecasts'].iloc[0]), float(g['n_series'].iloc[0])
    cores = C['k'] if C['k'] else 1
    summ.append({'config': name, 'job': C['job'], 'k': C['k'], 'partitions': C['partitions'], 'n': C['n'], 'reps': len(w_),
                 'median_s': med, 'min_s': float(w_.min()), 'max_s': float(w_.max()),
                 'ci_lo_s': ci[0] if ci else np.nan, 'ci_hi_s': ci[1] if ci else np.nan,
                 'ci_within_5pct': bool(ci and ci[0] >= 0.95 * med and ci[1] <= 1.05 * med), 'ci_note': 'rank CI95' if ci else 'không có CI (n < 8)',
                 'n_series': ns, 'n_forecasts': nf, 'series_per_s': ns * len(w_) / w_.sum(), 'forecasts_per_s': nf * len(w_) / w_.sum(),
                 'core_s_per_1000_forecasts': med * cores / (nf / 1000),
                 **{c.replace('stage_', 'median_'): float(g[c].median()) for c in g.columns if c.startswith('stage_') and g[c].notna().any()}})
summ = pd.DataFrame(summ)
summ.to_csv(out / 'tables' / 'bench_summary.csv', index=False)
display(summ[['config', 'reps', 'median_s', 'ci_lo_s', 'ci_hi_s', 'ci_note', 'forecasts_per_s', 'core_s_per_1000_forecasts']].round(3))


def strong_table(job, prefix_partitions=P8, n=None):
    s = summ[(summ['job'] == job) & (summ['partitions'] == prefix_partitions)]
    if n is not None:
        s = s[s['n'] == n]
    s = s.sort_values('k')
    if s.empty or 1 not in set(s['k']):
        return pd.DataFrame()
    stage_cols = [c for c in s.columns if c.startswith('median_S')]
    t1 = s.loc[s['k'] == 1].iloc[0]
    rows = []
    for _, r in s.iterrows():
        k = int(r['k'])
        S = t1['median_s'] / r['median_s']
        p_phys = min(k, PHYS) if PHYS else None
        kf = lambda p: (1 / S - 1 / p) / (1 - 1 / p) if p and p > 1 else np.nan
        rows.append({'job': job, 'k': k, 'median_s': r['median_s'], 'speedup': S, 'efficiency': S / k, 'karp_flatt_logical': kf(k),
                     'p_physical': p_phys, 'karp_flatt_physical': kf(p_phys),
                     **{c.replace('median_', 'speedup_'): t1[c] / r[c] for c in stage_cols if pd.notna(r.get(c)) and r[c] > 0}})
    return pd.DataFrame(rows)


strong = pd.concat([strong_table('J6'), strong_table('J2')], ignore_index=True)
strong.to_csv(out / 'tables' / 'scaling_strong_karp_flatt.csv', index=False)
display(strong.round(3))
pandas_row = summ[summ['job'] == 'J2_pandas']
spark1 = summ[(summ['job'] == 'J2') & (summ['k'] == 1)]
if len(pandas_row) and len(spark1):
    check('J2_SPARK_OVERHEAD_VS_PANDAS', True, {'pandas_1core_s': float(pandas_row['median_s'].iloc[0]),
                                                'spark_local1_s': float(spark1['median_s'].iloc[0]),
                                                'overhead_pct': 100 * (float(spark1['median_s'].iloc[0]) / float(pandas_row['median_s'].iloc[0]) - 1)})

su = summ[(summ['job'] == 'J6_L4') & (summ['k'] == max(K))].sort_values('n')
sizeup = {}
if len(su) >= 2:
    b, a = np.polyfit(su['n'].astype(float), su['median_s'], 1)
    pred = a + b * su['n'].astype(float)
    r2 = 1 - ((su['median_s'] - pred) ** 2).sum() / ((su['median_s'] - su['median_s'].mean()) ** 2).sum()
    sizeup = {'a_fixed_s': float(a), 'b_s_per_household': float(b), 'r2': float(r2), 'points': len(su)}
pd.DataFrame([sizeup]).to_csv(out / 'tables' / 'sizeup_fit.csv', index=False)
weak = summ[(summ['job'] == 'J6_L4') & summ.apply(lambda r: r['k'] in WEAK_N and r['n'] == WEAK_N.get(r['k']), axis=1)].sort_values('k')
if len(weak) and 1 in set(weak['k']):
    weak = weak.assign(weak_efficiency=float(weak.loc[weak['k'] == 1, 'median_s'].iloc[0]) / weak['median_s'])
weak.to_csv(out / 'tables' / 'scaling_weak.csv', index=False)
parts = summ[(summ['job'] == 'J6') & (summ['k'] == max(K))].sort_values('partitions')
parts.to_csv(out / 'tables' / 'partition_sweep.csv', index=False)
print('Size-up:', sizeup)
display(weak[['config', 'k', 'n', 'median_s'] + (['weak_efficiency'] if 'weak_efficiency' in weak else [])].round(3))
display(parts[['config', 'partitions', 'median_s', 'min_s', 'max_s']].round(2))
j6k = summ[(summ['job'] == 'J6') & (summ['k'] == max(K)) & (summ['partitions'] == P8)]
if len(j6k):
    check('DESIGN_TARGET_J6_UNDER_60_MIN', float(j6k['median_s'].iloc[0]) < 60 * CONFIG['design_target_j6_min'],
          {'median_min': round(float(j6k['median_s'].iloc[0]) / 60, 2), 'target_min': CONFIG['design_target_j6_min']})
check('MEASUREMENT_POINTS_WITH_CI', True, {'with_ci_5pct': int(summ['ci_within_5pct'].sum()), 'points': len(summ)})

# T9: single measurements of earlier jobs (J1 = NB18, J3 = NB21/NB21b fits, J7-J10, ...) from the attached runs tables
t9 = []
for label, root in (('NB18', data_root), ('NB19', store19), ('NB21', store21), ('NB21b', store21b), ('NB23', store23)):
    p = root / 'runs.parquet'
    if p.is_file():
        t9.append(pd.read_parquet(p).assign(source=label))
t9 = pd.concat(t9 + [pd.DataFrame(runs_rows).assign(source='NB25')], ignore_index=True) if t9 else pd.DataFrame(runs_rows)
t9.to_csv(out / 'tables' / 'runs_all_T9.csv', index=False)
print('T9:', t9.groupby('source').size().to_dict())
'''))

# ---------------------------------------------------------------- 4. figures
CELLS.append(md(r'''
## 4. Hình

- **G1:** strong scaling của J6 và J2: speedup theo số lõi, cùng speedup tuyến tính, đường Amdahl tính trên min(k, số lõi vật lý) với f = Karp–Flatt (p vật lý) của J6, và trần lõi vật lý.
- **G2:** thời gian từng bước của J6 theo số lõi.
- **G3:** size-up (thời gian theo số hộ, có đường fit) và hiệu suất weak scaling.
- **G4:** quét partition của J6 trên `local[4]` (điểm rời, không nối, theo quy tắc 12 của Hoefler).
'''))

CELLS.append(code(r'''
INK, INK2, GRID = '#1f2328', '#59636e', '#e6e8eb'
PALETTE = ['#2a78d6', '#d4a017', '#2f9e6e', '#c2408a', '#8a5cd1', '#e0662f', '#5c6b7a']
plt.rcParams.update({'axes.spines.top': False, 'axes.spines.right': False, 'axes.edgecolor': INK2,
                     'axes.grid': True, 'grid.color': GRID, 'grid.linewidth': 0.8, 'font.size': 9.5})
JOB_COL = {'J6': PALETTE[0], 'J2': PALETTE[1]}
fig, ax = plt.subplots(figsize=(6.8, 4.2))
kk = np.array(sorted(K), float)
ax.plot(kk, kk, ls='--', color=INK2, lw=1, label='Tuyến tính')
if len(strong):
    j6s = strong[strong['job'] == 'J6']
    if len(j6s) and (j6s['k'] == max(K)).any():
        # Amdahl on the cores that really work in parallel: p_eff = min(k, physical cores), f = Karp-Flatt at p_eff (the logical
        # e(4) would treat hyper-threads as cores and draw a curve below the measured k = 2 point)
        col = 'karp_flatt_physical' if PHYS else 'karp_flatt_logical'
        f = float(j6s.loc[j6s['k'] == max(K), col].iloc[0])
        if np.isfinite(f):
            kg = np.linspace(1, max(K), 61)
            pe = np.minimum(kg, PHYS) if PHYS else kg
            ax.plot(kg, 1 / (np.clip(f, 0, 1) + (1 - np.clip(f, 0, 1)) / pe), ls=':', color=PALETTE[6], lw=1.4,
                    label=f'Amdahl trên min(k, {PHYS or "k"}) lõi, f(J6) = {f:.2f}')
    for job, g in strong.groupby('job'):
        ax.plot(g['k'], g['speedup'], '-o', color=JOB_COL.get(job, INK), lw=1.6, ms=5, label=f'{job} (đo)')
if PHYS:
    ax.axhline(PHYS, color=PALETTE[3], lw=1, ls='-.', label=f'Trần lõi vật lý = {PHYS}')
ax.set_xticks(sorted(K)); ax.set_xlabel('Số lõi logic k (local[k])'); ax.set_ylabel('Speedup T(1)/T(k)')
ax.set_title('G1 — Strong scaling, J6 "ngày mai" và J2 local', loc='left', fontsize=10)
ax.legend(frameon=False, fontsize=8, loc='upper left')
fig.tight_layout(); fig.savefig(out / 'figures' / 'G1_strong_scaling.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

j6 = summ[(summ['job'] == 'J6') & (summ['partitions'] == P8)].sort_values('k')
stage_cols = [c for c in j6.columns if c.startswith('median_S') and j6[c].notna().any()]
if len(j6) and stage_cols:
    fig, ax = plt.subplots(figsize=(7.2, 3.6))
    left = np.zeros(len(j6))
    for i, c in enumerate(stage_cols):
        v = j6[c].fillna(0).to_numpy()
        ax.barh([f'local[{k}]' for k in j6['k']], v, left=left, color=PALETTE[i % len(PALETTE)], height=0.55, edgecolor='white',
                linewidth=1, label=c.replace('median_', ''))
        left += v
    ax.set_xlabel('Giây (median theo bước)'); ax.grid(axis='y', visible=False)
    ax.set_title('G2 — J6 theo bước và số lõi', loc='left', fontsize=10)
    ax.legend(frameon=False, fontsize=8, loc='upper left', bbox_to_anchor=(1.01, 1.0))
    fig.tight_layout(); fig.savefig(out / 'figures' / 'G2_j6_stages.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

fig, axes = plt.subplots(1, 2, figsize=(10, 3.7))
if len(su):
    axes[0].errorbar(su['n'], su['median_s'], yerr=[su['median_s'] - su['min_s'], su['max_s'] - su['median_s']], fmt='o', color=PALETTE[0],
                     ms=5, capsize=3, label='median (thanh: min–max)')
    if sizeup:
        ng = np.linspace(0, su['n'].max() * 1.05, 50)
        axes[0].plot(ng, sizeup['a_fixed_s'] + sizeup['b_s_per_household'] * ng, color=INK, lw=1.2,
                     label=f"T = {sizeup['a_fixed_s']:.1f} s + {1000 * sizeup['b_s_per_household']:.2f} s/1.000 hộ")
    axes[0].set_xlabel('Số hộ n'); axes[0].set_ylabel('Giây'); axes[0].legend(frameon=False, fontsize=8)
axes[0].set_title(f'Size-up pipeline hộ, local[{max(K)}]', loc='left', fontsize=9.5)
if len(weak) and 'weak_efficiency' in weak:
    axes[1].plot(weak['k'], weak['weak_efficiency'], '-o', color=PALETTE[2], lw=1.6, ms=5)
    axes[1].axhline(1, color=INK2, lw=0.8, ls='--')
    for _, r in weak.iterrows():
        axes[1].annotate(f"n = {int(r['n'])}", (r['k'], r['weak_efficiency']), textcoords='offset points', xytext=(4, 6), fontsize=8, color=INK2)
    axes[1].set_xticks(sorted(K))
axes[1].set_xlabel('Số lõi logic k'); axes[1].set_ylabel('T(1, n₁) / T(k, n_k)')
axes[1].set_title('Weak scaling (lý tưởng = 1)', loc='left', fontsize=9.5)
fig.suptitle('G3 — Size-up và weak scaling', x=0.01, ha='left', fontsize=10)
fig.tight_layout(); fig.savefig(out / 'figures' / 'G3_sizeup_weak.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

if len(parts):
    fig, ax = plt.subplots(figsize=(5.8, 3.4))
    x = np.arange(len(parts))
    ax.errorbar(x, parts['median_s'], yerr=[parts['median_s'] - parts['min_s'], parts['max_s'] - parts['median_s']], fmt='o',
                color=PALETTE[0], ms=6, capsize=3)
    ax.set_xticks(x, [str(int(p)) for p in parts['partitions']]); ax.set_xlabel('spark.sql.shuffle.partitions')
    ax.set_ylabel('Giây (median, thanh min–max)')
    ax.set_title(f'G4 — J6 theo số partition, local[{max(K)}]', loc='left', fontsize=10)
    fig.tight_layout(); fig.savefig(out / 'figures' / 'G4_partition_sweep.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)
'''))

# ---------------------------------------------------------------- 5. manifest
CELLS.append(md(r'''
## 5. Kho, manifest và gói bằng chứng
'''))

CELLS.append(code(r'''
files = []
for p in sorted(store.rglob('*')):
    if p.is_file() and not p.name.startswith(('.', '_')):
        files.append({'path': p.relative_to(store).as_posix(), 'bytes': p.stat().st_size, 'sha256': sha256(p)})
manifest = {'run_id': run_id, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
            'build_commit': CONFIG['build_commit'], 'protocol_sha256': CONFIG['protocol_sha256'], 'harness_sha256': CONFIG['harness_sha256'],
            'input_data_manifest_sha256': DATA_HASH,
            **{f'input_store{k}_manifest_sha256': MANIFESTS[k]['store_files_manifest_sha256'] for k in MANIFESTS},
            'env': ENV, 'files': files}
manifest['store_files_manifest_sha256'] = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()
(store / 'STORE_MANIFEST.json').write_text(json.dumps(manifest, indent=2, default=str), encoding='utf-8')
summary = {'run_id': run_id, 'notebook': '25_scaling_throughput_cpu.ipynb', 'checks': checks, 'query_seconds': query_seconds, 'env': ENV,
           'reference_j6': {k: v for k, v in ref.items()}, 'bench_summary': summ.to_dict('records'), 'strong': strong.to_dict('records'),
           'sizeup': sizeup, 'store_files_manifest_sha256': manifest['store_files_manifest_sha256']}
(out / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
(out / 'config.json').write_text(json.dumps(CONFIG, ensure_ascii=False, indent=2), encoding='utf-8')
pd.DataFrame(checks).to_csv(out / 'checks.csv', index=False)
archive = out.with_name(run_id + '_EVIDENCE.zip')
with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as bundle:
    for p in sorted(out.rglob('*')):
        if p.is_file():
            bundle.write(p, run_id + '/' + p.relative_to(out).as_posix())
shutil.rmtree(scratch, ignore_errors=True)
print(pd.DataFrame(checks)['status'].value_counts().to_dict(), {k: round(v / 60, 1) for k, v in query_seconds.items()}, 'phút')
display(FileLink(str(archive)))
'''))

notebook = {'cells': CELLS,
            'metadata': {'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'},
                         'language_info': {'name': 'python'}},
            'nbformat': 4, 'nbformat_minor': 5}
for i, cell in enumerate(notebook['cells']):
    cell['id'] = f'nb25-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol commit', PROTOCOL_COMMIT, '| build commit', BUILD_COMMIT, '| harness', HARNESS_SHA256[:12])
