"""Build 34_feeder_size_robustness_cpu.ipynb: protocol P6 (decision D25), reconciliation conclusions vs pseudo-feeder size/split.

Five L3 variants (S25, S50, S100 with seed 20131101; S50-r1/r2 with seeds 20131102/03) are re-split with the NB18 rule,
aggregated with the NB24 matrix path, scaled with the NB18 J1e code, forecast with the saved NB21 GBM_agg EVAL-refit booster
(eval_only base path), reconciled per EVAL origin with the harness, and tested at L3 (H3: MinT-wls vs base) as in NB23.
"""

import ast
import hashlib
import json
import pprint
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '34_feeder_size_robustness_cpu.ipynb'
HARNESS = (HERE / 'v2_harness.py').read_text(encoding='utf-8')
COMMON = (HERE / 'nb29_common.py').read_text(encoding='utf-8')
PROTOCOL_TAG = 'v2-ext-protocol'
TAGGED_FILES = ['00_README_QUY_UOC_CHUNG.md', 'P6_NB34_co_lo_gia_lap.md']
LATER_FILES = ['P6_NB34_CACH_HIEU.md', 'AMENDMENTS.md']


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


NB25_JOB = assigned_string(HERE / 'build_scaling_notebook.py', 'JOB_CODE')
NB25_JOB_SHA = hashlib.sha256(NB25_JOB.encode('utf-8')).hexdigest()
assert 'def load_booster(path):' in NB25_JOB and 'class BoosterRef:' in NB25_JOB and 'def _long(df, models):' in NB25_JOB

_m21 = json.loads((HERE / 'V2_21_GBM_20261111T075233Z' / 'STORE' / 'STORE_MANIFEST.json').read_text(encoding='utf-8'))
_m21b = json.loads((HERE / 'V2_21B_GBMID_20261111T133333Z' / 'STORE' / 'STORE_MANIFEST.json').read_text(encoding='utf-8'))
_m23 = json.loads((HERE / 'V2_23_SELREC_20261111T195548Z' / 'STORE' / 'STORE_MANIFEST.json').read_text(encoding='utf-8'))
_c23 = json.loads((HERE / 'V2_23_SELREC_20261111T195548Z' / 'config.json').read_text(encoding='utf-8'))
_p2 = json.loads((HERE / 'protocol_v2.json').read_text(encoding='utf-8'))
assert _p2['hierarchy']['feeder_size'] == 50 and _p2['hierarchy']['feeder_min'] == 25 and _p2['hierarchy']['feeder_seed'] == 20131101
assert _c23['resid_origins'] == 28 and _c23['resid_min_origins'] == 7
DATA_SHA = '196a0b014bbbad8b092f115a30100962be8e34028c063bf7d26b3a3d7f958ac5'
for m in (_m21, _m21b, _m23):
    assert m['input_data_manifest_sha256'] == DATA_SHA

P6_FROZEN = {
    'variants': {'S25': {'size': 25, 'min': 13, 'seed': 20131101}, 'S50': {'size': 50, 'min': 25, 'seed': 20131101},
                 'S100': {'size': 100, 'min': 50, 'seed': 20131101}, 'S50-r1': {'size': 50, 'min': 25, 'seed': 20131102},
                 'S50-r2': {'size': 50, 'min': 25, 'seed': 20131103}},
    'control_variant': 'S50', 'robust_seed_columns': {'S50-r1': 'feeder_id_s1', 'S50-r2': 'feeder_id_s2'}, 'expected_s50_feeders': 89,
    'resid_origins': 28, 'resid_min_origins': 7, 'bootstrap_B': 2000, 'seed': 20131101,
    'h3_methods': ['MinT-wls', 'MinT-shrink'], 'scale_window': _p2['scale_window_ts_end'], 'scale_min_present_share': 0.95,
    'input_min_present_share': 0.95, 'gbm_features': _m21['features'], 'forecast_rel_tol': 1e-5, 'forecast_bad_share_max': 1e-4,
    'coherence_tol': 1e-6, 'series_rel_tol': 1e-6, 'dims_rel_tol': 1e-9, 's50_vs_nb23_tol': 1e-5, 'protocol_tag': PROTOCOL_TAG,
}
ORIGINS = {'SEL': ['2013-09-01', '2013-10-31', 61], 'EVAL': ['2013-11-01', '2014-02-27', 119]}


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


CELLS = []
CELLS.append(md(r'''
# NB34 — Độ vững của kết luận điều hòa theo cỡ và cách chia lộ giả lập (P6, quyết định D25)

Cấp L3 là lộ giả lập khoảng 50 hộ, chia ngẫu nhiên tất định với seed 20131101. H3 (MinT-wls cải thiện L3 so với dự báo gốc) và lợi ích của MinT-shrink có thể phụ thuộc vào cách chia này. Notebook chạy lại phép điều hòa với năm biến thể:

| Mã | Cỡ lộ | feeder_min | Seed chia |
|---|---|---|---|
| S25 | 25 | 13 | 20131101 |
| S50 | 50 | 25 | 20131101 (đối chứng: phải tái lập 89 lộ của NB18) |
| S100 | 100 | 50 | 20131101 |
| S50-r1 | 50 | 25 | 20131102 |
| S50-r2 | 50 | 25 | 20131103 |

Với mỗi biến thể, notebook làm năm bước:

1. Chia lộ bằng đúng quy tắc NB18.
2. Dựng chuỗi L3 bằng đường ma trận thưa của NB24, rồi tính s48 và ν bằng mã J1e của NB18.
3. Dự báo L3 bằng booster `GBM_agg` đã lưu của NB21. NB21 chỉ lưu booster EVAL-refit, nên đây là đường `eval_only`: chỉ chấm 119 origin EVAL, và phần dư cho MinT lấy từ các origin EVAL trước đó.
4. Điều hòa nền RB_GBM (GBM_agg ở L0–L3, GBM_L4_kwh ở L4) bằng sáu phương pháp của harness.
5. Kiểm định H3 ở L3 như NB23.

**Tiêu chí H3 vững:** ở cả năm biến thể, cận trên khoảng tin cậy 95% của chênh lệch MASE48 (MinT-wls − base) ở L3 nhỏ hơn 0.

Giao thức nằm ở `protocol_ext/P6_NB34_co_lo_gia_lap.md`; các cách hiểu đã chốt ở `protocol_ext/P6_NB34_CACH_HIEU.md`.

### Chạy trên Kaggle

1. **Chạy thử FIXTURE trước:** đặt `FIXTURE = True` rồi *Run All*. Ô này dùng dữ liệu, dự báo và booster giả, và không đọc dữ liệu thật.
2. **Lượt thật:** giữ `FIXTURE = False` và gắn bốn input. Chỉ cần CPU. Thời gian dự kiến 1,5–2,5 giờ.
   - `v2-hierarchy-data`
   - **toàn bộ** output NB21 (`V2_21_GBM_20261111T075233Z`, cả thư mục `models/`)
   - output NB21b
   - output NB23 (không bắt buộc, chỉ để đối chiếu S50 với NB23)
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

Mọi tham số của P6 nằm trong `P6_FROZEN`, nhúng lúc dựng notebook. Ở lượt thật, notebook dừng nếu `CONFIG` khác `P6_FROZEN`.
'''))

CONFIG_TEXT = '''
CONFIG = {
    'input_root': '/kaggle/input',
    'output_root': '/kaggle/working',
    'scratch_root': '/tmp',
    'data_root': '', 'store21_root': '', 'store21b_root': '', 'store23_root': '',   # trống: tìm theo hash manifest
    'verify_input_hashes': True,
    'expected_data_manifest_sha256': %r,
    'expected_store21_manifest_sha256': %r,
    'expected_store21b_manifest_sha256': %r,
    'expected_store23_manifest_sha256': %r,
    'expected_series': 4467,
    'expected_households': 4367,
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
    'fixture': False,
}
ORIGINS = %s
P6_FROZEN = %s
P6_FROZEN_ORIGINS = dict(ORIGINS)
''' % (DATA_SHA, _m21['store_files_manifest_sha256'], _m21b['store_files_manifest_sha256'], _m23['store_files_manifest_sha256'],
       '\n'.join(f'    {k!r}: {v!r},' for k, v in P6_FROZEN.items() if k != 'protocol_tag'),
       PROTOCOL_TAG, PROTOCOL_COMMIT, TAG_TIME, pprint.pformat(PROTOCOL_SHA, width=110), BUILD_COMMIT, HARNESS_SHA256, COMMON_SHA256,
       NB25_JOB_SHA, pprint.pformat(ORIGINS, width=110), pprint.pformat(P6_FROZEN, width=110, sort_dicts=False, compact=True))
CELLS.append(code(CONFIG_TEXT))

CELLS.append(md(r'''
## Harness dùng chung (`v2_harness.py`), hàm chung NB29–NB36 (`nb29_common.py`) và JOB_CODE của NB25, nguyên văn

NB34 dùng ba hàm của JOB_CODE NB25: `load_booster`, `BoosterRef` và `_long`.
'''))
CELLS.append(code(HARNESS))
CELLS.append(code(COMMON))
CELLS.append(code(NB25_JOB))

# ---------------------------------------------------------------- FIXTURE
CELLS.append(md(r'''
## FIXTURE — kiểm thử toàn notebook trên dữ liệu giả

Đặt `FIXTURE = True` rồi chọn *Run All*. Ô này sinh bốn input giả:

- **DATA:** 223 hộ trong bốn ô (60, 45, 110 và 8 hộ), từ 31/08 đến 22/11/2013. L0–L4 và `dim_series` được tính bằng pandas.
- **STORE21:** dự báo `GBM_agg` L0–L3 giả, kèm một booster XGBoost nhỏ trong `models/GBM_agg_eval`.
- **STORE21b:** dự báo `GBM_L4_kwh` giả.

Cửa sổ thang đo thu nhỏ còn tháng 9/2013; EVAL còn 21 origin, có một ngày bị che. Ô này không đọc dữ liệu thật.
'''))

CELLS.append(code(r'''
FIXTURE = False
FIXTURE_ROOT = '/tmp/nb34_fixture'
from pyspark.sql import SparkSession, Window


def nb34_spark(master, memory, local_dir, eventlog_dir=None):
    b = (SparkSession.builder.master(master).appName('NB34_feeder_size').config('spark.driver.memory', memory)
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


def assign_feeders(spark, hh, size, minimum, seed):
    """NB18 feeder rule, verbatim: row_number in (tariff, acorn_grp) by xxhash64(meter_id, seed); last partial < minimum merges."""
    sdf = spark.createDataFrame(hh[['meter_id', 'tariff', 'acorn_grp']].astype(object))
    cell = Window.partitionBy('tariff', 'acorn_grp')
    rn = F.row_number().over(cell.orderBy(F.xxhash64('meter_id', F.lit(seed)), 'meter_id'))
    n = F.count('*').over(cell)
    full = F.floor(n / size)
    raw = F.floor((rn - 1) / size)
    last_ok = F.when(n % size >= minimum, full).otherwise(full - 1)
    sdf = sdf.withColumn('fidx', F.when(n < size, F.lit(0)).otherwise(F.least(raw, last_ok)).cast('int'))
    out = sdf.toPandas()
    out['feeder_id'] = out['tariff'] + '/' + out['acorn_grp'] + '/F' + out['fidx'].map(lambda v: f'{int(v):03d}')
    return out.set_index('meter_id')['feeder_id']


def pandas_scale(df, ne, s0, s1, share):
    """NB18 J1e in pandas (fixture only): s48 on present-meter means, lag 48 slots, over [s0, s1]."""
    sub = df[(df['ds'] >= s0 - pd.Timedelta(days=1)) & (df['ds'] <= s1)].sort_values('ds')
    ok = ~sub['is_masked'] & (sub['n_meters'] >= np.ceil(sub['n_expected'] * share)) & (sub['n_meters'] > 0)
    ybar = (sub['y'] / sub['n_meters']).where(ok)
    y48 = ybar.shift(48)
    keep = (sub['ds'] >= s0).to_numpy()
    ybar, y48, ds = ybar[keep], y48[keep], sub['ds'][keep]
    pair = ybar.notna() & y48.notna()
    d = (ybar - y48)[pair]
    return {'s48_mae': ne * float(d.abs().mean()), 's48_mse': ne ** 2 * float((d ** 2).mean()), 's48_pairs': int(pair.sum()),
            'mean_load_scale': ne * float(ybar.mean()), 'energy_28d': ne * float(ybar[ds > s1 - pd.Timedelta(days=28)].mean()) * 28 * 48}


def make_fixture_34(root):
    """Synthetic DATA (NB18 layout, L0-L4 + dims), STORE21 (GBM_agg forecasts + a small booster), STORE21b (GBM_L4_kwh). Nothing real is read."""
    import shutil
    import xgboost as xgb
    root = Path(root)
    shutil.rmtree(root, ignore_errors=True)
    rng = np.random.default_rng(3401)
    labels = pd.date_range('2013-08-31 00:30', '2013-11-22 00:00', freq='30min')
    masked = (labels > pd.Timestamp('2013-11-10')) & (labels <= pd.Timestamp('2013-11-11'))
    hour = (labels - pd.Timedelta(minutes=30)).hour.to_numpy()
    shape = 0.15 + 0.45 * np.exp(-((hour - 19) / 2.5) ** 2)
    rows = []
    for (t, a), n in {('Std', 'Affluent'): 60, ('Std', 'Adversity'): 45, ('ToU', 'Affluent'): 110, ('ToU', 'Other-U'): 8}.items():
        rows += [{'meter_id': f'MAC8{len(rows) + i:05d}', 'tariff': t, 'acorn_grp': a} for i in range(n)]
    hh = pd.DataFrame(rows)
    spark_fx = nb34_spark('local[2]', '3g', root / 'spark_fx')
    for col, seed in (('feeder_id', 20131101), ('feeder_id_s1', 20131102), ('feeder_id_s2', 20131103)):
        hh[col] = hh['meter_id'].map(assign_feeders(spark_fx, hh, 50, 25, seed))
    hh['l1_id'] = 'Total/' + hh['tariff']
    hh['l2_id'] = hh['l1_id'] + '/' + hh['acorn_grp']
    hh['l3_id'] = 'Total/' + hh['feeder_id']
    hh['l4_id'] = hh['l3_id'] + '/' + hh['meter_id']
    hh = hh.sort_values('meter_id').reset_index(drop=True)
    base_load = 0.3 + rng.random(len(hh))
    Y = base_load[:, None] * shape[None, :] * rng.lognormal(0, 0.4, (len(hh), len(labels)))
    Y[(rng.random(Y.shape) < 0.01) & (labels < pd.Timestamp('2013-10-15'))[None, :]] = np.nan     # gaps before EVAL only
    Y[:, masked] = np.nan
    l4 = {u: Y[i] for i, u in enumerate(hh['l4_id'])}
    groups = {'Total': list(hh['l4_id'])}
    parent = {}
    for col, pcol in (('l1_id', None), ('l2_id', 'l1_id'), ('l3_id', 'l2_id')):
        for k, g in hh.groupby(col):
            groups[k] = list(g['l4_id'])
            parent[k] = 'Total' if pcol is None else g[pcol].iloc[0]
    level_of = {'Total': 0, **{k: 1 for k in hh['l1_id']}, **{k: 2 for k in hh['l2_id']}, **{k: 3 for k in hh['l3_id']}}
    d = root / 'input' / 'v2-hierarchy-data-fixture' / 'DATA'
    frames = {}
    for k, l in level_of.items():
        M_ = np.vstack([l4[m] for m in groups[k]])
        nm = (~np.isnan(M_)).sum(0).astype('int32')
        y = np.where(nm > 0, np.nansum(M_, 0), np.nan)
        frames[k] = pd.DataFrame({'unique_id': k, 'ds': labels.astype('datetime64[us]'), 'y': y, 'n_meters': nm,
                                  'n_expected': np.int32(len(groups[k])), 'is_masked': masked, 'is_complete': (nm == len(groups[k])) & ~masked})
    for u, y in l4.items():
        nm = (~np.isnan(y)).astype('int32')
        frames[u] = pd.DataFrame({'unique_id': u, 'ds': labels.astype('datetime64[us]'), 'y': y, 'n_meters': nm, 'n_expected': np.int32(1),
                                  'is_masked': masked, 'is_complete': (nm == 1) & ~masked})
    for lvl in range(5):
        p = d / 'series_all_levels' / f'level={lvl}'
        p.mkdir(parents=True)
        pd.concat([f for k, f in frames.items() if (level_of.get(k, 4) == lvl)]).to_parquet(p / 'part-0.parquet', index=False)
    s0, s1 = [pd.Timestamp(x) for x in ('2013-09-01 00:30', '2013-10-01 00:00')]
    dim = []
    for k, f in frames.items():
        lvl = level_of.get(k, 4)
        r = hh[hh['l4_id'] == k].iloc[0] if lvl == 4 else None
        ne = len(groups[k]) if lvl < 4 else 1
        t = None if lvl == 0 else (r['tariff'] if lvl == 4 else k.split('/')[1])
        a = None if lvl < 2 else (r['acorn_grp'] if lvl == 4 else k.split('/')[2])
        dim.append({'unique_id': k, 'level': lvl, 'parent_id': parent.get(k) if lvl < 4 else r['l3_id'], 'tariff': t, 'acorn_grp': a,
                    'feeder_id': (k[len('Total/'):] if lvl == 3 else (r['feeder_id'] if lvl == 4 else None)), 'n_households': ne,
                    **pandas_scale(f, ne, s0, s1, 0.95)})
    dim = pd.DataFrame(dim)
    dim['mase_eligible'] = dim['s48_mae'].gt(0)
    dim = dim.sort_values(['level', 'unique_id']).reset_index(drop=True)
    dim.to_parquet(d / 'dim_series.parquet', index=False)
    hh.to_parquet(d / 'dim_household.parquet', index=False)
    dman = write_manifest(d, 'DATA_MANIFEST.json', 'data_files_manifest_sha256',
                          {'run_id': 'V2_18_FIXTURE', 'fixture': True, 'history': ['2013-08-31 00:30', '2013-11-22 00:00']})

    origins = pd.date_range('2013-11-01', '2013-11-21', freq='D')

    def fc_frame(ids, model, lvl_of):
        out_ = []
        for o in origins:
            lab = pd.date_range(o + pd.Timedelta(minutes=30), periods=48, freq='30min')
            hr = (lab - pd.Timedelta(minutes=30)).hour.to_numpy()
            sh = 0.15 + 0.45 * np.exp(-((hr - 19) / 2.5) ** 2)
            for u in ids:
                ml = np.nanmean(frames[u]['y'].to_numpy()) / np.nanmean(shape)
                out_.append(pd.DataFrame({'run_id': 'FIXTURE', 'horizon_type': 'dayahead', 'model': model, 'reconciler': 'base',
                                          'level': np.int8(lvl_of(u)), 'unique_id': u, 'origin': o, 'ds': lab, 'h': np.arange(1, 49, dtype='int16'),
                                          'yhat': (ml * sh * rng.lognormal(0, 0.05, 48)).astype('float32'), 'origin_month': o.strftime('%Y-%m')}))
        f_ = pd.concat(out_, ignore_index=True)
        f_['origin'] = f_['origin'].astype('datetime64[us]')
        f_['ds'] = f_['ds'].astype('datetime64[us]')
        return f_

    s21 = root / 'input' / 'nb21-fixture' / 'V2_21_GBM_FIXTURE' / 'STORE'
    (s21 / 'forecasts').mkdir(parents=True)
    fc_frame(list(level_of), 'GBM_agg', level_of.get).to_parquet(s21 / 'forecasts', partition_cols=['horizon_type', 'model', 'origin_month'], index=False)
    m21 = write_manifest(s21, 'STORE_MANIFEST.json', 'store_files_manifest_sha256',
                         {'run_id': 'V2_21_GBM_FIXTURE', 'input_data_manifest_sha256': dman['data_files_manifest_sha256'], 'features': GBM_FEATURES, 'fixture': True})
    Xb = rng.random((600, len(GBM_FEATURES))).astype('float32')
    bst = xgb.train({'objective': 'reg:absoluteerror', 'max_depth': 3, 'eta': 0.3, 'nthread': 1},
                    xgb.DMatrix(Xb, label=0.8 + 0.4 * Xb[:, 0] + 0.1 * rng.random(600)), num_boost_round=20)
    (s21.parent / 'models' / 'GBM_agg_eval').mkdir(parents=True)
    bst.save_model(str(s21.parent / 'models' / 'GBM_agg_eval' / 'booster.ubj'))
    s21b = root / 'input' / 'nb21b-fixture' / 'V2_21B_GBMID_FIXTURE' / 'STORE'
    (s21b / 'forecasts').mkdir(parents=True)
    fc_frame(list(hh['l4_id']), 'GBM_L4_kwh', lambda u: 4).to_parquet(s21b / 'forecasts', partition_cols=['horizon_type', 'model', 'origin_month'], index=False)
    m21b = write_manifest(s21b, 'STORE_MANIFEST.json', 'store_files_manifest_sha256',
                          {'run_id': 'V2_21B_GBMID_FIXTURE', 'input_data_manifest_sha256': dman['data_files_manifest_sha256'], 'fixture': True})
    return {'data': dman['data_files_manifest_sha256'], 'store21': m21['store_files_manifest_sha256'], 'store21b': m21b['store_files_manifest_sha256'],
            'series': len(dim), 'households': len(hh), 'feeders_s50': hh['feeder_id'].nunique()}


if FIXTURE:
    fx = make_fixture_34(FIXTURE_ROOT)
    print('FIXTURE:', fx)
    ORIGINS = {'SEL': ['2013-10-25', '2013-10-31', 7], 'EVAL': ['2013-11-01', '2013-11-21', 21]}
    CONFIG.update({'input_root': FIXTURE_ROOT + '/input', 'output_root': FIXTURE_ROOT + '/working', 'scratch_root': FIXTURE_ROOT + '/scratch',
                   'expected_data_manifest_sha256': fx['data'], 'expected_store21_manifest_sha256': fx['store21'],
                   'expected_store21b_manifest_sha256': fx['store21b'], 'expected_store23_manifest_sha256': 'none-in-fixture',
                   'expected_series': fx['series'], 'expected_households': fx['households'], 'expected_s50_feeders': fx['feeders_s50'],
                   'scale_window': ['2013-09-01 00:30', '2013-10-01 00:00'], 'bootstrap_B': 200,
                   'spark_master': 'local[2]', 'cores': 2, 'driver_memory': '3g', 'shuffle_partitions': 8, 'fixture': True})
'''))

# ---------------------------------------------------------------- setup
CELLS.append(md(r'''
## Khởi tạo: cấu hình, môi trường, tag, đầu vào
'''))

CELLS.append(code(r'''
from datetime import datetime, timezone
import shutil, time, zipfile
import matplotlib
import matplotlib.pyplot as plt
import scipy.sparse as sp
from scipy import stats
from IPython.display import display

NOTEBOOK = '34_feeder_size_robustness_cpu.ipynb'
T0, T0_UTC = time.perf_counter(), utc_now()
run_id = 'V2_34_FEEDERSIZE_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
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
dev = config_deviations(CONFIG, P6_FROZEN)
if ORIGINS != P6_FROZEN_ORIGINS:
    dev['ORIGINS'] = {'protocol': P6_FROZEN_ORIGINS, 'config': ORIGINS}
if FIXTURE:
    checks.add('CONFIG_MATCHES_PROTOCOL', True, {'fixture_overrides': sorted(dev)}, rule='Lượt thật: CONFIG trùng P6_FROZEN', skip=True)
else:
    checks.require('CONFIG_MATCHES_PROTOCOL', not dev, dev or 'trùng mọi khóa', rule='Không đổi tham số, ngưỡng, seed, biến thể đã ghi trong P6')

IR = Path(CONFIG['input_root'])
DATA_HASH = CONFIG['expected_data_manifest_sha256']


def locate(key, name, expected, must_have, label, optional=False):
    if CONFIG[key]:
        return Path(CONFIG[key])
    hits = find_manifests(IR, name, lambda v: v.get('store_files_manifest_sha256' if name == 'STORE_MANIFEST.json' else 'data_files_manifest_sha256') == expected,
                          must_have)
    if optional and not hits:
        checks.add(label + '_FOUND', False, 'không gắn (không bắt buộc)', rule=f'{label} không bắt buộc', skip=True)
        return None
    hits = sorted(hits, key=lambda h: (len(str(h)), str(h)))
    checks.require(label + '_FOUND', len(hits) >= 1, {'chosen': str(hits[0]) if hits else None, 'duplicates_same_hash': [str(h) for h in hits[1:]]},
                   rule=f'Ít nhất một {label} có hash manifest đã chốt; nhiều bản cùng hash (vd. thư mục gốc + bản giải nén ZIP) thì lấy đường dẫn ngắn nhất, rồi kiểm sha256 từng tệp của bản đó')
    return hits[0]


data_root = locate('data_root', 'DATA_MANIFEST.json', DATA_HASH, 'series_all_levels', 'INPUT_DATA')
store21 = locate('store21_root', 'STORE_MANIFEST.json', CONFIG['expected_store21_manifest_sha256'], 'forecasts', 'INPUT_STORE21')
store21b = locate('store21b_root', 'STORE_MANIFEST.json', CONFIG['expected_store21b_manifest_sha256'], 'forecasts', 'INPUT_STORE21B')
store23 = locate('store23_root', 'STORE_MANIFEST.json', CONFIG['expected_store23_manifest_sha256'], 'eval', 'INPUT_STORE23', optional=True)
deep = CONFIG['verify_input_hashes']
FP = {}
for label, root, mname, key, exp in (('DATA', data_root, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', DATA_HASH),
                                     ('STORE21', store21, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', CONFIG['expected_store21_manifest_sha256']),
                                     ('STORE21B', store21b, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', CONFIG['expected_store21b_manifest_sha256']),
                                     ('STORE23', store23, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', CONFIG['expected_store23_manifest_sha256'])):
    if root is None:
        continue
    man, fp = verify_manifest(root, mname, key, exp, deep=deep)
    FP[label] = {'path': str(root), 'run_id': man.get('run_id'), 'manifest': man, **fp}
    checks.require(f'INPUT_{label}_INTACT', fp['hash_ok'] and (fp['files_ok'] or not deep), fp, rule='Hash manifest và sha256 từng tệp')
dman = FP['DATA']['manifest']
checks.require('INPUT_LINEAGE', all(FP[k]['manifest'].get('input_data_manifest_sha256') == DATA_HASH for k in FP if k != 'DATA'),
               {k: FP[k]['manifest'].get('input_data_manifest_sha256') for k in FP if k != 'DATA'}, rule='Mọi kho được dựng từ đúng DATA này')
checks.require('INPUT_FIXTURE_MATCH', bool(dman.get('fixture')) == bool(FIXTURE), {'data_fixture': dman.get('fixture'), 'notebook_fixture': FIXTURE},
               rule='Lượt thật không được dùng DATA FIXTURE')
model_root = store21.parent / 'models'
booster_dir = model_root / 'GBM_agg_eval'
checks.require('INPUT_BOOSTER_FOUND', booster_dir.is_dir() and any(booster_dir.rglob('*')), str(booster_dir),
               rule='Thư mục models/GBM_agg_eval của NB21 (gắn toàn bộ output NB21)')
sel_booster = [p.name for p in model_root.iterdir() if p.is_dir() and p.name.startswith('GBM_agg') and p.name != 'GBM_agg_eval']
BASE_PATH = 'sel+eval' if sel_booster else 'eval_only'
booster_files = sorted(p for p in booster_dir.rglob('*') if p.is_file())
BOOSTER_SHA = hashlib.sha256(b''.join(sha256_file(p).encode() for p in booster_files)).hexdigest()
print('base_path:', BASE_PATH, '| booster SEL:', sel_booster or 'không có', '| booster sha256:', BOOSTER_SHA[:16])
INPUTS = {k: {kk: vv for kk, vv in v.items() if kk != 'manifest'} for k, v in FP.items()}
INPUTS.update({'booster_dir': str(booster_dir), 'booster_sha256': BOOSTER_SHA, 'base_path': BASE_PATH, 'protocol': PROTO,
               'harness_sha256': CONFIG['harness_sha256'], 'common_sha256': CONFIG['common_sha256'], 'nb25_job_sha256': CONFIG['nb25_job_sha256'],
               'fixture': FIXTURE})
(out / 'inputs.json').write_text(json.dumps(jsonable(INPUTS), ensure_ascii=False, indent=2), encoding='utf-8')

spark = nb34_spark(CONFIG['spark_master'], CONFIG['driver_memory'], scratch / 'spark', (out / 'eventlog').resolve().as_uri())
ENV['pyspark_session'] = spark.version
dims = pd.read_parquet(data_root / 'dim_series.parquet')
hh = pd.read_parquet(data_root / 'dim_household.parquet').sort_values('l4_id').reset_index(drop=True)
checks.require('SERIES_IN_DIMS', len(dims) == CONFIG['expected_series'] and len(hh) == CONFIG['expected_households'],
               dims['level'].value_counts().sort_index().to_dict())
H = len(hh)
cal = origin_calendar(ORIGINS)
cal = cal[cal['window'] == 'EVAL'].reset_index(drop=True)
cal_s = calendar_sdf(spark, cal)
N_O = len(cal)
EVAL_FIRST, EVAL_END = cal['origin'].min(), cal['origin'].max() + pd.Timedelta(days=1)
assert_test_lock(['EVAL'], CONFIG['protocol_commit'], CONFIG['protocol_tag'])
series = spark.read.parquet(str(data_root / 'series_all_levels'))
S0, S1 = [pd.Timestamp(x) for x in CONFIG['scale_window']]
RO, RMIN, B = CONFIG['resid_origins'], CONFIG['resid_min_origins'], CONFIG['bootstrap_B']
VARIANTS = list(CONFIG['variants'])
figure_style(plt)
'''))

# ---------------------------------------------------------------- 1. feeders
CELLS.append(md(r'''
## 1. Chia lộ cho năm biến thể (quy tắc NB18)

Mã chia lộ là của NB18, chép nguyên văn: `row_number` trong ô (tariff, acorn_grp), sắp theo `xxhash64(meter_id, seed)`; lộ cuối dưới `feeder_min` gộp vào lộ trước; ô nhỏ hơn cỡ lộ là một lộ.

**Kiểm tra:**

- `S50_REPRODUCES_NB18`: S50 cho đúng 89 lộ, với cùng membership như NB18.
- `S50_R_SEEDS_MATCH_NB18`: S50-r1 và S50-r2 trùng `feeder_id_s1` và `feeder_id_s2` của NB18.
- `L3_SIZES_WITHIN_RULE`: mọi lộ có cỡ trong [feeder_min, 2 × cỡ lộ), trừ lộ là cả một ô nhỏ.
'''))

CELLS.append(code(r'''
FEEDER = {}
for v, p in CONFIG['variants'].items():
    FEEDER[v] = hh['meter_id'].map(stage(f'feeders_{v}', lambda: assign_feeders(spark, hh, p['size'], p['min'], p['seed']))).to_numpy()
cv = CONFIG['control_variant']
s50_ok = bool((FEEDER[cv] == hh['feeder_id'].to_numpy()).all()) and len(set(FEEDER[cv])) == CONFIG['expected_s50_feeders']
checks.require('S50_REPRODUCES_NB18', s50_ok, {'feeders': len(set(FEEDER[cv])), 'expected': CONFIG['expected_s50_feeders'],
                                                'mismatched_households': int((FEEDER[cv] != hh['feeder_id'].to_numpy()).sum())},
               rule='S50 = 89 lộ với cùng membership như NB18')
rs = {v: int((FEEDER[v] != hh[c].to_numpy()).sum()) for v, c in CONFIG['robust_seed_columns'].items()}
checks.require('S50_R_SEEDS_MATCH_NB18', all(x == 0 for x in rs.values()), {'mismatched_households': rs},
               rule='S50-r1/r2 = feeder_id_s1/s2 mà NB18 đã sinh với seed 20131102/20131103')
cell_n = hh.groupby(['tariff', 'acorn_grp'])['meter_id'].transform('size').to_numpy()
fc_rows, size_bad = [], {}
for v, p in CONFIG['variants'].items():
    s = pd.DataFrame({'feeder': FEEDER[v], 'cell_n': cell_n}).groupby('feeder').agg(n=('cell_n', 'size'), cell_n=('cell_n', 'first'))
    ok = s['n'].between(p['min'], 2 * p['size'] - 1) | ((s['n'] == s['cell_n']) & (s['cell_n'] < p['size']))
    if not ok.all():
        size_bad[v] = s[~ok].reset_index().to_dict('records')[:5]
    fc_rows.append({'variant': v, 'feeder_size': p['size'], 'feeder_min': p['min'], 'seed': p['seed'], 'n_feeders': len(s),
                    'size_min': int(s['n'].min()), 'size_median': float(s['n'].median()), 'size_max': int(s['n'].max()),
                    'whole_small_cells': int(((s['n'] == s['cell_n']) & (s['cell_n'] < p['size'])).sum())})
feeder_counts = pd.DataFrame(fc_rows)
feeder_counts.to_csv(out / 'tables' / 'NB34_feeder_counts.csv', index=False)
checks.require('L3_SIZES_WITHIN_RULE', not size_bad, size_bad or feeder_counts[['variant', 'n_feeders', 'size_min', 'size_max']].to_dict('records'),
               rule='Cỡ lộ trong [feeder_min, 2 × cỡ lộ), trừ lộ là cả một ô nhỏ hơn cỡ lộ (quy tắc NB18)')
display(feeder_counts)
'''))

# ---------------------------------------------------------------- 2. L3 series
CELLS.append(md(r'''
## 2. Chuỗi L3 mới bằng đường ma trận của NB24, cùng s48 và ν theo J1e của NB18

Tất cả lộ của năm biến thể được dựng trong một lượt `groupBy(ngày).applyInPandas`, trên khoảng [đầu cửa sổ thang đo − 1 ngày, 28/02/2014]. Chuỗi chỉ nằm trong thư mục tạm.

**Kiểm tra:**

- `S50_SERIES_MATCH_NB18`: chuỗi L3 của S50 trùng chuỗi L3 đã lưu của NB18.
- `S50_SCALE_MATCH_NB18`: s48 và các thang đo khác của S50 trùng `dim_series`.
'''))

CELLS.append(code(r'''
g_rows, memb = [], []
for v in VARIANTS:
    s = pd.Series(np.arange(H)).groupby(FEEDER[v])
    for fid, idx in s.groups.items():
        g_rows.append({'gid': f'{v}|Total/{fid}', 'variant': v, 'unique_id': f'Total/{fid}', 'feeder_id': fid, 'N': len(idx),
                       'tariff': fid.split('/')[0], 'acorn_grp': fid.split('/')[1]})
        memb.append(np.sort(np.asarray(idx)))
groups = pd.DataFrame(g_rows)
G = len(groups)
rows_i = np.concatenate([np.full(len(m), i) for i, m in enumerate(memb)])
cols_i = np.concatenate(memb)
M = sp.csr_matrix((np.ones(len(cols_i)), (rows_i, cols_i)), shape=(G, H))
GIDS = groups['gid'].to_numpy().astype(object)
GLEVEL = np.full(G, 3, dtype='int32')
GN = groups['N'].to_numpy().astype('int32')
lo, hi = S0 - pd.Timedelta(days=1), EVAL_END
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


gs_path = scratch / 'l3_series'
n_hh_rows = hh_rows.count()
stage('aggregate_l3', lambda: hh_rows.groupBy('day_s').applyInPandas(agg_day, AGG_SCHEMA)
      .withColumn('ds', F.col('ds_s').cast('timestamp').cast('timestamp_ntz')).drop('ds_s')
      .write.mode('overwrite').parquet(str(gs_path)))
gs = spark.read.parquet(str(gs_path))
n_gs = gs.count()
checks.require('AGG_ROWS', n_hh_rows % H == 0 and n_gs == G * (n_hh_rows // H), {'household_rows': n_hh_rows, 'group_rows': n_gs, 'G': G})

# control: S50 L3 = stored NB18 L3
pre = cv + '|'
mine = (gs.filter(F.col('unique_id').startswith(pre)).withColumn('unique_id', F.expr(f'substring(unique_id, {len(pre) + 1})')).alias('a'))
theirs = series.filter((F.col('level') == 3) & (F.col('ds') >= ntz(lo)) & (F.col('ds') <= ntz(hi))).alias('b')
cmp_ = mine.join(theirs, ['unique_id', 'ds'], 'full')
bad = cmp_.filter(
    (F.col('a.y').isNull() != F.col('b.y').isNull())
    | (F.abs(F.col('a.y') - F.col('b.y')) > CONFIG['series_rel_tol'] * F.greatest(F.lit(1.0), F.abs(F.col('b.y'))))
    | (F.col('a.n_meters') != F.col('b.n_meters')) | (F.col('a.n_expected') != F.col('b.n_expected'))
    | (F.col('a.is_masked') != F.col('b.is_masked')) | (F.col('a.is_complete') != F.col('b.is_complete'))
    | F.col('a.level').isNull() | F.col('b.level').isNull())
n_bad, n_ctrl = stage('control_s50_series', lambda: (bad.count(), mine.count()))
checks.require('S50_SERIES_MATCH_NB18', n_bad == 0 and n_ctrl > 0, {'rows': n_ctrl, 'mismatches': n_bad},
               rule='Chuỗi L3 của S50 = chuỗi L3 đã lưu của NB18 (y tương đối 1e-6; đếm và cờ trùng)')

# scale: NB18 J1e, verbatim on the new series
SCALE_MIN_PRESENT = CONFIG['scale_min_present_share']
s0, s1 = S0, S1
lag = Window.partitionBy('unique_id').orderBy('ds')
scale = (gs.filter((F.col('ds') >= ntz(s0 - pd.Timedelta(days=1))) &
                   (F.col('ds') <= ntz(s1)))
         .withColumn('ok', ~F.col('is_masked') & (F.col('n_meters') >= F.ceil(F.col('n_expected') * SCALE_MIN_PRESENT)) & (F.col('n_meters') > 0))
         .withColumn('ybar', F.when(F.col('ok'), F.col('y') / F.col('n_meters')))
         .withColumn('ybar48', F.lag('ybar', 48).over(lag))
         .filter(F.col('ds') >= ntz(s0)))
pair = F.col('ybar').isNotNull() & F.col('ybar48').isNotNull()
d28 = s1 - pd.Timedelta(days=28)
scale_stats = stage('scale_l3', lambda: scale.groupBy('unique_id').agg(
    (F.first('n_expected') * F.avg(F.when(pair, F.abs(F.col('ybar') - F.col('ybar48'))))).alias('s48_mae'),
    (F.first('n_expected') ** 2 * F.avg(F.when(pair, (F.col('ybar') - F.col('ybar48')) ** 2))).alias('s48_mse'),
    F.sum(pair.cast('int')).alias('s48_pairs'),
    (F.first('n_expected') * F.avg('ybar')).alias('mean_load_scale'),
    (F.first('n_expected') * F.avg(F.when(F.col('ds') > ntz(d28), F.col('ybar'))) * 28 * 48).alias('energy_28d')).toPandas())
groups = groups.merge(scale_stats.rename(columns={'unique_id': 'gid'}), on='gid', how='left')
SC = ['s48_mae', 's48_mse', 's48_pairs', 'mean_load_scale', 'energy_28d']
c50 = groups[groups['variant'] == cv].merge(dims[dims['level'] == 3][['unique_id'] + SC], on='unique_id', suffixes=('', '_nb18'))
rels = {c: float((np.abs(c50[c] - c50[c + '_nb18']) / c50[c + '_nb18'].abs().clip(lower=1e-300)).max()) for c in SC}
checks.require('S50_SCALE_MATCH_NB18', len(c50) == CONFIG['expected_s50_feeders'] and max(rels.values()) <= CONFIG['dims_rel_tol'],
               {'feeders': len(c50), 'max_rel': rels}, rule='s48, s48_mse, s48_pairs, mean_load_scale, energy_28d của S50 = dim_series (1e-9)')
'''))

# ---------------------------------------------------------------- 3. forecasts L3
CELLS.append(md(r'''
## 3. Dự báo cơ sở của chuỗi L3 mới (`GBM_agg`, booster EVAL-refit của NB21)

Đặc trưng là `dayahead_features` của harness cho 119 origin EVAL, với `level = 3`, `log_n_households` và `mean_rel` của chuỗi mới. Dự báo là ŷ = max(p, 0) · norm, như NB21.

**Kiểm tra `GBM_FEATURES_MATCH_NB21`:**

- (a) 23 đặc trưng, đúng thứ tự của manifest NB21;
- (b) dự báo L3 của S50 trùng dự báo `GBM_agg` L3 EVAL đã lưu của NB21.
'''))

CELLS.append(code(r'''
feat_ok = list(GBM_FEATURES) == list(CONFIG['gbm_features']) and len(GBM_FEATURES) == 23
checks.require('GBM_FEATURES_LIST_MATCH_NB21', feat_ok, {'harness': GBM_FEATURES, 'nb21': CONFIG['gbm_features']},
               rule='(a) 23 đặc trưng đúng thứ tự trong manifest NB21')
dims_l3 = groups.assign(unique_id=groups['gid'], level=3, n_households=groups['N'])
static = series_static(dims_l3[['unique_id', 'level', 'n_households', 's48_mae', 'mean_load_scale', 'tariff', 'acorn_grp']])
booster = load_booster(booster_dir)
feat = dayahead_features(spark, gs, static, EVAL_FIRST, EVAL_END, CONFIG['input_min_present_share'])
p = predict_boosters(feat, {'GBM_agg': BoosterRef(booster)}, GBM_FEATURES, KEEP)
fc3_path = scratch / 'fc_l3'
stage('forecast_l3', lambda: _long(p, ['GBM_agg']).write.mode('overwrite').parquet(str(fc3_path)))
fc3 = pd.read_parquet(fc3_path)
fc3['origin'] = pd.to_datetime(fc3['origin'])
fc3 = fc3[fc3['origin'].isin(cal['origin'])]
checks.require('L3_FORECASTS_COMPLETE', len(fc3) == G * N_O * DA_H and fc3['yhat'].notna().all(),
               {'rows': len(fc3), 'expected': G * N_O * DA_H, 'null': int(fc3['yhat'].isna().sum())}, rule='Mọi lộ × origin EVAL × 48 bước có dự báo')
stored3 = (spark.read.parquet(str(store21 / 'forecasts')).filter((F.col('horizon_type') == 'dayahead') & (F.col('model') == 'GBM_agg')
                                                                   & (F.col('level').cast('int') == 3))
           .join(cal_s.select('origin'), 'origin').select('unique_id', 'origin', 'h', F.col('yhat').alias('yhat_nb21')).toPandas())
stored3['origin'] = pd.to_datetime(stored3['origin'])
mine3 = fc3[fc3['unique_id'].str.startswith(pre)].assign(unique_id=lambda d: d['unique_id'].str[len(pre):])
j3 = mine3.merge(stored3, on=['unique_id', 'origin', 'h'], how='outer')
rel3 = (np.abs(j3['yhat'].astype(float) - j3['yhat_nb21'].astype(float)) / np.maximum(j3['yhat_nb21'].abs().astype(float), 1e-9)).fillna(np.inf)
bad_share = float((rel3 > CONFIG['forecast_rel_tol']).mean()) if len(j3) else 1.0
checks.add('GBM_FEATURES_MATCH_NB21', len(j3) == CONFIG['expected_s50_feeders'] * N_O * DA_H and bad_share <= CONFIG['forecast_bad_share_max'],
           {'rows': len(j3), 'share_rel_gt_tol': bad_share, 'max_rel': float(rel3.replace(np.inf, np.nan).max()) if len(j3) else None,
            'median_rel': float(rel3.median()) if len(j3) else None},
           rule='(b) dự báo L3 của S50 = GBM_agg L3 EVAL đã lưu của NB21: tỷ lệ dòng lệch > 1e-5 không quá 1e-4',
           skip=FIXTURE)
'''))

# ---------------------------------------------------------------- 4. base arrays
CELLS.append(md(r'''
## 4. Ma trận nền RB_GBM

Các phần không đổi giữa biến thể được nạp một lần:

- dự báo `GBM_agg` đã lưu ở L0–L2;
- `GBM_L4_kwh` ở L4;
- giá trị thực L0–L2 và L4.

Phần L3 thay theo biến thể. Mảng có dạng (origin × chuỗi × 48), theo thứ tự chuỗi của `hierarchy_arrays`.
'''))

CELLS.append(code(r'''
def to_arrays(sdf, ids, value):
    """(unique_id, origin, h, value) rows (Spark or pandas) -> array (N_O x len(ids) x 48). Spark rows are mapped to integer
    indices before collection, so the 25-million-row L4 tables come back as four numeric columns."""
    A = np.full((N_O, len(ids), DA_H), np.nan)
    if hasattr(sdf, 'toPandas'):
        idmap = F.broadcast(spark.createDataFrame(pd.DataFrame({'unique_id': pd.Series(ids, dtype=object), 'si': np.arange(len(ids), dtype='int32')})))
        pdf = (sdf.join(idmap, 'unique_id')
               .select(F.datediff(F.col('origin').cast('date'), F.lit(EVAL_FIRST.strftime('%Y-%m-%d')).cast('date')).alias('oi'), 'si',
                       F.col('h').cast('int').alias('h'), F.col(value).cast('double').alias(value)).toPandas())
        oi, si = pdf['oi'].to_numpy().astype(int), pdf['si'].to_numpy().astype(float)
    else:
        pdf = sdf.copy()
        oi = ((pd.to_datetime(pdf['origin']) - EVAL_FIRST) / pd.Timedelta(days=1)).astype(int).to_numpy()
        si = pd.Series(np.arange(len(ids)), index=ids).reindex(pdf['unique_id']).to_numpy()
    ok = ~np.isnan(si) & (oi >= 0) & (oi < N_O)
    A[oi[ok], si[ok].astype(int), pdf['h'].to_numpy().astype(int)[ok] - 1] = pdf[value].to_numpy(float)[ok]
    return A


def actual_rows(sdf):
    """Series rows of the EVAL labels -> (unique_id, origin, h, y)."""
    return (sdf.filter((F.col('ds') > ntz(EVAL_FIRST)) & (F.col('ds') <= ntz(EVAL_END)))
            .withColumn('origin', F.expr('timestampadd(MINUTE, -30, ds)').cast('date').cast('timestamp_ntz'))
            .withColumn('h', (F.expr('timestampdiff(MINUTE, origin, ds)') / 30).cast('int'))
            .select('unique_id', 'origin', 'h', 'y'))


TOP_IDS = dims[dims['level'] <= 2].sort_values(['level', 'unique_id'])['unique_id'].tolist()
BOT_IDS = dims[dims['level'] == 4].sort_values('unique_id')['unique_id'].tolist()
t0 = time.perf_counter()
fc_top = (spark.read.parquet(str(store21 / 'forecasts')).filter((F.col('horizon_type') == 'dayahead') & (F.col('model') == 'GBM_agg')
                                                                  & (F.col('level').cast('int') <= 2)).join(cal_s.select('origin'), 'origin')
          .select('unique_id', 'origin', 'h', 'yhat'))
fc_bot = (spark.read.parquet(str(store21b / 'forecasts')).filter((F.col('horizon_type') == 'dayahead') & (F.col('model') == 'GBM_L4_kwh'))
          .join(cal_s.select('origin'), 'origin').select('unique_id', 'origin', 'h', 'yhat'))
YH_TOP, YH_BOT = to_arrays(fc_top, TOP_IDS, 'yhat'), to_arrays(fc_bot, BOT_IDS, 'yhat')
Y_TOP = to_arrays(actual_rows(series.filter(F.col('level').cast('int') <= 2)), TOP_IDS, 'y')
Y_BOT = to_arrays(actual_rows(series.filter(F.col('level').cast('int') == 4)), BOT_IDS, 'y')
l3_act = actual_rows(gs).toPandas()
query_seconds['load_arrays'] = round(time.perf_counter() - t0, 2)
miss = {'top': int(np.isnan(YH_TOP).sum()), 'bottom': int(np.isnan(YH_BOT).sum())}
checks.require('BASE_COMPLETE', miss['top'] == 0 and miss['bottom'] == 0, miss, rule='Nền RB_GBM không có ô thiếu ở L0–L2 và L4')
print('arrays:', YH_TOP.shape, YH_BOT.shape, query_seconds['load_arrays'], 's')
'''))

# ---------------------------------------------------------------- 5. reconcile
CELLS.append(md(r'''
## 5. Điều hòa và chấm theo biến thể

Với mỗi origin EVAL t:

- X là phần dư y − ŷ của tối đa 28 origin EVAL trước t, mỗi (origin, h) một dòng; dòng có y thiếu bị bỏ.
- `reconcile_origin` của harness cho sáu phương pháp. MinT-wlsvar và MinT-shrink dùng MinT-wls cấu trúc khi X có ít hơn 48 × 7 dòng.
- Mỗi phương pháp và bản `base` được chấm bằng tổng đủ theo chuỗi (n, sae, sse, say, sy), cộng dồn qua 119 origin.
'''))

CELLS.append(code(r'''
SUMS, DIAG, DIMS_V = [], [], {}
for v in VARIANTS:
    t0, s0_ = time.perf_counter(), utc_now()
    gv = groups[groups['variant'] == v]
    l3 = gv.assign(level=3, parent_id='Total/' + gv['tariff'] + '/' + gv['acorn_grp'], mase_eligible=gv['s48_mae'].gt(0), n_households=gv['N'])
    hh_v = hh.assign(feeder_id=FEEDER[v], l3_id='Total/' + pd.Series(FEEDER[v]))
    keep_cols = ['unique_id', 'level', 'parent_id', 'tariff', 'acorn_grp', 'feeder_id', 'n_households'] + SC + ['mase_eligible']
    d_other = dims[dims['level'] != 3][keep_cols].copy()
    d_other.loc[d_other['level'] == 4, 'parent_id'] = d_other.loc[d_other['level'] == 4, 'unique_id'].map(hh_v.set_index('l4_id')['l3_id'])
    dims_v = pd.concat([d_other, l3[keep_cols]], ignore_index=True)
    DIMS_V[v] = dims_v
    order, C, parent, level = hierarchy_arrays(dims_v, hh_v)
    NA, NS = C.shape[0], len(order)
    nhh = dims_v.set_index('unique_id').loc[order, 'n_households'].to_numpy().astype(float)
    assert order[:len(TOP_IDS)] == TOP_IDS and order[NA:] == BOT_IDS
    L3_IDS = order[len(TOP_IDS):NA]
    f3 = fc3[fc3['unique_id'].str.startswith(v + '|')].assign(unique_id=lambda d: d['unique_id'].str[len(v) + 1:])
    a3 = l3_act[l3_act['unique_id'].str.startswith(v + '|')].assign(unique_id=lambda d: d['unique_id'].str[len(v) + 1:])
    YH3 = to_arrays(f3[['unique_id', 'origin', 'h', 'yhat']], L3_IDS, 'yhat')
    Y3 = to_arrays(a3, L3_IDS, 'y')
    Yh = np.concatenate([YH_TOP, YH3, YH_BOT], axis=1)
    Y = np.concatenate([Y_TOP, Y3, Y_BOT], axis=1)
    assert not np.isnan(Yh).any()
    acc = {}
    for t in range(N_O):
        prev = list(range(max(0, t - RO), t))
        X = None
        if prev:
            R = (Y[prev] - Yh[prev]).transpose(0, 2, 1).reshape(-1, NS)
            R = R[~np.isnan(R).any(axis=1)]
            X = R if len(R) else None
        res, lam = reconcile_origin(Yh[t], C, parent, level, nhh, X=X, min_rows=DA_H * RMIN)
        yt = Y[t]
        sc = ~np.isnan(yt)
        for name, (P, status) in {'base': (Yh[t], 'ok'), **res}.items():
            E = np.where(sc, yt - P, 0.0)
            a = acc.setdefault(name, {k: np.zeros(NS) for k in ('n', 'sae', 'sse', 'say', 'sy')})
            a['n'] += sc.sum(1); a['sae'] += np.abs(E).sum(1); a['sse'] += (E ** 2).sum(1)
            a['say'] += np.where(sc, np.abs(yt), 0.0).sum(1); a['sy'] += np.where(sc, yt, 0.0).sum(1)
            DIAG.append({'variant': v, 'reconciler': name, 'origin': cal['origin'].iloc[t], 'status': status, 'lam': lam,
                         'resid_rows': 0 if X is None else len(X),
                         'max_coherence_err': float(np.abs(P[:NA] - C @ P[NA:]).max()) if name != 'base' else np.nan})
    for name, a in acc.items():
        SUMS.append(pd.DataFrame({'variant': v, 'reconciler': name, 'unique_id': order, 'level': level.astype(int), **a}))
    STAGE_LOG.append({'job': f'reconcile_{v}', 'start_utc': s0_, 'end_utc': utc_now(), 'wall_s': round(time.perf_counter() - t0, 2)})
    print(f'[reconcile_{v}] {NS} chuỗi, {NA - len(TOP_IDS)} lộ, {round(time.perf_counter() - t0, 1)} s')
    del Yh, Y, YH3, Y3
sums = pd.concat(SUMS, ignore_index=True)
diag = pd.DataFrame(DIAG)
diag.to_csv(out / 'tables' / 'NB34_reconcile_diag.csv', index=False)
sums[sums['level'] <= 3].to_csv(out / 'tables' / 'NB34_series_sums_L0_L3.csv', index=False)
rec = diag[diag['reconciler'] != 'base']
checks.require('COHERENT_ALL_VARIANTS', float(rec['max_coherence_err'].max()) < CONFIG['coherence_tol'],
               rec.groupby('variant')['max_coherence_err'].max().to_dict(), rule='max |P_agg − C·P_bottom| < 1e-6, mọi khe/origin/phương pháp/biến thể')
fb = diag[diag['status'] != 'ok'].groupby(['variant', 'reconciler']).agg(origins=('origin', 'count'), last=('origin', 'max')).reset_index()
checks.add('FALLBACK_ONLY_EARLY_EVAL', fb.empty or (fb['last'] < EVAL_FIRST + pd.Timedelta(days=RMIN)).all(), jsonable(fb.to_dict('records')),
           rule='Thông tin: dự phòng MinT-wls cấu trúc chỉ ở 7 origin EVAL đầu (eval_only)', blocking=False)
'''))

# ---------------------------------------------------------------- 6. metrics + tests
CELLS.append(md(r'''
## 6. ΔMASE48 theo cấp, kiểm định H3 và đối chiếu S50 với NB23

- MASE48 của chuỗi = (sae/n)/s48, chỉ với chuỗi `mase_eligible`. MASE48 của cấp là trung bình đều các chuỗi.
- **Kiểm định ở L3:** sign test và bootstrap ghép cặp theo lộ (`series_pair` và `sign_boot` của NB23), B = 2.000, seed 20131101.
  - Mỗi kiểm định có bộ sinh riêng.
  - Holm trên 10 p-value: 5 biến thể × (MinT-wls, MinT-shrink).
'''))

CELLS.append(code(r'''
s48 = pd.concat([DIMS_V[v][['unique_id', 's48_mae', 'mase_eligible']].assign(variant=v) for v in VARIANTS], ignore_index=True)
per = sums.merge(s48, on=['variant', 'unique_id'], how='left')
per['mase48'] = ((per['sae'] / per['n'].where(per['n'] > 0)) / per['s48_mae']).where(per['mase_eligible'].fillna(False).astype(bool))
lvl = per.groupby(['variant', 'reconciler', 'level']).agg(MASE48=('mase48', 'mean'), n_series=('unique_id', 'size'),
                                                         n_series_mase=('mase48', 'count')).reset_index()
basel = lvl[lvl['reconciler'] == 'base'][['variant', 'level', 'MASE48']].rename(columns={'MASE48': 'MASE48_base'})
lvl = lvl.merge(basel, on=['variant', 'level'])
lvl['delta_pct'] = 100 * (lvl['MASE48'] / lvl['MASE48_base'] - 1)
lvl.to_csv(out / 'tables' / 'NB34_recon_delta_by_level.csv', index=False)
display(lvl.pivot_table(index=['variant', 'level'], columns='reconciler', values='delta_pct').round(2))


def series_pair(v, a, b, level):
    """Per-series MASE48 of reconciler a and b (eligible series) in variant v, keyed by unique_id (NB23 series_pair)."""
    g = per[(per['variant'] == v) & (per['level'] == level)]
    x = g[g['reconciler'] == a].set_index('unique_id')['mase48']
    y = g[g['reconciler'] == b].set_index('unique_id')['mase48']
    return pd.concat([x.rename('a'), y.rename('b')], axis=1).dropna()


def sign_boot(j, rng):
    """NB23 sign_boot (sign test + paired bootstrap of the mean difference), plus the CI of 100*(mean a / mean b - 1) from the same draws."""
    d = (j['a'] - j['b']).to_numpy()
    wins, losses = int((d < 0).sum()), int((d > 0).sum())
    p = stats.binomtest(wins, wins + losses, 0.5).pvalue if wins + losses else np.nan
    idx = rng.integers(0, len(d), (B, len(d)))
    bm = d[idx].mean(axis=1)
    pa, pb = j['a'].to_numpy()[idx].mean(axis=1), j['b'].to_numpy()[idx].mean(axis=1)
    pct = 100 * (pa / pb - 1)
    return {'series': len(d), 'a_better': wins, 'a_worse': losses, 'share_a_better': wins / max(wins + losses, 1), 'sign_p': p,
            'mean_diff': float(d.mean()), 'boot_lo': float(np.percentile(bm, 2.5)), 'boot_hi': float(np.percentile(bm, 97.5)),
            'mean_a': float(j['a'].mean()), 'mean_b': float(j['b'].mean()),
            'delta_pct': float(100 * (j['a'].mean() / j['b'].mean() - 1)), 'delta_pct_lo': float(np.percentile(pct, 2.5)),
            'delta_pct_hi': float(np.percentile(pct, 97.5))}


def holm(p):
    p = np.asarray(p, dtype=float)
    order = np.argsort(p)
    adj = np.empty_like(p)
    running = 0.0
    for rank, i in enumerate(order):
        running = max(running, min(1.0, (len(p) - rank) * p[i]))
        adj[i] = running
    return adj


tests = []
for v in VARIANTS:
    for m in CONFIG['h3_methods']:
        r = sign_boot(series_pair(v, m, 'base', 3), np.random.default_rng(CONFIG['seed']))
        tests.append({'variant': v, 'A': f'RB_GBM/{m}', 'B': 'RB_GBM/base', 'level': 3, 'method': m, **r})
tests = pd.DataFrame(tests)
tests['sign_p_holm'] = holm(tests['sign_p'].to_numpy())
tests['ci_below_0'] = tests['boot_hi'] < 0
tests.to_csv(out / 'tables' / 'NB34_h3_tests.csv', index=False)
display(tests[['variant', 'method', 'series', 'a_better', 'a_worse', 'sign_p', 'sign_p_holm', 'mean_diff', 'boot_lo', 'boot_hi',
               'delta_pct', 'delta_pct_lo', 'delta_pct_hi']].round(5))
h3w = tests[tests['method'] == 'MinT-wls'].set_index('variant')
H3_ROBUST = bool(h3w['ci_below_0'].reindex(VARIANTS).fillna(False).all())
print('H3 vững theo cỡ và cách chia:', H3_ROBUST)
shr = tests[tests['method'] == 'MinT-shrink'].set_index('variant')['delta_pct']
ORDERING = {'S25': float(shr.get('S25', np.nan)), 'S50': float(shr.get('S50', np.nan)), 'S100': float(shr.get('S100', np.nan))}
ORDERING_AS_PREDICTED = bool(ORDERING['S25'] > ORDERING['S50'] > ORDERING['S100'])   # smaller gain = less negative delta

# S50 vs NB23 (secondary, not blocking)
if store23 is not None:
    e23 = (spark.read.parquet(str(store23 / 'eval')).filter((F.col('horizon_type') == 'dayahead') & (F.col('model') == 'RB_GBM')
                                                            & (F.col('level').cast('int') == 3) & (F.col('window') == 'EVAL') & (F.col('h_bucket') == 'all'))
           .groupBy('reconciler', 'unique_id').agg(F.sum('sae').alias('sae_nb23'), F.sum('n').alias('n_nb23')).toPandas())
    mine23 = per[(per['variant'] == cv) & (per['level'] == 3)][['reconciler', 'unique_id', 'sae', 'n']]
    jj = mine23.merge(e23, on=['reconciler', 'unique_id'], how='inner')
    jj['rel'] = np.abs(jj['sae'] - jj['sae_nb23']) / jj['sae_nb23'].abs().clip(lower=1e-12)
    byr = jj.groupby('reconciler').agg(max_rel=('rel', 'max'), n_equal=('n', lambda s: bool((s == jj.loc[s.index, 'n_nb23']).all())),
                                       feeders=('unique_id', 'size')).reset_index()
    exact = byr[byr['reconciler'].isin(['base', 'BU', 'TD', 'MinT-ols', 'MinT-wls'])]
    checks.add('S50_VS_NB23', len(exact) == 5 and (exact['max_rel'] <= CONFIG['s50_vs_nb23_tol']).all() and exact['n_equal'].all(),
               jsonable(byr.to_dict('records')),
               rule='Phụ: L3 của S50 (base, BU, TD, MinT-ols, MinT-wls) = eval RB_GBM EVAL của NB23 (1e-5); wlsvar/shrink chỉ báo', blocking=False)
    byr.to_csv(out / 'tables' / 'NB34_s50_vs_nb23.csv', index=False)
else:
    checks.add('S50_VS_NB23', False, 'STORE23 không được gắn' + (' (FIXTURE)' if FIXTURE else ''), rule='Phụ: đối chiếu S50 với NB23', skip=True,
               blocking=False)
checks.add('NO_TUNING', feat_ok and RO == 28 and RMIN == 7 and BASE_PATH in ('eval_only', 'sel+eval'),
           {'trained_models': 0, 'booster_sha256': BOOSTER_SHA, 'features': len(GBM_FEATURES), 'resid_origins': RO, 'resid_min_origins': RMIN,
            'base_path': BASE_PATH}, rule='Không tham số nào của GBM hay MinT khác NB21/NB23; không huấn luyện mô hình nào')
'''))

# ---------------------------------------------------------------- 7. figure
CELLS.append(md(r'''
## 7. Hình `NB34_l3_gain_by_variant.png`

ΔMASE48 (%) ở L3 của MinT-wls và MinT-shrink so với `base`, theo năm biến thể, kèm khoảng tin cậy bootstrap 95% theo lộ. Đường 0 là không đổi; giá trị âm là điều hòa tốt hơn.
'''))

CELLS.append(code(r'''
COL = {'MinT-wls': '#2a78d6', 'MinT-shrink': '#eb6834'}
dec = lambda v, k=2: f'{v:.{k}f}'.replace('.', ',')
fig, ax = plt.subplots(figsize=(8, 3.6))
xs = np.arange(len(VARIANTS))
for k, m in enumerate(CONFIG['h3_methods']):
    g = tests[tests['method'] == m].set_index('variant').reindex(VARIANTS)
    x = xs + (k - 0.5) * 0.24
    ax.errorbar(x, g['delta_pct'], yerr=[g['delta_pct'] - g['delta_pct_lo'], g['delta_pct_hi'] - g['delta_pct']], fmt='o', ms=6,
                color=COL[m], ecolor=COL[m], elinewidth=1.6, capsize=3, label=m, mec='white', mew=0.8)
    for xi, yv in zip(x, g['delta_pct']):
        ax.annotate(dec(yv, 1), (xi, yv), xytext=(7, 0), textcoords='offset points', va='center', fontsize=7.5, color='black')
ax.axhline(0, color='#6e7781', lw=1, ls='--')
labels = [f"{v}\n({int(feeder_counts.set_index('variant').loc[v, 'n_feeders'])} lộ)" for v in VARIANTS]
ax.set_xticks(xs, labels)
ax.set_ylabel('ΔMASE48 ở L3 so với base (%)')
ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f'{v:g}'.replace('.', ',')))
ax.grid(axis='x', visible=False)
ax.legend(loc='upper center', bbox_to_anchor=(0.5, -0.2), ncol=2, fontsize=8.5)
fig.tight_layout()
fig.savefig(out / 'figures' / 'NB34_l3_gain_by_variant.png', dpi=300, bbox_inches='tight'); plt.show(); plt.close(fig)
'''))

# ---------------------------------------------------------------- 8. package
CELLS.append(md(r'''
## 8. `runs.parquet`, `summary.json`, README và bảng check

Câu kết luận là một trong hai câu đã chốt ở mục 7 của P6.
'''))

CELLS.append(code(r'''
spark.stop()
shutil.rmtree(scratch, ignore_errors=True)
END_UTC, WALL = utc_now(), time.perf_counter() - T0
runs = pd.DataFrame([run_row(run_id, NOTEBOOK, s['job'], CONFIG, ENV, s['start_utc'], s['end_utc'], s['wall_s']) for s in STAGE_LOG]
                    + [run_row(run_id, NOTEBOOK, 'total', CONFIG, ENV, T0_UTC, END_UTC, WALL, {'query_seconds': query_seconds, 'base_path': BASE_PATH})])
runs.to_parquet(out / 'runs.parquet', index=False)
ct = checks.table()
counts = ct['status'].value_counts().to_dict()
if H3_ROBUST:
    conclusion = ("Với lộ giả lập 25, 50 và 100 hộ và ba cách chia ngẫu nhiên, MinT-wls đều cải thiện cấp L3 có ý nghĩa (cận trên khoảng tin cậy từ "
                  f"{dec(h3w['boot_hi'].min(), 4)} đến {dec(h3w['boot_hi'].max(), 4)}, đều dưới 0). Kết luận H3 không phụ thuộc vào cỡ hay cách chia lộ giả lập.")
else:
    badv = [v for v in VARIANTS if not bool(h3w['ci_below_0'].get(v, False))]
    what = []
    if any(v in ('S25', 'S100') for v in badv):
        what.append('cỡ lộ')
    if any(v in ('S50-r1', 'S50-r2', 'S50') for v in badv):
        what.append('cách chia lộ')
    conclusion = (f"Ở biến thể {', '.join(badv)}, khoảng tin cậy chứa 0 (cận trên " + ', '.join(f"{v}: {dec(h3w.loc[v, 'boot_hi'], 4)}" for v in badv)
                  + f"); vì vậy lợi ích của điều hòa ở cấp lộ phụ thuộc vào {' và '.join(what)}.")
shr_note = ('ΔMASE48 của MinT-shrink ở L3: ' + ', '.join(f"{v} {dec(tests[(tests['variant'] == v) & (tests['method'] == 'MinT-shrink')]['delta_pct'].iloc[0])}%"
                                                         for v in VARIANTS)
            + ('. Dự đoán "cải thiện giảm khi lộ nhỏ đi (S25 < S50 < S100)" ' + ('đúng' if ORDERING_AS_PREDICTED else 'không đúng') + ' như đo được.'))
summary = {
    'run_id': run_id, 'notebook': NOTEBOOK, 'fixture': FIXTURE, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
    'build_commit': CONFIG['build_commit'], 'start_utc': T0_UTC, 'end_utc': END_UTC, 'wall_s': round(WALL, 1), 'base_path': BASE_PATH,
    'h3_robust': H3_ROBUST, 'h3_tests': jsonable(tests.to_dict('records')), 'feeder_counts': jsonable(feeder_counts.to_dict('records')),
    'delta_by_level': jsonable(lvl.to_dict('records')), 'shrink_l3_delta_pct': ORDERING, 'shrink_ordering_as_predicted': ORDERING_AS_PREDICTED,
    'booster_sha256': BOOSTER_SHA, 'conclusion': conclusion, 'shrink_note': shr_note, 'checks': counts,
    'blocking_failures': checks.blocking_failures(), 'nonblocking_failures': ct[(ct['status'] == 'FAIL') & ~ct['blocking']]['name'].tolist(),
    'stages': STAGE_LOG}
(out / 'summary.json').write_text(json.dumps(jsonable(summary), ensure_ascii=False, indent=2), encoding='utf-8')
readme = f"""# {run_id} — NB34, độ vững của điều hòa theo cỡ và cách chia lộ giả lập (P6, D25){' — FIXTURE (dữ liệu giả)' if FIXTURE else ''}

{conclusion}

{shr_note} Số lộ: {dict(zip(feeder_counts['variant'], feeder_counts['n_feeders']))}. Đường dự báo cơ sở: `{BASE_PATH}` (NB21 chỉ lưu booster EVAL-refit), nên chỉ chấm {N_O} origin EVAL; MinT-wlsvar/MinT-shrink dùng phần dư của tối đa 28 origin EVAL trước đó, và 7 origin đầu dùng MinT-wls cấu trúc. Check: {counts}.

Chuỗi L3 mới không được ghi ra đĩa; đầu ra chỉ có tổng đủ theo chuỗi và chỉ số.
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
    cell['id'] = f'nb34-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol', PROTOCOL_COMMIT, '| build', BUILD_COMMIT)
