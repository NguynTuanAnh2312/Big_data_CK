"""Build 35_weather_ablation_cpu.ipynb: protocol P7 (decision D26), weather ablations A1 (known at issue time) and A2 (oracle).

GBM_agg (L0-L3) and GBM_L4_kwh (L4, 30% rows) are retrained with the NB21/NB21b recipe for three feature sets (base, +A1, +A2),
for the SEL and EVAL fits; levels are scored with the harness, L0-L2 are tested with the NB23 DM-HLN, and the NB24 H1 curve
(950 groups, NB24 fit) is refitted on the BU of each household model to see whether weather lowers the error floor.
"""

import hashlib
import json
import pprint
import subprocess
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
TARGET = HERE / '35_weather_ablation_cpu.ipynb'
HARNESS = (HERE / 'v2_harness.py').read_text(encoding='utf-8')
COMMON = (HERE / 'nb29_common.py').read_text(encoding='utf-8')
PROTOCOL_TAG = 'v2-ext-protocol'
TAGGED_FILES = ['00_README_QUY_UOC_CHUNG.md', 'P7_NB35_thoi_tiet.md']
LATER_FILES = ['P7_NB35_CACH_HIEU.md', 'AMENDMENTS.md']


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

# ---- committed evidence used as references
NB21_RUN, NB21B_RUN, NB24_RUN, NB17_RUN = ('V2_21_GBM_20261111T075233Z', 'V2_21B_GBMID_20261111T133333Z', 'V2_24_AGGCURVE_20261111T211604Z',
                                         'V2_17_AUDIT_PANEL_20261109T103746Z')
_m21 = json.loads((HERE / NB21_RUN / 'STORE' / 'STORE_MANIFEST.json').read_text(encoding='utf-8'))
_m21b = json.loads((HERE / NB21B_RUN / 'STORE' / 'STORE_MANIFEST.json').read_text(encoding='utf-8'))
_c21b = json.loads((HERE / NB21B_RUN / 'config.json').read_text(encoding='utf-8'))
_m24 = json.loads((HERE / NB24_RUN / 'STORE' / 'STORE_MANIFEST.json').read_text(encoding='utf-8'))
_c24 = json.loads((HERE / NB24_RUN / 'config.json').read_text(encoding='utf-8'))
_s17 = json.loads((HERE / NB17_RUN / 'summary.json').read_text(encoding='utf-8'))['verdicts']['F_weather']
_miss17 = pd.read_csv(HERE / NB17_RUN / 'tables' / 'F_weather_missing_hours.csv')['missing_hour'].astype(str).tolist()
DATA_SHA = '196a0b014bbbad8b092f115a30100962be8e34028c063bf7d26b3a3d7f958ac5'
for m in (_m21, _m21b, _m24):
    assert m['input_data_manifest_sha256'] == DATA_SHA
assert _m24['input_store21b_manifest_sha256'] == _m21b['store_files_manifest_sha256']
assert _c21b['da_kwh_fraction'] == 0.3 and _c21b['sample_seed'] == 20131101 and _c21b['xgb_params_kwh'] == {'objective': 'reg:squarederror'}
_l21 = pd.read_parquet(HERE / NB21_RUN / 'STORE' / 'eval_level.parquet')
_l21b = pd.read_parquet(HERE / NB21B_RUN / 'STORE' / 'eval_level.parquet')
_e21 = pd.read_parquet(HERE / NB21_RUN / 'STORE' / 'eval_series.parquet')
BASE_REPRO_EXPECTED = float(_e21[(_e21['model'] == 'GBM_agg') & (_e21['window'] == 'SEL') & (_e21['h_bucket'] == 'all') & (_e21['level'] == 0)]['mase48'].iloc[0])
assert abs(BASE_REPRO_EXPECTED - 0.6892287) < 1e-7
NB_REF = {}
for frame, model, levels in ((_l21, 'GBM_agg', (0, 1, 2, 3)), (_l21b, 'GBM_L4_kwh', (4,)), (_l21b, 'GBM_L4_kwh_BU', (0, 1, 2, 3))):
    g = frame[(frame['model'] == model) & (frame['reconciler'] == 'base') & (frame['h_bucket'] == 'all')]
    for metric in ('MASE48', 'nMAE'):
        for r in g[g['metric'] == metric].itertuples():
            if int(r.level) in levels:
                NB_REF[f'{model}|{r.window}|{int(r.level)}|{metric}'] = float(r.value)
assert len(NB_REF) == 2 * 2 * 9
A1_COLS = ['o_temperature', 'o_humidity', 'o_windSpeed', 'p24_temp_mean', 'p24_temp_min', 'p24_temp_max', 'p24_hdd',
           'd1_temperature', 'd1_apparentTemperature', 'd1_humidity', 'd1_windSpeed', 'd1_hdd']
A2_COLS = ['t_temperature', 't_apparentTemperature', 't_humidity', 't_windSpeed', 't_hdd', 'dD_temp_mean']
XGB = {k: v for k, v in _m21['xgb_params'].items()}
assert XGB == {'n_estimators': 300, 'max_depth': 8, 'learning_rate': 0.1, 'min_child_weight': 100, 'subsample': 0.8, 'colsample_bytree': 0.8,
               'max_bin': 256, 'reg_lambda': 1.0, 'objective': 'reg:absoluteerror', 'tree_method': 'hist', 'random_state': 20131101}
P7_FROZEN = {
    'weather_vars': ['temperature', 'apparentTemperature', 'humidity', 'windSpeed', 'cloudCover'], 'asof_max_gap_hours': 3, 'hdd_base_c': 15.5,
    'a1_columns': A1_COLS, 'a2_extra_columns': A2_COLS, 'variants': ['base', 'A1', 'A2'],
    'weather_rows': int(_s17['rows']), 'weather_first': _s17['first'], 'weather_last': _s17['last'], 'weather_missing_hours': _miss17,
    'xgb_params': XGB, 'xgb_params_kwh': _c21b['xgb_params_kwh'], 'kwh_fraction': 0.3, 'sample_seed': 20131101,
    'train_start': '2012-07-01 00:00', 'selection_train_end': '2013-09-01 00:00', 'evaluation_train_end': '2013-11-01 00:00',
    'num_workers': 4, 'input_min_present_share': 0.95, 'a1_helps_delta_pct': -2.0, 'dm_lag': 7, 'alpha': 0.05,
    'floor_grid': _c24['grid'], 'floor_reps': _c24['reps'], 'floor_sample_seed': _c24['sample_seed'], 'floor_bootstrap_B': 1000,
    'floor_bootstrap_seed': 2024, 'floor_base_sqrt_a1_lo': _m24['h1']['sqrt_a1_lo'], 'floor_repro_tol': 1e-3,
    'cold_share': 0.1, 'base_repro_expected': BASE_REPRO_EXPECTED, 'base_repro_tol': 1e-3, 'check_asof_pairs': 100, 'check_nofuture_pairs': 50,
    'seed': 20131101, 'protocol_tag': PROTOCOL_TAG,
}
assert P7_FROZEN['floor_grid'] == [1, 2, 3, 5, 7, 10, 20, 30, 50, 70, 100, 200, 300, 500, 700, 1000, 2000, 3000, 4000] and P7_FROZEN['floor_reps'] == 50
assert P7_FROZEN['floor_sample_seed'] == 2024 and abs(P7_FROZEN['floor_base_sqrt_a1_lo'] - 0.040412) < 1e-6
assert P7_FROZEN['weather_rows'] == 21165 and _miss17 == ['2013-09-09 23:00:00', '2013-09-10 00:00:00']
NB24_REF = {'run_id': _m24['run_id'], 'store_manifest_sha256': _m24['store_files_manifest_sha256'], 'h1': _m24['h1']}
ORIGINS = {'SEL': ['2013-09-01', '2013-10-31', 61], 'EVAL': ['2013-11-01', '2014-02-27', 119]}


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


CELLS = []
CELLS.append(md(r'''
# NB35 — Ablation thời tiết và sàn sai số (P7, quyết định D26)

Sàn sai số của H1, √α₁ ≈ 4,1%, được diễn giải là mức nền của mô hình chỉ dùng lịch sử tải. NB35 đo xem thêm thời tiết làm giảm sai số và giảm sàn này bao nhiêu. Thời tiết lấy từ tệp DarkSky theo giờ của LCL (giờ UTC), nối **as-of lùi** (không nội suy, khoảng trống > 3 giờ để NaN).

- **A1 (thực tế, không rò rỉ):** chỉ dùng thời tiết đã biết tại origin D 00:00. Gồm thời tiết lúc D 00:00; trung bình, min, max và HDD của 24 giờ trước D; và thời tiết cùng giờ của ngày D−1 cho mỗi khe.
- **A2 (cận trên):** A1 cộng thời tiết quan trắc tại khe mục tiêu và nhiệt độ trung bình của ngày D. **A2 dùng thời tiết quan trắc thay cho dự báo thời tiết hoàn hảo; không khả thi khi vận hành.**

**Mô hình.** `GBM_agg` (L0–L3) và `GBM_L4_kwh` (L4, 30% dòng) được huấn luyện lại theo đúng công thức NB21/NB21b, cho ba bộ đặc trưng (gốc, +A1, +A2), ở lượt SEL và lượt EVAL. BU của `GBM_L4_kwh` cho L0–L3.

**Tiêu chí:**

- **"A1 giúp":** ΔMASE48 ở L0 trên EVAL ≤ −2% **và** DM-HLN có ý nghĩa ở L0 sau Holm.
- **"Sàn giảm":** cận trên 97,5% của √α₁ (A1 hoặc A2) < 4,04%, tức cận dưới của √α₁ gốc trong NB24. √α₁ ở đây là sàn của đường cong H1 dựng lại trên BU của từng mô hình hộ.

Giao thức nằm ở `protocol_ext/P7_NB35_thoi_tiet.md`; các cách hiểu đã chốt ở `protocol_ext/P7_NB35_CACH_HIEU.md`.

### Chạy trên Kaggle

1. **Chạy thử FIXTURE trước:** đặt `FIXTURE = True` rồi *Run All*. Ô này sinh 48 hộ giả, tệp thời tiết giả, STORE21/21b/24 giả, rồi chạy đủ 12 lần fit với 30 cây. Nó không đọc dữ liệu thật.
2. **Lượt thật:** giữ `FIXTURE = False`, bật Internet và gắn năm input. Chỉ cần CPU. Thời gian dự kiến 5–7 giờ; phần lớn là 6 lần fit `GBM_L4_kwh`.
   - `v2-hierarchy-data` (DATA NB18)
   - bộ dữ liệu Smart meters in London (`weather_hourly_darksky.csv`)
   - output NB21 (chỉ cần STORE)
   - output NB21b
   - output NB24
3. **Chạy tiếp:** mỗi lần fit xong ghi `stages/`. Nếu phiên bị ngắt, gắn output của lượt dở làm input, đặt `CONFIG['resume_root']` trỏ tới thư mục run đó, rồi chạy lại.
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

Mọi tham số của P7 nằm trong `P7_FROZEN`, nhúng lúc dựng notebook. Ở lượt thật, notebook dừng nếu `CONFIG` khác `P7_FROZEN`. `NB_REF` chứa MASE48 và nMAE của NB21/NB21b, chỉ để báo bên cạnh; `NB24_REF` là H1 đã lưu của NB24.
'''))

CONFIG_TEXT = '''
CONFIG = {
    'input_root': '/kaggle/input',
    'output_root': '/kaggle/working',
    'scratch_root': '/tmp',
    'data_root': '', 'store21_root': '', 'store21b_root': '', 'store24_root': '', 'weather_csv': '',   # trống: tìm tự động
    'resume_root': '',
    'verify_input_hashes': True,
    'expected_data_manifest_sha256': %r,
    'expected_store21_manifest_sha256': %r,
    'expected_store21b_manifest_sha256': %r,
    'expected_store24_manifest_sha256': %r,
    'expected_series': 4467,
    'expected_households': 4367,
%s
    'reference_origins': ['2013-09-01', '2013-11-15', '2014-01-20', '2014-01-26'],
    'spark_master': 'local[4]', 'cores': 4, 'driver_memory': '8g', 'shuffle_partitions': 64, 'feature_files': 64,
    'fit_timeout_s': 3 * 3600, 'spark_max_rows_without_shield': 90_000_000, 'session_budget_s': 11.5 * 3600,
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
P7_FROZEN = %s
P7_FROZEN_ORIGINS = dict(ORIGINS)
NB_REF = %s
NB24_REF = %s
''' % (DATA_SHA, _m21['store_files_manifest_sha256'], _m21b['store_files_manifest_sha256'], _m24['store_files_manifest_sha256'],
       '\n'.join(f'    {k!r}: {v!r},' for k, v in P7_FROZEN.items() if k != 'protocol_tag'),
       PROTOCOL_TAG, PROTOCOL_COMMIT, TAG_TIME, pprint.pformat(PROTOCOL_SHA, width=110), BUILD_COMMIT, HARNESS_SHA256, COMMON_SHA256,
       pprint.pformat(ORIGINS, width=110), pprint.pformat(P7_FROZEN, width=110, sort_dicts=False, compact=True),
       pprint.pformat(NB_REF, width=110), pprint.pformat(NB24_REF, width=130, sort_dicts=False))
CELLS.append(code(CONFIG_TEXT))

CELLS.append(md(r'''
## Harness dùng chung (`v2_harness.py`) và hàm chung NB29–NB36 (`nb29_common.py`), nguyên văn
'''))
CELLS.append(code(HARNESS))
CELLS.append(code(COMMON))

CELLS.append(md(r'''
## Hàm fit đường cong của NB24 và DM-HLN của NB23 (nguyên văn)

- CV(W) = √(α₀/W^p + α₁): bình phương tối thiểu trên log CV; bootstrap lấy lại nhóm trong từng N (`boot_fit`); phân vị `inverted_cdf`.
- `dm_hln`: Diebold–Mariano với hiệu chỉnh HLN, phương sai HAC với `lag` bậc trễ, phân phối t với n − 1 bậc tự do.
'''))

CELLS.append(code(r'''
from scipy.optimize import least_squares
from scipy import stats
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


def ci_from_boot(bt):
    okb = bt[bt['ok']].copy()
    okb['sqrt_a1'] = np.sqrt(okb['a1'])
    okb['W_star'] = [w_star(a, p_, b_) for a, p_, b_ in zip(okb['a0'], okb['p'], okb['a1'])]
    qs = lambda c, a: float(np.quantile(okb[c].to_numpy(), a, method='inverted_cdf')) if len(okb) else np.nan
    return {'boot_ok': int(len(okb)), 'B': int(len(bt)), **{f'{c}_lo': qs(c, 0.025) for c in ('p', 'sqrt_a1', 'W_star')},
            **{f'{c}_hi': qs(c, 0.975) for c in ('p', 'sqrt_a1', 'W_star')}}


def pooled_cv(sse, sy, n):
    with np.errstate(divide='ignore', invalid='ignore'):
        W = sy / n
        cv = np.sqrt(sse / n) / W
    ok = (n > 0) & (W > 0) & np.isfinite(cv)
    return W, cv, ok


def holm(p):
    p = np.asarray(p, dtype=float)
    order = np.argsort(p)
    adj = np.empty_like(p)
    running = 0.0
    for rank, i in enumerate(order):
        running = max(running, min(1.0, (len(p) - rank) * p[i]))
        adj[i] = running
    return adj


def dm_hln(d, lag):
    d = d[np.isfinite(d)]
    n = len(d)
    if n < 10:
        return np.nan, np.nan, n
    x = d - d.mean()
    s = x @ x / n + 2 * sum((1 - k / (lag + 1)) * (x[k:] @ x[:-k]) / n for k in range(1, lag + 1))
    if s <= 0:
        return np.nan, np.nan, n
    stat = d.mean() / np.sqrt(s / n) * np.sqrt((n - 1) / n)
    return float(stat), float(2 * stats.t.sf(abs(stat), n - 1)), n
'''))

# ---------------------------------------------------------------- FIXTURE
CELLS.append(md(r'''
## FIXTURE — kiểm thử toàn notebook trên dữ liệu giả

Đặt `FIXTURE = True` rồi chọn *Run All*. Ô này sinh năm input giả:

- **DATA:** 48 hộ (2 tariff × 2 ACORN × 2 lộ) cùng các chuỗi tổng, từ 01/06 đến 22/11/2013. Tải phụ thuộc nhiệt độ; ngày 10/11 bị che.
- **Thời tiết:** tệp theo giờ không có `cloudCover`, có một khoảng trống 5 giờ.
- **STORE21:** `eval_series` một dòng (MASE48 L0 SEL của `GBM_agg`).
- **STORE21b:** dự báo `GBM_L4_kwh`.
- **STORE24:** nhóm, chỉ số và H1, tính bằng pandas, độc lập với đường Spark.

SEL còn 10 origin, EVAL còn 21 origin; lưới nhóm [1, 2, 3, 5, 8, 12, 20, 30] với 6 nhóm mỗi cỡ; 30 cây; B = 50. `BASE_REPRO` là SKIP. Ô này không đọc dữ liệu thật.
'''))

CELLS.append(code(r'''
FIXTURE = False
FIXTURE_ROOT = '/tmp/nb35_fixture'


def make_fixture_35(root):
    """Synthetic DATA (NB18 layout), hourly weather CSV, STORE21 (one eval_series row), STORE21B (GBM_L4_kwh), STORE24. Nothing real is read."""
    import shutil
    root = Path(root)
    shutil.rmtree(root, ignore_errors=True)
    rng = np.random.default_rng(3501)
    hours = pd.date_range('2013-05-20 00:00', '2013-12-05 00:00', freq='h')
    doy = hours.dayofyear.to_numpy()
    temp = 14 - 9 * (doy - 140) / 200 + 4 * np.sin(2 * np.pi * (hours.hour.to_numpy() - 9) / 24) + rng.normal(0, 2, len(hours))
    wx = pd.DataFrame({'time': hours.strftime('%Y-%m-%d %H:%M:%S'), 'temperature': temp.round(2), 'apparentTemperature': (temp - 2).round(2),
                       'humidity': np.clip(0.8 + rng.normal(0, 0.08, len(hours)), 0, 1).round(2), 'windSpeed': np.abs(rng.normal(4, 2, len(hours))).round(2),
                       'pressure': 1010.0, 'summary': 'Fixture'})
    gap = (hours >= pd.Timestamp('2013-10-10 03:00')) & (hours <= pd.Timestamp('2013-10-10 07:00'))
    wx = wx[~gap].reset_index(drop=True)
    wdir = root / 'input' / 'smart-meters-fixture'
    wdir.mkdir(parents=True)
    wx.to_csv(wdir / 'weather_hourly_darksky.csv', index=False)
    labels = pd.date_range('2013-06-01 00:30', '2013-11-22 00:00', freq='30min')
    t_lab = pd.Series(temp, index=hours).reindex((labels - pd.Timedelta(minutes=30)).floor('h')).to_numpy()
    hour = (labels - pd.Timedelta(minutes=30)).hour.to_numpy()
    dow = (labels - pd.Timedelta(minutes=30)).dayofweek.to_numpy()
    day = (labels - pd.Timedelta(minutes=30)).normalize()
    shape = (0.15 + 0.45 * np.exp(-((hour - 19) / 2.5) ** 2)) * np.where(dow >= 5, 1.15, 1.0) * (1 + 0.04 * np.maximum(0, 15.5 - t_lab))
    masked = np.asarray(day == pd.Timestamp('2013-11-10'))
    rows = []
    for t in ('Std', 'ToU'):
        for a in ('Affluent', 'Adversity'):
            for f in range(2):
                for i in range(6):
                    mid = f'FIX{len(rows):04d}'
                    fid = f'{t}/{a}/F{f:03d}'
                    rows.append({'meter_id': mid, 'tariff': t, 'acorn_grp': a, 'feeder_idx': f, 'feeder_id': fid, 'l1_id': f'Total/{t}',
                                 'l2_id': f'Total/{t}/{a}', 'l3_id': f'Total/{fid}', 'l4_id': f'Total/{fid}/{mid}', 'seed_main': 20131101})
    hh = pd.DataFrame(rows).sort_values('l4_id').reset_index(drop=True)
    base = 0.4 + rng.random(len(hh))
    Y = {u: base[i] * shape * rng.lognormal(0, 0.35, len(labels)) for i, u in enumerate(hh['l4_id'])}
    groups = {'Total': list(hh['l4_id'])}
    for col in ('l1_id', 'l2_id', 'l3_id'):
        for k, g in hh.groupby(col):
            groups[k] = list(g['l4_id'])
    level_of = {'Total': 0, **{k: 1 for k in hh['l1_id']}, **{k: 2 for k in hh['l2_id']}, **{k: 3 for k in hh['l3_id']}, **{k: 4 for k in hh['l4_id']}}
    parent = {**{k: 'Total' for k in hh['l1_id']}, **dict(zip(hh['l2_id'], hh['l1_id'])), **dict(zip(hh['l3_id'], hh['l2_id'])),
              **dict(zip(hh['l4_id'], hh['l3_id']))}
    for k, members in groups.items():
        Y[k] = np.sum([Y[m] for m in members], axis=0)
    d = root / 'input' / 'v2-hierarchy-data-fixture' / 'DATA'
    scale = labels <= pd.Timestamp('2013-09-01')
    dim = []
    for lvl in range(5):
        p = d / 'series_all_levels' / f'level={lvl}'
        p.mkdir(parents=True)
        part = []
        for k, l in level_of.items():
            if l != lvl:
                continue
            ne = len(groups.get(k, [k]))
            y = np.where(masked, np.nan, Y[k])
            part.append(pd.DataFrame({'unique_id': k, 'ds': labels.astype('datetime64[us]'), 'y': y, 'n_meters': np.where(masked, 0, ne).astype('int32'),
                                      'n_expected': np.int32(ne), 'is_masked': masked, 'is_complete': ~masked}))
            s = pd.Series(Y[k], index=labels)
            d48 = (s - s.shift(48)).abs()[scale]
            dim.append({'unique_id': k, 'level': l, 'parent_id': parent.get(k), 'n_households': ne, 's48_mae': float(d48.mean()),
                        's48_mse': float((d48 ** 2).mean()), 's48_pairs': int(d48.notna().sum()), 'mean_load_scale': float(s[scale].mean()),
                        'energy_28d': float(s[scale].tail(28 * 48).sum()),
                        'tariff': None if l == 0 else k.split('/')[1], 'acorn_grp': None if l < 2 else k.split('/')[2]})
        pd.concat(part).to_parquet(p / 'part-0.parquet', index=False)
    dim = pd.DataFrame(dim)
    dim['mase_eligible'] = dim['s48_mae'].gt(0)
    dim.sort_values(['level', 'unique_id']).to_parquet(d / 'dim_series.parquet', index=False)
    hh.to_parquet(d / 'dim_household.parquet', index=False)
    dman = write_manifest(d, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', {'run_id': 'V2_18_FIXTURE', 'fixture': True})

    s21 = root / 'input' / 'nb21-fixture' / 'V2_21_GBM_FIXTURE' / 'STORE'
    s21.mkdir(parents=True)
    pd.DataFrame([{'model': 'GBM_agg', 'reconciler': 'base', 'window': 'SEL', 'h_bucket': 'all', 'level': 0, 'unique_id': 'Total', 'mase48': 0.5}]
                 ).to_parquet(s21 / 'eval_series.parquet', index=False)
    m21 = write_manifest(s21, 'STORE_MANIFEST.json', 'store_files_manifest_sha256',
                         {'run_id': 'V2_21_GBM_FIXTURE', 'input_data_manifest_sha256': dman['data_files_manifest_sha256'], 'fixture': True})
    e0, e1 = pd.Timestamp('2013-11-01'), pd.Timestamp('2013-11-21')
    origins = pd.date_range('2013-10-22', '2013-11-21', freq='D')
    fr = []
    for o in origins:
        lab = pd.date_range(o + pd.Timedelta(minutes=30), periods=48, freq='30min')
        idx = labels.get_indexer(lab)
        for i, u in enumerate(hh['l4_id']):
            fr.append(pd.DataFrame({'run_id': 'V2_21B_FIXTURE', 'horizon_type': 'dayahead', 'model': 'GBM_L4_kwh', 'reconciler': 'base',
                                    'level': np.int8(4), 'unique_id': u, 'origin': o, 'ds': lab, 'h': np.arange(1, 49, dtype='int16'),
                                    'yhat': (base[i] * shape[idx] * 1.06).astype('float32'), 'origin_month': o.strftime('%Y-%m')}))
    fc = pd.concat(fr, ignore_index=True)
    fc['origin'] = fc['origin'].astype('datetime64[us]')
    fc['ds'] = fc['ds'].astype('datetime64[us]')
    s21b = root / 'input' / 'nb21b-fixture' / 'V2_21B_GBMID_FIXTURE' / 'STORE'
    (s21b / 'forecasts').mkdir(parents=True)
    fc.to_parquet(s21b / 'forecasts', partition_cols=['horizon_type', 'model', 'origin_month'], index=False)
    m21b = write_manifest(s21b, 'STORE_MANIFEST.json', 'store_files_manifest_sha256',
                          {'run_id': 'V2_21B_GBMID_FIXTURE', 'input_data_manifest_sha256': dman['data_files_manifest_sha256'], 'fixture': True})
    # STORE24 in pandas: NB24 groups (default_rng(2024) over sorted households), pooled EVAL CV of the BU, fit and bootstrap
    grid, reps = [1, 2, 3, 5, 8, 12, 20, 30], 6
    g_rng = np.random.default_rng(2024)
    memb, grows = [], []
    for n in grid:
        for r in range(reps):
            pick = np.sort(g_rng.choice(len(hh), size=n, replace=False))
            gid = f'G{n:05d}_{r:02d}'
            grows.append({'unique_id': gid, 'N': n, 'rep': r})
            memb += [{'unique_id': gid, 'member_id': hh['l4_id'][j], 'level': 9, 'N': n, 'rep': r} for j in pick]
    ev_mask = (labels > e0) & (labels <= e1 + pd.Timedelta(days=1))
    Ye = np.vstack([np.where(masked, np.nan, Y[u])[ev_mask] for u in hh['l4_id']])
    F_ = fc[(fc['origin'] >= e0) & (fc['origin'] <= e1)].pivot_table(index='unique_id', columns='ds', values='yhat').reindex(index=hh['l4_id'], columns=labels[ev_mask])
    Fe = F_.to_numpy(float)
    curve = []
    for g in grows:
        idx = [hh.index[hh['l4_id'] == m_['member_id']][0] for m_ in memb if m_['unique_id'] == g['unique_id']]
        P = ~np.isnan(Ye[idx])
        y = np.where(P.sum(0) > 0, np.where(P, Ye[idx], 0).sum(0), np.nan)
        yh = Fe[idx].sum(0).astype('float32').astype(float)
        s = ~np.isnan(y)
        e = y[s] - yh[s]
        W = float(y[s].sum() / s.sum())
        curve.append({**g, 'level': 9, 'model': 'GBM_L4_kwh_BU', 'window': 'EVAL', 'n': int(s.sum()), 'W': W,
                      'cv_rmse': np.sqrt(float((e ** 2).sum()) / s.sum()) / W, 'nmae': float(np.abs(e).sum() / np.abs(y[s]).sum())})
    curve = pd.DataFrame(curve)
    f = fit_curve(curve['W'].to_numpy(), curve['cv_rmse'].to_numpy())
    ci = ci_from_boot(boot_fit(curve, 'cv_rmse', f, 50, 24))
    h1 = {'model': 'GBM_L4_kwh_BU', 'window': 'EVAL', 'metric': 'CV(RMSE)', 'p': f['p'], 'p_lo': ci['p_lo'], 'p_hi': ci['p_hi'],
          'sqrt_a1': float(np.sqrt(f['a1'])), 'sqrt_a1_lo': ci['sqrt_a1_lo'], 'sqrt_a1_hi': ci['sqrt_a1_hi'], 'W_star_kwh_per_h': 2 * w_star(f['a0'], f['p'], f['a1'])}
    s24 = root / 'input' / 'nb24-fixture' / 'V2_24_AGGCURVE_FIXTURE' / 'STORE'
    s24.mkdir(parents=True)
    pd.DataFrame(memb).to_parquet(s24 / 'agg_groups.parquet', index=False)
    curve.to_parquet(s24 / 'agg_curve.parquet', index=False)
    m24 = write_manifest(s24, 'STORE_MANIFEST.json', 'store_files_manifest_sha256',
                         {'run_id': 'V2_24_AGGCURVE_FIXTURE', 'input_data_manifest_sha256': dman['data_files_manifest_sha256'],
                          'input_store21b_manifest_sha256': m21b['store_files_manifest_sha256'], 'h1': h1, 'fixture': True})
    return {'data': dman['data_files_manifest_sha256'], 'store21': m21['store_files_manifest_sha256'], 'store21b': m21b['store_files_manifest_sha256'],
            'store24': m24['store_files_manifest_sha256'], 'series': len(dim), 'households': len(hh), 'grid': grid, 'reps': reps, 'h1': h1,
            'weather_rows': len(wx), 'weather_first': wx['time'].iloc[0], 'weather_last': wx['time'].iloc[-1],
            'weather_missing_hours': [str(h) for h in hours[gap]]}


if FIXTURE:
    fx = make_fixture_35(FIXTURE_ROOT)
    print('FIXTURE:', {k: v for k, v in fx.items() if k != 'h1'})
    ORIGINS = {'SEL': ['2013-10-22', '2013-10-31', 10], 'EVAL': ['2013-11-01', '2013-11-21', 21]}
    NB24_REF = dict(NB24_REF, run_id='V2_24_AGGCURVE_FIXTURE', store_manifest_sha256=fx['store24'], h1=fx['h1'])
    CONFIG.update({'input_root': FIXTURE_ROOT + '/input', 'output_root': FIXTURE_ROOT + '/working', 'scratch_root': FIXTURE_ROOT + '/scratch',
                   'expected_data_manifest_sha256': fx['data'], 'expected_store21_manifest_sha256': fx['store21'],
                   'expected_store21b_manifest_sha256': fx['store21b'], 'expected_store24_manifest_sha256': fx['store24'],
                   'expected_series': fx['series'], 'expected_households': fx['households'],
                   'weather_rows': fx['weather_rows'], 'weather_first': fx['weather_first'], 'weather_last': fx['weather_last'],
                   'weather_missing_hours': fx['weather_missing_hours'], 'xgb_params': dict(CONFIG['xgb_params'], n_estimators=30),
                   'train_start': '2013-07-01 00:00', 'selection_train_end': '2013-10-22 00:00', 'evaluation_train_end': '2013-11-01 00:00',
                   'num_workers': 1, 'floor_grid': fx['grid'], 'floor_reps': fx['reps'], 'floor_bootstrap_B': 50,
                   'floor_base_sqrt_a1_lo': fx['h1']['sqrt_a1_lo'], 'reference_origins': ['2013-10-22', '2013-11-15'],
                   'spark_master': 'local[2]', 'cores': 2, 'driver_memory': '3g', 'shuffle_partitions': 8, 'feature_files': 4,
                   'fit_timeout_s': 1800, 'fixture': True})
'''))

# ---------------------------------------------------------------- setup
CELLS.append(md(r'''
## Khởi tạo: cấu hình, môi trường, tag, đầu vào
'''))

CELLS.append(code(r'''
from datetime import datetime, timezone
import os, shutil, time, zipfile
import matplotlib
import matplotlib.pyplot as plt
import scipy.sparse as sp
from IPython.display import display
from pyspark.sql import SparkSession

NOTEBOOK = '35_weather_ablation_cpu.ipynb'
T0, T0_UTC = time.perf_counter(), utc_now()
run_id = 'V2_35_WEATHER_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
out = Path(CONFIG['output_root']) / run_id
if CONFIG['resume_root']:
    shutil.copytree(CONFIG['resume_root'], out, ignore=shutil.ignore_patterns(
        'checks.json', 'checks.csv', 'summary.json', 'runs.parquet', 'README.md', 'inputs.json', '*_EVIDENCE.zip', 'eventlog', 'tables', 'figures'))
for d in [out / 'tables', out / 'figures', out / 'stages', out / 'eventlog']:
    d.mkdir(parents=True, exist_ok=True)
scratch = Path(CONFIG['scratch_root']) / (run_id + '_scratch')
scratch.mkdir(parents=True, exist_ok=True)
checks, query_seconds, STAGE_LOG = Checks(out), {}, []
os.environ.update({'OMP_NUM_THREADS': '1', 'OPENBLAS_NUM_THREADS': '1', 'MKL_NUM_THREADS': '1'})
ENV = env_info()
print('run_id:', run_id, '| FIXTURE:', FIXTURE)
print('CONFIG =', json.dumps(jsonable(CONFIG), ensure_ascii=False, indent=1))
print('ORIGINS =', ORIGINS)
print('ENV =', json.dumps(ENV, ensure_ascii=False, indent=1))
ORACLE_NOTE = 'thời tiết quan trắc thay cho dự báo thời tiết hoàn hảo; không khả thi khi vận hành'
VLABEL = {'base': 'gốc', 'A1': 'A1 (thời tiết đã biết tại origin)', 'A2': 'A2 (oracle: thời tiết quan trắc)'}
FIG_LABELS = {}


def stage(name, action):
    t0, s0 = time.perf_counter(), utc_now()
    result = action()
    query_seconds[name] = round(time.perf_counter() - t0, 2)
    STAGE_LOG.append({'job': name, 'start_utc': s0, 'end_utc': utc_now(), 'wall_s': query_seconds[name]})
    print(f'[{name}] {query_seconds[name]} s')
    return result


def tag_oracle(df):
    """Every row of an A2 variant carries the P7 oracle label (A2_LABELLED_ORACLE)."""
    df = df.copy()
    v = df['variant'].astype(str)
    df['variant_label'] = v.map(VLABEL).fillna(v)
    df['oracle_note'] = np.where(v == 'A2', ORACLE_NOTE, '')
    return df


PROTO = assert_protocol_tag(CONFIG, CONFIG['input_root'])
checks.add('PROTOCOL_TAG', True, PROTO, rule='Tag v2-ext-protocol phải tồn tại (commit nhúng lúc dựng); TAG_TIME.txt đính kèm phải trùng commit')
dev = config_deviations(CONFIG, P7_FROZEN)
if ORIGINS != P7_FROZEN_ORIGINS:
    dev['ORIGINS'] = {'protocol': P7_FROZEN_ORIGINS, 'config': ORIGINS}
if FIXTURE:
    checks.add('CONFIG_MATCHES_PROTOCOL', True, {'fixture_overrides': sorted(dev)}, rule='Lượt thật: CONFIG trùng P7_FROZEN', skip=True)
else:
    checks.require('CONFIG_MATCHES_PROTOCOL', not dev, dev or 'trùng mọi khóa', rule='Không đổi tham số, ngưỡng, seed, cửa sổ đã ghi trong P7')

IR = Path(CONFIG['input_root'])
DATA_HASH = CONFIG['expected_data_manifest_sha256']


def locate(key, name, expected, must_have, label, mkey):
    if CONFIG[key]:
        return Path(CONFIG[key])
    hits = find_manifests(IR, name, lambda v: v.get(mkey) == expected, must_have)
    hits = sorted(hits, key=lambda h: (len(str(h)), str(h)))
    checks.require(label + '_FOUND', len(hits) >= 1, {'chosen': str(hits[0]) if hits else None, 'duplicates_same_hash': [str(h) for h in hits[1:]]},
                   rule=f'Ít nhất một {label} có hash manifest đã chốt; nhiều bản cùng hash (vd. thư mục gốc + bản giải nén ZIP) thì lấy đường dẫn ngắn nhất, rồi kiểm sha256 từng tệp của bản đó')
    return hits[0]


data_root = locate('data_root', 'DATA_MANIFEST.json', DATA_HASH, 'series_all_levels', 'INPUT_DATA', 'data_files_manifest_sha256')
store21 = locate('store21_root', 'STORE_MANIFEST.json', CONFIG['expected_store21_manifest_sha256'], 'eval_series.parquet', 'INPUT_STORE21',
                 'store_files_manifest_sha256')
store21b = locate('store21b_root', 'STORE_MANIFEST.json', CONFIG['expected_store21b_manifest_sha256'], 'forecasts', 'INPUT_STORE21B',
                  'store_files_manifest_sha256')
store24 = locate('store24_root', 'STORE_MANIFEST.json', CONFIG['expected_store24_manifest_sha256'], 'agg_groups.parquet', 'INPUT_STORE24',
                 'store_files_manifest_sha256')
deep = CONFIG['verify_input_hashes']
FP = {}
for label, root, mname, key, exp in (('DATA', data_root, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', DATA_HASH),
                                     ('STORE21', store21, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', CONFIG['expected_store21_manifest_sha256']),
                                     ('STORE21B', store21b, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', CONFIG['expected_store21b_manifest_sha256']),
                                     ('STORE24', store24, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', CONFIG['expected_store24_manifest_sha256'])):
    man, fp = verify_manifest(root, mname, key, exp, deep=deep)
    FP[label] = {'path': str(root), 'run_id': man.get('run_id'), 'manifest': man, **fp}
    checks.require(f'INPUT_{label}_INTACT', fp['hash_ok'] and (fp['files_ok'] or not deep), fp, rule='Hash manifest và sha256 từng tệp')
dman = FP['DATA']['manifest']
checks.require('INPUT_LINEAGE', all(FP[k]['manifest'].get('input_data_manifest_sha256') == DATA_HASH for k in FP if k != 'DATA')
               and FP['STORE24']['manifest'].get('input_store21b_manifest_sha256') == CONFIG['expected_store21b_manifest_sha256']
               and FP['STORE24']['manifest'].get('run_id') == NB24_REF['run_id'],
               {k: FP[k]['manifest'].get('input_data_manifest_sha256') for k in FP if k != 'DATA'}, rule='Mọi kho dựng từ đúng DATA này; STORE24 từ đúng STORE21B')
checks.require('INPUT_FIXTURE_MATCH', bool(dman.get('fixture')) == bool(FIXTURE), {'data_fixture': dman.get('fixture'), 'notebook_fixture': FIXTURE},
               rule='Lượt thật không được dùng DATA FIXTURE')

# weather file (no manifest): found by name, verified against the NB17 audit
wx_hits = [Path(CONFIG['weather_csv'])] if CONFIG['weather_csv'] else sorted(IR.rglob('weather_hourly_darksky.csv'), key=lambda h: (len(str(h)), str(h)))
checks.require('INPUT_WEATHER_FOUND', len(wx_hits) >= 1, {'chosen': str(wx_hits[0]) if wx_hits else None, 'others': [str(h) for h in wx_hits[1:]]},
               rule='Tệp weather_hourly_darksky.csv của Smart meters in London')
WX_PATH = wx_hits[0]
WX_SHA = sha256_file(WX_PATH)
wx_raw = pd.read_csv(WX_PATH)
wx_raw['time'] = pd.to_datetime(wx_raw['time'])
span = pd.date_range(wx_raw['time'].min(), wx_raw['time'].max(), freq='h')
wx_missing = sorted(str(h) for h in span.difference(pd.DatetimeIndex(wx_raw['time'])))
wx_dup = int(wx_raw['time'].duplicated().sum())
wfp = {'rows': len(wx_raw), 'first': str(wx_raw['time'].min()), 'last': str(wx_raw['time'].max()), 'missing_hours': wx_missing,
       'duplicate_hours': wx_dup, 'sha256': WX_SHA}
checks.require('INPUT_WEATHER_MATCHES_NB17', wfp['rows'] == CONFIG['weather_rows'] and wfp['first'] == CONFIG['weather_first']
               and wfp['last'] == CONFIG['weather_last'] and wx_missing == list(CONFIG['weather_missing_hours']) and wx_dup == 0, wfp,
               rule='21.165 dòng, 2011-11-01 00:00 → 2014-03-31 22:00 (UTC), đúng 2 giờ thiếu như NB17, không giờ trùng')
VARS = [v for v in CONFIG['weather_vars'] if v in wx_raw.columns]
DROPPED = [v for v in CONFIG['weather_vars'] if v not in wx_raw.columns]
checks.require('WEATHER_COLUMNS', 'temperature' in VARS, {'used': VARS, 'dropped_not_in_file': DROPPED},
               rule='Dùng các biến P7 có trong tệp; cột không có thì bỏ và ghi lại (temperature là bắt buộc)')
need = lambda c: c.split('_', 1)[1].replace('temp_mean', 'temperature').replace('temp_min', 'temperature').replace('temp_max', 'temperature').replace('hdd', 'temperature')
A1_USED = [c for c in CONFIG['a1_columns'] if need(c) in VARS]
A2_USED = [c for c in CONFIG['a2_extra_columns'] if need(c) in VARS]
FEATURES = {'base': list(GBM_FEATURES), 'A1': list(GBM_FEATURES) + A1_USED, 'A2': list(GBM_FEATURES) + A1_USED + A2_USED}
INPUTS = {k: {kk: vv for kk, vv in v.items() if kk != 'manifest'} for k, v in FP.items()}
INPUTS.update({'weather': {'path': str(WX_PATH), **wfp}, 'protocol': PROTO, 'harness_sha256': CONFIG['harness_sha256'],
               'common_sha256': CONFIG['common_sha256'], 'resume_root': CONFIG['resume_root'] or None, 'fixture': FIXTURE})
(out / 'inputs.json').write_text(json.dumps(jsonable(INPUTS), ensure_ascii=False, indent=2), encoding='utf-8')

spark = (SparkSession.builder.master(CONFIG['spark_master']).appName('NB35_weather_ablation')
         .config('spark.driver.memory', CONFIG['driver_memory'])
         .config('spark.driver.maxResultSize', '4g')
         .config('spark.sql.shuffle.partitions', str(CONFIG['shuffle_partitions']))
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.sql.sources.partitionOverwriteMode', 'dynamic')
         .config('spark.sql.sources.partitionColumnTypeInference.enabled', 'false')
         .config('spark.sql.autoBroadcastJoinThreshold', str(64 * 1024 * 1024))
         .config('spark.sql.execution.arrow.pyspark.enabled', 'true')
         .config('spark.python.worker.reuse', 'false')     # như NB21
         .config('spark.eventLog.enabled', 'true')
         .config('spark.eventLog.dir', (out / 'eventlog').resolve().as_uri())
         .config('spark.local.dir', str(scratch / 'spark'))
         .getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
ENV['pyspark_session'] = spark.version
dims = pd.read_parquet(data_root / 'dim_series.parquet')
hh = pd.read_parquet(data_root / 'dim_household.parquet').sort_values('l4_id').reset_index(drop=True)
checks.require('SERIES_IN_DIMS', len(dims) == CONFIG['expected_series'] and (dims['level'] == 4).sum() == CONFIG['expected_households'] == len(hh),
               dims['level'].value_counts().sort_index().to_dict())
cal = origin_calendar(ORIGINS)
cal_s = calendar_sdf(spark, cal)
assert_test_lock(['SEL', 'EVAL'], CONFIG['protocol_commit'], CONFIG['protocol_tag'])
SEL_O, EVAL_O = cal.loc[cal['window'] == 'SEL', 'origin'], cal.loc[cal['window'] == 'EVAL', 'origin']
LAST = EVAL_O.max() + pd.Timedelta(days=1)
checks.require('TRAIN_BEFORE_SCORE', pd.Timestamp(CONFIG['selection_train_end']) <= SEL_O.min() and pd.Timestamp(CONFIG['evaluation_train_end']) <= EVAL_O.min(),
               {'selection_train_end': CONFIG['selection_train_end'], 'first_SEL': str(SEL_O.min()), 'evaluation_train_end': CONFIG['evaluation_train_end'],
                'first_EVAL': str(EVAL_O.min())})
series = spark.read.parquet(str(data_root / 'series_all_levels'))
static = series_static(dims)
figure_style(plt)
VCOL = {'base': '#59636e', 'A1': '#2a78d6', 'A2': '#eb6834'}
'''))

# ---------------------------------------------------------------- 1. weather
CELLS.append(md(r'''
## 1. Bảng thời tiết theo khe (as-of lùi, ≤ 3 giờ)

Mọi cột thời tiết chỉ phụ thuộc `ds` (và origin D = ngày của ds − 30 phút), nên chúng được tính một lần bằng pandas trên lưới nửa giờ, rồi nối broadcast vào bảng đặc trưng.

| Nhóm | Cột | Thời điểm thông tin |
|---|---|---|
| A1 | `o_temperature`, `o_humidity`, `o_windSpeed` | as-of tại D 00:00 |
| A1 | `p24_temp_mean/min/max`, `p24_hdd` | quan trắc giờ trong (D − 24 giờ, D] |
| A1 | `d1_*`, `d1_hdd` | as-of tại t − 24 giờ (≤ D 00:00) |
| A2 (oracle) | `t_*`, `t_hdd` | as-of tại t |
| A2 (oracle) | `dD_temp_mean` | quan trắc giờ trong (D, D + 24 giờ] |

HDD = max(0; 15,5 − nhiệt độ).

**Kiểm tra `WEATHER_UTC_ASOF`:** 100 cặp (khe, biến) ngẫu nhiên được dựng lại độc lập từ tệp gốc.
'''))

CELLS.append(code(r'''
HDD = CONFIG['hdd_base_c']
TOL = pd.Timedelta(hours=CONFIG['asof_max_gap_hours'])
wxb = wx_raw[['time'] + VARS].sort_values('time').rename(columns={'time': 'src'}).reset_index(drop=True)


def asof(req):
    """Backward as-of within 3 h (merge_asof); returns the values and the source time, in the order of req."""
    q = pd.DataFrame({'req': pd.DatetimeIndex(req)})
    q['_i'] = np.arange(len(q))
    r = pd.merge_asof(q.sort_values('req'), wxb, left_on='req', right_on='src', direction='backward', tolerance=TOL)
    return r.sort_values('_i').reset_index(drop=True)


def build_weather(lo, hi):
    ds = pd.Series(pd.date_range(lo, hi, freq='30min'))
    D = (ds - pd.Timedelta(minutes=30)).dt.floor('D')
    out_ = pd.DataFrame({'ds': ds, 'origin': D})
    t, d1 = asof(ds), asof(ds - pd.Timedelta(days=1))
    days = pd.DatetimeIndex(sorted(D.unique()))
    o = asof(days).assign(origin=days)
    hourly = wxb[['src', 'temperature']].dropna().assign(hdd=lambda x: np.maximum(0.0, HDD - x['temperature']))
    p24 = hourly.assign(origin=hourly['src'].dt.ceil('D')).groupby('origin').agg(
        p24_temp_mean=('temperature', 'mean'), p24_temp_min=('temperature', 'min'), p24_temp_max=('temperature', 'max'),
        p24_hdd=('hdd', 'mean'), p24_src=('src', 'max'))
    dd = hourly.assign(origin=hourly['src'].dt.ceil('D') - pd.Timedelta(days=1)).groupby('origin').agg(dD_temp_mean=('temperature', 'mean'),
                                                                                                        dD_src=('src', 'max'))
    oo = o[['origin', 'src'] + [v for v in ('temperature', 'humidity', 'windSpeed') if v in VARS]].rename(
        columns={'src': 'o_src', **{v: f'o_{v}' for v in VARS}})
    out_ = out_.merge(oo, on='origin', how='left').merge(p24, left_on='origin', right_index=True, how='left') \
               .merge(dd, left_on='origin', right_index=True, how='left')
    for v in VARS:
        out_[f'd1_{v}'] = d1[v].to_numpy()
        out_[f't_{v}'] = t[v].to_numpy()
    out_['d1_src'], out_['t_src'] = d1['src'].to_numpy(), t['src'].to_numpy()
    out_['d1_hdd'] = np.maximum(0.0, HDD - out_['d1_temperature'])
    out_['t_hdd'] = np.maximum(0.0, HDD - out_['t_temperature'])
    out_['a1_max_src'] = out_[['o_src', 'p24_src', 'd1_src']].max(axis=1)
    return out_


t0 = time.perf_counter()
W_LO = pd.Timestamp(CONFIG['train_start']) - pd.Timedelta(days=9)
WXF = build_weather(W_LO, LAST)
WCOLS = A1_USED + A2_USED
wx_sdf = F.broadcast(spark.createDataFrame(WXF[['ds'] + WCOLS].assign(ds=WXF['ds'].dt.strftime('%Y-%m-%d %H:%M:%S'), _wx=1)
                                           .astype({c: 'float64' for c in WCOLS}))
                     .withColumn('ds', F.col('ds').cast('timestamp_ntz')))
query_seconds['weather_table'] = round(time.perf_counter() - t0, 2)

# WEATHER_UTC_ASOF: 100 (slot, variable) pairs rebuilt from the raw file
rng = np.random.default_rng(CONFIG['seed'])
pool = WXF[(WXF['ds'] > pd.Timestamp(CONFIG['train_start'])) & (WXF['ds'] <= LAST)].reset_index(drop=True)
bad, nan_seen = [], 0
for i in rng.choice(len(pool), size=CONFIG['check_asof_pairs'], replace=False):
    v = VARS[int(rng.integers(len(VARS)))]
    req = pool['ds'].iloc[i]
    cand = wxb[(wxb['src'] <= req) & (wxb['src'] >= req - TOL)]
    exp_v = cand[v].iloc[-1] if len(cand) else np.nan
    exp_t = cand['src'].iloc[-1] if len(cand) else pd.NaT
    got_v, got_t = pool[f't_{v}'].iloc[i], pool['t_src'].iloc[i]
    nan_seen += int(np.isnan(got_v))
    ok = (np.isnan(exp_v) and np.isnan(got_v)) or (exp_v == got_v and got_t == exp_t and got_t <= req and req - got_t <= TOL)
    if not ok:
        bad.append({'ds': str(req), 'var': v, 'got': got_v, 'expected': exp_v, 'got_src': str(got_t), 'exp_src': str(exp_t)})
checks.require('WEATHER_UTC_ASOF', not bad, {'pairs': CONFIG['check_asof_pairs'], 'nan_pairs': nan_seen, 'mismatch': bad[:5]},
               rule='Giá trị nối có thời điểm ≤ thời điểm yêu cầu và cách ≤ 3 giờ, hoặc NaN khi không có quan trắc nào trong 3 giờ')

cov = []
for v in CONFIG['weather_vars']:
    if v not in VARS:
        cov.append({'variable': v, 'status': 'không có trong tệp: bỏ', 'raw_rows': 0})
        continue
    r_ = {'variable': v, 'status': 'dùng', 'raw_rows': int(wx_raw[v].notna().sum()), 'raw_nulls': int(wx_raw[v].isna().sum()),
          'raw_missing_hours': len(wx_missing), 'first': wfp['first'], 'last': wfp['last']}
    for name, lo_, hi_ in (('train', pd.Timestamp(CONFIG['train_start']), pd.Timestamp(CONFIG['evaluation_train_end'])),
                           ('SEL', SEL_O.min(), SEL_O.max() + pd.Timedelta(days=1)), ('EVAL', EVAL_O.min(), LAST)):
        w_ = WXF[(WXF['ds'] > lo_) & (WXF['ds'] <= hi_)]
        r_[f'nan_share_at_t_{name}'] = float(w_[f't_{v}'].isna().mean())
        r_[f'nan_share_d1_{name}'] = float(w_[f'd1_{v}'].isna().mean())
    cov.append(r_)
cov = pd.DataFrame(cov)
cov.to_csv(out / 'tables' / 'NB35_weather_coverage.csv', index=False)
display(cov)

# cold days: 10% of EVAL days with the lowest mean temperature of day D
dmean = WXF.drop_duplicates('origin').set_index('origin')['dD_temp_mean'].reindex(EVAL_O)
n_cold = int(np.ceil(CONFIG['cold_share'] * len(EVAL_O)))
cold = list(dmean.reset_index().sort_values(['dD_temp_mean', 'origin']).head(n_cold)['origin'])
STRATA = cal[['origin', 'window']].assign(stratum=lambda d: np.where(d['window'] == 'SEL', 'sel', np.where(d['origin'].isin(cold), 'cold', 'other')))
strata_s = F.broadcast(spark.createDataFrame(STRATA.assign(origin=STRATA['origin'].dt.strftime('%Y-%m-%d %H:%M:%S'))[['origin', 'stratum']])
                       .withColumn('origin', F.col('origin').cast('timestamp_ntz')))
print('ngày lạnh:', [str(d.date()) for d in cold], '| nhiệt độ TB:', round(float(dmean.loc[cold].mean()), 2), 'so với', round(float(dmean.drop(cold).mean()), 2))
'''))

# ---------------------------------------------------------------- 2. features
CELLS.append(md(r'''
## 2. Bảng đặc trưng: `dayahead_features` của harness + cột thời tiết

Bảng được dựng từ 01/07/2012 tới cuối EVAL như J7 của NB21, rồi nối cột thời tiết theo `ds`, và ghi ra thư mục tạm theo nhóm `L4` / `AGG`.

**Kiểm tra:**

- `SAME_FEATURES`: 23 đặc trưng gốc đúng NB21.
- `FEATURE_ROWS`: đủ mọi chuỗi × mọi khe.
- `WEATHER_JOIN_COMPLETE`: mọi dòng có bản ghi thời tiết.
- `FEATURES_MATCH_REFERENCE`: khớp `reference_features`.
- `A1_NO_FUTURE`: 50 bộ (chuỗi, origin) ngẫu nhiên; giá trị A1 trùng bảng thời tiết, và quan trắc muộn nhất được dùng ≤ origin.
'''))

CELLS.append(code(r'''
checks.require('SAME_FEATURES', len(GBM_FEATURES) == 23 and FEATURES['A1'][:23] == list(GBM_FEATURES) and FEATURES['A2'][:len(FEATURES['A1'])] == FEATURES['A1'],
               {'base': len(FEATURES['base']), 'A1': len(FEATURES['A1']), 'A2': len(FEATURES['A2']), 'a1_columns': A1_USED, 'a2_extra_columns': A2_USED},
               rule='23 đặc trưng NB21 rồi 12 cột A1 rồi 6 cột A2, đúng thứ tự')
feat_path = scratch / 'features'
fdf = (dayahead_features(spark, series, static, CONFIG['train_start'], LAST, CONFIG['input_min_present_share'])
       .join(wx_sdf, 'ds', 'left')
       .withColumns({c: F.col(c).cast('float') for c in WCOLS})
       .withColumn('grp', F.when(F.col('level') == 4, F.lit('L4')).otherwise(F.lit('AGG'))))
stage('features', lambda: fdf.repartition(CONFIG['feature_files'], 'grp', 'unique_id').write.mode('overwrite').partitionBy('grp')
      .option('compression', 'zstd').parquet(str(feat_path)))
feat = spark.read.parquet(str(feat_path))
n_slots = int((LAST - pd.Timestamp(CONFIG['train_start'])) / pd.Timedelta(minutes=30))
fa = feat.groupBy('grp').agg(F.count('*').alias('rows'), F.countDistinct('unique_id').alias('series'),
                             F.sum(F.col('_wx').isNull().cast('long')).alias('no_weather'),
                             F.sum((F.col('label').isNull() != F.col('y').isNull()).cast('long')).alias('label_mismatch')).toPandas()
display(fa)
checks.require('FEATURE_ROWS', int(fa['rows'].sum()) == len(dims) * n_slots and int(fa['series'].sum()) == len(dims) and int(fa['label_mismatch'].sum()) == 0,
               {'rows': int(fa['rows'].sum()), 'expected': len(dims) * n_slots})
checks.require('WEATHER_JOIN_COMPLETE', int(fa['no_weather'].sum()) == 0, {'rows_without_weather_row': int(fa['no_weather'].sum())},
               rule='Mọi dòng đặc trưng nối được một dòng của bảng thời tiết theo ds')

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
               rule='Đặc trưng Spark = bản pandas chỉ nhận dữ liệu ds ≤ origin (3 chuỗi × các origin tham chiếu)')

# A1_NO_FUTURE: 50 (series, origin) pairs
rng = np.random.default_rng(CONFIG['seed'])
pairs = pd.DataFrame({'unique_id': rng.choice(np.sort(dims['unique_id'].to_numpy()), CONFIG['check_nofuture_pairs']),
                      'origin': rng.choice(cal['origin'].to_numpy(), CONFIG['check_nofuture_pairs'])})
psdf = F.broadcast(spark.createDataFrame(pairs.assign(origin=pairs['origin'].dt.strftime('%Y-%m-%d %H:%M:%S')))
                   .withColumn('origin', F.col('origin').cast('timestamp_ntz')))
fr = feat.join(psdf, ['unique_id', 'origin']).select('unique_id', 'origin', 'ds', *A1_USED).toPandas()
mm = fr.merge(WXF[['ds', 'a1_max_src'] + A1_USED], on='ds', suffixes=('', '_wx'))
val_bad = sum(int((~np.isclose(mm[c].astype(float), mm[c + '_wx'].astype('float32').astype(float), equal_nan=True)).sum()) for c in A1_USED)
late = mm[mm['a1_max_src'] > mm['origin']]
checks.require('A1_NO_FUTURE', len(mm) == CONFIG['check_nofuture_pairs'] * 48 and val_bad == 0 and late.empty,
               {'rows': len(mm), 'value_mismatch': val_bad, 'rows_with_weather_after_origin': len(late),
                'max_lead_minutes': float(((mm['a1_max_src'] - mm['origin']) / pd.Timedelta(minutes=1)).max())},
               rule='Với A1, max(thời điểm thời tiết được dùng) ≤ origin cho 50 bộ (chuỗi, origin) ngẫu nhiên')
'''))

# ---------------------------------------------------------------- 3. floor groups
CELLS.append(md(r'''
## 3. Nhóm của NB24 và đường ống sàn sai số

- 950 nhóm được đọc từ `agg_groups.parquet` của NB24 và sinh lại bằng `default_rng(2024)`.
- Chuỗi thực của nhóm trên EVAL được dựng bằng `agg_day` của NB24, chép nguyên văn như NB32. Dự báo BU của nhóm dùng `bu_origin`.

**Kiểm tra `FLOOR_PIPELINE_REPRO`:** dự báo `GBM_L4_kwh` đã lưu của NB21b, đi qua đường ống này, phải cho lại p và √α₁ của NB24 (1e-3). Check chạy trước mọi lần fit.
'''))

CELLS.append(code(r'''
H = len(hh)
stored_g = pd.read_parquet(store24 / 'agg_groups.parquet')
stored_sets = stored_g.groupby('unique_id')['member_id'].apply(lambda s: frozenset(s))
rng = np.random.default_rng(CONFIG['floor_sample_seed'])
g_rows, memb, regen_bad = [], [], []
for n in CONFIG['floor_grid']:
    for r in range(CONFIG['floor_reps']):
        gid = f'G{n:05d}_{r:02d}'
        pick = np.sort(rng.choice(H, size=n, replace=False))
        if stored_sets.get(gid) != frozenset(hh['l4_id'].to_numpy()[pick]):
            regen_bad.append(gid)
        g_rows.append({'unique_id': gid, 'N': n, 'rep': r})
        memb.append(pick)
checks.require('NB24_GROUPS_REPRODUCED', not regen_bad and len(stored_sets) == len(g_rows), {'groups': len(stored_sets), 'mismatch': regen_bad[:10]},
               rule='default_rng(2024) theo thủ tục NB24 sinh lại đúng agg_groups.parquet (950 nhóm)')
groups = pd.DataFrame(g_rows)
G = len(groups)
M = sp.csr_matrix((np.ones(sum(len(m) for m in memb)), (np.concatenate([np.full(len(m), i) for i, m in enumerate(memb)]), np.concatenate(memb))),
                  shape=(G, H))
GIDS = groups['unique_id'].to_numpy().astype(object)
GLEVEL = np.full(G, 9, dtype='int32')
GN = groups['N'].to_numpy().astype('int32')
E0 = EVAL_O.min()
cal_e = cal[cal['window'] == 'EVAL'].reset_index(drop=True)
cal_es = calendar_sdf(spark, cal_e)
hidx = F.broadcast(spark.createDataFrame(pd.DataFrame({'unique_id': hh['l4_id'].astype(object), 'idx': np.arange(H, dtype='int32')})))
ds_s = F.col('ds').cast('timestamp').cast('long')
hh_rows = (series.filter((F.col('level') == 4) & (F.col('ds') > ntz(E0)) & (F.col('ds') <= ntz(LAST))).join(hidx, 'unique_id')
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


gs_path = scratch / 'group_series'
stage('floor_group_series', lambda: hh_rows.groupBy('day_s').applyInPandas(agg_day, AGG_SCHEMA)
      .withColumn('ds', F.col('ds_s').cast('timestamp').cast('timestamp_ntz')).drop('ds_s').write.mode('overwrite').parquet(str(gs_path)))
gs = spark.read.parquet(str(gs_path))


def floor_sums(fc_l4, tag):
    """EVAL household forecasts (unique_id, origin, h, yhat) -> BU of the 950 groups -> pooled EVAL sums per group (NB24 path)."""
    fh = (fc_l4.join(cal_es.select('origin'), 'origin').join(hidx, 'unique_id')
          .select('idx', F.col('origin').cast('timestamp').cast('long').alias('origin_s'), 'h', 'yhat'))
    p = scratch / f'bu_{tag}'
    fh.groupBy('origin_s').applyInPandas(bu_origin, BU_SCHEMA).write.mode('overwrite').parquet(str(p))
    bu = spark.read.parquet(str(p))
    fcb = (bu.select(F.lit(run_id).alias('run_id'), F.lit('dayahead').alias('horizon_type'), F.lit(tag).alias('model'),
                     F.lit('base').alias('reconciler'), F.col('level').cast('tinyint').alias('level'), 'unique_id',
                     F.col('origin_s').cast('timestamp').cast('timestamp_ntz').alias('origin'), F.col('h').cast('smallint').alias('h'),
                     F.col('yhat').cast('float').alias('yhat'))
           .withColumn('ds', F.expr('timestampadd(MINUTE, 30 * h, origin)'))
           .select('run_id', 'horizon_type', 'model', 'reconciler', 'level', 'unique_id', 'origin', 'ds', 'h', 'yhat',
                   *[F.lit(None).cast('float').alias(c) for c in ('lo80', 'hi80', 'lo95', 'hi95')], F.lit('ok').alias('status')))
    ev = aggregate_eval(spark, scored_rows(fcb, gs, cal_e, cal_es, ['EVAL']), 'floor_' + tag.replace('+', '_').replace('-', '_')).filter(F.col('h_bucket') == 'all')
    tot = ev.groupBy('unique_id').agg(*[F.sum(c).alias(c) for c in ('n', 'n_missing_fc', 'sse', 'sy', 'sae', 'say')]).toPandas()
    shutil.rmtree(p, ignore_errors=True)
    return groups.merge(tot, on='unique_id', how='left')


def floor_fit(sums, B=None, seed=None):
    W, cv, ok = pooled_cv(sums['sse'].to_numpy(float), sums['sy'].to_numpy(float), sums['n'].to_numpy(float))
    d = sums.assign(W=W, cv_rmse=cv)[ok].reset_index(drop=True)
    f = fit_curve(d['W'].to_numpy(), d['cv_rmse'].to_numpy())
    res = {'groups': int(ok.sum()), 'dropped': int((~ok).sum()), 'point': f, 'pts': d}
    if B:
        bt = boot_fit(d, 'cv_rmse', f, B, seed)
        res.update({'ci': ci_from_boot(bt), 'boot': bt})
    return res


fs21 = (spark.read.parquet(str(store21b / 'forecasts')).filter((F.col('horizon_type') == 'dayahead') & (F.col('model') == 'GBM_L4_kwh'))
        .select('unique_id', 'origin', 'h', 'yhat'))
REPRO_FLOOR = stage('floor_repro', lambda: floor_fit(floor_sums(fs21, 'NB21b_GBM_L4_kwh_BU')))
rp = {'p': {'got': REPRO_FLOOR['point']['p'], 'expected': NB24_REF['h1']['p']},
      'sqrt_a1': {'got': float(np.sqrt(REPRO_FLOOR['point']['a1'])), 'expected': NB24_REF['h1']['sqrt_a1']}}
for k in rp:
    rp[k]['abs_diff'] = abs(rp[k]['got'] - rp[k]['expected'])
checks.require('FLOOR_PIPELINE_REPRO', REPRO_FLOOR['point']['ok'] and all(v['abs_diff'] <= CONFIG['floor_repro_tol'] for v in rp.values()),
               {**rp, 'groups': REPRO_FLOOR['groups']}, rule='BU của GBM_L4_kwh đã lưu (NB21b) qua đường ống này cho lại p và √α₁ của NB24 (1e-3)')
'''))

# ---------------------------------------------------------------- 4. fits
CELLS.append(md(r'''
## 4. Mười hai lần fit: (gốc, A1, A2) × (`GBM_agg`, `GBM_L4_kwh`) × (SEL, EVAL)

Công thức fit giống NB21/NB21b:

- **`GBM_agg`:** dòng L0–L3, 100%, trọng số `weight`, `reg:absoluteerror`.
- **`GBM_L4_kwh`:** 30% dòng L4, lấy mẫu bằng `xxhash64(unique_id, ds, 20131101)`; trọng số `weight_kwh`; `reg:squarederror`.
- Siêu tham số D11b, `random_state = 20131101`; `fit_any` là SparkXGB 4 worker (2 lần thử), rồi dự phòng XGBoost một máy.

Sau mỗi lần fit, notebook dự báo cửa sổ của lượt đó (SEL hoặc EVAL) rồi chấm bằng `scored_rows` / `aggregate_eval` của harness. Với `GBM_L4_kwh`, notebook chấm thêm BU (`bottom_up` của harness) ở L0–L3, và ở lượt EVAL tính tổng EVAL cho 950 nhóm.

Thứ tự fit: `GBM_agg`, rồi `GBM_L4_kwh` EVAL (cần cho sàn), rồi `GBM_L4_kwh` SEL. Trước mỗi lần fit `GBM_L4_kwh`, notebook ước lượng thời gian còn lại; nếu vượt ngân sách phiên thì các lần còn lại được ghi SKIP.
'''))

CELLS.append(code(r'''
OOM_SHIELD_LOG, FITS = [], []
KEEP = ['unique_id', 'level', 'origin', 'ds', 'h', 'norm']
NAME = {('agg', v): 'GBM_agg' + ('' if v == 'base' else '+' + v) for v in CONFIG['variants']}
NAME.update({('kwh', v): 'GBM_L4_kwh' + ('' if v == 'base' else '+' + v) for v in CONFIG['variants']})
END = {'sel': CONFIG['selection_train_end'], 'eval': CONFIG['evaluation_train_end']}
WIN = {'sel': 'SEL', 'eval': 'EVAL'}


def train_rows(grp, end, fraction, features, seed=CONFIG['sample_seed']):
    """NB21 train_rows, with the feature list of the variant."""
    df = feat.filter((F.col('grp') == grp) & (F.col('ds') <= ntz(end)) & F.col('label').isNotNull())
    if fraction < 1.0:
        df = df.filter(F.abs(F.xxhash64('unique_id', 'ds', F.lit(seed))) % 100000 < int(round(fraction * 100000)))
    return assemble(df, features)


def fit_any(df, tag, params, weighted, features):
    """NB21 fit_any: SparkXGB (one retry for a transient barrier failure) -> single-node XGBoost on Parquet (D11h)."""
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
            m, err = fit_xgb(spark, df, params, CONFIG['num_workers'], CONFIG['fit_timeout_s'], f'{tag}_a{attempt}', weighted=weighted)
            if m is not None:
                return m, f"spark_xgb_nw{CONFIG['num_workers']}", time.perf_counter() - t0, errors
            errors.append(err)
            if not jvm_alive(spark):
                raise RuntimeError(f'{tag}: JVM của Spark đã chết khi train SparkXGB ({err}); hãy chạy tiếp bằng resume_root')
            if str(err).startswith('timeout') or any(k in str(err) for k in WORKER_DIED):
                break
    t0 = time.perf_counter()
    try:
        m, _ = fit_xgb_local(df, params, CONFIG['cores'], scratch / f'train_{tag}', features=features, weighted=weighted)
        return m, 'single_node_xgb', time.perf_counter() - t0, errors
    except Exception as error:
        errors.append(f'{type(error).__name__}: {str(error)[:300]}')
        return None, 'failed', time.perf_counter() - t0, errors


def predict(model, grp, window, name, features, path):
    o = cal.loc[cal['window'] == window, 'origin']
    rows = feat.filter((F.col('grp') == grp) & (F.col('ds') > ntz(o.min())) & (F.col('ds') <= ntz(o.max() + pd.Timedelta(days=1))))
    p = predict_boosters(rows, {'m': model}, features, KEEP)
    fc = p.select(F.lit(run_id).alias('run_id'), F.lit('dayahead').alias('horizon_type'), F.lit(name).alias('model'), F.lit('base').alias('reconciler'),
                  F.col('level').cast('tinyint').alias('level'), 'unique_id', 'origin', 'ds', F.col('h').cast('smallint').alias('h'),
                  (F.greatest(F.col('p_m'), F.lit(0.0)) * F.col('norm')).cast('float').alias('yhat'),
                  *[F.lit(None).cast('float').alias(c) for c in ('lo80', 'hi80', 'lo95', 'hi95')], F.lit(None).cast('string').alias('interval_method'),
                  F.lit('ok').alias('status'), F.col('origin').alias('info_max_ds'), F.lit(False).alias('inputs_rescaled'),
                  F.date_format('origin', 'yyyy-MM').alias('origin_month'))
    fc.write.mode('overwrite').parquet(str(path))
    return spark.read.parquet(str(path))


def score(fc, name, window, view):
    """Sufficient sums: per (series, origin) at L0-L3, per (series, stratum) at L4; h_bucket 'all'."""
    ev = (aggregate_eval(spark, scored_rows(fc, series, cal, cal_s, [window]), view).filter(F.col('h_bucket') == 'all')
          .join(strata_s, 'origin', 'left'))
    S = ['n', 'n_missing_fc', 'sae', 'sse', 'say', 'sy']
    top = ev.filter(F.col('level') <= 3).select('unique_id', F.col('level').cast('int').alias('level'), 'window', 'origin', 'stratum', *S).toPandas()
    bot = (ev.filter(F.col('level') == 4).groupBy('unique_id', 'window', 'stratum').agg(*[F.sum(c).alias(c) for c in S])
           .withColumn('level', F.lit(4)).toPandas())
    res = pd.concat([top, bot], ignore_index=True)
    res['model'] = name
    return res


def weather_gain(model, features):
    try:
        gain = model.get_booster().get_score(importance_type='gain')
    except Exception:
        return np.nan
    tot = sum(gain.values()) or 1.0
    wset = set(A1_USED + A2_USED)
    return float(sum(v for k, v in gain.items() if (features[int(k[1:])] if k.startswith('f') and k[1:].isdigit() else k) in wset) / tot)


def run_fit(fam, v, tag):
    key = f'{fam}_{v}_{tag}'
    name = NAME[(fam, v)]
    features = FEATURES[v]
    if fam == 'agg':
        df, params, weighted = train_rows('AGG', END[tag], 1.0, features), dict(CONFIG['xgb_params']), True
    else:
        df, params, weighted = (train_rows('L4', END[tag], CONFIG['kwh_fraction'], features), dict(CONFIG['xgb_params'], **CONFIG['xgb_params_kwh']),
                                'weight_kwh')
    model, path, train_s, errors = fit_any(df, key, params, weighted, features)
    span = df.agg(F.count('*').alias('rows'), F.max('ds').alias('max_ds')).first().asDict()
    rec = {'key': key, 'family': fam, 'variant': v, 'tag': tag, 'model': name, 'status': 'ok' if model is not None else 'failed', 'train_path': path,
           'train_seconds': round(train_s, 2), 'n_rows': int(span['rows']), 'train_max_ds': str(span['max_ds']), 'n_features': len(features),
           'objective': params['objective'], 'weight': weighted if isinstance(weighted, str) else 'weight', 'errors': errors}
    if model is None:
        return rec, None, None
    rec['weather_gain_share'] = weather_gain(model, features)
    t1 = time.perf_counter()
    fc = predict(model, 'AGG' if fam == 'agg' else 'L4', WIN[tag], name, features, scratch / f'fc_{key}')
    rec['predict_seconds'] = round(time.perf_counter() - t1, 2)
    fstat = fc.agg(F.count('*').alias('rows'), F.sum(F.col('yhat').isNull().cast('int')).alias('null'), F.min('origin').alias('o0'),
                   F.max('origin').alias('o1')).first().asDict()
    n_ser = int((dims['level'] <= 3).sum()) if fam == 'agg' else H
    rec.update({'fc_rows': int(fstat['rows']), 'fc_null': int(fstat['null']), 'fc_origin_min': str(fstat['o0']), 'fc_origin_max': str(fstat['o1']),
                'fc_rows_expected': n_ser * int((cal['window'] == WIN[tag]).sum()) * DA_H})
    sums = [score(fc, name, WIN[tag], 'ev_' + key)]
    fl = None
    if fam == 'kwh':
        bu = bottom_up(spark, fc, hh, name + '_BU')
        sums.append(score(bu, name + '_BU', WIN[tag], 'evbu_' + key))
        if tag == 'eval':
            fl = floor_sums(fc.select('unique_id', 'origin', 'h', 'yhat'), name + '_BU')
    rec['score_seconds'] = round(time.perf_counter() - t1 - rec['predict_seconds'], 2)
    shutil.rmtree(scratch / f'fc_{key}', ignore_errors=True)
    shutil.rmtree(scratch / f'train_{key}', ignore_errors=True)
    return rec, pd.concat(sums, ignore_index=True), fl


PLAN = [('agg', v, t) for v in CONFIG['variants'] for t in ('sel', 'eval')] + [('kwh', v, 'eval') for v in CONFIG['variants']] \
    + [('kwh', v, 'sel') for v in CONFIG['variants']]
SUMS, FLOOR = [], {}
for fam, v, tag in PLAN:
    key = f'{fam}_{v}_{tag}'
    marker = out / 'stages' / f'{key}.json'
    if marker.exists():
        saved = json.loads(marker.read_text(encoding='utf-8'))
        FITS.append({**saved['fit'], 'resumed_from': saved['run_id']})
        STAGE_LOG.append({**saved['timing'], 'resumed_from': saved['run_id']})
        SUMS.append(pd.read_parquet(out / 'stages' / f'{key}_sums.parquet'))
        if (out / 'stages' / f'{key}_floor.parquet').exists():
            FLOOR[v] = pd.read_parquet(out / 'stages' / f'{key}_floor.parquet')
        print(f'[{key}] đã xong ở lượt {saved["run_id"]}: dùng lại')
        continue
    if fam == 'kwh':
        seen = [f['train_seconds'] + f.get('predict_seconds', 0) + f.get('score_seconds', 0) for f in FITS if f['family'] == 'kwh' and f['status'] == 'ok']
        need = float(np.mean(seen)) if seen else 0.0
        elapsed = time.perf_counter() - T0
        if seen and elapsed + need > CONFIG['session_budget_s']:
            FITS.append({'key': key, 'family': fam, 'variant': v, 'tag': tag, 'model': NAME[(fam, v)], 'status': 'skipped_budget',
                         'errors': [f'elapsed {elapsed:.0f} s + projected {need:.0f} s > budget'], 'resumed_from': None})
            print('SKIP (ngân sách):', key)
            continue
    t0, s0 = time.perf_counter(), utc_now()
    rec, sums, fl = run_fit(fam, v, tag)
    timing = {'job': key, 'start_utc': s0, 'end_utc': utc_now(), 'wall_s': round(time.perf_counter() - t0, 2)}
    FITS.append({**rec, 'resumed_from': None})
    STAGE_LOG.append({**timing, 'resumed_from': None})
    if sums is not None:
        sums.to_parquet(out / 'stages' / f'{key}_sums.parquet', index=False)
        SUMS.append(sums)
        if fl is not None:
            fl.to_parquet(out / 'stages' / f'{key}_floor.parquet', index=False)
            FLOOR[v] = fl
        marker.write_text(json.dumps(jsonable({'run_id': run_id, 'fit': rec, 'timing': timing}), ensure_ascii=False, indent=1), encoding='utf-8')
    print({k: rec.get(k) for k in ('key', 'status', 'train_path', 'n_rows', 'train_seconds', 'weather_gain_share')})
fits = pd.DataFrame(FITS)
display(fits[[c for c in ['key', 'status', 'train_path', 'n_rows', 'n_features', 'train_seconds', 'predict_seconds', 'weather_gain_share', 'resumed_from']
              if c in fits]])
ok_fits = fits[fits['status'] == 'ok']
checks.add('ALL_FITS_DONE', (fits['status'] == 'ok').all() and len(fits) == len(PLAN), fits['status'].value_counts().to_dict(),
           rule='12 lần fit đều xong (SKIP ngân sách hoặc lỗi được ghi, không chặn)', blocking=False)
fc_bad = ok_fits[(ok_fits['fc_rows'] != ok_fits['fc_rows_expected']) | (ok_fits['fc_null'] > 0)] if len(ok_fits) else ok_fits
checks.require('FORECASTS_COMPLETE', len(ok_fits) > 0 and fc_bad.empty, {'bad': fc_bad[['key', 'fc_rows', 'fc_rows_expected', 'fc_null']].to_dict('records') if len(fc_bad) else []},
               rule='Mỗi mô hình có dự báo cho mọi chuỗi × origin × 48 bước của cửa sổ của nó')
leak = ok_fits[pd.to_datetime(ok_fits['train_max_ds']) > ok_fits['tag'].map(lambda t: pd.Timestamp(END[t]))]
checks.require('NO_SCORE_WINDOW_IN_TRAIN', leak.empty, {'train_max_ds': dict(zip(ok_fits['key'], ok_fits['train_max_ds']))},
               rule='Dòng train có ds ≤ mốc train của lượt (01/09/2013 cho SEL, 01/11/2013 cho EVAL)')
'''))

# ---------------------------------------------------------------- 5. E-W1
CELLS.append(md(r'''
## 5. E-W1: MASE48 và nMAE theo cấp, `BASE_REPRO`, DM-HLN

- MASE48 của chuỗi = (Σsae / Σn) / s48 (chỉ chuỗi `mase_eligible`); MASE48 của cấp là trung bình đều; nMAE = Σsae / Σsay.
- ΔMASE48 (%) so với mô hình gốc chạy lại cùng họ: `GBM_agg` ở L0–L3, `GBM_L4_kwh` ở L4, `GBM_L4_kwh_BU` ở L0–L3.
- **DM-HLN:** 11 chuỗi L0–L2, `GBM_agg+A1` và `GBM_agg+A2` so với `GBM_agg` trên MAE theo ngày của EVAL, HAC lag 7; Holm trong mỗi họ.
'''))

CELLS.append(code(r'''
allsums = pd.concat(SUMS, ignore_index=True) if SUMS else pd.DataFrame()
s48 = dims.set_index('unique_id')[['s48_mae', 'mase_eligible']]


def level_table(frame):
    per = frame.groupby(['model', 'window', 'level', 'unique_id'])[['n', 'n_missing_fc', 'sae', 'say']].sum().reset_index()
    per = per.join(s48, on='unique_id')
    per['mase48'] = ((per['sae'] / per['n'].where(per['n'] > 0)) / per['s48_mae']).where(per['mase_eligible'].fillna(False).astype(bool))
    return per.groupby(['model', 'window', 'level']).agg(MASE48=('mase48', 'mean'), sae=('sae', 'sum'), say=('say', 'sum'),
                                                         n_series=('unique_id', 'size'), n_series_mase=('mase48', 'count'),
                                                         n_missing_fc=('n_missing_fc', 'sum')).reset_index().assign(nMAE=lambda d: d['sae'] / d['say'])


def parse(model):
    bu = model.endswith('_BU')
    core = model[:-3] if bu else model
    fam, v = (core.split('+') + ['base'])[:2]
    return fam + ('_BU' if bu else ''), v


lv = level_table(allsums)
lv[['family', 'variant']] = lv['model'].map(parse).apply(pd.Series)
lv = lv[~((lv['family'] == 'GBM_L4_kwh') & (lv['level'] < 4))]
base = lv[lv['variant'] == 'base'][['family', 'window', 'level', 'MASE48', 'nMAE']].rename(columns={'MASE48': 'MASE48_base', 'nMAE': 'nMAE_base'})
lv = lv.merge(base, on=['family', 'window', 'level'], how='left')
lv['delta_mase48_pct'] = 100 * (lv['MASE48'] / lv['MASE48_base'] - 1)
lv['delta_nmae_pct'] = 100 * (lv['nMAE'] / lv['nMAE_base'] - 1)
lv['MASE48_nb21_ref'] = [NB_REF.get(f'{f}|{w}|{l}|MASE48') for f, w, l in zip(lv['family'], lv['window'], lv['level'])]
lv['nMAE_nb21_ref'] = [NB_REF.get(f'{f}|{w}|{l}|nMAE') for f, w, l in zip(lv['family'], lv['window'], lv['level'])]
lv = tag_oracle(lv.sort_values(['family', 'window', 'level', 'variant']))
lv.to_csv(out / 'tables' / 'NB35_mase48_by_level.csv', index=False)
display(lv.pivot_table(index=['family', 'window', 'level'], columns='variant', values='delta_mase48_pct').round(2))

ga = lv[(lv['family'] == 'GBM_agg') & (lv['variant'] == 'base') & (lv['window'] == 'SEL') & (lv['level'] == 0)]
got0 = float(ga['MASE48'].iloc[0]) if len(ga) else np.nan
e21 = pd.read_parquet(store21 / 'eval_series.parquet')
e21v = e21[(e21['model'] == 'GBM_agg') & (e21['window'] == 'SEL') & (e21['h_bucket'] == 'all') & (e21['level'] == 0)]['mase48']
BASE_REPRO_OK = bool(np.isfinite(got0) and abs(got0 - CONFIG['base_repro_expected']) <= CONFIG['base_repro_tol'])
checks.add('BASE_REPRO', BASE_REPRO_OK, {'got': got0, 'expected': CONFIG['base_repro_expected'], 'abs_diff': abs(got0 - CONFIG['base_repro_expected']),
                                         'store21_value': float(e21v.iloc[0]) if len(e21v) else None,
                                         'comparisons_use': 'bản gốc chạy lại trong notebook (P7 mục 5; CACH_HIEU điểm 8)'},
           rule='MASE48 L0 SEL của GBM_agg chạy lại = NB21 trong 1e-3', skip=FIXTURE, blocking=False)
kb = lv[(lv['family'] == 'GBM_L4_kwh') & (lv['variant'] == 'base')]
checks.add('BASE_KWH_VS_NB21B', bool(len(kb)) and all(abs(r.MASE48 - r.MASE48_nb21_ref) <= 1e-2 for r in kb.itertuples() if r.MASE48_nb21_ref),
           kb[['window', 'level', 'MASE48', 'MASE48_nb21_ref']].to_dict('records'), rule='Thông tin: GBM_L4_kwh gốc chạy lại so với NB21b (lệch ≤ 0,01)',
           skip=FIXTURE, blocking=False)

# DM-HLN on 11 L0-L2 series (GBM_agg family, EVAL)
top = allsums[(allsums['window'] == 'EVAL') & (allsums['level'] <= 2) & (allsums['n'] > 0) & allsums['model'].str.startswith('GBM_agg')].copy()
top['loss'] = top['sae'] / top['n']
L = top.pivot_table(index=['unique_id', 'origin'], columns='model', values='loss')
lvl_of = dims.set_index('unique_id')['level']
dms = []
for v in ('A1', 'A2'):
    a, b = NAME[('agg', v)], NAME[('agg', 'base')]
    rows = []
    if a in L and b in L:
        for uid, g in L.groupby(level=0):
            st, p, n = dm_hln((g[a] - g[b]).to_numpy(), CONFIG['dm_lag'])
            rows.append({'family': f'{v}_vs_base', 'variant': v, 'A': a, 'B': b, 'unique_id': uid, 'level': int(lvl_of[uid]), 'n_days': n,
                         'mean_diff': float((g[a] - g[b]).mean()), 'dm_hln': st, 'p': p})
        adj = holm([x['p'] if np.isfinite(x['p']) else 1.0 for x in rows])
        for x, pa in zip(rows, adj):
            x['p_holm'] = pa
            x['a_better_significant'] = bool(pa < CONFIG['alpha'] and x['mean_diff'] < 0)
            x['a_worse_significant'] = bool(pa < CONFIG['alpha'] and x['mean_diff'] > 0)
    dms += rows
dms = tag_oracle(pd.DataFrame(dms)) if dms else pd.DataFrame(columns=['variant', 'oracle_note'])
dms.to_csv(out / 'tables' / 'NB35_dm_tests.csv', index=False)
checks.add('DM_TESTS_COMPLETE', len(dms) == 2 * int((dims['level'] <= 2).sum()) and dms['p'].notna().all(),
           {'rows': len(dms), 'expected': 2 * int((dims['level'] <= 2).sum())}, rule='DM-HLN cho mọi chuỗi L0–L2 ở hai họ', blocking=False)
display(dms.round(4) if len(dms) else dms)


def l0(v, window='EVAL', fam='GBM_agg'):
    g = lv[(lv['family'] == fam) & (lv['variant'] == v) & (lv['window'] == window) & (lv['level'] == 0)]
    return float(g['delta_mase48_pct'].iloc[0]) if len(g) else np.nan


D_A1, D_A2 = l0('A1'), l0('A2')
dm0 = dms[(dms['level'] == 0) & (dms['variant'] == 'A1')] if len(dms) else dms
A1_HELPS = bool(np.isfinite(D_A1) and D_A1 <= CONFIG['a1_helps_delta_pct'] and len(dm0) and bool(dm0['a_better_significant'].iloc[0]))
print(f'ΔMASE48 L0 EVAL: A1 {D_A1:.2f}% | A2 (oracle) {D_A2:.2f}% | "A1 giúp": {A1_HELPS}')
'''))

# ---------------------------------------------------------------- 6. E-W2
CELLS.append(md(r'''
## 6. E-W2: sàn sai số H1 với BU của A1 và A2

Cùng 950 nhóm và cùng phép fit của NB24. Bootstrap theo nhóm trong từng N, B = 1.000, seed 2024.

**Tiêu chí "sàn giảm":** cận trên 97,5% của √α₁ (A1 hoặc A2) < 0,040412, tức cận dưới √α₁ của NB24.
'''))

CELLS.append(code(r'''
FL = {}
for v in CONFIG['variants']:
    if v in FLOOR:
        FL[v] = stage(f'floor_fit_{v}', lambda v=v: floor_fit(FLOOR[v], CONFIG['floor_bootstrap_B'], CONFIG['floor_bootstrap_seed']))
h1r = NB24_REF['h1']
frow = [{'variant': 'NB24', 'model': 'GBM_L4_kwh_BU (NB24, đã lưu)', 'groups': None, 'p': h1r['p'], 'p_lo': h1r['p_lo'], 'p_hi': h1r['p_hi'],
         'sqrt_alpha1': h1r['sqrt_a1'], 'sqrt_alpha1_lo': h1r['sqrt_a1_lo'], 'sqrt_alpha1_hi': h1r['sqrt_a1_hi'],
         'W_star_kwh_per_h': h1r['W_star_kwh_per_h'], 'W_star_kwh_per_h_lo': None, 'W_star_kwh_per_h_hi': None, 'boot_ok': None, 'B': 1000,
         'bootstrap_seed': 24}]
for v, r_ in FL.items():
    f, ci = r_['point'], r_['ci']
    frow.append({'variant': v, 'model': NAME[('kwh', v)] + '_BU', 'groups': r_['groups'], 'p': f['p'], 'p_lo': ci['p_lo'], 'p_hi': ci['p_hi'],
                 'sqrt_alpha1': float(np.sqrt(f['a1'])), 'sqrt_alpha1_lo': ci['sqrt_a1_lo'], 'sqrt_alpha1_hi': ci['sqrt_a1_hi'],
                 'W_star_kwh_per_h': 2 * w_star(f['a0'], f['p'], f['a1']), 'W_star_kwh_per_h_lo': 2 * ci['W_star_lo'], 'W_star_kwh_per_h_hi': 2 * ci['W_star_hi'],
                 'boot_ok': ci['boot_ok'], 'B': ci['B'], 'bootstrap_seed': CONFIG['floor_bootstrap_seed']})
floor = pd.DataFrame(frow)
floor['criterion_bound'] = CONFIG['floor_base_sqrt_a1_lo']
floor['floor_lower_than_base'] = (floor['variant'].isin(['A1', 'A2'])) & (floor['sqrt_alpha1_hi'] < CONFIG['floor_base_sqrt_a1_lo'])
floor = tag_oracle(floor)
floor.to_csv(out / 'tables' / 'NB35_h1_floor.csv', index=False)
display(floor.round(5))
FLOOR_DROP = {v: bool(floor.loc[floor['variant'] == v, 'floor_lower_than_base'].any()) for v in ('A1', 'A2')}
checks.add('FLOOR_FITS_OK', all(FL[v]['point']['ok'] and FL[v]['ci']['boot_ok'] >= 0.99 * FL[v]['ci']['B'] for v in FL) and len(FL) == 3,
           {v: {'ok': FL[v]['point']['ok'], 'boot_ok': FL[v]['ci']['boot_ok'], 'groups': FL[v]['groups']} for v in FL},
           rule='Ba đường cong (gốc, A1, A2) hội tụ; ≥ 99% lần fit lại bootstrap thành công', blocking=False)
print('Sàn giảm:', FLOOR_DROP)

# figure: H1 curves on one axis
fig, ax = plt.subplots(figsize=(7.2, 4.2))
labels_ = []
for v, r_ in FL.items():
    d, f = r_['pts'], r_['point']
    pct_ = f'{100 * np.sqrt(f["a1"]):.2f}'.replace('.', ',')
    lab = VLABEL[v] + ': √α₁ = ' + pct_ + '%'
    labels_.append(lab)
    ax.scatter(2 * d['W'], d['cv_rmse'], s=6, color=VCOL[v], alpha=0.25, lw=0)
    Wg = np.geomspace(d['W'].min(), d['W'].max(), 200)
    ax.plot(2 * Wg, cv_curve(Wg, f['a0'], f['p'], f['a1']), color=VCOL[v], lw=2, label=lab)
    ax.axhline(np.sqrt(f['a1']), color=VCOL[v], lw=1, ls=':')
ax.set_xscale('log'); ax.set_yscale('log')
ax.set_xlabel('Tải trung bình của nhóm W (kWh/h)')
ax.set_ylabel('CV(RMSE) của BU trên EVAL')
fmt = matplotlib.ticker.FuncFormatter(lambda v, _: f'{v:g}'.replace('.', ','))
ax.xaxis.set_major_formatter(fmt); ax.yaxis.set_major_formatter(fmt); ax.yaxis.set_minor_formatter(fmt)
ax.legend(loc='upper right', fontsize=8.5)
fig.text(0.01, -0.02, 'A2: ' + ORACLE_NOTE + '.', fontsize=7.5, ha='left', va='top')
fig.tight_layout()
fig.savefig(out / 'figures' / 'NB35_floor_comparison.png', dpi=300, bbox_inches='tight'); plt.show(); plt.close(fig)
FIG_LABELS['NB35_floor_comparison.png'] = {'labels': labels_, 'note': True}
'''))

# ---------------------------------------------------------------- 7. cold, cost, gain figure
CELLS.append(md(r'''
## 7. Ngày lạnh, chi phí và hình `NB35_gain_by_level.png`

- **Ngày lạnh:** 12 origin EVAL có nhiệt độ trung bình của ngày D thấp nhất, so với 107 ngày còn lại. MASE48 của mỗi tầng gộp sae/n trên các origin của tầng.
- **Chi phí:** thời gian fit của từng lần fit, đo trong cùng phiên, so với bản gốc cùng họ và cùng lượt.
- **Hình:** ΔMASE48 (%) so với gốc theo cấp, SEL và EVAL. L0–L3 lấy từ `GBM_agg`, L4 từ `GBM_L4_kwh`.
'''))

CELLS.append(code(r'''
ev_s = allsums[allsums['window'] == 'EVAL']
crow = []
for st in ('cold', 'other'):
    t_ = level_table(ev_s[ev_s['stratum'] == st])
    t_['stratum'] = st
    crow.append(t_)
cd = pd.concat(crow, ignore_index=True)
cd[['family', 'variant']] = cd['model'].map(parse).apply(pd.Series)
cd = cd[~((cd['family'] == 'GBM_L4_kwh') & (cd['level'] < 4))]
cb = cd[cd['variant'] == 'base'][['family', 'stratum', 'level', 'MASE48']].rename(columns={'MASE48': 'MASE48_base'})
cd = cd.merge(cb, on=['family', 'stratum', 'level'], how='left')
cd['delta_mase48_pct'] = 100 * (cd['MASE48'] / cd['MASE48_base'] - 1)
cd['days'] = cd['stratum'].map({'cold': len(cold), 'other': len(EVAL_O) - len(cold)})
cd['cold_days'] = ', '.join(str(d.date()) for d in cold)
cd = tag_oracle(cd.sort_values(['family', 'level', 'stratum', 'variant']))
cd.to_csv(out / 'tables' / 'NB35_cold_days.csv', index=False)
display(cd.pivot_table(index=['family', 'level'], columns=['stratum', 'variant'], values='delta_mase48_pct').round(2))

cost = fits.copy()
cost['family'] = cost['family'].map({'agg': 'GBM_agg', 'kwh': 'GBM_L4_kwh'})
bt = cost[cost['variant'] == 'base'].set_index(['family', 'tag'])['train_seconds']
cost['train_seconds_base'] = [bt.get((f, t), np.nan) for f, t in zip(cost['family'], cost['tag'])]
cost['train_time_ratio'] = cost['train_seconds'] / cost['train_seconds_base']
cost['train_time_increase_pct'] = 100 * (cost['train_time_ratio'] - 1)
cost['weather_table_seconds'] = query_seconds.get('weather_table')
cost['feature_table_seconds'] = query_seconds.get('features')
cost = tag_oracle(cost[[c for c in ['family', 'variant', 'tag', 'model', 'status', 'train_path', 'n_rows', 'n_features', 'objective', 'weight',
                                    'train_seconds', 'train_seconds_base', 'train_time_ratio', 'train_time_increase_pct', 'predict_seconds',
                                    'score_seconds', 'weather_gain_share', 'weather_table_seconds', 'feature_table_seconds', 'resumed_from', 'errors']
                        if c in cost]])
cost.to_csv(out / 'tables' / 'NB35_cost.csv', index=False)
display(cost.drop(columns=['errors', 'oracle_note'], errors='ignore').round(3))

fig, axes = plt.subplots(1, 2, figsize=(10, 3.6), sharey=True)
labels_ = []
for ax, w in zip(axes, ('SEL', 'EVAL')):
    for k, v in enumerate(('A1', 'A2')):
        vals = []
        for lvl in range(5):
            fam = 'GBM_L4_kwh' if lvl == 4 else 'GBM_agg'
            g = lv[(lv['family'] == fam) & (lv['variant'] == v) & (lv['window'] == w) & (lv['level'] == lvl)]
            vals.append(float(g['delta_mase48_pct'].iloc[0]) if len(g) else np.nan)
        x = np.arange(5) + (k - 0.5) * 0.36
        ax.bar(x, vals, width=0.34, color=VCOL[v], label=VLABEL[v] if w == 'SEL' else None, edgecolor='white', linewidth=1)
        for xi, yv in zip(x, vals):
            if np.isfinite(yv):
                ax.annotate(f'{yv:.1f}'.replace('.', ',').replace('-', '−'), (xi, yv), xytext=(0, 3 if yv >= 0 else -10), textcoords='offset points', ha='center', fontsize=7.5)
        if w == 'SEL':
            labels_.append(VLABEL[v])
    ax.margins(y=0.15)
    ax.axhline(0, color='black', lw=0.8)
    ax.axhline(CONFIG['a1_helps_delta_pct'], color='#6e7781', lw=1, ls='--')
    ax.set_xticks(range(5), [f'L{l}' for l in range(5)])
    ax.set_xlabel(f'Cấp ({w})')
    ax.grid(axis='x', visible=False)
axes[0].set_ylabel('ΔMASE48 so với gốc (%)')
axes[0].yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f'{v:g}'.replace('.', ',').replace('-', '−')))
fig.legend(loc='lower center', bbox_to_anchor=(0.5, -0.06), ncol=2, fontsize=8.5)
fig.text(0.01, -0.1, 'A2: ' + ORACLE_NOTE + '. L0–L3: GBM_agg; L4: GBM_L4_kwh. Đường nét đứt: ngưỡng −2% của tiêu chí "A1 giúp".', fontsize=7.5, ha='left')
fig.tight_layout()
fig.savefig(out / 'figures' / 'NB35_gain_by_level.png', dpi=300, bbox_inches='tight'); plt.show(); plt.close(fig)
FIG_LABELS['NB35_gain_by_level.png'] = {'labels': labels_, 'note': True}
'''))

# ---------------------------------------------------------------- 8. package
CELLS.append(md(r'''
## 8. `A2_LABELLED_ORACLE`, `runs.parquet`, `summary.json`, README và bảng check

Câu kết luận là các câu đã chốt ở mục 7 của P7.
'''))

CELLS.append(code(r'''
spark.stop()
shutil.rmtree(scratch, ignore_errors=True)
lab_bad = []
for f in sorted((out / 'tables').glob('*.csv')):
    t_ = pd.read_csv(f)
    if 'variant' in t_.columns and (t_['variant'].astype(str) == 'A2').any():
        a2 = t_[t_['variant'].astype(str) == 'A2']
        if 'oracle_note' not in t_.columns or not (a2['oracle_note'] == ORACLE_NOTE).all() or not a2['variant_label'].str.contains('oracle').all():
            lab_bad.append(f.name)
for name, info in FIG_LABELS.items():
    if not info['note'] or not all('oracle' in l for l in info['labels'] if l.startswith('A2')):
        lab_bad.append(name)
checks.require('A2_LABELLED_ORACLE', not lab_bad and len(FIG_LABELS) == 2, {'unlabelled': lab_bad, 'figures': list(FIG_LABELS)},
               rule='Mọi bảng và hình có A2 đều ghi nhãn oracle (câu nhãn của P7)')
checks.add('NO_TUNING', CONFIG['xgb_params']['n_estimators'] in (300, 30) and ok_fits['n_features'].isin([len(FEATURES[v]) for v in FEATURES]).all(),
           {'xgb_params': CONFIG['xgb_params'], 'kwh': CONFIG['xgb_params_kwh'], 'features': {k: len(v) for k, v in FEATURES.items()}},
           rule='Siêu tham số D11b không đổi; chỉ thêm cột thời tiết vào danh sách đặc trưng')
END_UTC, WALL = utc_now(), time.perf_counter() - T0
dec = lambda v, k=2: f'{v:.{k}f}'.replace('.', ',')
sgn = lambda v: ('+' if v > 0 else '') + dec(v, 1).replace('-', '−')
c1 = (f"Thêm thời tiết đã biết tại thời điểm phát hành (A1) thay đổi MASE48 ở cấp tổng {sgn(D_A1)}%; với thời tiết quan trắc làm cận trên (A2), "
      f"mức thay đổi là {sgn(D_A2)}%.")
c1b = (f'Tiêu chí "A1 giúp" (ΔMASE48 L0 EVAL ≤ −2% và DM-HLN có ý nghĩa sau Holm): {"đạt" if A1_HELPS else "không đạt"}'
       + (f" (p Holm ở L0 = {dec(float(dm0['p_holm'].iloc[0]), 4)})." if len(dm0) else '.'))
fv = floor.set_index('variant')
pc = lambda v: dec(100 * float(fv.loc[v, 'sqrt_alpha1']), 2) if v in fv.index else 'n/a'
if FLOOR_DROP['A1'] or FLOOR_DROP['A2']:
    c2 = (f"Sàn sai số giảm từ {dec(100 * h1r['sqrt_a1'], 1)}% xuống {pc('A1')}% (A1) và {pc('A2')}% (A2), xác nhận một phần sàn của mô hình chỉ dùng "
          "lịch sử tải đến từ các tác động chung của thời tiết.")
else:
    c2 = "Thời tiết không làm giảm sàn sai số một cách có ý nghĩa; phần sàn còn lại đến từ các yếu tố khác hoặc từ giới hạn của cấu hình mô hình."
c2b = ('√α₁ [CI95]: ' + '; '.join(f"{VLABEL.get(v, v)} {pc(v)}% [{dec(100 * float(fv.loc[v, 'sqrt_alpha1_lo']), 2)}; {dec(100 * float(fv.loc[v, 'sqrt_alpha1_hi']), 2)}]"
                                  for v in ('base', 'A1', 'A2') if v in fv.index) + f"; mốc so sánh {dec(100 * CONFIG['floor_base_sqrt_a1_lo'], 2)}% (cận dưới NB24).")
summary = {
    'run_id': run_id, 'notebook': NOTEBOOK, 'fixture': FIXTURE, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
    'build_commit': CONFIG['build_commit'], 'start_utc': T0_UTC, 'end_utc': END_UTC, 'wall_s': round(WALL, 1), 'oracle_note': ORACLE_NOTE,
    'weather_vars_used': VARS, 'weather_vars_dropped': DROPPED, 'features': {k: len(v) for k, v in FEATURES.items()},
    'delta_mase48_L0_EVAL_pct': {'A1': D_A1, 'A2': D_A2}, 'a1_helps': A1_HELPS, 'floor_lower': FLOOR_DROP,
    'floor': jsonable(floor.drop(columns=['oracle_note']).to_dict('records')), 'base_repro': {'ok': BASE_REPRO_OK, 'got': got0},
    'cold_days': [str(d.date()) for d in cold], 'fits': jsonable(fits.drop(columns=['errors'], errors='ignore').to_dict('records')),
    'conclusion_ew1': c1, 'conclusion_ew1_criterion': c1b, 'conclusion_ew2': c2, 'floor_detail': c2b, 'stages': STAGE_LOG}
(out / 'summary.json').write_text(json.dumps(jsonable(summary), ensure_ascii=False, indent=2), encoding='utf-8')
readme = f"""# {run_id} — NB35, ablation thời tiết và sàn sai số (P7, D26){' — FIXTURE (dữ liệu giả)' if FIXTURE else ''}

{c1} {c1b}

{c2} {c2b}

A2 là cận trên: {ORACLE_NOTE}. Biến dùng: {', '.join(VARS)}; bỏ vì không có trong tệp: {', '.join(DROPPED) or 'không'}. Mô hình gốc được huấn luyện lại trong cùng notebook (BASE_REPRO: {'PASS' if BASE_REPRO_OK else 'FAIL/SKIP'}); mọi so sánh dùng bản chạy lại.
"""
(out / 'README.md').write_text(readme, encoding='utf-8')
runs = pd.DataFrame([run_row(run_id, NOTEBOOK, s['job'], CONFIG, ENV, s['start_utc'], s['end_utc'], s['wall_s']) for s in STAGE_LOG]
                    + [run_row(run_id, NOTEBOOK, 'total', CONFIG, ENV, T0_UTC, END_UTC, WALL, {'query_seconds': query_seconds, 'oom_shield': OOM_SHIELD_LOG})])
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
print(json.dumps(jsonable({k: v for k, v in summary.items() if k not in ('fits', 'stages')}), ensure_ascii=False, indent=1))
if checks.blocking_failures():
    raise RuntimeError(f'Check chặn bị FAIL: {checks.blocking_failures()}')
'''))

notebook = {'cells': CELLS,
            'metadata': {'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'}, 'language_info': {'name': 'python'}},
            'nbformat': 4, 'nbformat_minor': 5}
for i, cell in enumerate(notebook['cells']):
    cell['id'] = f'nb35-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol', PROTOCOL_COMMIT, '| build', BUILD_COMMIT)
