"""Build 32_h1_dependence_bootstrap_cpu.ipynb: protocol P4 (decision D23), H1 re-tested with dependence-aware designs.

B1: two-way bootstrap (17 week blocks of EVAL x groups within N) on the 950 NB24 groups, from per-day sufficient sums.
B2: disjoint groups (R(N) = min(50, floor(4367/N)) consecutive slices of one permutation per N), bootstrap within N.
The fit code is NB24's verbatim; group series stay in scratch and only per-origin sums are written.
"""

import hashlib
import json
import pprint
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '32_h1_dependence_bootstrap_cpu.ipynb'
HARNESS = (HERE / 'v2_harness.py').read_text(encoding='utf-8')
COMMON = (HERE / 'nb29_common.py').read_text(encoding='utf-8')
PROTOCOL_TAG = 'v2-ext-protocol'
TAGGED_FILES = ['00_README_QUY_UOC_CHUNG.md', 'P4_NB32_h1_bootstrap_phu_thuoc.md']
LATER_FILES = ['P4_NB32_CACH_HIEU.md', 'AMENDMENTS.md']       # committed after the tag, before any NB32 run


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

# NB24 evidence (committed manifest): store hash, input hashes and the stored H1.
NB24_RUN = 'V2_24_AGGCURVE_20261111T211604Z'
_m24 = json.loads((HERE / NB24_RUN / 'STORE' / 'STORE_MANIFEST.json').read_text(encoding='utf-8'))
_cfg24 = json.loads((HERE / NB24_RUN / 'config.json').read_text(encoding='utf-8'))
NB24_REF = {
    'run_id': _m24['run_id'],
    'store_manifest_sha256': _m24['store_files_manifest_sha256'],
    'input_data_manifest_sha256': _m24['input_data_manifest_sha256'],
    'input_store21b_manifest_sha256': _m24['input_store21b_manifest_sha256'],
    'h1': _m24['h1'],
    'grid': _cfg24['grid'], 'reps': _cfg24['reps'], 'sample_seed': _cfg24['sample_seed'],
    'bootstrap_B': _cfg24['bootstrap_B'], 'bootstrap_seed': _cfg24['bootstrap_seed'],
}
P4_FROZEN = {
    'grid': _cfg24['grid'], 'reps': 50, 'nb24_sample_seed': 2024,
    'block_days': 7, 'n_blocks': 17, 'b1_B': 1000, 'b1_seed': 20231101,
    'b2_max_groups': 50, 'b2_perm_seed': 20241101, 'b2_B': 1000, 'b2_boot_seed': 20241102, 'sensitivity_max_N': 500,
    'repro_expected': {'p': _m24['h1']['p'], 'sqrt_a1': _m24['h1']['sqrt_a1']}, 'repro_tol': 1e-3, 'daily_sums_rel_tol': 1e-9,
    'primary_model': 'GBM_L4_kwh_BU', 'household_model': 'GBM_L4_kwh', 'boot_ok_share': 0.99, 'protocol_tag': PROTOCOL_TAG,
}
assert P4_FROZEN['grid'] == NB24_REF['grid'] and NB24_REF['reps'] == 50 and NB24_REF['sample_seed'] == 2024
assert abs(P4_FROZEN['repro_expected']['p'] - 0.884) < 5e-4 and abs(P4_FROZEN['repro_expected']['sqrt_a1'] - 0.0414) < 5e-5
ORIGINS = {'SEL': ['2013-09-01', '2013-10-31', 61], 'EVAL': ['2013-11-01', '2014-02-27', 119]}
NB21B_STORE_SHA256 = 'cbfd20268af919b173520fa556b88e4b85bdbf8e1740a367ea9db4de8141f4ee'
assert NB24_REF['input_store21b_manifest_sha256'] == NB21B_STORE_SHA256


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


CELLS = []
CELLS.append(md(r'''
# NB32 — Độ vững của H1 khi tính phụ thuộc giữa các nhóm và theo thời gian (P4, quyết định D23)

NB24 kiểm định H1 bằng bootstrap lấy lại **nhóm** trong từng cỡ N, coi các nhóm là độc lập. Có hai nguồn phụ thuộc bị bỏ qua: ở N lớn các nhóm chia nhau rất nhiều hộ, và sai số theo ngày có tự tương quan. Notebook kiểm định lại H1 bằng hai thiết kế:

- **B1 — bootstrap hai chiều** trên 950 nhóm của NB24: mỗi lần lặp rút lại 17 khối tuần của EVAL, rồi rút lại nhóm trong từng N. CV của nhóm được tính lại từ tổng đủ theo ngày.
- **B2 — nhóm không chồng lấn:** trong mỗi N, R(N) = min(50, ⌊4.367/N⌋) nhóm rời nhau, cắt từ một hoán vị hộ. Bootstrap lấy lại nhóm trong từng N.

**H1** (giữ nguyên): cận trên 97,5% của p < 1 **và** cận dưới 2,5% của √α₁ > 0, với CV(W) = √(α₀/W^p + α₁) của `GBM_L4_kwh_BU` trên EVAL. H1 "vững" nếu thỏa ở cả B1 và B2. Hàm fit là của NB24, chép nguyên văn.

Notebook chỉ đọc EVAL. Chuỗi tải của nhóm chỉ nằm trong thư mục tạm; đầu ra chỉ có tổng đủ theo origin.

Giao thức nằm ở `protocol_ext/P4_NB32_h1_bootstrap_phu_thuoc.md`; các cách hiểu đã chốt ở `protocol_ext/P4_NB32_CACH_HIEU.md`.

### Chạy trên Kaggle

1. **Chạy thử FIXTURE trước:** đặt `FIXTURE = True` rồi *Run All*. Ô này sinh 60 hộ giả cùng STORE21B và STORE24 giả, rồi chạy toàn notebook. Nó không đọc dữ liệu thật.
2. **Lượt thật:** giữ `FIXTURE = False` và gắn ba input. Chỉ cần CPU. Thời gian dự kiến 30–60 phút.
   - `v2-hierarchy-data` (DATA NB18)
   - output NB21b (`V2_21B_GBMID_20261111T133333Z`)
   - output NB24 (`V2_24_AGGCURVE_20261111T211604Z`)
'''))

CELLS.append(code(r'''
import importlib.util, subprocess, sys
for package, spec in [('pyspark', 'pyspark==4.0.4'), ('pyarrow', 'pyarrow'), ('pandas', 'pandas'), ('scipy', 'scipy'),
                      ('matplotlib', 'matplotlib'), ('IPython', 'IPython'), ('psutil', 'psutil')]:
    if importlib.util.find_spec(package) is None:
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', '-q', spec])
print('Python', sys.version)
'''))

CELLS.append(md(r'''
## Cấu hình

Mọi tham số của P4 nằm trong `P4_FROZEN`, nhúng lúc dựng notebook. Ở lượt thật, notebook dừng nếu `CONFIG` khác `P4_FROZEN`. `NB24_REF` là số của run NB24 đã commit.
'''))

CELLS.append(code('''
CONFIG = {
    'input_root': '/kaggle/input',
    'output_root': '/kaggle/working',
    'scratch_root': '/tmp',
    'data_root': '', 'store21b_root': '', 'store24_root': '',     # trống: tìm theo manifest
    'verify_input_hashes': True,
    'expected_data_manifest_sha256': %r,
    'expected_store21b_manifest_sha256': %r,
    'expected_store24_manifest_sha256': %r,
    'expected_series': 4467,
    'expected_households': 4367,
%s
    'spark_master': 'local[4]', 'cores': 4, 'driver_memory': '10g', 'shuffle_partitions': 64,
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
P4_FROZEN = %s
P4_FROZEN_ORIGINS = dict(ORIGINS)
NB24_REF = %s
''' % (NB24_REF['input_data_manifest_sha256'], NB21B_STORE_SHA256, NB24_REF['store_manifest_sha256'],
       '\n'.join(f'    {k!r}: {v!r},' for k, v in P4_FROZEN.items() if k != 'protocol_tag'),
       PROTOCOL_TAG, PROTOCOL_COMMIT, TAG_TIME, pprint.pformat(PROTOCOL_SHA, width=110), BUILD_COMMIT, HARNESS_SHA256, COMMON_SHA256,
       pprint.pformat(ORIGINS, width=110), pprint.pformat(P4_FROZEN, width=110, sort_dicts=False, compact=True),
       pprint.pformat(NB24_REF, width=130, sort_dicts=False))))

CELLS.append(md(r'''
## Harness dùng chung (`v2_harness.py`) và hàm chung NB29–NB36 (`nb29_common.py`), nguyên văn
'''))
CELLS.append(code(HARNESS))
CELLS.append(code(COMMON))

CELLS.append(md(r'''
## Hàm fit của NB24 (mục 5, nguyên văn)

CV(W) = √(α₀/W^p + α₁), bình phương tối thiểu trên log CV, p ∈ [0,01; 3], α₀, α₁ ≥ 0, α₁ < 1e-10 coi là 0. Điểm ước lượng dùng lưới 9 điểm khởi đầu. Mỗi lần fit lại trong bootstrap dùng hai điểm khởi đầu như `boot_fit`.
'''))

CELLS.append(code(r'''
from scipy.optimize import least_squares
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


def boot_starts(point):
    """The two starts of NB24 boot_fit: the point estimate, and the same with p = 1 and half the floor."""
    return [[point['a0'], point['p'], point['a1']], [point['a0'], 1.0, point['a1'] * 0.5 + 1e-8]]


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
    """2.5 / 97.5 % quantiles (inverted_cdf, as NB24) of p, sqrt(a1) and W* over the successful refits."""
    okb = bt[bt['ok']].copy()
    okb['sqrt_a1'] = np.sqrt(okb['a1'])
    okb['W_star'] = [w_star(a, p_, b_) for a, p_, b_ in zip(okb['a0'], okb['p'], okb['a1'])]
    qs = lambda c, a: float(np.quantile(okb[c].to_numpy(), a, method='inverted_cdf')) if len(okb) else np.nan
    return {'boot_ok': int(len(okb)), 'B': int(len(bt)), **{f'{c}_lo': qs(c, 0.025) for c in ('p', 'sqrt_a1', 'W_star')},
            **{f'{c}_hi': qs(c, 0.975) for c in ('p', 'sqrt_a1', 'W_star')}}


def pooled_cv(sse, sy, n):
    """CV(RMSE) = sqrt(sse/n) / (sy/n) and W = sy/n; groups with n = 0, W <= 0 or a non-finite CV are invalid (NB24)."""
    with np.errstate(divide='ignore', invalid='ignore'):
        W = sy / n
        cv = np.sqrt(sse / n) / W
    ok = (n > 0) & (W > 0) & np.isfinite(cv)
    return W, cv, ok
'''))

# ---------------------------------------------------------------- FIXTURE
CELLS.append(md(r'''
## FIXTURE — kiểm thử toàn notebook trên dữ liệu giả

Đặt `FIXTURE = True` rồi chọn *Run All*. Ô này sinh ba input giả, rồi notebook chạy toàn bộ trên chúng:

- **DATA giả:** 60 hộ (2 tariff × 2 ACORN × 15 hộ). Tải có một hệ số chung theo ngày, để đường cong có sàn.
- **STORE21B giả:** dự báo `GBM_L4_kwh` cấp hộ.
- **STORE24 giả:** nhóm, chỉ số theo nhóm và bootstrap. Phần này được tính bằng pandas, độc lập với đường Spark của notebook.

EVAL thu nhỏ còn 21 ngày (3 khối), có một ngày bị che. Lưới là [1, 2, 3, 5, 10, 20, 30, 50] với 6 nhóm mỗi cỡ, và B = 50. Dữ liệu giả kéo dài ra ngoài EVAL ở cả hai phía, để kiểm bộ lọc NO_SEL_USED. Ô này không đọc dữ liệu thật.
'''))

CELLS.append(code(r'''
FIXTURE = False
FIXTURE_ROOT = '/tmp/nb32_fixture'


def make_fixture_32(root):
    """Synthetic DATA (NB18 layout, L4 only), STORE21B (household forecasts) and STORE24 (groups, curve, bootstrap). Nothing real is read."""
    import shutil
    root = Path(root)
    shutil.rmtree(root, ignore_errors=True)
    rng = np.random.default_rng(3201)
    grid, reps = [1, 2, 3, 5, 10, 20, 30, 50], 6
    e0, e1, masked = pd.Timestamp('2013-11-01'), pd.Timestamp('2013-11-21'), pd.Timestamp('2013-11-10')
    labels = pd.date_range('2013-10-25 00:30', '2013-11-26 00:00', freq='30min')      # spans SEL and the post-EVAL days on purpose
    day = (labels - pd.Timedelta(minutes=30)).normalize()
    hour = (labels - pd.Timedelta(minutes=30)).hour.to_numpy()
    shape = 0.15 + 0.45 * np.exp(-((hour - 19) / 2.5) ** 2)
    common = 1 + 0.25 * rng.standard_normal(day.nunique())                        # one shared daily shock -> a floor
    common_t = common[pd.factorize(day)[0]]
    hh_rows = []
    for t in ('Std', 'ToU'):
        for a in ('Affluent', 'Adversity'):
            for i in range(15):
                mid = f'FIX{len(hh_rows):04d}'
                fid = f'{t}/{a}/F000'
                hh_rows.append({'meter_id': mid, 'tariff': t, 'acorn_grp': a, 'feeder_idx': 0, 'feeder_id': fid, 'l1_id': f'Total/{t}',
                                'l2_id': f'Total/{t}/{a}', 'l3_id': f'Total/{fid}', 'l4_id': f'Total/{fid}/{mid}', 'seed_main': 20131101})
    hh = pd.DataFrame(hh_rows).sort_values('l4_id').reset_index(drop=True)
    H = len(hh)
    base = 0.4 + rng.random(H)
    Y = base[:, None] * shape[None, :] * np.clip(common_t, 0.3, None)[None, :] * rng.lognormal(0, 0.45, (H, len(labels)))
    Y[rng.random(Y.shape) < 0.01] = np.nan                                         # scattered gaps
    is_m = np.asarray(day == masked)
    Y[:, is_m] = np.nan
    d = root / 'input' / 'v2-hierarchy-data-fixture' / 'DATA'
    p = d / 'series_all_levels' / 'level=4'
    p.mkdir(parents=True)
    pd.concat([pd.DataFrame({'unique_id': uid, 'ds': labels.astype('datetime64[us]'), 'y': Y[i], 'n_meters': np.int32(1 - np.isnan(Y[i])),
                             'n_expected': np.int32(1), 'is_masked': is_m, 'is_complete': ~np.isnan(Y[i]) & ~is_m})
               for i, uid in enumerate(hh['l4_id'])]).to_parquet(p / 'part-0.parquet', index=False)
    dim = [{'unique_id': 'Total', 'level': 0, 'n_households': H}]
    for lvl, col in ((1, 'l1_id'), (2, 'l2_id'), (3, 'l3_id')):
        dim += [{'unique_id': k, 'level': lvl, 'n_households': len(g)} for k, g in hh.groupby(col)]
    dim += [{'unique_id': k, 'level': 4, 'n_households': 1} for k in hh['l4_id']]
    dim = pd.DataFrame(dim)
    dim.to_parquet(d / 'dim_series.parquet', index=False)
    hh.to_parquet(d / 'dim_household.parquet', index=False)
    dman = write_manifest(d, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', {'run_id': 'V2_18_FIXTURE', 'fixture': True})

    # STORE21B: complete household forecasts (the expected load, without the daily shock) for SEL-side and EVAL origins
    origins = pd.date_range('2013-10-28', '2013-11-25', freq='D')
    s21 = root / 'input' / 'nb21b-fixture' / 'V2_21B_GBMID_FIXTURE' / 'STORE'
    rows = []
    for o in origins:
        lab = pd.date_range(o + pd.Timedelta(minutes=30), periods=48, freq='30min')
        hr = (lab - pd.Timedelta(minutes=30)).hour.to_numpy()
        sh = 0.15 + 0.45 * np.exp(-((hr - 19) / 2.5) ** 2)
        for i, uid in enumerate(hh['l4_id']):
            rows.append(pd.DataFrame({'run_id': 'V2_21B_FIXTURE', 'horizon_type': 'dayahead', 'model': 'GBM_L4_kwh', 'reconciler': 'base',
                                      'level': np.int8(4), 'unique_id': uid, 'origin': o, 'ds': lab, 'h': np.arange(1, 49, dtype='int16'),
                                      'yhat': (base[i] * sh * 1.08).astype('float32'), 'origin_month': o.strftime('%Y-%m')}))
    fc = pd.concat(rows, ignore_index=True)
    fc['origin'] = fc['origin'].astype('datetime64[us]')
    fc['ds'] = fc['ds'].astype('datetime64[us]')
    (s21 / 'forecasts').mkdir(parents=True)
    fc.to_parquet(s21 / 'forecasts', partition_cols=['horizon_type', 'model', 'origin_month'], index=False)
    s21man = write_manifest(s21, 'STORE_MANIFEST.json', 'store_files_manifest_sha256',
                            {'run_id': 'V2_21B_GBMID_FIXTURE', 'input_data_manifest_sha256': dman['data_files_manifest_sha256'], 'fixture': True})

    # STORE24: groups by the NB24 procedure, then the pooled EVAL sums in pandas (independent of the notebook's Spark path)
    g_rng = np.random.default_rng(2024)
    memb, grows = [], []
    for n in grid:
        for r in range(reps):
            pick = np.sort(g_rng.choice(H, size=n, replace=False))
            gid = f'G{n:05d}_{r:02d}'
            grows.append({'unique_id': gid, 'level': 9, 'N': n, 'rep': r})
            memb += [{'unique_id': gid, 'member_id': hh['l4_id'][j], 'level': 9, 'N': n, 'rep': r} for j in pick]
    groups = pd.DataFrame(grows)
    members = pd.DataFrame(memb)
    ev_mask = (labels > e0) & (labels <= e1 + pd.Timedelta(days=1))
    Ye = Y[:, ev_mask]
    lab_e = labels[ev_mask]
    org_e = (lab_e - pd.Timedelta(minutes=30)).normalize()
    F_ = fc[(fc['origin'] >= e0) & (fc['origin'] <= e1)].pivot_table(index='unique_id', columns='ds', values='yhat').reindex(index=hh['l4_id'], columns=lab_e)
    Fe = F_.to_numpy(float)
    curve_rows = []
    for g in groups.itertuples():
        idx = np.flatnonzero(hh['l4_id'].isin(members.loc[members['unique_id'] == g.unique_id, 'member_id']))
        P = ~np.isnan(Ye[idx])
        y = np.where(P.sum(0) > 0, np.where(P, Ye[idx], 0).sum(0), np.nan)
        yh = Fe[idx].sum(0).astype('float32').astype(float)          # the store keeps yhat as float, as NB24's fc_bu cast
        s = ~np.isnan(y)
        e = y[s] - yh[s]
        n_, sse, sy, sae, say = s.sum(), float((e ** 2).sum()), float(y[s].sum()), float(np.abs(e).sum()), float(np.abs(y[s]).sum())
        W = sy / n_
        curve_rows.append({'unique_id': g.unique_id, 'level': 9, 'N': g.N, 'rep': g.rep, 'model': 'GBM_L4_kwh_BU', 'window': 'EVAL', 'n': int(n_),
                           'W': W, 'cv_rmse': np.sqrt(sse / n_) / W, 'nmae': sae / say, 'mase48': np.nan, 's48_mae': np.nan})
    curve = pd.DataFrame(curve_rows)
    f = fit_curve(curve['W'].to_numpy(), curve['cv_rmse'].to_numpy())
    bt = boot_fit(curve, 'cv_rmse', f, 50, 24).assign(model='GBM_L4_kwh_BU', window='EVAL', metric='cv_rmse')
    bt['sqrt_a1'] = np.sqrt(bt['a1'])
    bt['W_star'] = [w_star(a, p_, b_) for a, p_, b_ in zip(bt['a0'], bt['p'], bt['a1'])]
    ci = ci_from_boot(bt)
    h1 = {'model': 'GBM_L4_kwh_BU', 'window': 'EVAL', 'metric': 'CV(RMSE)', 'p': f['p'], 'p_lo': ci['p_lo'], 'p_hi': ci['p_hi'],
          'sqrt_a1': float(np.sqrt(f['a1'])), 'sqrt_a1_lo': ci['sqrt_a1_lo'], 'sqrt_a1_hi': ci['sqrt_a1_hi'],
          'W_star_kwh_per_h': 2 * w_star(f['a0'], f['p'], f['a1'])}
    s24 = root / 'input' / 'nb24-fixture' / 'V2_24_AGGCURVE_FIXTURE' / 'STORE'
    s24.mkdir(parents=True)
    members.to_parquet(s24 / 'agg_groups.parquet', index=False)
    curve.to_parquet(s24 / 'agg_curve.parquet', index=False)
    bt.to_parquet(s24 / 'curve_bootstrap.parquet', index=False)
    s24man = write_manifest(s24, 'STORE_MANIFEST.json', 'store_files_manifest_sha256',
                            {'run_id': 'V2_24_AGGCURVE_FIXTURE', 'input_data_manifest_sha256': dman['data_files_manifest_sha256'],
                             'input_store21b_manifest_sha256': s21man['store_files_manifest_sha256'], 'h1': h1, 'fixture': True})
    return {'data': dman['data_files_manifest_sha256'], 'store21b': s21man['store_files_manifest_sha256'],
            'store24': s24man['store_files_manifest_sha256'], 'series': len(dim), 'households': H, 'grid': grid, 'reps': reps, 'h1': h1}


if FIXTURE:
    fx = make_fixture_32(FIXTURE_ROOT)
    print('FIXTURE:', {k: v for k, v in fx.items() if k != 'h1'})
    ORIGINS = {'SEL': ['2013-10-28', '2013-10-31', 4], 'EVAL': ['2013-11-01', '2013-11-21', 21]}
    NB24_REF = dict(NB24_REF, run_id='V2_24_AGGCURVE_FIXTURE', store_manifest_sha256=fx['store24'], input_data_manifest_sha256=fx['data'],
                    input_store21b_manifest_sha256=fx['store21b'], h1=fx['h1'], grid=fx['grid'], reps=fx['reps'])
    CONFIG.update({'input_root': FIXTURE_ROOT + '/input', 'output_root': FIXTURE_ROOT + '/working', 'scratch_root': FIXTURE_ROOT + '/scratch',
                   'expected_data_manifest_sha256': fx['data'], 'expected_store21b_manifest_sha256': fx['store21b'],
                   'expected_store24_manifest_sha256': fx['store24'], 'expected_series': fx['series'], 'expected_households': fx['households'],
                   'grid': fx['grid'], 'reps': fx['reps'], 'n_blocks': 3, 'b1_B': 50, 'b2_B': 50, 'sensitivity_max_N': 20,
                   'repro_expected': {'p': fx['h1']['p'], 'sqrt_a1': fx['h1']['sqrt_a1']},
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
from IPython.display import display
from pyspark.sql import SparkSession

NOTEBOOK = '32_h1_dependence_bootstrap_cpu.ipynb'
T0, T0_UTC = time.perf_counter(), utc_now()
run_id = 'V2_32_H1DEP_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
out = Path(CONFIG['output_root']) / run_id
for d in [out / 'tables', out / 'figures', out / 'eventlog']:
    d.mkdir(parents=True, exist_ok=True)
scratch = Path(CONFIG['scratch_root']) / (run_id + '_scratch')
scratch.mkdir(parents=True, exist_ok=True)
checks, query_seconds, STAGE_LOG, SCORE_LOG = Checks(out), {}, [], []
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
dev = config_deviations(CONFIG, P4_FROZEN)
if ORIGINS != P4_FROZEN_ORIGINS:
    dev['ORIGINS'] = {'protocol': P4_FROZEN_ORIGINS, 'config': ORIGINS}
if FIXTURE:
    checks.add('CONFIG_MATCHES_PROTOCOL', True, {'fixture_overrides': sorted(dev)}, rule='Lượt thật: CONFIG trùng P4_FROZEN', skip=True)
else:
    checks.require('CONFIG_MATCHES_PROTOCOL', not dev, dev or 'trùng mọi khóa', rule='Không đổi tham số, ngưỡng, seed, cửa sổ đã ghi trong P4')

IR = Path(CONFIG['input_root'])
DATA_HASH = CONFIG['expected_data_manifest_sha256']


def locate(key, name, accept, must_have, label):
    if CONFIG[key]:
        return Path(CONFIG[key])
    hits = find_manifests(IR, name, accept, must_have)
    hits = sorted(hits, key=lambda h: (len(str(h)), str(h)))
    checks.require(label + '_FOUND', len(hits) >= 1, {'chosen': str(hits[0]) if hits else None, 'duplicates_same_hash': [str(h) for h in hits[1:]]},
                   rule=f'Ít nhất một {label} có hash manifest đã chốt; nhiều bản cùng hash (vd. thư mục gốc + bản giải nén ZIP) thì lấy đường dẫn ngắn nhất, rồi kiểm sha256 từng tệp của bản đó')
    return hits[0]


data_root = locate('data_root', 'DATA_MANIFEST.json', lambda v: v.get('data_files_manifest_sha256') == DATA_HASH, 'series_all_levels', 'INPUT_DATA')
store21b = locate('store21b_root', 'STORE_MANIFEST.json',
                  lambda v: v.get('store_files_manifest_sha256') == CONFIG['expected_store21b_manifest_sha256'], 'forecasts', 'INPUT_STORE21B')
store24 = locate('store24_root', 'STORE_MANIFEST.json',
                 lambda v: v.get('store_files_manifest_sha256') == CONFIG['expected_store24_manifest_sha256'], 'agg_groups.parquet', 'INPUT_STORE24')
deep = CONFIG['verify_input_hashes']
dman, d_fp = verify_manifest(data_root, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', DATA_HASH, deep=deep)
m21, s21_fp = verify_manifest(store21b, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', CONFIG['expected_store21b_manifest_sha256'], deep=deep)
m24, s24_fp = verify_manifest(store24, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', CONFIG['expected_store24_manifest_sha256'], deep=deep)
for label, fp in (('INPUT_DATA_INTACT', d_fp), ('INPUT_STORE21B_INTACT', s21_fp), ('INPUT_STORE24_INTACT', s24_fp)):
    checks.require(label, fp['hash_ok'] and (fp['files_ok'] or not deep), fp, rule='Hash manifest và sha256 từng tệp')
checks.require('INPUT_LINEAGE', m24.get('input_data_manifest_sha256') == DATA_HASH
               and m24.get('input_store21b_manifest_sha256') == CONFIG['expected_store21b_manifest_sha256']
               and m21.get('input_data_manifest_sha256') == DATA_HASH and m24.get('run_id') == NB24_REF['run_id'],
               {'nb24_run': m24.get('run_id'), 'nb24_data': m24.get('input_data_manifest_sha256'), 'nb24_store21b': m24.get('input_store21b_manifest_sha256'),
                'nb21b_data': m21.get('input_data_manifest_sha256')}, rule='STORE24 được dựng từ đúng DATA và STORE21B này')
checks.require('INPUT_FIXTURE_MATCH', bool(dman.get('fixture')) == bool(FIXTURE), {'data_fixture': dman.get('fixture'), 'notebook_fixture': FIXTURE},
               rule='Lượt thật không được dùng DATA FIXTURE')
INPUTS = {'data': {'path': str(data_root), **d_fp}, 'store21b': {'path': str(store21b), 'run_id': m21.get('run_id'), **s21_fp},
          'store24': {'path': str(store24), 'run_id': m24.get('run_id'), **s24_fp}, 'protocol': PROTO,
          'harness_sha256': CONFIG['harness_sha256'], 'common_sha256': CONFIG['common_sha256'], 'fixture': FIXTURE}
(out / 'inputs.json').write_text(json.dumps(jsonable(INPUTS), ensure_ascii=False, indent=2), encoding='utf-8')

spark = (SparkSession.builder.master(CONFIG['spark_master']).appName('NB32_h1_dependence')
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
ENV['pyspark_session'] = spark.version

dims = pd.read_parquet(data_root / 'dim_series.parquet')
hh = pd.read_parquet(data_root / 'dim_household.parquet').sort_values('l4_id').reset_index(drop=True)
checks.require('SERIES_IN_DIMS', len(dims) == CONFIG['expected_series'] and len(hh) == CONFIG['expected_households'],
               dims['level'].value_counts().sort_index().to_dict())
H = len(hh)
cal = origin_calendar(ORIGINS)
cal = cal[cal['window'] == 'EVAL'].reset_index(drop=True)           # chỉ EVAL: SEL không có trong lịch
cal_s = calendar_sdf(spark, cal)
N_O = len(cal)
E0, E1 = cal['origin'].min(), cal['origin'].max() + pd.Timedelta(days=1)
assert_test_lock(['EVAL'], CONFIG['protocol_commit'], CONFIG['protocol_tag'])
# NO_SEL_USED: bộ lọc đặt ngay khi đọc; chỉ các khe của 119 origin EVAL.
series = spark.read.parquet(str(data_root / 'series_all_levels')).filter((F.col('level') == 4) & (F.col('ds') > ntz(E0)) & (F.col('ds') <= ntz(E1)))
figure_style(plt)
HM, BU = CONFIG['household_model'], CONFIG['primary_model']
GRID_N = [int(n) for n in CONFIG['grid']]
'''))

# ---------------------------------------------------------------- groups
CELLS.append(md(r'''
## 1. Nhóm: 950 nhóm của NB24 và các nhóm rời nhau của B2

- **Nhóm NB24** được đọc từ `agg_groups.parquet`. Notebook sinh lại chúng bằng `default_rng(2024)` và đòi trùng membership đã lưu.
- **Nhóm B2:** với mỗi N theo thứ tự lưới, `default_rng(20241101).permutation(4367)` cho một hoán vị. Nhóm r là đoạn [r·N, (r+1)·N), với r < R(N) = min(50, ⌊4.367/N⌋).
'''))

CELLS.append(code(r'''
stored = pd.read_parquet(store24 / 'agg_groups.parquet')
pos = pd.Series(np.arange(H), index=hh['l4_id'])
rng = np.random.default_rng(CONFIG['nb24_sample_seed'])
g_rows, memb = [], []
regen_bad = []
stored_sets = stored.groupby('unique_id')['member_id'].apply(lambda s: frozenset(s))
for n in GRID_N:
    for r in range(CONFIG['reps']):
        gid = f'G{n:05d}_{r:02d}'
        pick = np.sort(rng.choice(H, size=n, replace=False))
        if stored_sets.get(gid) != frozenset(hh['l4_id'].to_numpy()[pick]):
            regen_bad.append(gid)
        g_rows.append({'unique_id': gid, 'design': 'NB24', 'N': n, 'rep': r})
        memb.append(pick)
checks.require('NB24_GROUPS_REPRODUCED', not regen_bad and len(stored_sets) == len(GRID_N) * CONFIG['reps'],
               {'groups': len(stored_sets), 'mismatch': regen_bad[:10]}, rule='default_rng(2024) theo thủ tục NB24 sinh lại đúng agg_groups.parquet')

rng2 = np.random.default_rng(CONFIG['b2_perm_seed'])
b2_counts = []
for n in GRID_N:
    perm = rng2.permutation(H)
    R_n = min(CONFIG['b2_max_groups'], H // n)
    for r in range(R_n):
        g_rows.append({'unique_id': f'B{n:05d}_{r:02d}', 'design': 'B2', 'N': n, 'rep': r})
        memb.append(np.sort(perm[r * n:(r + 1) * n]))
    b2_counts.append({'N': n, 'R_N': R_n, 'households_used': R_n * n, 'households_unused': H - R_n * n})
groups = pd.DataFrame(g_rows)
G = len(groups)
rows_i = np.concatenate([np.full(len(m), i) for i, m in enumerate(memb)])
cols_i = np.concatenate(memb)
M = sp.csr_matrix((np.ones(len(cols_i)), (rows_i, cols_i)), shape=(G, H))
GIDS = groups['unique_id'].to_numpy().astype(object)
GLEVEL = np.full(G, 9, dtype='int32')
GN = groups['N'].to_numpy().astype('int32')

bad_disjoint = []
for n in GRID_N:
    sel = np.flatnonzero((groups['design'] == 'B2').to_numpy() & (GN == n))
    cover = np.asarray(M[sel].sum(axis=0)).ravel()
    if cover.max() > 1 or int(cover.sum()) != len(sel) * n:
        bad_disjoint.append(n)
b2_tab = pd.DataFrame(b2_counts)
b2_tab.to_csv(out / 'tables' / 'NB32_b2_groups_per_N.csv', index=False)
checks.require('B2_DISJOINT', not bad_disjoint and int(M.max()) == 1, {'bad_N': bad_disjoint, 'R_N': dict(zip(b2_tab['N'], b2_tab['R_N']))},
               rule='Trong mỗi N, giao của hai nhóm B2 bất kỳ là rỗng')
display(b2_tab)
print(groups.groupby('design').size().to_dict(), 'memberships', M.nnz)
'''))

# ---------------------------------------------------------------- aggregation
CELLS.append(md(r'''
## 2. Tổng đủ theo ngày bằng đường Spark của NB24

Hai hàm UDF `agg_day` và `bu_origin` được chép nguyên văn từ NB24:

- `agg_day` dựng chuỗi thực của nhóm theo từng ngày;
- `bu_origin` dựng dự báo `GBM_L4_kwh_BU` của nhóm theo từng origin. Một khe chỉ được tính khi mọi thành viên có dự báo.

Sau đó `scored_rows` và `aggregate_eval` của harness cho tổng đủ của mỗi (nhóm, origin EVAL). Chuỗi nhóm chỉ nằm trong thư mục tạm.
'''))

CELLS.append(code(r'''
hidx = F.broadcast(spark.createDataFrame(pd.DataFrame({'unique_id': hh['l4_id'].astype(object), 'idx': np.arange(H, dtype='int32')})))
ds_s = F.col('ds').cast('timestamp').cast('long')
hh_rows = (series.join(hidx, 'unique_id')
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
n_hh_rows = stage('rows_in', lambda: hh_rows.count())
stage('aggregate_groups', lambda: hh_rows.groupBy('day_s').applyInPandas(agg_day, AGG_SCHEMA)
      .withColumn('ds', F.col('ds_s').cast('timestamp').cast('timestamp_ntz')).drop('ds_s')
      .write.mode('overwrite').parquet(str(gs_path)))
gs = spark.read.parquet(str(gs_path))
n_gs = gs.count()
checks.require('AGG_ROWS', n_hh_rows % H == 0 and n_hh_rows // H == N_O * 48 and n_gs == G * N_O * 48,
               {'household_rows': n_hh_rows, 'group_rows': n_gs, 'G': G, 'origins': N_O}, rule='Lưới hộ đủ 48 khe × mọi origin EVAL')

fh = (spark.read.parquet(str(store21b / 'forecasts')).filter((F.col('horizon_type') == 'dayahead') & (F.col('model') == HM))
      .join(cal_s.select('origin'), 'origin')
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
stage('bu_groups', lambda: fh.groupBy('origin_s').applyInPandas(bu_origin, BU_SCHEMA).write.mode('overwrite').parquet(str(bu_path)))
bu = spark.read.parquet(str(bu_path))
bu_stats = bu.agg(F.count('*').alias('rows'), F.countDistinct('origin_s').alias('origins'),
                  F.sum(F.col('yhat').isNull().cast('int')).alias('incomplete'),
                  F.min('origin_s').alias('o_min'), F.max('origin_s').alias('o_max')).first().asDict()
checks.require('BU_FORECASTS_COMPLETE', bu_stats['rows'] == G * N_O * 48 and bu_stats['origins'] == N_O and bu_stats['incomplete'] == 0,
               {k: bu_stats[k] for k in ('rows', 'origins', 'incomplete')}, rule='Mọi nhóm có dự báo đủ 48 khe ở mọi origin EVAL')
COLS = ['run_id', 'horizon_type', 'model', 'reconciler', 'level', 'unique_id', 'origin', 'ds', 'h', 'yhat', 'lo80', 'hi80', 'lo95',
        'hi95', 'status']
fc_bu = bu.select(F.lit(run_id).alias('run_id'), F.lit('dayahead').alias('horizon_type'), F.lit(BU).alias('model'),
                  F.lit('base').alias('reconciler'), F.col('level').cast('tinyint').alias('level'), 'unique_id',
                  F.col('origin_s').cast('timestamp').cast('timestamp_ntz').alias('origin'), F.col('h').cast('smallint').alias('h'),
                  F.col('yhat').cast('float').alias('yhat'))
fc_bu = fc_bu.withColumn('ds', F.expr('timestampadd(MINUTE, 30 * h, origin)'))
fc_bu = fc_bu.select(*[F.col(c) for c in COLS[:10]], *[F.lit(None).cast('float').alias(c) for c in ('lo80', 'hi80', 'lo95', 'hi95')],
                     F.lit('ok').alias('status'))
SCORE_LOG.append({'utc': utc_now(), 'call': 'daily_sums', 'windows': 'EVAL'})
ev = aggregate_eval(spark, scored_rows(fc_bu, gs, cal, cal_s, ['EVAL']), 'nb32_rows').filter(F.col('h_bucket') == 'all')
daily = stage('score_daily', lambda: ev.select('unique_id', 'origin', 'window', 'n', 'sse', 'sy', 'sae', 'say').toPandas())
for c in ('sse', 'sy', 'sae', 'say'):
    daily[c] = daily[c].fillna(0.0)
daily['origin'] = pd.to_datetime(daily['origin'])
daily = daily.merge(groups, on='unique_id').sort_values(['design', 'N', 'rep', 'origin']).reset_index(drop=True)
daily[['design', 'unique_id', 'N', 'rep', 'origin', 'n', 'sse', 'sy', 'sae', 'say']].to_parquet(out / 'tables' / 'NB32_group_daily_sums.parquet', index=False)
checks.require('DAILY_ROWS', len(daily) == G * N_O and daily['window'].eq('EVAL').all(), {'rows': len(daily), 'expected': G * N_O},
               rule='Một dòng cho mỗi (nhóm, origin EVAL)')
display(daily.groupby('design')[['n', 'sse', 'sy']].sum())
'''))

# ---------------------------------------------------------------- arrays, checks
CELLS.append(md(r'''
## 3. Ma trận tổng đủ, khối tuần và các check đối chiếu NB24

- **Khối tuần:** khối k gồm các origin có (origin − 01/11/2013) // 7 = k. Ngày 19/01/2014 bị che có n = 0 nhưng vẫn giữ chỗ trong khối của nó.
- **`DAILY_SUMS_ADD_UP`:** tổng theo ngày của mỗi nhóm NB24 phải bằng n, sse và sy toàn kỳ dựng lại từ `agg_curve.parquet`.
- **`REPRO_NB24_POINT`:** fit trên tổng toàn kỳ của 950 nhóm phải cho lại p và √α₁ của NB24.
'''))

CELLS.append(code(r'''
days = list(cal['origin'].sort_values())
day_ix = {d: i for i, d in enumerate(days)}
blk = np.array([(d - days[0]).days // CONFIG['block_days'] for d in days])
n_blocks = int(blk.max()) + 1
checks.require('WEEK_BLOCKS', n_blocks == CONFIG['n_blocks'] and np.all(np.bincount(blk) == CONFIG['block_days'])
               and all((days[i + 1] - days[i]).days == 1 for i in range(len(days) - 1)),
               {'blocks': n_blocks, 'days_per_block': np.bincount(blk).tolist()}, rule='EVAL = 17 khối 7 ngày liên tiếp')
gi = {g: i for i, g in enumerate(groups['unique_id'])}
D = {c: np.zeros((G, N_O)) for c in ('n', 'sse', 'sy')}
r_i = daily['unique_id'].map(gi).to_numpy()
c_i = daily['origin'].map(day_ix).to_numpy()
for c in D:
    D[c][r_i, c_i] = daily[c].to_numpy(float)
onehot = np.zeros((N_O, n_blocks))
onehot[np.arange(N_O), blk] = 1.0
BS = {c: D[c] @ onehot for c in D}                    # group x block sums
TOT = {c: D[c].sum(axis=1) for c in D}
is24 = (groups['design'] == 'NB24').to_numpy()
is_b2 = ~is24

# DAILY_SUMS_ADD_UP against agg_curve.parquet of NB24
ac = pd.read_parquet(store24 / 'agg_curve.parquet')
ac = ac[(ac['model'] == BU) & (ac['window'] == 'EVAL') & (ac['level'] == 9)].set_index('unique_id')
ref = ac.reindex(groups.loc[is24, 'unique_id'])
ref_n = ref['n'].to_numpy(float)
ref_sy = (ref['W'] * ref['n']).to_numpy(float)
ref_sse = ((ref['cv_rmse'] * ref['W']) ** 2 * ref['n']).to_numpy(float)
rel = lambda a, b: float(np.nanmax(np.abs(a - b) / np.maximum(np.abs(b), 1e-300))) if len(b) else np.nan
dsum = {'groups': int(is24.sum()), 'missing_in_nb24': int(ref['n'].isna().sum()), 'n_equal': bool(np.array_equal(TOT['n'][is24], ref_n)),
        'max_rel_sse': rel(TOT['sse'][is24], ref_sse), 'max_rel_sy': rel(TOT['sy'][is24], ref_sy)}
checks.require('DAILY_SUMS_ADD_UP', dsum['missing_in_nb24'] == 0 and dsum['n_equal'] and dsum['max_rel_sse'] <= CONFIG['daily_sums_rel_tol']
               and dsum['max_rel_sy'] <= CONFIG['daily_sums_rel_tol'], dsum,
               rule='Σ_d n = n NB24; Σ_d sse và Σ_d sy lệch tương đối ≤ 1e-9 so với agg_curve.parquet')

# pooled curve points
W_all, CV_all, OK_all = pooled_cv(TOT['sse'], TOT['sy'], TOT['n'])
pts = groups.assign(W=W_all, cv_rmse=CV_all, valid=OK_all)
nb24_pts = pts[is24 & OK_all].reset_index(drop=True)
b2_pts = pts[is_b2 & OK_all].reset_index(drop=True)
checks.add('GROUPS_POSITIVE_LOAD', (~OK_all).sum() <= 0.01 * G, {'invalid': pts.loc[~OK_all, 'unique_id'].tolist()[:20], 'of': G},
           rule='Như NB24: nhóm có W ≤ 0 hoặc CV không hữu hạn bị loại (≤ 1%)', blocking=False)

FITS, BOOTS = {}, {}
f24 = stage('fit_point_nb24_groups', lambda: fit_curve(nb24_pts['W'].to_numpy(), nb24_pts['cv_rmse'].to_numpy()))
FITS['B1'] = f24
rp = {'p': {'got': f24['p'], 'expected': CONFIG['repro_expected']['p']},
      'sqrt_a1': {'got': float(np.sqrt(f24['a1'])), 'expected': CONFIG['repro_expected']['sqrt_a1']}}
for k in rp:
    rp[k]['abs_diff'] = abs(rp[k]['got'] - rp[k]['expected'])
checks.require('REPRO_NB24_POINT', f24['ok'] and all(v['abs_diff'] <= CONFIG['repro_tol'] for v in rp.values()), {**rp, 'groups': len(nb24_pts)},
               rule='Fit trên tổng toàn kỳ của 950 nhóm tái lập p và √α₁ của NB24 trong 1e-3')
'''))

# ---------------------------------------------------------------- bootstraps
CELLS.append(md(r'''
## 4. Bốn thiết kế: NB24, B1, B2, B2_N≤500

- **NB24:** điểm ước lượng lấy từ H1 đã lưu; khoảng tin cậy là phân vị của `curve_bootstrap.parquet`, phải trùng H1.
- **B1:** `default_rng(20231101)`. Mỗi lần lặp: rút 17 khối có hoàn lại, rồi rút nhóm có hoàn lại trong từng N. CV và W của mỗi nhóm được tính lại từ tổng các khối được chọn, rồi fit lại.
- **B2:** fit trên các nhóm rời nhau. Bootstrap theo nhóm trong từng N, seed 20241102, bằng đúng `boot_fit` của NB24.
- **B2_N≤500:** như B2 nhưng chỉ dùng N ≤ 500. Đây chỉ là phân tích độ nhạy, không vào tiêu chí.
'''))

CELLS.append(code(r'''
# ---- NB24 row: stored H1 + quantiles of the stored bootstrap
cb = pd.read_parquet(store24 / 'curve_bootstrap.parquet')
cb = cb[(cb['model'] == BU) & (cb['window'] == 'EVAL') & (cb['metric'] == 'cv_rmse')]
ci24 = ci_from_boot(cb[['a0', 'p', 'a1', 'ok']].assign(ok=cb['ok'].astype(bool)))
h1_24 = NB24_REF['h1']
m24_ok = all(abs(ci24[k] - h1_24[k]) <= 1e-12 for k in ('p_lo', 'p_hi', 'sqrt_a1_lo', 'sqrt_a1_hi'))
checks.require('NB24_BOOTSTRAP_MATCHES_H1', m24_ok and abs(m24.get('h1', {}).get('p', np.nan) - h1_24['p']) < 1e-12,
               {k: (ci24[k], h1_24[k]) for k in ('p_lo', 'p_hi', 'sqrt_a1_lo', 'sqrt_a1_hi')},
               rule='Phân vị inverted_cdf của curve_bootstrap.parquet = H1 trong manifest NB24')


def b1_bootstrap(point, B, seed):
    """Two-way bootstrap: week blocks (shared by all groups) x groups within N; CV re-pooled from the chosen blocks."""
    rng_b = np.random.default_rng(seed)
    base = np.flatnonzero(is24 & OK_all)
    Nv = GN[base]
    by = [base[Nv == n] for n in np.unique(Nv)]
    rows = []
    for b in range(B):
        c = np.bincount(rng_b.choice(n_blocks, size=n_blocks, replace=True), minlength=n_blocks).astype(float)
        take = np.concatenate([rng_b.choice(g, size=len(g), replace=True) for g in by])
        W, cv, ok = pooled_cv(BS['sse'][take] @ c, BS['sy'][take] @ c, BS['n'][take] @ c)
        f = fit_curve(W[ok], cv[ok], starts=boot_starts(point)) if ok.sum() >= 3 else {'a0': np.nan, 'p': np.nan, 'a1': np.nan, 'cost': np.nan, 'ok': False}
        rows.append({'b': b, **f, 'dropped_groups': int((~ok).sum())})
    return pd.DataFrame(rows)


BOOTS['B1'] = stage('bootstrap_B1', lambda: b1_bootstrap(FITS['B1'], CONFIG['b1_B'], CONFIG['b1_seed']))
FITS['B2'] = stage('fit_point_B2', lambda: fit_curve(b2_pts['W'].to_numpy(), b2_pts['cv_rmse'].to_numpy()))
BOOTS['B2'] = stage('bootstrap_B2', lambda: boot_fit(b2_pts, 'cv_rmse', FITS['B2'], CONFIG['b2_B'], CONFIG['b2_boot_seed']))
b2s = b2_pts[b2_pts['N'] <= CONFIG['sensitivity_max_N']].reset_index(drop=True)
FITS['B2_N≤500'] = stage('fit_point_B2_small', lambda: fit_curve(b2s['W'].to_numpy(), b2s['cv_rmse'].to_numpy()))
BOOTS['B2_N≤500'] = stage('bootstrap_B2_small', lambda: boot_fit(b2s, 'cv_rmse', FITS['B2_N≤500'], CONFIG['b2_B'], CONFIG['b2_boot_seed']))
NGROUPS = {'NB24': int(len(nb24_pts)), 'B1': int(len(nb24_pts)), 'B2': int(len(b2_pts)), 'B2_N≤500': int(len(b2s))}

rows = [{'design': 'NB24', 'groups': NGROUPS['NB24'], 'p': h1_24['p'], 'p_lo': ci24['p_lo'], 'p_hi': ci24['p_hi'],
         'sqrt_alpha1': h1_24['sqrt_a1'], 'sqrt_alpha1_lo': ci24['sqrt_a1_lo'], 'sqrt_alpha1_hi': ci24['sqrt_a1_hi'],
         'W_star': h1_24['W_star_kwh_per_h'] / 2, 'W_star_lo': ci24['W_star_lo'], 'W_star_hi': ci24['W_star_hi'],
         'boot_ok': ci24['boot_ok'], 'B': ci24['B'], 'block_bootstrap': False, 'overlapping_groups': True}]
for name in ('B1', 'B2', 'B2_N≤500'):
    f, ci = FITS[name], ci_from_boot(BOOTS[name])
    rows.append({'design': name, 'groups': NGROUPS[name], 'p': f['p'], 'p_lo': ci['p_lo'], 'p_hi': ci['p_hi'],
                 'sqrt_alpha1': float(np.sqrt(f['a1'])), 'sqrt_alpha1_lo': ci['sqrt_a1_lo'], 'sqrt_alpha1_hi': ci['sqrt_a1_hi'],
                 'W_star': w_star(f['a0'], f['p'], f['a1']), 'W_star_lo': ci['W_star_lo'], 'W_star_hi': ci['W_star_hi'],
                 'boot_ok': ci['boot_ok'], 'B': ci['B'], 'block_bootstrap': name == 'B1', 'overlapping_groups': name == 'B1'})
fits = pd.DataFrame(rows)
fits['W_star_kwh_per_h'] = 2 * fits['W_star']
fits['p_below_1'] = fits['p_hi'] < 1
fits['floor_positive'] = fits['sqrt_alpha1_lo'] > 0
fits['h1_supported'] = fits['p_below_1'] & fits['floor_positive']
fits['in_criterion'] = fits['design'].isin(['B1', 'B2'])
fits.to_csv(out / 'tables' / 'NB32_h1_fits.csv', index=False)
for name in ('B1', 'B2', 'B2_N≤500'):
    BOOTS[name].assign(design=name).to_csv(out / 'tables' / f"NB32_bootstrap_{name.replace('≤', 'le')}.csv", index=False)
bok = {name: (int(BOOTS[name]['ok'].sum()), len(BOOTS[name])) for name in BOOTS}
checks.add('BOOTSTRAP_FITS_OK', all(k >= CONFIG['boot_ok_share'] * n for k, n in bok.values()), bok,
           rule='≥ 99% lần fit lại thành công ở mỗi thiết kế', blocking=False)
checks.add('FIT_CONVERGED', all(FITS[k]['ok'] for k in FITS), {k: FITS[k]['ok'] for k in FITS}, rule='Mọi điểm ước lượng hội tụ')
display(fits.round(4))

sup = fits.set_index('design')['h1_supported']
if sup['B1'] and sup['B2']:
    H1_STATUS = 'robust'
elif sup['B1'] or sup['B2']:
    H1_STATUS = 'partial'
else:
    H1_STATUS = 'not_robust'
print('H1:', H1_STATUS)
'''))

# ---------------------------------------------------------------- checks + figure
CELLS.append(md(r'''
## 5. Các check còn lại và hình `NB32_ci_comparison.png`

Hình có hai panel, p và √α₁. Mỗi thiết kế là một khoảng tin cậy 95% kèm điểm ước lượng. Đường tham chiếu nét đứt là p = 1 và √α₁ = 0.
'''))

CELLS.append(code(r'''
s_max = pd.Timestamp(series.agg(F.max('ds')).first()[0])
s_min = pd.Timestamp(series.agg(F.min('ds')).first()[0])
o_min, o_max = pd.Timestamp(bu_stats['o_min'], unit='s'), pd.Timestamp(bu_stats['o_max'], unit='s')
score_bad = [c for c in SCORE_LOG if c['windows'] != 'EVAL']
checks.add('NO_SEL_USED', bool(s_min > E0 and s_max <= E1 and o_min >= cal['origin'].min() and o_max <= cal['origin'].max()
                              and (cal['window'] == 'EVAL').all() and not score_bad),
           {'eval_label_range': [str(E0), str(E1)], 'ds_read': [str(s_min), str(s_max)], 'forecast_origins': [str(o_min), str(o_max)],
            'calendar_windows': sorted(cal['window'].unique()), 'score_calls': SCORE_LOG},
           rule='Chỉ đọc khe của 119 origin EVAL; không dùng SEL')

fig, axes = plt.subplots(1, 2, figsize=(10, 3.2), sharey=True)
order = ['NB24', 'B1', 'B2', 'B2_N≤500']
label = {'NB24': 'NB24 (nhóm, độc lập)', 'B1': 'B1 (khối tuần × nhóm)', 'B2': 'B2 (nhóm rời nhau)', 'B2_N≤500': 'B2, N ≤ 500 (độ nhạy)'}
fy = fits.set_index('design').loc[order]
ypos = np.arange(len(order))[::-1]
dec = lambda v, k: f'{v:.{k}f}'.replace('.', ',')
for ax, col, scale, ref_v, xl, k in ((axes[0], 'p', 1.0, 1.0, 'Số mũ p', 3), (axes[1], 'sqrt_alpha1', 100.0, 0.0, 'Sàn √α₁ (%)', 2)):
    for y_, d in zip(ypos, order):
        r = fy.loc[d]
        colr = 'black' if d in ('B1', 'B2') else '#6e7781'
        ax.plot([scale * r[f'{col}_lo'], scale * r[f'{col}_hi']], [y_, y_], color=colr, lw=2.0, solid_capstyle='round')
        ax.plot(scale * r[col], y_, 'o', color=colr, ms=6, mec='white', mew=0.8, zorder=3)
        ax.annotate(f"{dec(scale * r[col], k)} [{dec(scale * r[f'{col}_lo'], k)}; {dec(scale * r[f'{col}_hi'], k)}]",
                    (scale * r[f'{col}_hi'], y_), xytext=(6, 0), textcoords='offset points', va='center', fontsize=7.8, color=colr)
    ax.axvline(ref_v, color='#6e7781', ls='--', lw=1.0)
    ax.set_xlabel(xl)
    ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f'{v:g}'.replace('.', ',')))
    lo = min(ref_v, scale * fy[f'{col}_lo'].min())
    hi = max(ref_v, scale * fy[f'{col}_hi'].max())
    ax.set_xlim(lo - 0.08 * (hi - lo), hi + 0.45 * (hi - lo))
axes[0].set_yticks(ypos, [label[d] for d in order])
axes[0].set_ylim(-0.6, len(order) - 0.4)
fig.tight_layout()
fig.savefig(out / 'figures' / 'NB32_ci_comparison.png', dpi=300, bbox_inches='tight'); plt.show(); plt.close(fig)
'''))

# ---------------------------------------------------------------- package
CELLS.append(md(r'''
## 6. Quyền riêng tư, `runs.parquet`, `summary.json`, README và bảng check

Câu kết luận là một trong các câu đã chốt ở mục 7 của P4.
'''))

CELLS.append(code(r'''
spark.stop()
shutil.rmtree(scratch, ignore_errors=True)
leak = []
for p_ in out.rglob('*.parquet'):
    cols = set(pd.read_parquet(p_).columns)
    if cols & {'ds', 'y', 'h'}:
        leak.append({'file': str(p_.relative_to(out)), 'columns': sorted(cols & {'ds', 'y', 'h'})})
checks.add('PRIVACY_NO_GROUP_SERIES', not leak and not scratch.exists(), {'leaks': leak, 'scratch_removed': not scratch.exists()},
           rule='Không ghi chuỗi tải của nhóm ra đĩa: không parquet nào có ds / y / h; thư mục tạm đã xóa')

END_UTC, WALL = utc_now(), time.perf_counter() - T0
runs = pd.DataFrame([run_row(run_id, NOTEBOOK, s['job'], CONFIG, ENV, s['start_utc'], s['end_utc'], s['wall_s']) for s in STAGE_LOG]
                    + [run_row(run_id, NOTEBOOK, 'total', CONFIG, ENV, T0_UTC, END_UTC, WALL, {'query_seconds': query_seconds})])
runs.to_parquet(out / 'runs.parquet', index=False)
ct = checks.table()
counts = ct['status'].value_counts().to_dict()
fr = fits.set_index('design')
ci_txt = lambda d, c, s, k: f"[{dec(s * fr.loc[d, c + '_lo'], k)}; {dec(s * fr.loc[d, c + '_hi'], k)}]"
if H1_STATUS == 'robust':
    conclusion = ("Khi tính phụ thuộc theo thời gian (bootstrap khối tuần) và loại bỏ chồng lấn giữa các nhóm, khoảng tin cậy của p là "
                  f"{ci_txt('B1', 'p', 1, 3)} và {ci_txt('B2', 'p', 1, 3)}, đều dưới 1; sàn √α₁ là {ci_txt('B1', 'sqrt_alpha1', 100, 2)}% và "
                  f"{ci_txt('B2', 'sqrt_alpha1', 100, 2)}%, đều lớn hơn 0. Kết luận H1 vững với các nguồn phụ thuộc này.")
else:
    parts = []
    for d in ('B1', 'B2'):
        if not fr.loc[d, 'p_below_1']:
            parts.append(f"với thiết kế {d}, cận trên của p là {dec(fr.loc[d, 'p_hi'], 3)} ≥ 1")
        if not fr.loc[d, 'floor_positive']:
            parts.append(f"với thiết kế {d}, cận dưới của sàn là {dec(100 * fr.loc[d, 'sqrt_alpha1_lo'], 2)}% ≤ 0")
    lead = 'H1 vững một phần. ' if H1_STATUS == 'partial' else 'H1 không vững. '
    body = '; '.join(parts)
    conclusion = (lead + body[0].upper() + body[1:] + "; vì vậy kết luận H1 phụ thuộc vào giả định độc lập giữa các nhóm/ngày, "
                  "và được báo cáo với mức chắc chắn thấp hơn.")
sens = fr.loc['B2_N≤500']
sens_note = (f"Phân tích độ nhạy B2 chỉ với N ≤ {CONFIG['sensitivity_max_N']} ({int(sens['groups'])} nhóm): p = {dec(sens['p'], 3)} "
             f"{ci_txt('B2_N≤500', 'p', 1, 3)}, sàn √α₁ = {dec(100 * sens['sqrt_alpha1'], 2)}% {ci_txt('B2_N≤500', 'sqrt_alpha1', 100, 2)}%; "
             f"{'thỏa' if sens['h1_supported'] else 'không thỏa'} tiêu chí H1 (không vào tiêu chí độ vững).")
summary = {
    'run_id': run_id, 'notebook': NOTEBOOK, 'fixture': FIXTURE, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
    'build_commit': CONFIG['build_commit'], 'start_utc': T0_UTC, 'end_utc': END_UTC, 'wall_s': round(WALL, 1),
    'h1_status': H1_STATUS, 'h1_robust': H1_STATUS == 'robust', 'fits': jsonable(fits.to_dict('records')),
    'repro_nb24_point': rp, 'daily_sums_add_up': dsum, 'b2_groups_per_N': jsonable(b2_tab.to_dict('records')),
    'bootstrap_ok': bok, 'groups': NGROUPS, 'n_blocks': n_blocks, 'origins': N_O, 'conclusion': conclusion, 'sensitivity': sens_note,
    'checks': counts, 'blocking_failures': checks.blocking_failures(),
    'nonblocking_failures': ct[(ct['status'] == 'FAIL') & ~ct['blocking']]['name'].tolist(), 'stages': STAGE_LOG}
(out / 'summary.json').write_text(json.dumps(jsonable(summary), ensure_ascii=False, indent=2), encoding='utf-8')
readme = f"""# {run_id} — NB32, độ vững của H1 với phụ thuộc giữa nhóm và theo thời gian (P4, D23){' — FIXTURE (dữ liệu giả)' if FIXTURE else ''}

{conclusion}

{sens_note} Điểm ước lượng trên {NGROUPS['NB24']} nhóm của NB24 tái lập p = {dec(rp['p']['got'], 4)} và √α₁ = {dec(100 * rp['sqrt_a1']['got'], 3)}% (NB24: {dec(rp['p']['expected'], 4)}; {dec(100 * rp['sqrt_a1']['expected'], 3)}%). B1 dùng {n_blocks} khối tuần của {N_O} origin EVAL; B2 dùng {NGROUPS['B2']} nhóm rời nhau. Check: {counts}.

Notebook chỉ đọc EVAL; chuỗi tải của nhóm không được ghi ra đĩa, chỉ có tổng đủ theo origin.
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
    cell['id'] = f'nb32-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol', PROTOCOL_COMMIT, '| build', BUILD_COMMIT)
