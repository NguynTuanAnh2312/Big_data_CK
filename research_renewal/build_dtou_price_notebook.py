"""Build 37_dtou_price_cpu.ipynb: protocol P9 (decision D28), the dToU price feature of the V2 design (Tariff/ToU row).

GBM_agg (L0-L3) is retrained with the NB21 recipe for three feature sets (base, +P1 price of the target slot, +P2 price
context 3 h before/after) for the SEL and EVAL fits. ToU series are scored on event days (any High/Low slot whose price is
known at the origin); the 19 ToU feeders are tested with a sign test and a feeder bootstrap (Holm over P1/P2), Total/ToU
with a bootstrap over event days.
"""

import hashlib
import json
import pprint
import subprocess
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
TARGET = HERE / '37_dtou_price_cpu.ipynb'
HARNESS = (HERE / 'v2_harness.py').read_text(encoding='utf-8')
COMMON = (HERE / 'nb29_common.py').read_text(encoding='utf-8')
PROTOCOL_TAG = 'v2-price-protocol'
PDIR = 'protocol_price'
TAGGED_FILES = ['P9_NB37_gia_dong.md']
LATER_FILES = [f for f in ('P9_NB37_CACH_HIEU.md', 'AMENDMENTS.md') if (HERE / PDIR / f).exists()]


def git(*args):
    return subprocess.run(['git', *args], cwd=HERE, capture_output=True, check=True).stdout


try:
    PROTOCOL_COMMIT = git('rev-list', '-n', '1', PROTOCOL_TAG).decode().strip()
    BUILD_COMMIT = git('rev-parse', 'HEAD').decode().strip()
    TAG_TIME = [l for l in (HERE / PDIR / 'TAG_TIME.txt').read_text(encoding='utf-8').splitlines() if l.startswith('tagged_utc')][0].split()[1]
    PROTOCOL_SHA = {f: hashlib.sha256(git('show', f'{PROTOCOL_TAG}:./{PDIR}/{f}')).hexdigest() for f in TAGGED_FILES}
    for f in LATER_FILES:
        PROTOCOL_SHA[f] = hashlib.sha256(git('show', f'HEAD:./{PDIR}/{f}')).hexdigest()
    for f in TAGGED_FILES + LATER_FILES:
        assert hashlib.sha256((HERE / PDIR / f).read_bytes()).hexdigest() == PROTOCOL_SHA[f], f'{f}: bản làm việc khác bản đã commit/tag'
except (OSError, subprocess.CalledProcessError, IndexError) as error:
    raise SystemExit(f'Không đọc được tag {PROTOCOL_TAG} hoặc tệp giao thức đã commit: {error}')
HARNESS_SHA256 = hashlib.sha256(HARNESS.encode('utf-8')).hexdigest()
COMMON_SHA256 = hashlib.sha256(COMMON.encode('utf-8')).hexdigest()

# ---- committed evidence used as references
NB21_RUN, NB17_RUN = 'V2_21_GBM_20261111T075233Z', 'V2_17_AUDIT_PANEL_20261109T103746Z'
_m21 = json.loads((HERE / NB21_RUN / 'STORE' / 'STORE_MANIFEST.json').read_text(encoding='utf-8'))
_g17 = json.loads((HERE / NB17_RUN / 'summary.json').read_text(encoding='utf-8'))['verdicts']['G_tariffs']
DATA_SHA = '196a0b014bbbad8b092f115a30100962be8e34028c063bf7d26b3a3d7f958ac5'
assert _m21['input_data_manifest_sha256'] == DATA_SHA
_l21 = pd.read_parquet(HERE / NB21_RUN / 'STORE' / 'eval_level.parquet')
_e21 = pd.read_parquet(HERE / NB21_RUN / 'STORE' / 'eval_series.parquet')
BASE_REPRO_EXPECTED = float(_e21[(_e21['model'] == 'GBM_agg') & (_e21['window'] == 'SEL') & (_e21['h_bucket'] == 'all') & (_e21['level'] == 0)]['mase48'].iloc[0])
assert abs(BASE_REPRO_EXPECTED - 0.6892287) < 1e-7
NB_REF = {}
g = _l21[(_l21['model'] == 'GBM_agg') & (_l21['reconciler'] == 'base') & (_l21['h_bucket'] == 'all')]
for metric in ('MASE48', 'nMAE'):
    for r in g[g['metric'] == metric].itertuples():
        if int(r.level) <= 3:
            NB_REF[f'{r.window}|{int(r.level)}|{metric}'] = float(r.value)
assert len(NB_REF) == 2 * 2 * 4
XGB = {k: v for k, v in _m21['xgb_params'].items()}
assert XGB == {'n_estimators': 300, 'max_depth': 8, 'learning_rate': 0.1, 'min_child_weight': 100, 'subsample': 0.8, 'colsample_bytree': 0.8,
               'max_bin': 256, 'reg_lambda': 1.0, 'objective': 'reg:absoluteerror', 'tree_method': 'hist', 'random_state': 20131101}
assert _g17['rows_2013'] == 17520 and _g17['high_onsets'] == 69 and _g17['levels'] == {'Normal': 15072, 'Low': 1660, 'High': 788}
P9_FROZEN = {
    'tariff_rows': 17520, 'tariff_first': _g17['first'], 'tariff_last': _g17['last'], 'tariff_levels': {'Normal': 15072, 'Low': 1660, 'High': 788},
    'tariff_high_onsets': 69, 'tariff_tz': 'Europe/London', 'tariff_dst_unmapped': ['2013-03-31 01:00:00', '2013-03-31 01:30:00'],
    'tariff_dst_shared': ['2013-10-27 01:00:00', '2013-10-27 01:30:00'], 'price_code': {'High': 1, 'Normal': 0, 'Low': -1},
    'announce_hour_local': 8, 'announce_days_before': 1, 'p2_window_slots': 6, 'variants': ['base', 'P1', 'P2'],
    'p1_columns': ['price_t'], 'p2_extra_columns': ['price_lead3h', 'price_lag3h'],
    'xgb_params': XGB, 'train_start': '2012-07-01 00:00', 'selection_train_end': '2013-09-01 00:00', 'evaluation_train_end': '2013-11-01 00:00',
    'num_workers': 4, 'input_min_present_share': 0.95, 'alpha': 0.05, 'bootstrap_B': 2000, 'bootstrap_seed': 20131101, 'min_event_days': 5,
    'tariff_level_helps_delta_pct': -2.0, 'alignment_end': '2013-09-01 00:00', 'alignment_min_onsets': 5, 'alignment_steps': [-1, 0, 1, 2],
    'expected_tou_feeders': 19, 'base_repro_expected': BASE_REPRO_EXPECTED, 'base_repro_tol': 1e-3, 'check_nofuture_pairs': 50,
    'seed': 20131101, 'protocol_tag': PROTOCOL_TAG,
}
assert P9_FROZEN['tariff_first'] == '2013-01-01 00:00:00' and P9_FROZEN['tariff_last'] == '2013-12-31 23:30:00'
ORIGINS = {'SEL': ['2013-09-01', '2013-10-31', 61], 'EVAL': ['2013-11-01', '2014-02-27', 119]}


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


CELLS = []
CELLS.append(md(r'''
# NB37 — Đặc trưng giá điện động dToU (P9, quyết định D28)

Bản thiết kế V2 đã đặc tả đặc trưng `price_level` của khe mục tiêu cho hộ ToU năm 2013, biết trước lúc 08:00 D−1; D11e hoãn nó vì chưa có bảng giá sạch. NB37 hiện thực đúng đặc tả đó và kiểm định: **thêm mức giá có làm dự báo của nhóm giá theo giờ tốt hơn trong ngày có sự kiện giá không?** Tiêu chí được khóa bằng tag `v2-price-protocol` trước khi chạy.

- **Giá:** `Tariffs.xlsx`, giờ địa phương London, thời điểm bắt đầu nửa giờ. Khe có nhãn cuối `ds` (UTC) lấy giá của dòng `Europe/London(ds − 30 phút)`. High = +1, Normal = 0, Low = −1; giá ngày L công bố 08:00 ngày L−1, khe chưa công bố là NaN.
- **Biến thể:** `base` (23 đặc trưng NB21), `P1` (+ `price_t`, chính), `P2` (+ `price_lead3h`, `price_lag3h`, phụ). Mọi cột giá nhân với `tou_share` của chuỗi.
- **Mô hình:** `GBM_agg` (L0–L3) theo đúng công thức NB21, lượt SEL và lượt EVAL: 6 lần fit.

**Tiêu chí:**

- **E-P1 (chính):** EVAL, ngày sự kiện, 19 lộ ToU. "Giá giúp" khi p Holm của kiểm định dấu < 0,05, đa số lộ tốt hơn, **và** cận trên bootstrap của ΔMASE48 trung bình < 0. Dưới 5 ngày sự kiện thì không kết luận.
- **E-P2 (phụ):** Total/ToU, ngày sự kiện EVAL: ΔMASE48 ≤ −2% và cận trên bootstrap theo ngày < 0.
- **E-P3 (an toàn):** L0, các chuỗi Std, ngày không sự kiện: chỉ báo.

Giao thức ở `protocol_price/P9_NB37_gia_dong.md`; các cách hiểu đã chốt ở `protocol_price/P9_NB37_CACH_HIEU.md`.

### Chạy trên Kaggle

1. **Chạy thử FIXTURE trước:** đặt `FIXTURE = True` rồi *Run All*. Ô này sinh 48 hộ giả có phản ứng giá, tệp giá giả và STORE21 giả, rồi chạy đủ 6 lần fit với 30 cây. Nó không đọc dữ liệu thật.
2. **Lượt thật:** giữ `FIXTURE = False`, gắn ba input. Chỉ cần CPU, không cần Internet nếu `openpyxl` có sẵn. Thời gian dự kiến 1–2 giờ.
   - `v2-hierarchy-data` (DATA NB18)
   - output NB21 (chỉ cần STORE)
   - `lcl-tariffs-2013` (`Tariffs.xlsx`)
3. **Chạy tiếp:** mỗi lần fit xong ghi `stages/`. Nếu phiên bị ngắt, gắn output của lượt dở làm input, đặt `CONFIG['resume_root']` trỏ tới thư mục run đó, rồi chạy lại.
'''))

CELLS.append(code(r'''
import importlib.util, subprocess, sys
for package, spec in [('pyspark', 'pyspark==4.0.4'), ('pyarrow', 'pyarrow'), ('pandas', 'pandas'), ('scipy', 'scipy'),
                      ('matplotlib', 'matplotlib'), ('IPython', 'IPython'), ('xgboost', 'xgboost'), ('sklearn', 'scikit-learn'),
                      ('psutil', 'psutil'), ('openpyxl', 'openpyxl')]:
    if importlib.util.find_spec(package) is None:
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', '-q', spec])
import xgboost
print('Python', sys.version, '| xgboost', xgboost.__version__)
'''))

CELLS.append(md(r'''
## Cấu hình

Mọi tham số của P9 nằm trong `P9_FROZEN`, nhúng lúc dựng notebook. Ở lượt thật, notebook dừng nếu `CONFIG` khác `P9_FROZEN`. `NB_REF` chứa MASE48 và nMAE của `GBM_agg` trong NB21, chỉ để báo bên cạnh.
'''))

CONFIG_TEXT = '''
CONFIG = {
    'input_root': '/kaggle/input',
    'output_root': '/kaggle/working',
    'scratch_root': '/tmp',
    'data_root': '', 'store21_root': '', 'tariff_file': '',   # trống: tìm tự động
    'resume_root': '',
    'verify_input_hashes': True,
    'expected_data_manifest_sha256': %r,
    'expected_store21_manifest_sha256': %r,
    'expected_series': 4467,
    'expected_households': 4367,
%s
    'reference_origins': ['2013-09-01', '2013-11-15', '2014-01-20', '2014-01-26'],
    'spark_master': 'local[4]', 'cores': 4, 'driver_memory': '8g', 'shuffle_partitions': 64, 'feature_files': 32,
    'fit_timeout_s': 3 * 3600, 'spark_max_rows_without_shield': 90_000_000,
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
P9_FROZEN = %s
P9_FROZEN_ORIGINS = dict(ORIGINS)
NB_REF = %s
''' % (DATA_SHA, _m21['store_files_manifest_sha256'],
       '\n'.join(f'    {k!r}: {v!r},' for k, v in P9_FROZEN.items() if k != 'protocol_tag'),
       PROTOCOL_TAG, PROTOCOL_COMMIT, TAG_TIME, pprint.pformat(PROTOCOL_SHA, width=110), BUILD_COMMIT, HARNESS_SHA256, COMMON_SHA256,
       pprint.pformat(ORIGINS, width=110), pprint.pformat(P9_FROZEN, width=110, sort_dicts=False, compact=True), pprint.pformat(NB_REF, width=110))
CELLS.append(code(CONFIG_TEXT))

CELLS.append(md(r'''
## Harness dùng chung (`v2_harness.py`) và hàm chung NB29–NB36 (`nb29_common.py`), nguyên văn
'''))
CELLS.append(code(HARNESS))
CELLS.append(code(COMMON))

CELLS.append(md(r'''
## Thống kê: Holm, kiểm định dấu + bootstrap theo chuỗi (như NB23/NB34), bootstrap theo ngày

- `sign_boot`: kiểm định dấu hai phía trên chênh lệch a − b (bỏ chênh lệch bằng 0); bootstrap ghép cặp của chênh lệch trung bình, khoảng phân vị 2,5–97,5% (`np.percentile`).
- `day_boot`: tỷ số MAE gộp (biến thể / gốc) trên các ngày; bootstrap lấy lại ngày có hoàn lại, ghép cặp.
- Mỗi phép thử dùng một bộ sinh số mới với seed 20131101, nên kết quả không phụ thuộc thứ tự chạy.
'''))

CELLS.append(code(r'''
from scipy import stats


def holm(p):
    p = np.asarray(p, dtype=float)
    order = np.argsort(p)
    adj = np.empty_like(p)
    running = 0.0
    for rank, i in enumerate(order):
        running = max(running, min(1.0, (len(p) - rank) * p[i]))
        adj[i] = running
    return adj


def sign_boot(a, b, rng, B):
    """NB23 sign_boot: sign test on a - b (ties dropped) and a paired bootstrap of the mean difference."""
    a, b = np.asarray(a, float), np.asarray(b, float)
    d = a - b
    if len(d) == 0:
        return {'series': 0, 'a_better': 0, 'a_worse': 0, 'ties': 0, 'share_a_better': np.nan, 'sign_p': np.nan, 'mean_diff': np.nan,
                'boot_lo': np.nan, 'boot_hi': np.nan, 'mean_a': np.nan, 'mean_b': np.nan, 'delta_pct': np.nan}
    wins, losses = int((d < 0).sum()), int((d > 0).sum())
    p = stats.binomtest(wins, wins + losses, 0.5).pvalue if wins + losses else np.nan
    idx = rng.integers(0, len(d), (B, len(d)))
    bm = d[idx].mean(axis=1)
    return {'series': len(d), 'a_better': wins, 'a_worse': losses, 'ties': int((d == 0).sum()), 'share_a_better': wins / max(wins + losses, 1),
            'sign_p': p, 'mean_diff': float(d.mean()), 'boot_lo': float(np.percentile(bm, 2.5)), 'boot_hi': float(np.percentile(bm, 97.5)),
            'mean_a': float(a.mean()), 'mean_b': float(b.mean()), 'delta_pct': float(100 * (a.mean() / b.mean() - 1))}


def day_boot(sae_a, n_a, sae_b, n_b, rng, B):
    """100 * (pooled MAE of a / pooled MAE of b - 1) over days, and its paired bootstrap over days (one series: = the MASE48 ratio)."""
    sae_a, n_a, sae_b, n_b = (np.asarray(x, float) for x in (sae_a, n_a, sae_b, n_b))
    if len(sae_a) == 0:
        return {'days': 0, 'delta_pct': np.nan, 'delta_pct_lo': np.nan, 'delta_pct_hi': np.nan}
    pt = 100 * ((sae_a.sum() / n_a.sum()) / (sae_b.sum() / n_b.sum()) - 1)
    idx = rng.integers(0, len(sae_a), (B, len(sae_a)))
    r = 100 * ((sae_a[idx].sum(1) / n_a[idx].sum(1)) / (sae_b[idx].sum(1) / n_b[idx].sum(1)) - 1)
    return {'days': len(sae_a), 'delta_pct': float(pt), 'delta_pct_lo': float(np.percentile(r, 2.5)), 'delta_pct_hi': float(np.percentile(r, 97.5))}
'''))

# ---------------------------------------------------------------- FIXTURE
CELLS.append(md(r'''
## FIXTURE — kiểm thử toàn notebook trên dữ liệu giả

Đặt `FIXTURE = True` rồi chọn *Run All*. Ô này sinh ba input giả:

- **Giá:** `Tariffs.csv` cho cả năm 2013 trên lưới giờ địa phương (như tệp thật); khoảng 25% số ngày có khối High 17:00–20:00, 20% có khối Low 11:00–15:00.
- **DATA:** 48 hộ (2 tariff × 2 ACORN × 2 lộ) và các chuỗi tổng, từ 01/01 đến 22/11/2013. Hộ ToU giảm tải 30% trong khe High, tăng 30% trong khe Low, tăng 5% một giờ trước khối High (theo giờ London); ngày 10/11 bị che.
- **STORE21:** `eval_series` một dòng.

SEL còn 10 origin, EVAL còn 21 origin; 30 cây; B = 200. `BASE_REPRO` là SKIP. Ô này không đọc dữ liệu thật.
'''))

CELLS.append(code(r'''
FIXTURE = False
FIXTURE_ROOT = '/tmp/nb37_fixture'


def make_fixture_37(root):
    """Synthetic price file (local London time, start of slot), DATA (NB18 layout) whose ToU households react to it, STORE21."""
    import shutil
    root = Path(root)
    shutil.rmtree(root, ignore_errors=True)
    rng = np.random.default_rng(3701)
    loc = pd.date_range('2013-01-01 00:00', '2013-12-31 23:30', freq='30min')
    lev = np.array(['Normal'] * len(loc), dtype=object)
    for d in pd.date_range('2013-01-01', '2013-12-31', freq='D'):
        u = rng.random()
        if u < 0.25:
            lev[(loc >= d + pd.Timedelta(hours=17)) & (loc < d + pd.Timedelta(hours=20))] = 'High'
        elif u < 0.45:
            lev[(loc >= d + pd.Timedelta(hours=11)) & (loc < d + pd.Timedelta(hours=15))] = 'Low'
    tar = pd.DataFrame({'TariffDateTime': loc.strftime('%Y-%m-%d %H:%M:%S'), 'Tariff': lev})
    tdir = root / 'input' / 'lcl-tariffs-fixture'
    tdir.mkdir(parents=True)
    tar.to_csv(tdir / 'Tariffs.csv', index=False)
    code_ = pd.Series(lev, index=loc).map({'High': 1, 'Normal': 0, 'Low': -1})
    labels = pd.date_range('2013-01-01 00:30', '2013-11-22 00:00', freq='30min')
    start = labels - pd.Timedelta(minutes=30)
    local = start.tz_localize('UTC').tz_convert('Europe/London').tz_localize(None)
    pc = code_.reindex(local).fillna(0).to_numpy()
    soon = code_.shift(-2).reindex(local).fillna(0).to_numpy()
    hour, dow = local.hour.to_numpy(), local.dayofweek.to_numpy()
    shape = (0.15 + 0.45 * np.exp(-((hour - 19) / 2.5) ** 2)) * np.where(dow >= 5, 1.15, 1.0)
    react = np.where(pc == 1, 0.7, np.where(pc == -1, 1.3, 1.0)) * np.where((pc == 0) & (soon == 1), 1.05, 1.0)
    masked = np.asarray(start.normalize() == pd.Timestamp('2013-11-10'))
    rows = []
    for t in ('Std', 'ToU'):
        for a in ('Affluent', 'Adversity'):
            for f in range(2):
                for i in range(6):
                    mid = f'FIX{len(rows):04d}'
                    fid = f'{t}/{a}/F{f:03d}'
                    rows.append({'meter_id': mid, 'tariff': t, 'acorn_grp': a, 'feeder_idx': f, 'feeder_id': fid, 'l1_id': f'Total/{t}',
                                 'l2_id': f'Total/{t}/{a}', 'l3_id': f'Total/{fid}', 'l4_id': f'Total/{fid}/{mid}', 'seed_main': 20131101})
    hh_ = pd.DataFrame(rows).sort_values('l4_id').reset_index(drop=True)
    base = 0.4 + rng.random(len(hh_))
    Y = {u: base[i] * shape * (react if t == 'ToU' else 1.0) * rng.lognormal(0, 0.3, len(labels))
         for i, (u, t) in enumerate(zip(hh_['l4_id'], hh_['tariff']))}
    groups = {'Total': list(hh_['l4_id'])}
    for col in ('l1_id', 'l2_id', 'l3_id'):
        for k, g in hh_.groupby(col):
            groups[k] = list(g['l4_id'])
    level_of = {'Total': 0, **{k: 1 for k in hh_['l1_id']}, **{k: 2 for k in hh_['l2_id']}, **{k: 3 for k in hh_['l3_id']}, **{k: 4 for k in hh_['l4_id']}}
    parent = {**{k: 'Total' for k in hh_['l1_id']}, **dict(zip(hh_['l2_id'], hh_['l1_id'])), **dict(zip(hh_['l3_id'], hh_['l2_id'])),
              **dict(zip(hh_['l4_id'], hh_['l3_id']))}
    for k, members in groups.items():
        Y[k] = np.sum([Y[m] for m in members], axis=0)
    d = root / 'input' / 'v2-hierarchy-data-fixture' / 'DATA'
    scale = (labels > pd.Timestamp('2013-03-01')) & (labels <= pd.Timestamp('2013-09-01'))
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
    hh_.to_parquet(d / 'dim_household.parquet', index=False)
    dman = write_manifest(d, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', {'run_id': 'V2_18_FIXTURE', 'fixture': True})
    s21 = root / 'input' / 'nb21-fixture' / 'V2_21_GBM_FIXTURE' / 'STORE'
    s21.mkdir(parents=True)
    pd.DataFrame([{'model': 'GBM_agg', 'reconciler': 'base', 'window': 'SEL', 'h_bucket': 'all', 'level': 0, 'unique_id': 'Total', 'mase48': 0.5}]
                 ).to_parquet(s21 / 'eval_series.parquet', index=False)
    m21 = write_manifest(s21, 'STORE_MANIFEST.json', 'store_files_manifest_sha256',
                         {'run_id': 'V2_21_GBM_FIXTURE', 'input_data_manifest_sha256': dman['data_files_manifest_sha256'], 'fixture': True})
    hi = pd.Series(lev) == 'High'
    return {'data': dman['data_files_manifest_sha256'], 'store21': m21['store_files_manifest_sha256'], 'series': len(dim), 'households': len(hh_),
            'tariff_levels': {k: int(v) for k, v in pd.Series(lev).value_counts().items()}, 'tariff_high_onsets': int((hi & ~hi.shift(1, fill_value=False)).sum()),
            'tou_feeders': int(((dim['level'] == 3) & (dim['tariff'] == 'ToU')).sum())}


if FIXTURE:
    fx = make_fixture_37(FIXTURE_ROOT)
    print('FIXTURE:', fx)
    ORIGINS = {'SEL': ['2013-10-22', '2013-10-31', 10], 'EVAL': ['2013-11-01', '2013-11-21', 21]}
    CONFIG.update({'input_root': FIXTURE_ROOT + '/input', 'output_root': FIXTURE_ROOT + '/working', 'scratch_root': FIXTURE_ROOT + '/scratch',
                   'expected_data_manifest_sha256': fx['data'], 'expected_store21_manifest_sha256': fx['store21'],
                   'expected_series': fx['series'], 'expected_households': fx['households'], 'tariff_levels': fx['tariff_levels'],
                   'tariff_high_onsets': fx['tariff_high_onsets'], 'expected_tou_feeders': fx['tou_feeders'],
                   'xgb_params': dict(CONFIG['xgb_params'], n_estimators=30),
                   'train_start': '2013-07-01 00:00', 'selection_train_end': '2013-10-22 00:00', 'evaluation_train_end': '2013-11-01 00:00',
                   'num_workers': 1, 'bootstrap_B': 200, 'reference_origins': ['2013-10-22', '2013-11-15'],
                   'spark_master': 'local[2]', 'cores': 2, 'driver_memory': '3g', 'shuffle_partitions': 8, 'feature_files': 4,
                   'fit_timeout_s': 1800, 'fixture': True})
'''))

# ---------------------------------------------------------------- setup
CELLS.append(md(r'''
## Khởi tạo: cấu hình, môi trường, tag, đầu vào
'''))

CELLS.append(code(r'''
from datetime import datetime, timezone
import os, shutil, time, warnings, zipfile
import matplotlib
import matplotlib.pyplot as plt
from IPython.display import display
from pyspark.sql import SparkSession

NOTEBOOK = '37_dtou_price_cpu.ipynb'
T0, T0_UTC = time.perf_counter(), utc_now()
run_id = 'V2_37_PRICE_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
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
VLABEL = {'base': 'gốc', 'P1': 'P1 (giá của khe)', 'P2': 'P2 (giá của khe + 3 giờ trước, sau)'}


def stage(name, action):
    t0, s0 = time.perf_counter(), utc_now()
    result = action()
    query_seconds[name] = round(time.perf_counter() - t0, 2)
    STAGE_LOG.append({'job': name, 'start_utc': s0, 'end_utc': utc_now(), 'wall_s': query_seconds[name]})
    print(f'[{name}] {query_seconds[name]} s')
    return result


PROTO = assert_protocol_tag(CONFIG, CONFIG['input_root'])
checks.add('PROTOCOL_TAG', True, PROTO, rule='Tag v2-price-protocol phải tồn tại (commit nhúng lúc dựng); TAG_TIME.txt đính kèm phải trùng commit')
dev = config_deviations(CONFIG, P9_FROZEN)
if ORIGINS != P9_FROZEN_ORIGINS:
    dev['ORIGINS'] = {'protocol': P9_FROZEN_ORIGINS, 'config': ORIGINS}
if FIXTURE:
    checks.add('CONFIG_MATCHES_PROTOCOL', True, {'fixture_overrides': sorted(dev)}, rule='Lượt thật: CONFIG trùng P9_FROZEN', skip=True)
else:
    checks.require('CONFIG_MATCHES_PROTOCOL', not dev, dev or 'trùng mọi khóa', rule='Không đổi tham số, ngưỡng, seed, cửa sổ đã ghi trong P9')

IR = Path(CONFIG['input_root'])
DATA_HASH = CONFIG['expected_data_manifest_sha256']


def locate(key, name, expected, must_have, label, mkey):
    if CONFIG[key]:
        return Path(CONFIG[key])
    hits = find_manifests(IR, name, lambda v: v.get(mkey) == expected, must_have)
    hits = sorted(hits, key=lambda h: (len(str(h)), str(h)))
    checks.require(label + '_FOUND', len(hits) >= 1, {'chosen': str(hits[0]) if hits else None, 'duplicates_same_hash': [str(h) for h in hits[1:]]},
                   rule=f'Ít nhất một {label} có hash manifest đã chốt; nhiều bản cùng hash thì lấy đường dẫn ngắn nhất, rồi kiểm sha256 từng tệp')
    return hits[0]


data_root = locate('data_root', 'DATA_MANIFEST.json', DATA_HASH, 'series_all_levels', 'INPUT_DATA', 'data_files_manifest_sha256')
store21 = locate('store21_root', 'STORE_MANIFEST.json', CONFIG['expected_store21_manifest_sha256'], 'eval_series.parquet', 'INPUT_STORE21',
                 'store_files_manifest_sha256')
deep = CONFIG['verify_input_hashes']
FP = {}
for label, root, mname, key, exp in (('DATA', data_root, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', DATA_HASH),
                                     ('STORE21', store21, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', CONFIG['expected_store21_manifest_sha256'])):
    man, fp = verify_manifest(root, mname, key, exp, deep=deep)
    FP[label] = {'path': str(root), 'run_id': man.get('run_id'), 'manifest': man, **fp}
    checks.require(f'INPUT_{label}_INTACT', fp['hash_ok'] and (fp['files_ok'] or not deep), fp, rule='Hash manifest và sha256 từng tệp')
dman = FP['DATA']['manifest']
checks.require('INPUT_LINEAGE', FP['STORE21']['manifest'].get('input_data_manifest_sha256') == DATA_HASH,
               {'store21_data': FP['STORE21']['manifest'].get('input_data_manifest_sha256')}, rule='STORE21 dựng từ đúng DATA này')
checks.require('INPUT_FIXTURE_MATCH', bool(dman.get('fixture')) == bool(FIXTURE), {'data_fixture': dman.get('fixture'), 'notebook_fixture': FIXTURE},
               rule='Lượt thật không được dùng DATA FIXTURE')

# price file (no manifest): found by name, verified against the NB17 audit in section 1
tf_hits = [Path(CONFIG['tariff_file'])] if CONFIG['tariff_file'] else sorted([*IR.rglob('Tariffs.xlsx'), *IR.rglob('Tariffs.csv')],
                                                                              key=lambda h: (h.suffix.lower() != '.xlsx', len(str(h)), str(h)))
checks.require('INPUT_TARIFF_FOUND', len(tf_hits) >= 1, {'chosen': str(tf_hits[0]) if tf_hits else None, 'others': [str(h) for h in tf_hits[1:]]},
               rule='Tệp Tariffs.xlsx của dataset lcl-tariffs-2013 (FIXTURE: Tariffs.csv)')
TF_PATH = tf_hits[0]
TF_SHA = sha256_file(TF_PATH)
tf_raw = pd.read_excel(TF_PATH) if TF_PATH.suffix.lower() in ('.xlsx', '.xls') else pd.read_csv(TF_PATH)
INPUTS = {k: {kk: vv for kk, vv in v.items() if kk != 'manifest'} for k, v in FP.items()}
INPUTS.update({'tariff': {'path': str(TF_PATH), 'sha256': TF_SHA, 'rows': int(len(tf_raw))}, 'protocol': PROTO, 'harness_sha256': CONFIG['harness_sha256'],
               'common_sha256': CONFIG['common_sha256'], 'resume_root': CONFIG['resume_root'] or None, 'fixture': FIXTURE})
(out / 'inputs.json').write_text(json.dumps(jsonable(INPUTS), ensure_ascii=False, indent=2), encoding='utf-8')

spark = (SparkSession.builder.master(CONFIG['spark_master']).appName('NB37_dtou_price')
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
AGG = dims[dims['level'] <= 3].reset_index(drop=True)
figure_style(plt)
VCOL = {'base': '#59636e', 'P1': '#2a78d6', 'P2': '#eb6834'}
'''))

# ---------------------------------------------------------------- 1. price table
CELLS.append(md(r'''
## 1. Bảng giá theo khe, ánh xạ đổi giờ, mức tiếp xúc và ngày sự kiện

- Tệp giá được kiểm khớp NB17 (`TARIFF_MATCHES_NB17`).
- Với mỗi khe có nhãn cuối `ds`: giờ bắt đầu địa phương `local = Europe/London(ds − 30 phút)`, mức giá là dòng `TariffDateTime = local`; ngoài khoảng của tệp thì mức 0 (không có tín hiệu).
- Thời điểm công bố của giá ngày L: 08:00 giờ London ngày L−1, đổi sang UTC. Giá của khe **biết được tại origin** của khe mục tiêu khi thời điểm công bố ≤ origin; ngoài khoảng của tệp thì luôn biết (mức 0).
- `price_t` = mức của khe mục tiêu nếu đã biết, NaN nếu chưa; `price_lead3h`, `price_lag3h` = trung bình mức của 6 khe sau, trước (chỉ các khe đã biết; NaN nếu không khe nào biết). Cả ba nhân `tou_share` ở mục 3.
- **Ngày sự kiện:** origin có ít nhất một khe mục tiêu High hoặc Low đã biết. Danh sách được ghi ra đĩa ở đây, trước mọi bước chấm.
'''))

CELLS.append(code(r'''
TZ = CONFIG['tariff_tz']
CODE = CONFIG['price_code']
TCOL, LCOL = 'TariffDateTime', 'Tariff'
checks.require('TARIFF_COLUMNS', {TCOL, LCOL} <= set(map(str, tf_raw.columns)), [str(c) for c in tf_raw.columns], rule='Cột TariffDateTime và Tariff như NB17')
tf = (pd.DataFrame({'local': pd.to_datetime(tf_raw[TCOL]), 'name': tf_raw[LCOL].astype(str).str.strip().str.capitalize()})
      .sort_values('local').reset_index(drop=True))
is_hi = tf['name'].eq('High')
tprof = {'rows': int(len(tf)), 'first': str(tf['local'].min()), 'last': str(tf['local'].max()),
         'steps_minutes': sorted({int(s // pd.Timedelta(minutes=1)) for s in tf['local'].diff().dropna()}),
         'duplicates': int(tf['local'].duplicated().sum()), 'levels': {k: int(v) for k, v in tf['name'].value_counts().items()},
         'high_onsets': int((is_hi & ~is_hi.shift(1, fill_value=False)).sum()), 'sha256': TF_SHA, 'path': str(TF_PATH)}
checks.require('TARIFF_MATCHES_NB17', tprof['rows'] == CONFIG['tariff_rows'] and tprof['first'] == CONFIG['tariff_first'] and tprof['last'] == CONFIG['tariff_last']
               and tprof['steps_minutes'] == [30] and tprof['duplicates'] == 0 and tprof['levels'] == CONFIG['tariff_levels']
               and tprof['high_onsets'] == CONFIG['tariff_high_onsets'], tprof,
               rule='17.520 nửa giờ 2013, bước 30 phút, Normal 15.072 / Low 1.660 / High 788, 69 mốc bắt đầu High (NB17)')
code_of = tf.set_index('local')['name'].map(CODE)
F_LO, F_HI = tf['local'].min(), tf['local'].max()

K = CONFIG['p2_window_slots']
G_LO = min(pd.Timestamp(CONFIG['train_start']) - pd.Timedelta(days=9), F_LO.normalize() - pd.Timedelta(days=1))
grid = pd.date_range(G_LO - pd.Timedelta(minutes=30 * K), LAST + pd.Timedelta(minutes=30 * K), freq='30min')
local = (grid - pd.Timedelta(minutes=30)).tz_localize('UTC').tz_convert(TZ).tz_localize(None)
lv = pd.Series(local).map(code_of).to_numpy(dtype=float)
in_span = np.asarray((local >= F_LO) & (local <= F_HI))
level = np.where(in_span, lv, 0.0)
origin_of = (grid - pd.Timedelta(minutes=30)).floor('D')
ann_local = pd.DatetimeIndex(local.normalize() - pd.Timedelta(days=CONFIG['announce_days_before']) + pd.Timedelta(hours=CONFIG['announce_hour_local']))
ann = ann_local.tz_localize(TZ).tz_convert('UTC').tz_localize(None)

# TARIFF_DST_MAPPING: rows of the file inside the grid's span that no slot reaches, and rows two slots share
span_rows = tf[(tf['local'] >= local.min()) & (tf['local'] <= local.max())]
hit = pd.Series(local[in_span]).value_counts()
unused = sorted(str(t) for t in set(span_rows['local']) - set(hit.index))
shared = sorted(str(t) for t in hit[hit > 1].index)
lz = pd.DatetimeIndex(span_rows['local'])
nonexist = sorted(str(t) for t in lz[lz.tz_localize(TZ, ambiguous=np.ones(len(lz), bool), nonexistent='NaT').isna()])
ambig = sorted(str(t) for t in lz[lz.tz_localize(TZ, ambiguous='NaT', nonexistent='shift_forward').isna()])
exp_unused = [t for t in CONFIG['tariff_dst_unmapped'] if local.min() <= pd.Timestamp(t) <= local.max()]
exp_shared = [t for t in CONFIG['tariff_dst_shared'] if local.min() <= pd.Timestamp(t) <= local.max()]
dst = {'unused_rows': unused, 'shared_rows': shared, 'shared_counts': [int(hit[pd.Timestamp(t)]) for t in shared],
       'unmapped_slots_in_span': int(np.isnan(lv[in_span]).sum()), 'nonexistent_by_tz_rules': nonexist, 'ambiguous_by_tz_rules': ambig}
checks.require('TARIFF_DST_MAPPING', unused == exp_unused == nonexist and shared == exp_shared == ambig and all(c == 2 for c in dst['shared_counts'])
               and dst['unmapped_slots_in_span'] == 0, dst,
               rule='Đúng 2 dòng không ứng với khe nào (31/03/2013 01:00, 01:30), đúng 2 cặp khe dùng chung một dòng (27/10/2013); mọi khe khác ứng với đúng một dòng')

N = len(grid)
O_ = origin_of.to_numpy()
A_ = ann.to_numpy()


def known_level(shift):
    """Level of the slot at position i + shift, judged at the origin of slot i; NaN when its price is not yet announced."""
    idx = np.arange(N) + shift
    ok = (idx >= 0) & (idx < N)
    idx = np.clip(idx, 0, N - 1)
    kn = ok & (~in_span[idx] | (A_[idx] <= O_))
    return np.where(kn, level[idx], np.nan)


with warnings.catch_warnings():
    warnings.simplefilter('ignore', category=RuntimeWarning)   # mean of an all-NaN window is NaN by design
    PT = pd.DataFrame({'ds': grid, 'origin': origin_of, 'local': local, 'level': level, 'in_span': in_span, 'ann_utc': ann,
                       'price_t_raw': known_level(0),
                       'price_lead3h_raw': np.nanmean(np.vstack([known_level(k) for k in range(1, K + 1)]), axis=0),
                       'price_lag3h_raw': np.nanmean(np.vstack([known_level(-k) for k in range(1, K + 1)]), axis=0)})
PT['known'] = PT['price_t_raw'].notna()
PT = PT[(PT['ds'] > G_LO) & (PT['ds'] <= LAST)].reset_index(drop=True)
checks.require('PRICE_ONLY_IN_FILE_SPAN', bool(((PT['price_t_raw'].fillna(0) != 0) <= PT['in_span']).all()),
               {'nonzero_outside_span': int(((PT['price_t_raw'].fillna(0) != 0) & ~PT['in_span']).sum())}, rule='Mức giá khác 0 chỉ ở khe có giờ địa phương trong năm của tệp giá')

# exposure of each L0-L3 series to the ToU price
tou = hh.assign(t=(hh['tariff'] == 'ToU').astype(float))
share = {'Total': float(tou['t'].mean())}
for col in ('l1_id', 'l2_id', 'l3_id'):
    share.update(tou.groupby(col)['t'].mean().to_dict())
SHARE = AGG[['unique_id', 'level', 'tariff']].assign(tou_share=lambda d: d['unique_id'].map(share))
upper = SHARE[SHARE['level'] >= 1]
TOU_FEEDERS = sorted(SHARE.loc[(SHARE['level'] == 3) & (SHARE['tou_share'] == 1), 'unique_id'])
checks.require('TOU_SHARE', SHARE['tou_share'].notna().all() and set(upper['tou_share']) <= {0.0, 1.0} and ((upper['tou_share'] == 1) == (upper['tariff'] == 'ToU')).all()
               and len(TOU_FEEDERS) == CONFIG['expected_tou_feeders'],
               {'Total': share['Total'], 'tou_series_L1_L3': int((upper['tou_share'] == 1).sum()), 'tou_feeders': len(TOU_FEEDERS)},
               rule='Chuỗi ToU: 1; chuỗi Std: 0; toàn hệ thống: tỷ lệ hộ ToU; 19 lộ ToU')
GROUP = SHARE.set_index('unique_id').apply(lambda r: 'Total' if r['level'] == 0 else ('ToU' if r['tou_share'] == 1 else 'Std'), axis=1)

# event days: decided from the price file only, written before any scoring
on_cal = PT[PT['origin'].isin(cal['origin'])]
ev = on_cal.groupby('origin').agg(n_high=('price_t_raw', lambda s: int((s == 1).sum())), n_low=('price_t_raw', lambda s: int((s == -1).sum())),
                                  n_unknown=('price_t_raw', lambda s: int(s.isna().sum())), n_slots=('price_t_raw', 'size')).reset_index()
EVENTS = cal[['origin', 'window']].merge(ev, on='origin', how='left')
EVENTS['is_event'] = (EVENTS['n_high'] + EVENTS['n_low']) > 0
EVENTS.to_csv(out / 'tables' / 'NB37_event_days.csv', index=False)
EVENTS_SHA, EVENTS_T = sha256_file(out / 'tables' / 'NB37_event_days.csv'), time.time()
N_EVENT = EVENTS.groupby('window')['is_event'].sum().astype(int).to_dict()
checks.add('EVENT_TABLE', bool((EVENTS['n_slots'] == DA_H).all()), {'event_days': N_EVENT, 'origins': EVENTS['window'].value_counts().to_dict(),
                                                                   'sha256': EVENTS_SHA}, rule='48 khe cho mỗi origin; danh sách ngày sự kiện ghi trước khi chấm')
print('Ngày sự kiện:', N_EVENT)

# profile of the price file: per local month of its year, plus the windows
yr = tf.assign(month=tf['local'].dt.strftime('%Y-%m'), day=tf['local'].dt.normalize(), onset=is_hi & ~is_hi.shift(1, fill_value=False))
prof = yr.groupby('month').agg(high_slots=('name', lambda s: int((s == 'High').sum())), low_slots=('name', lambda s: int((s == 'Low').sum())),
                               high_onsets=('onset', 'sum')).reset_index()
prof['days_with_signal'] = yr[yr['name'] != 'Normal'].groupby('month')['day'].nunique().reindex(prof['month']).fillna(0).astype(int).to_numpy()
prof = pd.concat([prof, pd.DataFrame([{'month': f'cửa sổ {w}', 'days_with_signal': int(N_EVENT.get(w, 0))} for w in ('SEL', 'EVAL')])], ignore_index=True)
prof.to_csv(out / 'tables' / 'NB37_tariff_profile.csv', index=False)
display(prof)
'''))

# ---------------------------------------------------------------- 2. alignment
CELLS.append(md(r'''
## 2. `TARIFF_ALIGNMENT`: ánh xạ giờ có khớp phản ứng của tải không?

Chỉ dùng dữ liệu có `ds` ≤ 01/09/2013 (không chạm SEL, EVAL). Với mỗi mốc bắt đầu High (khe High mà khe UTC trước đó không High), r(k) = tải chuẩn hóa của Total/ToU − tải chuẩn hóa của Total/Std tại bước k so với mốc (tải chia `norm` của chuỗi). Nếu ánh xạ đúng, bước giảm mạnh nhất của trung bình r(k) − r(k−1), k ∈ {−1, 0, 1, 2}, là k = 0 ở cả mùa BST và mùa GMT.
'''))

CELLS.append(code(r'''
A_END = pd.Timestamp(CONFIG['alignment_end'])
l1 = (series.filter(F.col('unique_id').isin(['Total/ToU', 'Total/Std']) & (F.col('ds') <= ntz(A_END)))
      .select('unique_id', 'ds', 'y').toPandas())
norm_of = static.set_index('unique_id')['norm']
l1['ds'] = pd.to_datetime(l1['ds']).astype('datetime64[ns]')
wide = l1.pivot_table(index='ds', columns='unique_id', values='y')
r_ = wide['Total/ToU'] / float(norm_of['Total/ToU']) - wide['Total/Std'] / float(norm_of['Total/Std'])
pts = PT.sort_values('ds').reset_index(drop=True)
hi_ = pts['level'].eq(1)
ons = pts[hi_ & ~hi_.shift(1, fill_value=False) & (pts['ds'] <= A_END)].copy()
ons['season'] = np.where(((ons['local'] - (ons['ds'] - pd.Timedelta(minutes=30))) / pd.Timedelta(hours=1)).round() == 1, 'BST', 'GMT')
arows = []
for s_ in ('BST', 'GMT'):
    o_ = ons.loc[ons['season'] == s_, 'ds']
    for k_ in range(-2, 3):
        v_ = r_.reindex(o_ + pd.Timedelta(minutes=30 * k_)).to_numpy(dtype=float)
        arows.append({'season': s_, 'k': k_, 'onsets': int(len(o_)), 'mean_r': float(np.nanmean(v_)) if np.isfinite(v_).any() else np.nan,
                      'n': int(np.isfinite(v_).sum())})
al = pd.DataFrame(arows)
al['drop_from_previous'] = al.groupby('season')['mean_r'].diff()
al.to_csv(out / 'tables' / 'NB37_alignment.csv', index=False)
display(al.round(4))
ares = {}
for s_, g_ in al.groupby('season'):
    d_ = g_.set_index('k')['drop_from_previous'].reindex(CONFIG['alignment_steps'])
    ares[s_] = {'onsets': int(g_['onsets'].iloc[0]), 'steepest_drop_k': int(d_.idxmin()) if d_.notna().any() else None,
                'drops': {int(k): (None if pd.isna(v) else round(float(v), 5)) for k, v in d_.items()}}
checks.require('TARIFF_ALIGNMENT', all(ares.get(s_, {}).get('onsets', 0) >= CONFIG['alignment_min_onsets'] and ares[s_]['steepest_drop_k'] == 0
                                       for s_ in ('BST', 'GMT')), ares,
               rule='Dữ liệu ds ≤ 01/09/2013; bước giảm mạnh nhất của r(k) − r(k−1), k ∈ {−1,0,1,2}, là k = 0 ở cả BST và GMT (mỗi mùa ≥ 5 mốc)')
'''))

# ---------------------------------------------------------------- 3. features
CELLS.append(md(r'''
## 3. Bảng đặc trưng: `dayahead_features` của harness (L0–L3) + cột giá

Bảng được dựng từ 01/07/2012 tới cuối EVAL như J7 của NB21, chỉ cho 100 chuỗi L0–L3, rồi nối cột giá theo `ds` và nhân `tou_share` (chuỗi có `tou_share = 0`: cột giá bằng 0).

**Kiểm tra:** `SAME_FEATURES`, `FEATURE_ROWS`, `PRICE_JOIN_COMPLETE`, `FEATURES_MATCH_REFERENCE`, `PRICE_NO_FUTURE` (50 bộ chuỗi ToU × origin, dựng lại độc lập từ tệp giá), `PRICE_ZERO_STD`, `PRICE_NONZERO_ONLY_2013`.
'''))

CELLS.append(code(r'''
PCOLS = list(CONFIG['p1_columns']) + list(CONFIG['p2_extra_columns'])
FEATURES = {'base': list(GBM_FEATURES), 'P1': list(GBM_FEATURES) + list(CONFIG['p1_columns']), 'P2': list(GBM_FEATURES) + PCOLS}
checks.require('SAME_FEATURES', len(GBM_FEATURES) == 23 and FEATURES['P1'][:23] == list(GBM_FEATURES) and FEATURES['P2'][:24] == FEATURES['P1'],
               {k: len(v) for k, v in FEATURES.items()}, rule='23 đặc trưng NB21, rồi price_t (P1), rồi price_lead3h, price_lag3h (P2)')
pt_pdf = PT[['ds'] + [c + '_raw' for c in PCOLS]].assign(ds=PT['ds'].dt.strftime('%Y-%m-%d %H:%M:%S'), _pt=1)
pt_sdf = F.broadcast(spark.createDataFrame(pt_pdf.astype({c + '_raw': 'float64' for c in PCOLS})).withColumn('ds', F.col('ds').cast('timestamp_ntz')))
sh_sdf = F.broadcast(spark.createDataFrame(SHARE[['unique_id', 'tou_share']]))
feat_path = scratch / 'features'
fdf = (dayahead_features(spark, series.filter(F.col('level') <= 3), static, CONFIG['train_start'], LAST, CONFIG['input_min_present_share'])
       .join(pt_sdf, 'ds', 'left').join(sh_sdf, 'unique_id', 'left'))
fdf = fdf.withColumns({c: F.when(F.col('tou_share') == 0, F.lit(0.0)).otherwise(F.col(c + '_raw') * F.col('tou_share')).cast('float') for c in PCOLS})
fdf = fdf.drop(*[c + '_raw' for c in PCOLS])
stage('features', lambda: fdf.repartition(CONFIG['feature_files'], 'unique_id').write.mode('overwrite').option('compression', 'zstd').parquet(str(feat_path)))
feat = spark.read.parquet(str(feat_path))
n_slots = int((LAST - pd.Timestamp(CONFIG['train_start'])) / pd.Timedelta(minutes=30))
fa = feat.agg(F.count('*').alias('rows'), F.countDistinct('unique_id').alias('series'), F.sum(F.col('_pt').isNull().cast('long')).alias('no_price_row'),
              F.sum(F.col('tou_share').isNull().cast('long')).alias('no_share'),
              F.sum((F.col('label').isNull() != F.col('y').isNull()).cast('long')).alias('label_mismatch')).first().asDict()
print(fa)
checks.require('FEATURE_ROWS', fa['rows'] == len(AGG) * n_slots and fa['series'] == len(AGG) and fa['label_mismatch'] == 0, {**fa, 'expected': len(AGG) * n_slots})
checks.require('PRICE_JOIN_COMPLETE', fa['no_price_row'] == 0 and fa['no_share'] == 0, fa, rule='Mọi dòng nối được một dòng của bảng giá theo ds và có tou_share')

ref_ids = ['Total', sorted(AGG.loc[AGG['level'] == 2, 'unique_id'])[0], TOU_FEEDERS[0]]
ref_origins = [pd.Timestamp(o) for o in CONFIG['reference_origins']]
hist = (series.filter(F.col('unique_id').isin(ref_ids) & (F.col('ds') > ntz(min(ref_origins) - pd.Timedelta(days=9))) & (F.col('ds') <= ntz(max(ref_origins))))
        .select('unique_id', 'ds', 'y', 'n_meters', 'n_expected', 'is_masked', 'is_complete').toPandas())
got = (feat.filter(F.col('unique_id').isin(ref_ids) & F.col('origin').cast('string').isin([o.strftime('%Y-%m-%d %H:%M:%S') for o in ref_origins]))
       .select('unique_id', 'origin', 'ds', *DATA_FEATURES).toPandas())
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

# PRICE_NO_FUTURE: rebuild the price columns of 50 (ToU series, origin) pairs straight from the price file
rng = np.random.default_rng(CONFIG['seed'])
tou_ids = np.sort(SHARE.loc[SHARE['tou_share'] > 0, 'unique_id'].to_numpy())
all_o = pd.date_range(pd.Timestamp(CONFIG['train_start']).normalize(), LAST - pd.Timedelta(days=1), freq='D')
pairs = pd.DataFrame({'unique_id': rng.choice(tou_ids, CONFIG['check_nofuture_pairs']), 'origin': rng.choice(all_o, CONFIG['check_nofuture_pairs'])})
psdf = F.broadcast(spark.createDataFrame(pairs.assign(origin=pairs['origin'].dt.strftime('%Y-%m-%d %H:%M:%S')))
                   .withColumn('origin', F.col('origin').cast('timestamp_ntz')))
fr = feat.join(psdf, ['unique_id', 'origin']).select('unique_id', 'origin', 'ds', *PCOLS).toPandas()
shr = SHARE.set_index('unique_id')['tou_share']


def slot_price(ds_slot, origin):
    """(level or NaN if not yet announced at origin, announcement time) for the slot ending at ds_slot, from the price file alone."""
    loc_ = (pd.Timestamp(ds_slot) - pd.Timedelta(minutes=30)).tz_localize('UTC').tz_convert(TZ).tz_localize(None)
    if not (F_LO <= loc_ <= F_HI):
        return 0.0, None
    a_ = (loc_.normalize() - pd.Timedelta(days=1) + pd.Timedelta(hours=8)).tz_localize(TZ).tz_convert('UTC').tz_localize(None)
    return (float(code_of[loc_]) if a_ <= origin else np.nan), a_


bad_nf, late = [], 0
for row in fr.itertuples():
    s_ = float(shr[row.unique_id])
    p0, a0 = slot_price(row.ds, row.origin)
    late += int(a0 is not None and a0 > row.origin and not np.isnan(row.price_t))
    win = lambda ks: [slot_price(row.ds + pd.Timedelta(minutes=30 * k), row.origin)[0] for k in ks]
    lead, lag = win(range(1, K + 1)), win(range(-1, -K - 1, -1))
    expect = {'price_t': p0 * s_, 'price_lead3h': (np.nanmean(lead) if not np.all(np.isnan(lead)) else np.nan) * s_,
              'price_lag3h': (np.nanmean(lag) if not np.all(np.isnan(lag)) else np.nan) * s_}
    for c in PCOLS:
        if not np.isclose(float(getattr(row, c)), expect[c], rtol=1e-6, atol=1e-6, equal_nan=True):
            bad_nf.append({'unique_id': row.unique_id, 'origin': str(row.origin), 'ds': str(row.ds), 'col': c, 'got': float(getattr(row, c)), 'expected': expect[c]})
checks.require('PRICE_NO_FUTURE', len(fr) == CONFIG['check_nofuture_pairs'] * DA_H and not bad_nf and late == 0,
               {'rows': len(fr), 'mismatch': bad_nf[:5], 'n_mismatch': len(bad_nf), 'price_used_before_announcement': late,
                'nan_price_t_rows': int(fr['price_t'].isna().sum())},
               rule='50 bộ (chuỗi ToU, origin): cột giá dựng lại từ tệp giá chỉ với giá đã công bố ≤ origin; không giá trị nào dùng giá chưa công bố')
z = feat.filter(F.col('tou_share') == 0).agg(F.count('*').alias('rows'),
                                              *[F.sum((F.col(c).isNull() | (F.col(c) != 0)).cast('long')).alias(c) for c in PCOLS]).first().asDict()
checks.require('PRICE_ZERO_STD', all(z[c] == 0 for c in PCOLS), z, rule='Chuỗi có tou_share = 0: mọi cột giá bằng 0 ở mọi dòng')
# local start time as text inside Spark: collecting a timestamp would apply the driver's own time zone
lt = F.date_format(F.from_utc_timestamp((F.col('ds') - F.expr('INTERVAL 30 MINUTES')).cast('timestamp'), TZ), 'yyyy-MM-dd HH:mm:ss')
yr_ok = {}
for c in PCOLS:
    rng_ = feat.filter(F.col(c).isNotNull() & (F.col(c) != 0)).agg(F.min(lt).alias('lo'), F.max(lt).alias('hi')).first().asDict()
    yr_ok[c] = {k: str(v) for k, v in rng_.items()}
    pad = pd.Timedelta(0) if c == 'price_t' else pd.Timedelta(minutes=30 * K)
    yr_ok[c]['ok'] = rng_['lo'] is None or (pd.Timestamp(rng_['lo']) >= F_LO - pad and pd.Timestamp(rng_['hi']) <= F_HI + pad)
checks.require('PRICE_NONZERO_ONLY_2013', all(v['ok'] for v in yr_ok.values()), yr_ok,
               rule='price_t khác 0 chỉ ở khe có giờ địa phương trong năm 2013; cột cửa sổ 3 giờ chỉ trong vòng 3 giờ quanh năm 2013 (CACH_HIEU điểm 4)')
'''))

# ---------------------------------------------------------------- 4. fits
CELLS.append(md(r'''
## 4. Sáu lần fit: (gốc, P1, P2) × (SEL, EVAL)

Công thức `GBM_agg` của NB21: dòng L0–L3, 100%, trọng số `weight`, `reg:absoluteerror`, siêu tham số D11b, `random_state = 20131101`; `fit_any` là SparkXGB 4 worker (2 lần thử), rồi dự phòng XGBoost một máy. Sau mỗi lần fit, notebook dự báo cửa sổ của lượt đó và chấm bằng `scored_rows` / `aggregate_eval` của harness: tổng theo (chuỗi, origin), và riêng các khe High, Low, Normal của ngày sự kiện.
'''))

CELLS.append(code(r'''
OOM_SHIELD_LOG, FITS = [], []
KEEP = ['unique_id', 'level', 'origin', 'ds', 'h', 'norm']
NAME = {v: 'GBM_agg' + ('' if v == 'base' else '+' + v) for v in CONFIG['variants']}
END = {'sel': CONFIG['selection_train_end'], 'eval': CONFIG['evaluation_train_end']}
WIN = {'sel': 'SEL', 'eval': 'EVAL'}
CLS = PT[PT['known'] & PT['origin'].isin(EVENTS.loc[EVENTS['is_event'], 'origin'])][['ds', 'price_t_raw']].copy()
CLS['slot_class'] = CLS['price_t_raw'].map({1.0: 'High', 0.0: 'Normal', -1.0: 'Low'})
cls_sdf = F.broadcast(spark.createDataFrame(CLS[['ds', 'slot_class']].assign(ds=CLS['ds'].dt.strftime('%Y-%m-%d %H:%M:%S')))
                      .withColumn('ds', F.col('ds').cast('timestamp_ntz')))
SCORE_T = {}


def train_rows(end, features):
    return assemble(feat.filter((F.col('ds') <= ntz(end)) & F.col('label').isNotNull()), features)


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


def predict(model, window, name, features, path):
    o = cal.loc[cal['window'] == window, 'origin']
    rows = feat.filter((F.col('ds') > ntz(o.min())) & (F.col('ds') <= ntz(o.max() + pd.Timedelta(days=1))))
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
    """Sufficient sums per (series, origin), h_bucket 'all': every slot, and the High / Low / Normal slots of event days."""
    SCORE_T.setdefault('first', time.time())
    S = ['n', 'n_missing_fc', 'sae', 'sse', 'say', 'sy']
    parts = []
    for cls_name in ('all', 'High', 'Low', 'Normal'):
        f_ = fc if cls_name == 'all' else fc.join(cls_sdf.filter(F.col('slot_class') == cls_name).select('ds'), 'ds')
        ev_ = aggregate_eval(spark, scored_rows(f_, series, cal, cal_s, [window]), f'{view}_{cls_name}').filter(F.col('h_bucket') == 'all')
        parts.append(ev_.select('unique_id', F.col('level').cast('int').alias('level'), 'window', 'origin', *S).toPandas().assign(slot_class=cls_name))
    res = pd.concat(parts, ignore_index=True)
    res['model'] = name
    return res


def price_gain(model, features):
    try:
        gain = model.get_booster().get_score(importance_type='gain')
    except Exception:
        return np.nan
    tot = sum(gain.values()) or 1.0
    return float(sum(v for k, v in gain.items() if (features[int(k[1:])] if k.startswith('f') and k[1:].isdigit() else k) in set(PCOLS)) / tot)


def run_fit(v, tag):
    key = f'agg_{v}_{tag}'
    name, features = NAME[v], FEATURES[v]
    df = train_rows(END[tag], features)
    model, path, train_s, errors = fit_any(df, key, dict(CONFIG['xgb_params']), True, features)
    span = df.agg(F.count('*').alias('rows'), F.max('ds').alias('max_ds')).first().asDict()
    rec = {'key': key, 'variant': v, 'tag': tag, 'model': name, 'status': 'ok' if model is not None else 'failed', 'train_path': path,
           'train_seconds': round(train_s, 2), 'n_rows': int(span['rows']), 'train_max_ds': str(span['max_ds']), 'n_features': len(features),
           'objective': CONFIG['xgb_params']['objective'], 'errors': errors}
    if model is None:
        return rec, None
    rec['price_gain_share'] = price_gain(model, features)
    t1 = time.perf_counter()
    fc = predict(model, WIN[tag], name, features, scratch / f'fc_{key}')
    rec['predict_seconds'] = round(time.perf_counter() - t1, 2)
    fstat = fc.agg(F.count('*').alias('rows'), F.sum(F.col('yhat').isNull().cast('int')).alias('null'), F.min('origin').alias('o0'),
                   F.max('origin').alias('o1')).first().asDict()
    rec.update({'fc_rows': int(fstat['rows']), 'fc_null': int(fstat['null']), 'fc_origin_min': str(fstat['o0']), 'fc_origin_max': str(fstat['o1']),
                'fc_rows_expected': len(AGG) * int((cal['window'] == WIN[tag]).sum()) * DA_H})
    fc.filter(F.col('unique_id') == 'Total/ToU').select('origin', 'ds', 'yhat').toPandas().to_parquet(out / 'stages' / f'{key}_tou.parquet', index=False)
    sums = score(fc, name, WIN[tag], 'ev_' + key)
    rec['score_seconds'] = round(time.perf_counter() - t1 - rec['predict_seconds'], 2)
    shutil.rmtree(scratch / f'fc_{key}', ignore_errors=True)
    shutil.rmtree(scratch / f'train_{key}', ignore_errors=True)
    return rec, sums


PLAN = [(v, t) for v in CONFIG['variants'] for t in ('sel', 'eval')]
SUMS, MARKER_SHA = [], {}
for v, tag in PLAN:
    key = f'agg_{v}_{tag}'
    marker = out / 'stages' / f'{key}.json'
    if marker.exists():
        saved = json.loads(marker.read_text(encoding='utf-8'))
        FITS.append({**saved['fit'], 'resumed_from': saved['run_id']})
        STAGE_LOG.append({**saved['timing'], 'resumed_from': saved['run_id']})
        SUMS.append(pd.read_parquet(out / 'stages' / f'{key}_sums.parquet'))
        MARKER_SHA[key] = saved.get('event_days_sha256')
        print(f'[{key}] đã xong ở lượt {saved["run_id"]}: dùng lại')
        continue
    t0, s0 = time.perf_counter(), utc_now()
    rec, sums = run_fit(v, tag)
    timing = {'job': key, 'start_utc': s0, 'end_utc': utc_now(), 'wall_s': round(time.perf_counter() - t0, 2)}
    FITS.append({**rec, 'resumed_from': None})
    STAGE_LOG.append({**timing, 'resumed_from': None})
    if sums is not None:
        sums.to_parquet(out / 'stages' / f'{key}_sums.parquet', index=False)
        SUMS.append(sums)
        MARKER_SHA[key] = EVENTS_SHA
        marker.write_text(json.dumps(jsonable({'run_id': run_id, 'fit': rec, 'timing': timing, 'event_days_sha256': EVENTS_SHA}),
                                     ensure_ascii=False, indent=1), encoding='utf-8')
    print({k: rec.get(k) for k in ('key', 'status', 'train_path', 'n_rows', 'train_seconds', 'price_gain_share')})
fits = pd.DataFrame(FITS)
display(fits[[c for c in ['key', 'status', 'train_path', 'n_rows', 'n_features', 'train_seconds', 'predict_seconds', 'price_gain_share', 'resumed_from']
              if c in fits]])
ok_fits = fits[fits['status'] == 'ok']
checks.require('ALL_FITS_DONE', len(ok_fits) == len(PLAN), fits['status'].value_counts().to_dict(), rule='Đủ 6 lần fit (gốc, P1, P2 × SEL, EVAL)')
fc_bad = ok_fits[(ok_fits['fc_rows'] != ok_fits['fc_rows_expected']) | (ok_fits['fc_null'] > 0)]
checks.require('FORECASTS_COMPLETE', fc_bad.empty, {'bad': fc_bad[['key', 'fc_rows', 'fc_rows_expected', 'fc_null']].to_dict('records')},
               rule='Mỗi mô hình có dự báo cho mọi chuỗi L0–L3 × origin × 48 bước của cửa sổ của nó')
leak = ok_fits[pd.to_datetime(ok_fits['train_max_ds']) > ok_fits['tag'].map(lambda t: pd.Timestamp(END[t]))]
checks.require('NO_SCORE_WINDOW_IN_TRAIN', leak.empty, {'train_max_ds': dict(zip(ok_fits['key'], ok_fits['train_max_ds']))},
               rule='Dòng train có ds ≤ mốc train của lượt (01/09/2013 cho SEL, 01/11/2013 cho EVAL)')
checks.require('EVENT_DAYS_BEFORE_SCORING', all(s == EVENTS_SHA for s in MARKER_SHA.values()) and len(MARKER_SHA) == len(PLAN)
               and ('first' not in SCORE_T or EVENTS_T < SCORE_T['first']),
               {'event_days_sha256': EVENTS_SHA, 'markers': MARKER_SHA, 'written_before_first_score_s': (SCORE_T['first'] - EVENTS_T) if 'first' in SCORE_T else None},
               rule='Danh sách ngày sự kiện ghi ra đĩa trước lần chấm đầu tiên; mọi lần chấm (kể cả lượt dùng lại) dùng đúng danh sách đó')
'''))

# ---------------------------------------------------------------- 5. evaluation
CELLS.append(md(r'''
## 5. MASE48 theo cấp, `BASE_REPRO`, và các tiêu chí E-P1, E-P2, E-P3

- MASE48 của chuỗi trên một tập origin = (Σsae/Σn)/s48 (chỉ chuỗi `mase_eligible`); của cấp/nhóm là trung bình đều; nMAE = Σsae/Σsay.
- Tầng ngày: mọi ngày, ngày sự kiện, ngày không sự kiện. Nhóm chuỗi: Total (L0), ToU, Std.
- **E-P1:** 19 lộ ToU, ngày sự kiện, ΔMASE48 = biến thể − gốc; kiểm định dấu, bootstrap theo lộ (B = 2.000), Holm trên (P1, P2) trong mỗi cửa sổ.
- **E-P2:** Total/ToU, ngày sự kiện; ΔMASE48 (%) và bootstrap theo ngày.
- **E-P3:** L0 và các chuỗi Std trên mọi ngày; các chuỗi ToU trên ngày không sự kiện. Chỉ báo.
'''))

CELLS.append(code(r'''
allsums = pd.concat(SUMS, ignore_index=True)
allsums['origin'] = pd.to_datetime(allsums['origin']).astype('datetime64[ns]')
allsums['variant'] = allsums['model'].map({n: v for v, n in NAME.items()})
checks.require('SCORED_ORIGINS_IN_CALENDAR', bool(allsums['origin'].isin(EVENTS['origin']).all() and allsums['variant'].notna().all()),
               {'rows': len(allsums), 'origins_not_in_calendar': int((~allsums['origin'].isin(EVENTS['origin'])).sum())},
               rule='Mọi dòng đã chấm thuộc một origin của lịch (và có cờ ngày sự kiện)')
allsums['is_event'] = allsums['origin'].map(EVENTS.set_index('origin')['is_event']).fillna(False).astype(bool)
allsums['group'] = allsums['unique_id'].map(GROUP)
s48 = dims.set_index('unique_id')[['s48_mae', 'mase_eligible']]


def per_series(frame):
    p = frame.groupby(['variant', 'window', 'level', 'group', 'unique_id'])[['n', 'sae', 'say']].sum().reset_index().join(s48, on='unique_id')
    p['mase48'] = ((p['sae'] / p['n'].where(p['n'] > 0)) / p['s48_mae']).where(p['mase_eligible'].fillna(False).astype(bool))
    return p


A_ = allsums[allsums['slot_class'] == 'all']
PER = pd.concat([per_series(f_).assign(stratum=s_) for s_, f_ in (('all', A_), ('event', A_[A_['is_event']]), ('non_event', A_[~A_['is_event']]))
                 if len(f_)], ignore_index=True)


def level_table(per, by):
    t_ = per.groupby(by).agg(MASE48=('mase48', 'mean'), sae=('sae', 'sum'), say=('say', 'sum'), n_series=('unique_id', 'size'),
                             n_series_mase=('mase48', 'count')).reset_index().assign(nMAE=lambda d: d['sae'] / d['say'])
    keys = [c for c in by if c != 'variant']
    b_ = t_[t_['variant'] == 'base'][keys + ['MASE48', 'nMAE']].rename(columns={'MASE48': 'MASE48_base', 'nMAE': 'nMAE_base'})
    t_ = t_.merge(b_, on=keys, how='left')
    t_['delta_mase48_pct'] = 100 * (t_['MASE48'] / t_['MASE48_base'] - 1)
    t_['delta_nmae_pct'] = 100 * (t_['nMAE'] / t_['nMAE_base'] - 1)
    return t_


lv = pd.concat([level_table(PER, ['variant', 'window', 'stratum', 'level']).assign(group='all'),
                level_table(PER, ['variant', 'window', 'stratum', 'level', 'group'])], ignore_index=True)
lv['MASE48_nb21_ref'] = [NB_REF.get(f'{w}|{l}|MASE48') if (s == 'all' and g == 'all' and v == 'base') else None
                         for w, l, s, g, v in zip(lv['window'], lv['level'], lv['stratum'], lv['group'], lv['variant'])]
lv['variant_label'] = lv['variant'].map(VLABEL)
lv = lv.sort_values(['window', 'stratum', 'group', 'level', 'variant']).reset_index(drop=True)
lv.to_csv(out / 'tables' / 'NB37_mase48_by_level.csv', index=False)
display(lv[lv['group'] != 'all'].pivot_table(index=['window', 'stratum', 'group', 'level'], columns='variant', values='delta_mase48_pct').round(2))

ga = PER[(PER['variant'] == 'base') & (PER['stratum'] == 'all') & (PER['window'] == 'SEL') & (PER['level'] == 0)]
got0 = float(ga['mase48'].iloc[0]) if len(ga) else np.nan
e21 = pd.read_parquet(store21 / 'eval_series.parquet')
e21v = e21[(e21['model'] == 'GBM_agg') & (e21['window'] == 'SEL') & (e21['h_bucket'] == 'all') & (e21['level'] == 0)]['mase48']
BASE_REPRO_OK = bool(np.isfinite(got0) and abs(got0 - CONFIG['base_repro_expected']) <= CONFIG['base_repro_tol'])
checks.add('BASE_REPRO', BASE_REPRO_OK, {'got': got0, 'expected': CONFIG['base_repro_expected'], 'abs_diff': abs(got0 - CONFIG['base_repro_expected']),
                                         'store21_value': float(e21v.iloc[0]) if len(e21v) else None,
                                         'comparisons_use': 'bản gốc chạy lại trong notebook (P9 mục 6)'},
           rule='MASE48 L0 SEL của GBM_agg chạy lại = NB21 trong 1e-3', skip=FIXTURE, blocking=False)

# per ToU series: base, P1, P2 on each day stratum
tou_per = PER[PER['group'] == 'ToU'].pivot_table(index=['window', 'stratum', 'level', 'unique_id'], columns='variant', values='mase48').reset_index()
for v in ('P1', 'P2'):
    tou_per[f'delta_{v}'] = tou_per[v] - tou_per['base']
    tou_per[f'delta_{v}_pct'] = 100 * (tou_per[v] / tou_per['base'] - 1)
tou_per.to_csv(out / 'tables' / 'NB37_tou_series.csv', index=False)

TESTS = []
for w in ('EVAL', 'SEL'):
    ne = int(N_EVENT.get(w, 0))
    g_ = tou_per[(tou_per['window'] == w) & (tou_per['stratum'] == 'event') & (tou_per['level'] == 3)]
    rows = []
    for v in ('P1', 'P2'):
        j_ = g_[['unique_id', v, 'base']].dropna() if len(g_) else pd.DataFrame(columns=['unique_id', v, 'base'])
        r = sign_boot(j_[v], j_['base'], np.random.default_rng(CONFIG['bootstrap_seed']), CONFIG['bootstrap_B'])
        rows.append({'test': 'E-P1', 'window': w, 'variant': v, 'scope': 'lộ ToU (L3), ngày sự kiện', 'event_days': ne, **r})
    adj = holm([x['sign_p'] if np.isfinite(x['sign_p']) else 1.0 for x in rows])
    for x, pa in zip(rows, adj):
        x['p_holm'] = float(pa)
        x['enough_days'] = ne >= CONFIG['min_event_days']
        x['helps'] = bool(x['enough_days'] and pa < CONFIG['alpha'] and x['a_better'] > x['a_worse'] and x['boot_hi'] < 0)
    TESTS += rows
    t_ = A_[(A_['window'] == w) & A_['is_event'] & (A_['unique_id'] == 'Total/ToU')]
    pv = t_.pivot_table(index='origin', columns='variant', values=['sae', 'n'], aggfunc='sum')
    for v in ('P1', 'P2'):
        if len(pv) and v in pv['sae'] and 'base' in pv['sae']:
            r = day_boot(pv['sae'][v], pv['n'][v], pv['sae']['base'], pv['n']['base'], np.random.default_rng(CONFIG['bootstrap_seed']), CONFIG['bootstrap_B'])
        else:
            r = day_boot([], [], [], [], None, 0)
        TESTS.append({'test': 'E-P2', 'window': w, 'variant': v, 'scope': 'Total/ToU, ngày sự kiện', 'event_days': ne, **r,
                      'enough_days': ne >= CONFIG['min_event_days'],
                      'helps': bool(ne >= CONFIG['min_event_days'] and r['delta_pct'] <= CONFIG['tariff_level_helps_delta_pct'] and r['delta_pct_hi'] < 0)})
tests = pd.DataFrame(TESTS)
tests['variant_label'] = tests['variant'].map(VLABEL)
tests.to_csv(out / 'tables' / 'NB37_tests.csv', index=False)
display(tests.round(4))


def lvl(v, w, stratum, group, level):
    g = lv[(lv['variant'] == v) & (lv['window'] == w) & (lv['stratum'] == stratum) & (lv['group'] == group) & (lv['level'] == level)]
    return float(g['delta_mase48_pct'].iloc[0]) if len(g) else np.nan


def series_mean_pct(v, w, stratum, group):
    g = PER[(PER['window'] == w) & (PER['stratum'] == stratum) & (PER['group'] == group)].pivot_table(index='unique_id', columns='variant', values='mase48')
    return float((100 * (g[v] / g['base'] - 1)).mean()) if len(g) and v in g and 'base' in g else np.nan


EP3 = {v: {'L0_all_days_pct': lvl(v, 'EVAL', 'all', 'Total', 0), 'std_series_mean_pct': series_mean_pct(v, 'EVAL', 'all', 'Std'),
           'tou_series_non_event_mean_pct': series_mean_pct(v, 'EVAL', 'non_event', 'ToU')} for v in ('P1', 'P2')}
print('E-P3:', EP3)

# price slots of event days: Total/ToU and the mean over the ToU feeders
ps_rows = []
for w in ('EVAL', 'SEL'):
    for cls_name in ('High', 'Low', 'Normal'):
        f_ = allsums[(allsums['window'] == w) & (allsums['slot_class'] == cls_name)]
        if f_.empty:
            continue
        p_ = per_series(f_)
        for scope, sel_ in (('Total/ToU', p_['unique_id'] == 'Total/ToU'), ('lộ ToU (trung bình)', p_['unique_id'].isin(TOU_FEEDERS))):
            m_ = p_[sel_].groupby('variant')['mase48'].mean()
            for v in ('base', 'P1', 'P2'):
                ps_rows.append({'window': w, 'slot_class': cls_name, 'scope': scope, 'variant': v, 'MASE48': float(m_.get(v, np.nan)),
                                'delta_pct': float(100 * (m_.get(v, np.nan) / m_.get('base', np.nan) - 1)) if v != 'base' else 0.0,
                                'slots': int(f_[(f_['unique_id'] == 'Total/ToU') & (f_['variant'] == v)]['n'].sum())})
price_slots = pd.DataFrame(ps_rows)
price_slots.to_csv(out / 'tables' / 'NB37_price_slots.csv', index=False)
display(price_slots.pivot_table(index=['window', 'scope', 'slot_class'], columns='variant', values='MASE48').round(4) if len(price_slots) else price_slots)
'''))

# ---------------------------------------------------------------- 6. figures and cost
CELLS.append(md(r'''
## 6. Hình và chi phí

- `NB37_event_day_example.png`: ngày sự kiện EVAL có nhiều khe High nhất (ngày sớm nhất nếu bằng nhau; nếu EVAL không có ngày sự kiện thì lấy SEL), ở Total/ToU: thực tế, gốc, P1, nền màu cho khe High/Low.
- `NB37_gain_tou.png`: ΔMASE48 của từng lộ ToU trên ngày sự kiện EVAL, P1 và P2.
- `NB37_cost.csv`: thời gian fit so với bản gốc cùng lượt.
'''))

CELLS.append(code(r'''
FIG = []
evt = EVENTS[EVENTS['is_event']].sort_values(['window', 'n_high', 'origin'], ascending=[True, False, True])
pick = evt[evt['window'] == 'EVAL'].head(1)
if pick.empty:
    pick = evt[evt['window'] == 'SEL'].head(1)
if len(pick):
    o_ = pd.Timestamp(pick['origin'].iloc[0])
    tag_ = 'eval' if pick['window'].iloc[0] == 'EVAL' else 'sel'
    act = (series.filter((F.col('unique_id') == 'Total/ToU') & (F.col('ds') > ntz(o_)) & (F.col('ds') <= ntz(o_ + pd.Timedelta(days=1))))
           .select('ds', 'y').toPandas().sort_values('ds'))
    fig, ax = plt.subplots(figsize=(7.6, 3.6))
    day_pt = PT[PT['origin'] == o_]
    for r_ in day_pt.itertuples():
        if r_.price_t_raw in (1.0, -1.0):
            ax.axvspan(r_.ds - pd.Timedelta(minutes=30), r_.ds, color='#f4b183' if r_.price_t_raw == 1 else '#9dc3e6', alpha=0.45, lw=0)
    ax.plot(act['ds'], act['y'], color='black', lw=1.6, label='Thực tế')
    for v in ('base', 'P1'):
        f_ = pd.read_parquet(out / 'stages' / f'agg_{v}_{tag_}_tou.parquet')
        f_ = f_[f_['origin'] == o_].sort_values('ds')
        ax.plot(f_['ds'], f_['yhat'], color=VCOL[v], lw=1.8, ls='--' if v == 'base' else '-', label=VLABEL[v])
    ax.set_xlabel(f'Giờ UTC, ngày {o_:%d/%m/%Y} (nền cam: giá High; nền xanh: giá Low)')
    ax.set_ylabel('kWh mỗi nửa giờ, nhóm giá theo giờ')
    ax.xaxis.set_major_formatter(matplotlib.dates.DateFormatter('%H:%M'))
    ax.legend(loc='upper left', fontsize=8.5)
    fig.tight_layout()
    fig.savefig(out / 'figures' / 'NB37_event_day_example.png', dpi=300, bbox_inches='tight'); plt.show(); plt.close(fig)
    FIG.append('NB37_event_day_example.png')

g_ = tou_per[(tou_per['window'] == 'EVAL') & (tou_per['stratum'] == 'event') & (tou_per['level'] == 3)].sort_values('delta_P1')
if len(g_):
    fig, ax = plt.subplots(figsize=(7.2, 0.28 * len(g_) + 1.2))
    y_ = np.arange(len(g_))
    for v, dy, mk in (('P1', -0.12, 'o'), ('P2', 0.12, 'D')):
        ax.scatter(g_[f'delta_{v}'], y_ + dy, color=VCOL[v], marker=mk, s=26, label=VLABEL[v], zorder=3)
    ax.axvline(0, color='black', lw=0.8)
    ax.set_yticks(y_, [u.split('/', 1)[1] for u in g_['unique_id']], fontsize=7.5)
    ax.set_xlabel('ΔMASE48 so với gốc, ngày sự kiện EVAL (âm = tốt hơn)')
    ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f'{v:g}'.replace('.', ',').replace('-', '−')))
    ax.legend(loc='lower right', fontsize=8.5)
    ax.grid(axis='y', visible=False)
    fig.tight_layout()
    fig.savefig(out / 'figures' / 'NB37_gain_tou.png', dpi=300, bbox_inches='tight'); plt.show(); plt.close(fig)
    FIG.append('NB37_gain_tou.png')

cost = fits.copy()
bt = cost[cost['variant'] == 'base'].set_index('tag')['train_seconds']
cost['train_seconds_base'] = cost['tag'].map(bt)
cost['train_time_ratio'] = cost['train_seconds'] / cost['train_seconds_base']
cost['price_table_and_features_seconds'] = query_seconds.get('features')
cost = cost[[c for c in ['variant', 'tag', 'model', 'status', 'train_path', 'n_rows', 'n_features', 'objective', 'train_seconds', 'train_seconds_base',
                         'train_time_ratio', 'predict_seconds', 'score_seconds', 'price_gain_share', 'price_table_and_features_seconds', 'resumed_from', 'errors']
             if c in cost]]
cost.to_csv(out / 'tables' / 'NB37_cost.csv', index=False)
display(cost.drop(columns=['errors'], errors='ignore').round(3))
'''))

# ---------------------------------------------------------------- 7. package
CELLS.append(md(r'''
## 7. `runs.parquet`, `summary.json`, README và bảng check

Câu kết luận là các câu đã chốt ở mục 8 của P9.
'''))

CELLS.append(code(r'''
spark.stop()
shutil.rmtree(scratch, ignore_errors=True)
checks.add('NO_TUNING', CONFIG['xgb_params']['n_estimators'] in (300, 30) and ok_fits['n_features'].isin([len(FEATURES[v]) for v in FEATURES]).all(),
           {'xgb_params': CONFIG['xgb_params'], 'features': {k: len(v) for k, v in FEATURES.items()}},
           rule='Siêu tham số D11b không đổi; chỉ thêm cột giá vào danh sách đặc trưng')
checks.add('FIGURES', len(FIG) == 2, FIG, rule='Hai hình của P9 mục 7', blocking=False)
END_UTC, WALL = utc_now(), time.perf_counter() - T0
dec = lambda v, k=2: (f'{v:.{k}f}'.replace('.', ',').replace('-', '−')) if v is not None and np.isfinite(v) else 'n/a'
sgn = lambda v: ('+' if np.isfinite(v) and v > 0 else '') + dec(v, 1)
T_ = tests.set_index(['test', 'window', 'variant'])


def ep1_sentence(w, v):
    r = T_.loc[('E-P1', w, v)]
    if not r['enough_days']:
        return (f"Giai đoạn đánh giá chỉ có {int(r['event_days'])} ngày có sự kiện giá, dưới mức tối thiểu {CONFIG['min_event_days']} ngày đã đặt trước; "
                "không kết luận về tác dụng của giá.")
    detail = (f"ΔMASE trung bình {dec(r['mean_diff'], 4)}, khoảng tin cậy 95% [{dec(r['boot_lo'], 4)}; {dec(r['boot_hi'], 4)}]; "
              f"{int(r['a_better'])}/{int(r['series'])} lộ tốt hơn")
    if r['helps']:
        return ("Thêm mức giá điện động biết trước một ngày làm sai số dự báo của các lộ giá theo giờ trong ngày có sự kiện giá giảm "
                f"({detail}). Kết quả đạt tiêu chí đặt trước.")
    return ("Thêm mức giá điện động biết trước một ngày không cải thiện có ý nghĩa sai số dự báo của các lộ giá theo giờ trong ngày có sự kiện giá "
            f"({detail}).")


c1 = ep1_sentence('EVAL', 'P1')
c1_p2 = f"Biến thể phụ P2: {'đạt' if T_.loc[('E-P1', 'EVAL', 'P2')]['helps'] else 'không đạt'} tiêu chí (p Holm = {dec(T_.loc[('E-P1', 'EVAL', 'P2')]['p_holm'], 4)})."
e2 = lambda v: T_.loc[('E-P2', 'EVAL', v)]
c2 = (f"Ở nhóm giá theo giờ (cấp biểu giá), MASE thay đổi {sgn(e2('P1')['delta_pct'])}% trong ngày sự kiện với P1 "
      f"(khoảng tin cậy 95% [{dec(e2('P1')['delta_pct_lo'], 1)}; {dec(e2('P1')['delta_pct_hi'], 1)}]) và {sgn(e2('P2')['delta_pct'])}% với P2.")
c3 = (f"Ở toàn hệ thống, MASE thay đổi {sgn(EP3['P1']['L0_all_days_pct'])}% với P1; ở các chuỗi giá cố định, trung bình "
      f"{sgn(EP3['P1']['std_series_mean_pct'])}%.")
s1 = T_.loc[('E-P1', 'SEL', 'P1')]
c_sel = (f"Lặp lại trên SEL ({int(s1['event_days'])} ngày sự kiện): P1 có ΔMASE trung bình {dec(s1['mean_diff'], 4)} "
         f"[{dec(s1['boot_lo'], 4)}; {dec(s1['boot_hi'], 4)}], {int(s1['a_better'])}/{int(s1['series'])} lộ tốt hơn, "
         f"{'đạt' if s1['helps'] else 'không đạt'} tiêu chí E-P1; Total/ToU thay đổi {sgn(T_.loc[('E-P2', 'SEL', 'P1')]['delta_pct'])}%.")
summary = {
    'run_id': run_id, 'notebook': NOTEBOOK, 'fixture': FIXTURE, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
    'build_commit': CONFIG['build_commit'], 'start_utc': T0_UTC, 'end_utc': END_UTC, 'wall_s': round(WALL, 1),
    'tariff': tprof, 'dst_mapping': dst, 'alignment': ares, 'event_days': N_EVENT, 'tou_feeders': len(TOU_FEEDERS),
    'features': {k: len(v) for k, v in FEATURES.items()}, 'tests': jsonable(tests.to_dict('records')), 'e_p3': EP3,
    'helps_EVAL_P1': bool(T_.loc[('E-P1', 'EVAL', 'P1')]['helps']), 'helps_EVAL_P2': bool(T_.loc[('E-P1', 'EVAL', 'P2')]['helps']),
    'tariff_level_helps_EVAL_P1': bool(e2('P1')['helps']), 'base_repro': {'ok': BASE_REPRO_OK, 'got': got0},
    'fits': jsonable(fits.drop(columns=['errors'], errors='ignore').to_dict('records')),
    'conclusion_ep1': c1, 'conclusion_ep1_p2': c1_p2, 'conclusion_ep2': c2, 'conclusion_ep3': c3, 'replication_sel': c_sel, 'stages': STAGE_LOG}
(out / 'summary.json').write_text(json.dumps(jsonable(summary), ensure_ascii=False, indent=2), encoding='utf-8')
readme = f"""# {run_id} — NB37, đặc trưng giá điện động dToU (P9, D28){' — FIXTURE (dữ liệu giả)' if FIXTURE else ''}

{c1} {c1_p2}

{c2}

{c3}

{c_sel}

Ngày sự kiện: {N_EVENT.get('EVAL', 0)} ở EVAL, {N_EVENT.get('SEL', 0)} ở SEL. Ánh xạ giờ được kiểm bằng phản ứng tải trước 01/09/2013 (TARIFF_ALIGNMENT). Mô hình gốc được huấn luyện lại trong cùng notebook (BASE_REPRO: {'PASS' if BASE_REPRO_OK else 'FAIL/SKIP'}); mọi so sánh dùng bản chạy lại.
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
print(json.dumps(jsonable({k: v for k, v in summary.items() if k not in ('fits', 'stages', 'tests')}), ensure_ascii=False, indent=1))
if checks.blocking_failures():
    raise RuntimeError(f'Check chặn bị FAIL: {checks.blocking_failures()}')
'''))

notebook = {'cells': CELLS,
            'metadata': {'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'}, 'language_info': {'name': 'python'}},
            'nbformat': 4, 'nbformat_minor': 5}
for i, cell in enumerate(notebook['cells']):
    cell['id'] = f'nb37-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol', PROTOCOL_COMMIT, '| build', BUILD_COMMIT)
