"""Build 29a_fold2_build_cpu.ipynb: protocol P1 (decision D20), steps 1-4 of fold 2 (winter 2012-2013).

Panel (NB17 rule) -> hierarchy (NB18 logic) -> SN48/SN336/SWA7 (NB19) -> AutoETS_ZZA/AutoTheta L0-L3 (NB20) ->
GBM_agg, GBM_L4, GBM_L4_kwh and GBM_L4_kwh_BU (NB21/NB21b). No fold-2 forecast is scored here: every metric on fold 2
is computed in 29b behind the SEL2 lock. The only scoring in this notebook is REPRO_FOLD1_SN48 on fold-1 data.
"""

import hashlib
import json
import pprint
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '29a_fold2_build_cpu.ipynb'
HARNESS = (HERE / 'v2_harness.py').read_text(encoding='utf-8')
COMMON = (HERE / 'nb29_common.py').read_text(encoding='utf-8')
PROTOCOL_TAG = 'v2-ext-protocol'
PROTOCOL_FILES = ['00_README_QUY_UOC_CHUNG.md', 'P1_NB29_fold2_mua_dong_2012.md', 'P1_NB29_CACH_HIEU.md']


def git(*args):
    return subprocess.run(['git', *args], cwd=HERE, capture_output=True, check=True).stdout


try:
    PROTOCOL_COMMIT = git('rev-list', '-n', '1', PROTOCOL_TAG).decode().strip()
    BUILD_COMMIT = git('rev-parse', 'HEAD').decode().strip()
    TAG_TIME = [l for l in (HERE / 'protocol_ext' / 'TAG_TIME.txt').read_text(encoding='utf-8').splitlines() if l.startswith('tagged_utc')][0].split()[1]
    PROTOCOL_SHA = {f: hashlib.sha256(git('show', f'{PROTOCOL_TAG}:./protocol_ext/{f}')).hexdigest() for f in PROTOCOL_FILES}
    PROTOCOL_SHA['AMENDMENTS.md'] = hashlib.sha256((HERE / 'protocol_ext' / 'AMENDMENTS.md').read_bytes()).hexdigest()
    for f in PROTOCOL_FILES:   # the working copy must still be the tagged text
        assert hashlib.sha256((HERE / 'protocol_ext' / f).read_bytes()).hexdigest() == PROTOCOL_SHA[f], f'{f} đã đổi sau tag'
except (OSError, subprocess.CalledProcessError, IndexError) as error:
    raise SystemExit(f'Không đọc được tag {PROTOCOL_TAG}: {error}')
HARNESS_SHA256 = hashlib.sha256(HARNESS.encode('utf-8')).hexdigest()
COMMON_SHA256 = hashlib.sha256(COMMON.encode('utf-8')).hexdigest()

# Amendment A1 (protocol_ext/AMENDMENTS.md): England bank holidays, weekdays, 01/11/2011-28/02/2014, from the holidays package.
HOLIDAYS = ['2011-12-26', '2011-12-27', '2012-01-02', '2012-04-06', '2012-04-09', '2012-05-07', '2012-06-04', '2012-06-05',
            '2012-08-27', '2012-12-25', '2012-12-26', '2013-01-01', '2013-03-29', '2013-04-01', '2013-05-06', '2013-05-27',
            '2013-08-26', '2013-12-25', '2013-12-26', '2014-01-01']
XGB = {'n_estimators': 300, 'max_depth': 8, 'learning_rate': 0.1, 'min_child_weight': 100, 'subsample': 0.8,
       'colsample_bytree': 0.8, 'max_bin': 256, 'reg_lambda': 1.0, 'objective': 'reg:absoluteerror', 'tree_method': 'hist',
       'random_state': 20131101}
# Values written in P1 (and the V2 rules it reuses). The notebook compares CONFIG with this copy; any difference
# outside the FIXTURE stops the run (constraint: no parameter, threshold, seed or window may change).
P1_FROZEN = {
    'grid_start': '2011-11-23 00:30', 'grid_end': '2013-03-01 00:00', 'gbm_train_start': '2011-11-23 00:00',
    'scale_window_ts_end': ['2012-03-01 00:30', '2012-09-01 00:00'],
    'panel_window_ts_end': ['2012-09-01 00:30', '2013-02-28 00:00'],
    'panel_sel_part_ts_end': ['2012-09-01 00:30', '2012-11-01 00:00'],
    'selection_train_end': '2012-09-01 00:00', 'evaluation_train_end': '2012-11-01 00:00',
    'local_history_start': '2012-06-28 00:30',
    'panel_min_coverage': 0.95, 'panel_min_coverage_f2': 0.90, 'max_fill_gap_slots': 2, 'system_gap_share': 0.1,
    'panel_min_households': 4500, 'panel_stop_below': 1000, 'panel_deviation_below': 2000,
    'feeder_seed': 20131101, 'feeder_size': 50, 'feeder_min': 25, 'privacy_k': 5, 'coherence_tolerance': 1e-6,
    'scale_min_present_share': 0.95, 'input_min_present_share': 0.95,
    'local_models': ['AutoETS_ZZA', 'AutoTheta'], 'local_max_level': 3,
    'xgb_params': XGB, 'xgb_params_kwh': {'objective': 'reg:squarederror'}, 'kwh_fraction': 0.3,
    'fraction_ladder': [1.0, 0.3, 0.1], 'sample_seed': 20131101,
    'no_info_pairs': 50, 'no_info_seed': 20131101,
    'repro_fold1_expected': 1.2755, 'repro_fold1_tolerance': 1e-4,
    'holidays': HOLIDAYS, 'protocol_tag': PROTOCOL_TAG,
}
ORIGINS2 = {'SEL': ['2012-09-01', '2012-10-31', 61], 'EVAL': ['2012-11-01', '2013-02-27', 119]}
ORIGINS1 = {'SEL': ['2013-09-01', '2013-10-31', 61], 'EVAL': ['2013-11-01', '2014-02-27', 119]}


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


CELLS = []
CELLS.append(md(r'''
# NB29a — Fold 2 mùa đông 2012–2013: tập hộ, phân cấp và kho dự báo (giao thức P1, quyết định D20; chỉ CPU)

Notebook này là **phần a** của NB29. Nó làm bước 1–4 của `protocol_ext/P1_NB29_fold2_mua_dong_2012.md`. Các cách hiểu đã chốt nằm trong `P1_NB29_CACH_HIEU.md`; sửa đổi A1 (lịch ngày lễ) nằm trong `AMENDMENTS.md`. Mọi tệp này được commit trước tag `v2-ext-protocol`, trừ A1 được commit sau tag nhưng trước mọi lượt chạy.

| Bước | Logic gốc | Sản phẩm |
|---|---|---|
| 1. Tập hộ cố định fold 2 | NB17 (F0 → F1 → F2) trên cửa sổ (01/09/2012, 28/02/2013] | `tables/NB29_panel_ladder.csv`, `NB29_panel_exclusion_reasons.csv` |
| 2. Phân cấp | NB18 (ACORN, lộ giả lập 50 hộ, seed 20131101, gộp ô < 5 hộ), s48 trên (01/03/2012, 01/09/2012] | `DATA2/`, `tables/NB29_hierarchy_counts.csv` |
| 3. Baseline, mô hình local | NB19 (SN48, SN336, SWA7, mọi chuỗi), NB20 (AutoETS_ZZA, AutoTheta, L0–L3) | `STORE2/forecasts` |
| 4. GBM | NB21/NB21b: GBM_agg, GBM_L4, GBM_L4_kwh (30%); GBM_L4_kwh_BU = tổng hộ con | `STORE2/forecasts`, `models/` |

**Notebook này không chấm bất kỳ origin nào của fold 2.** Mọi phép chấm fold 2 nằm ở NB29b, sau khi các lựa chọn trên SEL₂ đã được băm vào `sel2_frozen.json`. Phép chấm duy nhất ở đây là `REPRO_FOLD1_SN48`: chạy SN48 trên dữ liệu fold 1 để kiểm đường mã.

### Chạy trên Kaggle

1. **Chạy thử bằng FIXTURE trước.** Đặt `FIXTURE = True` ở ô FIXTURE, chọn *Run All*. Notebook tự sinh dữ liệu giả gồm 56 hộ và 28 origin, chạy mọi bước, và ghi kết quả vào `/tmp/nb29_fixture/working`. Ô này **không đọc dữ liệu thật**. Chạy xong, đặt lại `FIXTURE = False`.
2. Gắn các input sau:
   - DATA của NB01 (Silver), tự nhận diện bằng hash manifest;
   - output NB17 `V2_17_AUDIT_PANEL_20261109T103746Z` (cần `household_dims.csv`, kiểm bằng sha256);
   - `v2-hierarchy-data` (DATA fold 1), dùng cho `REPRO_FOLD1_SN48` và để đếm số hộ chung với 4.367 hộ V2.
   - Tùy chọn: thư mục `protocol_ext/` của repo. Nếu gắn, notebook đối chiếu `TAG_TIME.txt` với commit của tag.
3. Bật Internet để cài `statsforecast`. Chỉ cần CPU. Thời gian dự kiến 5–7 giờ: mô hình local khoảng 2 giờ, GBM khoảng 2,5–3 giờ.
4. **Chạy tiếp từ mốc.** Mỗi bước xong sẽ ghi một tệp `stages/<bước>.json`. Nếu phiên Kaggle bị ngắt, hãy gắn output của lượt dở làm input và đặt `CONFIG['resume_root']` trỏ tới thư mục run đó. Notebook sẽ chép các bước đã xong, rồi chạy tiếp các bước còn lại.

Đầu ra nằm trong `/kaggle/working/V2_29_FOLD2_A_<thời điểm>/`. NB29b gắn **nguyên output này** làm input; thư mục `DATA2/` và `STORE2/` được nhận diện bằng manifest.
'''))

CELLS.append(code(r'''
import importlib.util, subprocess, sys
for package, spec in [('pyspark', 'pyspark==4.0.4'), ('pyarrow', 'pyarrow'), ('pandas', 'pandas'), ('scipy', 'scipy'),
                      ('matplotlib', 'matplotlib'), ('IPython', 'IPython'), ('xgboost', 'xgboost'), ('sklearn', 'scikit-learn'),
                      ('statsforecast', 'statsforecast==2.1.1'), ('holidays', 'holidays'), ('psutil', 'psutil')]:
    if importlib.util.find_spec(package) is None:
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', '-q', spec])
print('Python', sys.version)
'''))

CELLS.append(md(r'''
## Cấu hình

Mọi tham số, ngưỡng, seed và cửa sổ thời gian được chép từ giao thức P1 và các quy tắc V2 mà P1 dùng lại. Bản sao `P1_FROZEN` được nhúng lúc dựng notebook. Ở lượt thật, notebook dừng ngay nếu `CONFIG` khác bản sao này ở bất kỳ khóa nào (check `CONFIG_MATCHES_PROTOCOL`).

Các khóa vận hành, như đường dẫn, bộ nhớ và số partition, không thuộc giao thức nên không nằm trong `P1_FROZEN`.

Nội bộ notebook đặt tên hai cửa sổ fold 2 là `SEL` và `EVAL`, như harness yêu cầu. Trong bảng và báo cáo, hai cửa sổ này được ghi là SEL₂ và EVAL₂.
'''))

CELLS.append(code('''
CONFIG = {
    'input_root': '/kaggle/input',
    'output_root': '/kaggle/working',
    'scratch_root': '/tmp',                         # bảng đặc trưng, shuffle; lớn, không phải sản phẩm
    'silver_root': '',                              # trống: tìm DATA NB01 theo hash manifest
    'nb17_tables_root': '',                         # trống: tìm household_dims.csv theo sha256
    'fold1_data_root': '',                          # trống: tìm v2-hierarchy-data theo hash manifest
    'resume_root': '',                              # thư mục run NB29a dở (đã gắn làm input) để chạy tiếp
    'verify_input_hashes': True,
    'silver_manifest_sha256': '25bf7c8dc55a1b85e25f7a4098afb3d24c277141a5e05bfdce13433fb68d3566',
    'nb17_household_dims_sha256': '57f221752a49ee79c811562850894d34824da2d9ea25bd454b636356e34d18ed',
    'fold1_data_manifest_sha256': '196a0b014bbbad8b092f115a30100962be8e34028c063bf7d26b3a3d7f958ac5',
    'fold1_households': 4367,
    # --- cửa sổ fold 2 (P1 mục 3; ts_end, nhãn cuối khoảng)
    'grid_start': '2011-11-23 00:30',               # dòng đầu của Silver (cách hiểu 8)
    'grid_end': '2013-03-01 00:00',
    'gbm_train_start': '2011-11-23 00:00',          # lịch sử GBM từ dòng đầu của Silver
    'scale_window_ts_end': ['2012-03-01 00:30', '2012-09-01 00:00'],
    'panel_window_ts_end': ['2012-09-01 00:30', '2013-02-28 00:00'],
    'panel_sel_part_ts_end': ['2012-09-01 00:30', '2012-11-01 00:00'],
    'selection_train_end': '2012-09-01 00:00',      # GBM cho SEL2: nhãn tới hết 31/08/2012
    'evaluation_train_end': '2012-11-01 00:00',     # GBM cho EVAL2: nhãn tới hết 31/10/2012
    'local_history_start': '2012-06-28 00:30',      # 8 tuần trước origin SEL2 đầu + đệm (như NB20, dịch 1 năm)
    # --- tập hộ (NB17, P1 bước 1)
    'panel_min_coverage': 0.95, 'panel_min_coverage_f2': 0.90, 'max_fill_gap_slots': 2, 'system_gap_share': 0.1,
    'panel_min_households': 4500,                   # dưới mức này: F1, rồi F2
    'panel_stop_below': 1000,                       # dưới mức này: dừng, "fold 2 không khả thi"
    'panel_deviation_below': 2000,                  # 1.000-2.000 hộ: chạy tiếp, ghi độ lệch
    # --- phân cấp (NB18, P1 bước 2)
    'feeder_seed': 20131101, 'feeder_size': 50, 'feeder_min': 25, 'privacy_k': 5, 'coherence_tolerance': 1e-6,
    'scale_min_present_share': 0.95, 'input_min_present_share': 0.95,
    # --- mô hình (NB20, NB21, NB21b; P1 bước 3-4)
    'local_models': ['AutoETS_ZZA', 'AutoTheta'], 'local_max_level': 3, 'max_local_partitions': 400,
    'xgb_params': %s,
    'xgb_params_kwh': {'objective': 'reg:squarederror'},   # GBM_L4_kwh: các tham số khác như xgb_params, trọng số weight_kwh (D12)
    'kwh_fraction': 0.3,
    'fraction_ladder': [1.0, 0.3, 0.1],             # GBM_agg, GBM_L4: 100%%, lỗi bộ nhớ thì 30%%, rồi 10%% (cách hiểu 7)
    'sample_seed': 20131101,
    'num_workers_try': [4, 2, 1], 'pilot_fraction': 0.02, 'pilot_timeout_s': 1200, 'fit_timeout_s': 3 * 3600,
    'spark_max_rows_without_shield': 90_000_000,
    'no_info_pairs': 50, 'no_info_seed': 20131101,
    'repro_fold1_expected': 1.2755, 'repro_fold1_tolerance': 1e-4,
    'holidays': %s,
    # --- vận hành
    'spark_master': 'local[4]', 'cores': 4, 'driver_memory': '8g', 'shuffle_partitions': 64, 'feature_files': 64,
    'output_files_per_level': 8, 'forecast_write_partitions': 16,
    'protocol_tag': %r,
    'protocol_commit': %r,
    'protocol_tag_time': %r,
    'protocol_files_sha256': %s,
    'build_commit': %r,
    'harness_sha256': %r,
    'common_sha256': %r,
    'fixture': False,
}
ORIGINS2 = %s     # fold 2: SEL2, EVAL2
ORIGINS1 = %s     # fold 1 (chỉ cho REPRO_FOLD1_SN48)
P1_FROZEN = %s
P1_FROZEN_ORIGINS2 = dict(ORIGINS2)
''' % (pprint.pformat(XGB, width=110, sort_dicts=False), pprint.pformat(HOLIDAYS, width=110, compact=True), PROTOCOL_TAG,
       PROTOCOL_COMMIT, TAG_TIME, pprint.pformat(PROTOCOL_SHA, width=110), BUILD_COMMIT, HARNESS_SHA256, COMMON_SHA256,
       pprint.pformat(ORIGINS2, width=110), pprint.pformat(ORIGINS1, width=110),
       pprint.pformat(P1_FROZEN, width=110, sort_dicts=False, compact=True))))

CELLS.append(md(r'''
## Harness dùng chung (`v2_harness.py`, nguyên văn) và hàm chung của NB29 (`nb29_common.py`, nguyên văn)
'''))
CELLS.append(code(HARNESS))
CELLS.append(code(COMMON))

# ---------------------------------------------------------------- FIXTURE
CELLS.append(md(r'''
## FIXTURE — kiểm thử toàn notebook trên dữ liệu giả

Đặt `FIXTURE = True` rồi *Run All*. Ô này sinh dữ liệu giả vào `FIXTURE_ROOT`:

- **Silver giả:** 56 hộ từ 23/11/2011 đến 01/03/2013. Một số hộ bắt đầu muộn, một số có đoạn thiếu dài. Đúng 12 hộ cùng mất 4 khe ngày 10/12/2012, nên thang F0 → F1 được chạy thật.
- **Bảng hộ kiểu NB17** và **DATA fold 1 giả** (chỉ chuỗi L0). Giá trị `REPRO_FOLD1_SN48` mong đợi được tính độc lập bằng pandas.

Ô cũng thu nhỏ một số tham số: ngưỡng tập hộ 4.500/1.000/2.000 thành 40/10/20, lộ giả lập 6 hộ (tối thiểu 3), 30 cây, Spark `local[2]`. Origin rút còn 14 SEL₂ + 14 EVAL₂ liên tiếp (18/10–14/11/2012).

Mọi output đi vào `FIXTURE_ROOT/working`. Check `CONFIG_MATCHES_PROTOCOL` báo SKIP và liệt kê các khóa đã thu nhỏ. **Ô này không đọc bất kỳ dữ liệu thật nào.**
'''))

CELLS.append(code(r'''
FIXTURE = False
FIXTURE_ROOT = '/tmp/nb29_fixture'


def make_fixture_29a(root):
    """Synthetic Silver, NB17 household table and fold-1 DATA (L0 only). Nothing real is read."""
    import shutil
    root = Path(root)
    shutil.rmtree(root, ignore_errors=True)
    rng = np.random.default_rng(29)
    labels = pd.date_range('2011-11-23 00:30', '2013-03-01 00:00', freq='30min')
    hour = (labels - pd.Timedelta(minutes=30)).hour.to_numpy()
    shape = 0.15 + 0.45 * np.exp(-((hour - 19) / 2.5) ** 2) + 0.1 * np.exp(-((hour - 8) / 1.5) ** 2)
    winter = 1 + 0.35 * np.cos(2 * np.pi * (labels.dayofyear.to_numpy() - 15) / 365.25)
    cells = [('Std', 'Affluent', 12), ('Std', 'Comfortable', 10), ('Std', 'Adversity', 6), ('Std', 'Unknown', 5),
             ('ToU', 'Affluent', 8), ('ToU', 'Comfortable', 6), ('ToU', 'Adversity', 3), ('ToU', 'Unknown', 6)]
    outage = (labels > pd.Timestamp('2012-12-10 20:00')) & (labels <= pd.Timestamp('2012-12-10 22:00'))
    frames, dims_rows, m = [], [], 0
    for t, a, n in cells:
        for _ in range(n):
            if m < 15:
                start = pd.Timestamp('2011-11-23') + pd.Timedelta(days=int(rng.integers(0, 35)))
            elif m < 53:
                start = pd.Timestamp('2012-04-01') + pd.Timedelta(days=int(rng.integers(0, 120)))
            else:
                start = pd.Timestamp('2012-09-12') + pd.Timedelta(days=int(rng.integers(0, 20)))
            y = np.round((0.5 + rng.random()) * shape * winter * rng.lognormal(0, 0.35, len(labels)), 3)
            keep = np.asarray(labels > start)
            for _ in range(4):
                i = int(rng.integers(0, len(labels) - 3))
                keep[i:i + int(rng.integers(1, 3))] = False
            if m in (20, 21):
                i = int(np.searchsorted(labels, pd.Timestamp('2012-12-20')))
                keep[i:i + 10] = False
            if m == 22:
                keep &= np.asarray(labels <= pd.Timestamp('2013-01-15'))
            if 30 <= m < 42:
                keep &= ~outage
            if m == 3:
                y[(labels > pd.Timestamp('2012-03-01')) & (labels <= pd.Timestamp('2012-09-01'))] = 0.0
            mid = f'FIX{m:04d}'
            frames.append(pd.DataFrame({'meter_id': mid, 'source_timestamp': labels[keep].astype('datetime64[us]'),
                                        'energy_kwh': y[keep], 'tariff': t}))
            dims_rows.append({'meter_id': mid, 'silver_tariff': t, 'stdorToU': t, 'Acorn': 'ACORN-X', 'Acorn_grouped': a,
                              'acorn_group_v2': a, 'rows': int(keep.sum()), 'first': str(labels[keep][0]), 'last': str(labels[keep][-1])})
            m += 1
    silver = pd.concat(frames, ignore_index=True)
    silver['year_month'] = silver['source_timestamp'].dt.strftime('%Y-%m')
    (root / 'input' / 'nb01' / 'DATA').mkdir(parents=True)
    silver.to_parquet(root / 'input' / 'nb01' / 'DATA' / 'silver', partition_cols=['year_month'], index=False)
    (root / 'input' / 'nb17').mkdir(parents=True)
    pd.DataFrame(dims_rows).to_csv(root / 'input' / 'nb17' / 'household_dims.csv', index=False)

    lab1 = pd.date_range('2013-02-20 00:30', '2014-02-28 00:00', freq='30min')
    h1 = (lab1 - pd.Timedelta(minutes=30)).hour.to_numpy()
    w1 = 1 + 0.35 * np.cos(2 * np.pi * (lab1.dayofyear.to_numpy() - 15) / 365.25)
    y1 = 40 * (0.15 + 0.45 * np.exp(-((h1 - 19) / 2.5) ** 2)) * w1 * rng.lognormal(0, 0.08, len(lab1))
    d1 = root / 'input' / 'fold1' / 'DATA'
    (d1 / 'series_all_levels' / 'level=0').mkdir(parents=True)
    pd.DataFrame({'unique_id': 'Total', 'ds': lab1.astype('datetime64[us]'), 'y': y1, 'n_meters': 40, 'n_expected': 40,
                  'is_masked': False, 'is_complete': True}).to_parquet(d1 / 'series_all_levels' / 'level=0' / 'part-0.parquet', index=False)
    s = pd.Series(y1, index=lab1)
    d48 = (s - s.shift(48)).abs()
    in_scale = (lab1 > pd.Timestamp('2013-03-01 00:00')) & (lab1 <= pd.Timestamp('2013-09-01 00:00'))
    in_eval = (lab1 > pd.Timestamp('2013-11-01 00:00')) & (lab1 <= pd.Timestamp('2014-02-28 00:00'))
    s48 = float(d48[in_scale].mean())
    pd.DataFrame([{'unique_id': 'Total', 'level': 0, 'parent_id': None, 'n_households': 40, 's48_mae': s48,
                   's48_mse': float((d48[in_scale] ** 2).mean()), 'mean_load_scale': float(s[in_scale].mean()),
                   'energy_28d': float(s[in_scale].tail(28 * 48).sum()), 'mase_eligible': True}]).to_parquet(d1 / 'dim_series.parquet', index=False)
    pd.DataFrame({'meter_id': [f'FIX{i:04d}' for i in range(30)] + [f'OLD{i:04d}' for i in range(10)]}).to_parquet(d1 / 'dim_household.parquet', index=False)
    man = write_manifest(d1, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', {'run_id': 'FIXTURE_FOLD1'})
    return {'silver_root': str(root / 'input' / 'nb01' / 'DATA' / 'silver'), 'nb17_tables_root': str(root / 'input' / 'nb17'),
            'fold1_data_root': str(d1), 'fold1_data_manifest_sha256': man['data_files_manifest_sha256'],
            'nb17_household_dims_sha256': sha256_file(root / 'input' / 'nb17' / 'household_dims.csv'),
            'repro_fold1_expected': float(d48[in_eval].mean() / s48), 'silver_rows': len(silver)}


if FIXTURE:
    fx = make_fixture_29a(FIXTURE_ROOT)
    print('FIXTURE:', fx)
    CONFIG.update({k: fx[k] for k in ('silver_root', 'nb17_tables_root', 'fold1_data_root', 'fold1_data_manifest_sha256',
                                      'nb17_household_dims_sha256', 'repro_fold1_expected')})
    CONFIG.update({'input_root': FIXTURE_ROOT + '/input', 'output_root': FIXTURE_ROOT + '/working', 'scratch_root': FIXTURE_ROOT + '/scratch',
                   'fold1_households': 40, 'panel_min_households': 40, 'panel_stop_below': 10, 'panel_deviation_below': 20,
                   'feeder_size': 6, 'feeder_min': 3, 'xgb_params': dict(CONFIG['xgb_params'], n_estimators=30),
                   'num_workers_try': [1], 'pilot_fraction': 0.2, 'pilot_timeout_s': 600, 'fit_timeout_s': 1800,
                   'spark_master': 'local[2]', 'cores': 2, 'driver_memory': '3g', 'shuffle_partitions': 8, 'feature_files': 4,
                   'output_files_per_level': 2, 'forecast_write_partitions': 4, 'max_local_partitions': 16, 'fixture': True})
    ORIGINS2 = {'SEL': ['2012-10-18', '2012-10-31', 14], 'EVAL': ['2012-11-01', '2012-11-14', 14]}
'''))

# ---------------------------------------------------------------- setup
CELLS.append(md(r'''
## Khởi tạo: cấu hình, môi trường, tag giao thức, đầu vào

Ô này in cấu hình và môi trường, rồi làm bốn việc:

- kiểm tag `v2-ext-protocol`: commit nhúng lúc dựng phải hợp lệ; nếu có `TAG_TIME.txt` đính kèm thì phải trùng commit;
- so `CONFIG` với `P1_FROZEN`;
- tìm và kiểm hash của ba đầu vào, ghi kết quả vào `inputs.json`;
- mở Spark.

Nếu `resume_root` được đặt, các bước đã xong ở lượt trước được chép sang trước khi chạy.
'''))

CELLS.append(code(r'''
from datetime import datetime, timezone
from functools import reduce
import shutil, time, zipfile
import scipy.sparse as sp
import matplotlib
import matplotlib.pyplot as plt
from IPython.display import display
from pyspark.sql import SparkSession
import pyspark, xgboost

NOTEBOOK = '29a_fold2_build_cpu.ipynb'
T0, T0_UTC = time.perf_counter(), utc_now()
run_id = 'V2_29_FOLD2_A_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
out = Path(CONFIG['output_root']) / run_id
if CONFIG['resume_root']:
    shutil.copytree(CONFIG['resume_root'], out, ignore=shutil.ignore_patterns(
        'checks.json', 'checks.csv', 'summary.json', 'runs.parquet', 'README.md', 'inputs.json', '*_EVIDENCE.zip', 'eventlog'))
data2, store2 = out / 'DATA2', out / 'STORE2'
for d in [out / 'tables', out / 'figures', out / 'stages', out / 'models', out / 'eventlog', data2, store2]:
    d.mkdir(parents=True, exist_ok=True)
scratch = Path(CONFIG['scratch_root']) / (run_id + '_scratch')
scratch.mkdir(parents=True, exist_ok=True)
fc_path = store2 / 'forecasts'
checks, query_seconds, STAGE_LOG = Checks(out), {}, []
os.environ.update({'OMP_NUM_THREADS': '1', 'OPENBLAS_NUM_THREADS': '1', 'MKL_NUM_THREADS': '1'})
ENV = env_info()
print('run_id:', run_id, '| FIXTURE:', FIXTURE)
print('CONFIG =', json.dumps(jsonable(CONFIG), ensure_ascii=False, indent=1))
print('ORIGINS2 =', ORIGINS2)
print('ENV =', json.dumps(ENV, ensure_ascii=False, indent=1))


def timed(name, action):
    start = time.perf_counter()
    result = action()
    query_seconds[name] = round(time.perf_counter() - start, 2)
    print(f'[{name}] {query_seconds[name]} s')
    return result


PROTO = assert_protocol_tag(CONFIG, CONFIG['input_root'])
checks.add('PROTOCOL_TAG', True, PROTO, rule='Tag v2-ext-protocol phải tồn tại (commit nhúng lúc dựng); TAG_TIME.txt đính kèm phải trùng commit')
dev = config_deviations(CONFIG, P1_FROZEN)
if ORIGINS2 != P1_FROZEN_ORIGINS2:
    dev['ORIGINS2'] = {'protocol': P1_FROZEN_ORIGINS2, 'config': ORIGINS2}
if FIXTURE:
    checks.add('CONFIG_MATCHES_PROTOCOL', True, {'fixture_overrides': sorted(dev)}, rule='Lượt thật: CONFIG trùng P1_FROZEN', skip=True)
else:
    checks.require('CONFIG_MATCHES_PROTOCOL', not dev, dev or 'trùng mọi khóa', rule='Không đổi tham số, ngưỡng, seed, cửa sổ đã ghi trong P1')

IR = Path(CONFIG['input_root'])
if CONFIG['silver_root']:
    silver_path = Path(CONFIG['silver_root'])
    silver_fp = {'path': str(silver_path), 'located_by': 'config'}
else:
    hits = find_manifests(IR, 'DATA_MANIFEST.json', lambda v: v.get('data_files_manifest_sha256') == CONFIG['silver_manifest_sha256'], 'silver')
    checks.require('INPUT_SILVER_FOUND', len(hits) == 1, [str(h) for h in hits], rule='Đúng một DATA NB01 có hash manifest đã chốt')
    silver_path = hits[0] / 'silver'
    silver_fp = {'path': str(silver_path), 'located_by': 'DATA_MANIFEST.json', 'data_files_manifest_sha256': CONFIG['silver_manifest_sha256']}
if CONFIG['nb17_tables_root']:
    nb17_dims_path = Path(CONFIG['nb17_tables_root']) / 'household_dims.csv'
else:
    cands = [p for p in IR.rglob('household_dims.csv') if sha256_file(p) == CONFIG['nb17_household_dims_sha256']]
    checks.require('INPUT_NB17_FOUND', len(cands) >= 1, [str(p) for p in cands], rule='household_dims.csv của NB17 với sha256 đã chốt')
    nb17_dims_path = cands[0]
nb17_sha = sha256_file(nb17_dims_path)
checks.require('INPUT_NB17_SHA256', nb17_sha == CONFIG['nb17_household_dims_sha256'], nb17_sha, rule='sha256 household_dims.csv = giá trị chốt')
if CONFIG['fold1_data_root']:
    fold1_root = Path(CONFIG['fold1_data_root'])
else:
    hits = find_manifests(IR, 'DATA_MANIFEST.json', lambda v: v.get('data_files_manifest_sha256') == CONFIG['fold1_data_manifest_sha256'],
                          'series_all_levels')
    checks.require('INPUT_FOLD1_FOUND', len(hits) == 1, [str(h) for h in hits], rule='Đúng một v2-hierarchy-data (DATA fold 1)')
    fold1_root = hits[0]
_, fold1_fp = verify_manifest(fold1_root, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', CONFIG['fold1_data_manifest_sha256'],
                              deep=CONFIG['verify_input_hashes'])
checks.require('INPUT_FOLD1_DATA_INTACT', fold1_fp['hash_ok'] and (fold1_fp['files_ok'] or not CONFIG['verify_input_hashes']), fold1_fp,
               rule='Hash manifest DATA fold 1 đúng; mọi tệp khớp sha256')
INPUTS = {'silver': silver_fp, 'nb17_household_dims': {'path': str(nb17_dims_path), 'sha256': nb17_sha},
          'fold1_data': {'path': str(fold1_root), **fold1_fp}, 'protocol': PROTO, 'harness_sha256': CONFIG['harness_sha256'],
          'common_sha256': CONFIG['common_sha256'], 'resume_root': CONFIG['resume_root'] or None, 'fixture': FIXTURE}
(out / 'inputs.json').write_text(json.dumps(jsonable(INPUTS), ensure_ascii=False, indent=2), encoding='utf-8')

spark = (SparkSession.builder.master(CONFIG['spark_master']).appName('NB29a_fold2_build')
         .config('spark.driver.memory', CONFIG['driver_memory'])
         .config('spark.driver.maxResultSize', '4g')
         .config('spark.sql.shuffle.partitions', str(CONFIG['shuffle_partitions']))
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.sql.sources.partitionOverwriteMode', 'dynamic')
         .config('spark.sql.sources.partitionColumnTypeInference.enabled', 'false')
         .config('spark.sql.autoBroadcastJoinThreshold', str(64 * 1024 * 1024))
         .config('spark.sql.execution.arrow.pyspark.enabled', 'true')
         .config('spark.python.worker.reuse', 'false')
         .config('spark.eventLog.enabled', 'true')
         .config('spark.eventLog.dir', (out / 'eventlog').resolve().as_uri())
         .config('spark.local.dir', str(scratch / 'spark'))
         .getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
ENV['pyspark_session'] = spark.version
print('Spark', spark.version, CONFIG['spark_master'])

SHARE = CONFIG['input_min_present_share']
cal = origin_calendar(ORIGINS2)            # window 'SEL' = SEL2, 'EVAL' = EVAL2
cal_s = calendar_sdf(spark, cal)
FIRST2, LAST_TARGET2 = cal['origin'].min(), cal['origin'].max() + pd.Timedelta(days=1)
EVAL2_FIRST = pd.Timestamp(ORIGINS2['EVAL'][0])
dims_table = pd.read_csv(nb17_dims_path)
fold1_hh = pd.read_parquet(fold1_root / 'dim_household.parquet')['meter_id']
figure_style(plt)


def read_series(path):
    return spark.read.parquet(str(path)).withColumn('level', F.col('level').cast('tinyint'))


def run_stage(name, fn):
    """Run a step once; a stage file from an earlier run (resume_root) restores its state and its checks instead."""
    marker = out / 'stages' / f'{name}.json'
    if marker.exists():
        saved = json.loads(marker.read_text(encoding='utf-8'))
        for c in saved['checks']:
            checks.rows.append({**c, 'rule': (c.get('rule') or '') + f" [lấy từ lượt {saved['run_id']}]"})
        checks.flush()
        STAGE_LOG.append({**saved['timing'], 'resumed_from': saved['run_id']})
        print(f'[{name}] đã xong ở lượt {saved["run_id"]}: bỏ qua, dùng lại kết quả')
        return saved['state']
    n0, t0, s0 = len(checks.rows), time.perf_counter(), utc_now()
    state = jsonable(fn())
    timing = {'job': name, 'start_utc': s0, 'end_utc': utc_now(), 'wall_s': round(time.perf_counter() - t0, 2)}
    marker.write_text(json.dumps({'run_id': run_id, 'state': state, 'checks': checks.rows[n0:], 'timing': timing},
                                 ensure_ascii=False, indent=1), encoding='utf-8')
    STAGE_LOG.append({**timing, 'resumed_from': None})
    return state


def finish_infeasible(message, extra):
    summary = {'run_id': run_id, 'notebook': NOTEBOOK, 'fixture': FIXTURE, 'status': 'STOPPED', 'message': message, **extra}
    (out / 'summary.json').write_text(json.dumps(jsonable(summary), ensure_ascii=False, indent=2), encoding='utf-8')
    (out / 'README.md').write_text(f'# {run_id}\n\n{message}\n', encoding='utf-8')
    display(checks.table())
    raise RuntimeError(message)
'''))

# ---------------------------------------------------------------- step 1 panel
CELLS.append(md(r'''
## Bước 1 — Tập hộ cố định fold 2 (quy tắc NB17)

Cửa sổ chọn hộ là `ts_end` ∈ (01/09/2012 00:00, 28/02/2013 00:00], đánh số khe từ 1. Phần SEL₂ là (01/09/2012, 01/11/2012]. Code là bản chép của mục D trong NB17; chỉ các mốc thời gian đổi theo P1.

- **F0:** độ phủ ≥ 95%. Mọi đoạn thiếu dài ≤ 2 khe và có số đo đứng trước; số đo đó được phép nằm tối đa 2 khe trước cửa sổ. Đoạn thiếu ở cuối cửa sổ cũng phải ≤ 2 khe.
- **F1** (nếu F0 < 4.500 hộ): tìm các khe mà ≥ 10% số hộ có dữ liệu phủ cửa sổ cùng thiếu. Các khe này bị che ở **mọi** chuỗi, rồi chấm lại F0 trên lưới còn lại.
- **F2:** như F1, nhưng ngưỡng độ phủ là 90%.

Bậc được dùng là bậc đầu tiên đạt ≥ 4.500 hộ; nếu không bậc nào đạt thì dùng F2.

- Dưới **1.000** hộ: notebook dừng và báo "fold 2 không khả thi".
- Từ **1.000 đến 2.000** hộ: notebook chạy tiếp và ghi độ lệch.
- Notebook báo thêm số hộ chung với 4.367 hộ của V2 (lấy từ DATA fold 1).
'''))

CELLS.append(code(r'''
def stage_panel():
    PW0, PW1 = [pd.Timestamp(x) for x in CONFIG['panel_window_ts_end']]
    W0 = PW0 - pd.Timedelta(minutes=30)
    N_ALL = int((PW1 - W0) / pd.Timedelta(minutes=30))
    N_SEL = int((pd.Timestamp(CONFIG['panel_sel_part_ts_end'][1]) - W0) / pd.Timedelta(minutes=30))
    G = CONFIG['max_fill_gap_slots']
    silver = spark.read.parquet(str(silver_path)).select('meter_id', F.col('source_timestamp').alias('ts'))

    def window_rows():
        lo, hi = W0 - pd.Timedelta(minutes=30 * G), PW1
        return (silver.filter((F.col('ts') > ntz(lo)) & (F.col('ts') <= ntz(hi)))
                .select('meter_id', ((F.col('ts').cast('timestamp').cast('long') - int(W0.timestamp())) / 1800).cast('int').alias('idx')))

    def panel_query(mapping=None):
        d = window_rows()
        if mapping is not None:
            d = d.join(F.broadcast(mapping), 'idx').drop('idx').withColumnRenamed('cidx', 'idx')
        w = Window.partitionBy('meter_id').orderBy('idx')
        d = d.withColumn('prev', F.lag('idx').over(w)).withColumn('gap', F.col('idx') - F.col('prev') - 1)
        in_all, in_sel = F.col('idx') >= 1, F.col('idx').between(1, N_SEL)
        return d.groupBy('meter_id').agg(
            F.sum(in_all.cast('int')).alias('n_all'), F.sum(in_sel.cast('int')).alias('n_sel'),
            F.min('idx').alias('first_idx'), F.max('idx').alias('last_idx'),
            F.max(F.when(in_sel, F.col('idx'))).alias('last_sel_idx'),
            F.max(F.when(in_all, F.col('gap'))).alias('max_gap_all'),
            F.max(F.when(in_sel, F.col('gap'))).alias('max_gap_sel'))

    def load(mapping=None, name='P1_panel'):
        frame = timed(name, lambda: panel_query(mapping).toPandas())
        frame = dims_table[['meter_id']].merge(frame, on='meter_id', how='left')
        frame[['n_all', 'n_sel']] = frame[['n_all', 'n_sel']].fillna(0).astype(int)
        return frame

    pm = load()
    spanning = pm.loc[(pm['first_idx'] <= 1) & (pm['last_idx'] >= N_ALL - G), 'meter_id']
    slot_counts = timed('P1_slot_presence', lambda: window_rows().filter(F.col('idx') >= 1)
                        .join(F.broadcast(spark.createDataFrame(pd.DataFrame({'meter_id': spanning}), 'meter_id string')), 'meter_id')
                        .groupBy('idx').count().toPandas())
    presence = pd.Series(0, index=range(1, N_ALL + 1)).add(slot_counts.set_index('idx')['count'], fill_value=0)
    missing_share = 1 - presence / max(len(spanning), 1)
    masked = missing_share[missing_share >= CONFIG['system_gap_share']].index.to_numpy()
    mask_table = pd.DataFrame({'idx': masked, 'ts_end': [str(W0 + pd.Timedelta(minutes=30 * int(i))) for i in masked],
                               'missing_share': missing_share.loc[masked].to_numpy()})
    mask_table.to_csv(out / 'tables' / 'NB29_system_gap_slots.csv', index=False)
    print(f'Khe sự cố toàn hệ thống (≥{CONFIG["system_gap_share"]:.0%} của {len(spanning)} hộ phủ cửa sổ cùng thiếu): {len(masked)}')
    masked_set = set(masked.tolist())
    keep = [i for i in range(-G + 1, N_ALL + 1) if i not in masked_set]
    kept_window = [i for i in keep if i >= 1]
    rank = {i: k + 1 for k, i in enumerate(kept_window)}
    mapping = spark.createDataFrame(pd.DataFrame({'idx': keep, 'cidx': [i if i <= 0 else rank[i] for i in keep]}))
    N_ALL_M, N_SEL_M = len(kept_window), sum(1 for i in kept_window if i <= N_SEL)
    pm_masked = load(mapping, 'P1_panel_masked') if len(masked) else pm.copy()

    def passes(cov, max_gap, first_idx, last_idx, n_slots, min_cov):
        lead_ok = first_idx.notna() & (first_idx <= 1)
        tail_ok = last_idx.notna() & ((n_slots - last_idx) <= G)
        return (cov >= min_cov) & lead_ok & tail_ok & (max_gap.fillna(0) <= G)

    def evaluate(frame, min_cov, n_all, n_sel):
        full = passes(frame['n_all'] / n_all, frame['max_gap_all'], frame['first_idx'], frame['last_idx'], n_all, min_cov)
        sel = passes(frame['n_sel'] / n_sel, frame['max_gap_sel'], frame['first_idx'], frame['last_sel_idx'], n_sel, min_cov)
        return full, sel

    ladder = []
    for step, frame, min_cov, n_all, n_sel in [('F0', pm, CONFIG['panel_min_coverage'], N_ALL, N_SEL),
                                               ('F1', pm_masked, CONFIG['panel_min_coverage'], N_ALL_M, N_SEL_M),
                                               ('F2', pm_masked, CONFIG['panel_min_coverage_f2'], N_ALL_M, N_SEL_M)]:
        full, sel = evaluate(frame, min_cov, n_all, n_sel)
        ladder.append({'step': step, 'masked_slots': 0 if step == 'F0' else int(len(masked)), 'min_coverage': min_cov,
                       'window_slots': n_all, 'households': int(full.sum()), 'excluded_only_by_eval2': int((sel & ~full).sum())})
    ladder = pd.DataFrame(ladder)
    chosen = next((r for r in ladder.itertuples() if r.households >= CONFIG['panel_min_households']), list(ladder.itertuples())[-1])
    ladder['chosen'] = ladder['step'] == chosen.step
    display(ladder)
    ladder.to_csv(out / 'tables' / 'NB29_panel_ladder.csv', index=False)
    deviation = None if chosen.step == 'F0' else f'F0 = {int(ladder.households[0])} < {CONFIG["panel_min_households"]}: dùng {chosen.step} theo giao thức'
    if chosen.step != 'F0':
        pm, N_USE = pm_masked, N_ALL_M
    else:
        N_USE = N_ALL
    min_cov = chosen.min_coverage
    in_panel, pass_sel = evaluate(pm, min_cov, N_USE, N_SEL if chosen.step == 'F0' else N_SEL_M)
    pm['coverage'] = pm['n_all'] / N_USE
    pm['in_panel'] = in_panel
    pm['pass_sel_only_rule'] = pass_sel
    pm['excluded_only_by_eval2'] = pass_sel & ~in_panel
    pm['reason'] = np.select(
        [in_panel, pm['n_all'] == 0, pm['first_idx'].isna() | (pm['first_idx'] > 1), pm['coverage'] < min_cov,
         pm['max_gap_all'].fillna(0) > G, (N_USE - pm['last_idx']) > G],
        ['IN_PANEL', 'NO_DATA_IN_WINDOW', 'STARTS_AFTER_WINDOW_START', 'COVERAGE_BELOW_MIN', 'GAP_LONGER_THAN_FILL', 'ENDS_BEFORE_WINDOW_END'],
        'OTHER')
    reasons = pm['reason'].value_counts().rename_axis('reason').reset_index(name='households')
    display(reasons)
    reasons.to_csv(out / 'tables' / 'NB29_panel_exclusion_reasons.csv', index=False)
    pm.to_csv(out / 'tables' / 'NB29_panel_by_household.csv', index=False)
    n_panel = int(pm['in_panel'].sum())
    panel_ids = set(pm.loc[pm['in_panel'], 'meter_id'])
    overlap = len(panel_ids & set(fold1_hh))
    state = {'step': chosen.step, 'households': n_panel, 'min_coverage': float(min_cov), 'system_gap_slots': int(len(masked)),
             'mask_ts_end': mask_table['ts_end'].tolist() if chosen.step != 'F0' else [], 'deviation': deviation,
             'ladder': ladder.to_dict('records'), 'reasons': reasons.to_dict('records'),
             'overlap_with_v2_households': overlap, 'v2_households': int(len(fold1_hh)),
             'excluded_only_by_eval2': int(pm['excluded_only_by_eval2'].sum()), 'window_slots_used': N_USE,
             'households_spanning_window': int(len(spanning))}
    checks.add('PANEL_SIZE_REPORTED', True, {k: state[k] for k in ('households', 'step', 'overlap_with_v2_households', 'v2_households',
                                                                    'excluded_only_by_eval2', 'system_gap_slots', 'deviation')},
               rule='Báo cỡ tập hộ, bậc F0/F1/F2 được dùng và số hộ chung với tập hộ V2')
    ok = n_panel >= CONFIG['panel_stop_below']
    checks.add('PANEL_AT_LEAST_1000', ok, n_panel, rule=f"≥ {CONFIG['panel_stop_below']} hộ; FAIL thì dừng: fold 2 không khả thi")
    if not ok:
        finish_infeasible(f'fold 2 không khả thi: tập hộ chỉ có {n_panel} hộ (< {CONFIG["panel_stop_below"]}).', {'panel': state})
    checks.add('PANEL_AT_LEAST_2000', n_panel >= CONFIG['panel_deviation_below'], n_panel, blocking=False,
               rule=f"{CONFIG['panel_stop_below']}–{CONFIG['panel_deviation_below']} hộ: chạy tiếp và ghi độ lệch")
    return state


PANEL = run_stage('panel', stage_panel)
print({k: PANEL[k] for k in ('households', 'step', 'overlap_with_v2_households', 'system_gap_slots')})
'''))

# ---------------------------------------------------------------- step 2 hierarchy
CELLS.append(md(r'''
## Bước 2 — Phân cấp fold 2 (logic NB18)

- **Ô L2:** ACORN gom theo NB17. Ô L2 dưới 5 hộ gộp vào Other-U của cùng tariff.
- **Lộ giả lập:** `row_number() over (partition by tariff, acorn_grp order by xxhash64(meter_id, 20131101))`, mỗi lộ 50 hộ. Lộ cuối dưới 25 hộ gộp vào lộ trước; ô dưới 50 hộ thành một lộ.
- **L4:** lưới đầy đủ từ 23/11/2011 00:30 đến 01/03/2013 00:00, forward-fill tối đa 2 khe. Các khe của mặt nạ F1/F2 (nếu có) bị đặt null ở mọi chuỗi.
- **L0–L3:** tính bằng một `ROLLUP`.
- **Thang đo D6** trên (01/03/2012, 01/09/2012]: chuỗi tổng hợp dùng trung bình mỗi hộ có mặt ở các khe có ≥ 95% số hộ. Hộ có s48 = 0, hoặc không có cặp khe nào để tính s48, thì `mase_eligible = false` (D7).

**Đặc điểm của fold 2.** Nhiều công tơ chỉ bắt đầu ghi từ tháng 4–7/2012. Vì vậy thang đo của chuỗi tổng hợp được ước lượng trên ít cặp khe hơn so với V2. Check `SCALE_PAIRS_AGGREGATES` báo con số này; đây là check thông tin, không chặn.

**Check:** `COHERENT_HIERARCHY`: |y_cha − Σ y_con| < 10⁻⁶ ở mọi khe, tính trên toàn bảng.
'''))

CELLS.append(code(r'''
def stage_hierarchy():
    pm = pd.read_csv(out / 'tables' / 'NB29_panel_by_household.csv')
    panel_ids = pm.loc[pm['in_panel'].astype(bool), 'meter_id']
    hh = dims_table[dims_table['meter_id'].isin(panel_ids)][['meter_id', 'silver_tariff', 'acorn_group_v2']].copy()
    hh.columns = ['meter_id', 'tariff', 'acorn_grp']
    hh['acorn_grp'] = hh['acorn_grp'].replace({'Unknown': 'Other-U'})
    checks.require('PANEL_HAS_DIMS', len(hh) == len(panel_ids) and hh['tariff'].notna().all(), len(hh), rule='Mỗi hộ trong tập hộ có tariff/ACORN')
    k = CONFIG['privacy_k']
    cell_n = hh.groupby(['tariff', 'acorn_grp'])['meter_id'].transform('size')
    merged_cells = sorted(set(map(tuple, hh.loc[cell_n < k, ['tariff', 'acorn_grp']].values.tolist())))
    hh.loc[cell_n < k, 'acorn_grp'] = 'Other-U'
    size, minimum, seed = CONFIG['feeder_size'], CONFIG['feeder_min'], CONFIG['feeder_seed']
    sdf = spark.createDataFrame(hh)
    cell = Window.partitionBy('tariff', 'acorn_grp')
    rn = F.row_number().over(cell.orderBy(F.xxhash64('meter_id', F.lit(seed)), 'meter_id'))
    n = F.count('*').over(cell)
    full = F.floor(n / size)
    raw = F.floor((rn - 1) / size)
    last_ok = F.when(n % size >= minimum, full).otherwise(full - 1)
    sdf = sdf.withColumn('feeder_idx', F.when(n < size, F.lit(0)).otherwise(F.least(raw, last_ok)).cast('int'))
    hh = sdf.toPandas().sort_values('meter_id').reset_index(drop=True)
    hh['feeder_id'] = hh['tariff'] + '/' + hh['acorn_grp'] + '/F' + hh['feeder_idx'].map(lambda v: f'{int(v):03d}')
    hh['l1_id'] = 'Total/' + hh['tariff']
    hh['l2_id'] = hh['l1_id'] + '/' + hh['acorn_grp']
    hh['l3_id'] = 'Total/' + hh['feeder_id']
    hh['l4_id'] = hh['l3_id'] + '/' + hh['meter_id']
    hh['seed_main'] = seed
    fsz = hh.groupby(['tariff', 'acorn_grp', 'feeder_id']).size().rename('households').reset_index()
    cells = hh.groupby(['tariff', 'acorn_grp']).size().rename('cell_households')
    fsz = fsz.join(cells, on=['tariff', 'acorn_grp'])
    fsz['whole_cell'] = fsz['households'] == fsz['cell_households']
    checks.add('FEEDER_SIZE_RULE', bool(((fsz['households'].between(minimum, size + minimum - 1)) | fsz['whole_cell']).all()),
               fsz['households'].describe().round(1).to_dict(), rule=f'Mỗi lộ {minimum}–{size + minimum - 1} hộ, trừ lộ là cả ô L2')
    checks.add('FEEDER_IN_ONE_L2', int(hh.groupby('feeder_id')['l2_id'].nunique().max()) == 1, 'mỗi lộ nằm trọn một ô L2')
    checks.add('L2_CELLS_AT_LEAST_K', bool((cells >= k).all()), cells.to_dict(), blocking=False,
               rule=f'NB18: mọi ô L2 ≥ {k} hộ sau khi gộp (báo cáo như NB18; ô dưới ngưỡng có is_public = false)')
    hh.to_parquet(data2 / 'dim_household.parquet', index=False)

    mask_ts = pd.to_datetime(pd.Series(PANEL['mask_ts_end'], dtype='object'))
    h0, h1 = pd.Timestamp(CONFIG['grid_start']), pd.Timestamp(CONFIG['grid_end'])
    n_slots = int((h1 - h0) / pd.Timedelta(minutes=30)) + 1
    print(f'Lưới L4: {h0} → {h1}, {n_slots:,} khe × {len(hh):,} hộ = {n_slots * len(hh):,} dòng'.replace(',', '.'))
    slots = spark.range(n_slots).select((F.lit(int(h0.timestamp())) + F.col('id') * 1800).cast('timestamp').cast('timestamp_ntz').alias('ds'))
    grid = slots.crossJoin(F.broadcast(spark.createDataFrame(hh[['meter_id', 'l4_id']])))
    silver = (spark.read.parquet(str(silver_path))
              .select('meter_id', F.col('source_timestamp').alias('ds'), F.col('energy_kwh').alias('y_raw'))
              .filter((F.col('ds') >= ntz(h0)) & (F.col('ds') <= ntz(h1)))
              .join(F.broadcast(spark.createDataFrame(hh[['meter_id']])), 'meter_id'))
    mask_df = F.broadcast(spark.createDataFrame(pd.DataFrame({'ds': mask_ts.dt.strftime('%Y-%m-%d %H:%M:%S').tolist(),
                                                              'is_masked': [True] * len(mask_ts)}), 'ds string, is_masked boolean')
                          .withColumn('ds', F.col('ds').cast('timestamp_ntz')))
    fill = Window.partitionBy('meter_id').orderBy('ds').rowsBetween(-CONFIG['max_fill_gap_slots'], 0)
    l4 = (grid.join(silver, ['meter_id', 'ds'], 'left')
          .join(mask_df, 'ds', 'left').withColumn('is_masked', F.coalesce('is_masked', F.lit(False)))
          .withColumn('y_obs', F.when(~F.col('is_masked'), F.col('y_raw')))
          .withColumn('y', F.last('y_obs', ignorenulls=True).over(fill))
          .withColumn('y', F.when(F.col('is_masked'), F.lit(None)).otherwise(F.col('y')).cast('double'))
          .withColumn('filled', (F.col('y_obs').isNull() & F.col('y').isNotNull()).cast('int')))
    l4_path = str(scratch / 'l4_stage.parquet')
    timed('P2_L4_grid_fill', lambda: l4.select('meter_id', 'l4_id', 'ds', 'y', 'is_masked', 'filled').write.mode('overwrite').parquet(l4_path))
    l4 = spark.read.parquet(l4_path)
    PW0, PW1 = CONFIG['panel_window_ts_end']
    in_window = (F.col('ds') >= ntz(PW0)) & (F.col('ds') <= ntz(PW1))
    stats = timed('P2_L4_checks', lambda: l4.agg(
        F.count('*').alias('rows'), F.sum('filled').alias('filled'), F.sum(F.col('y').isNull().cast('long')).alias('null_all'),
        F.sum((in_window & F.col('y').isNull() & ~F.col('is_masked')).cast('long')).alias('null_window_unmasked'),
        F.sum(F.col('is_masked').cast('long')).alias('masked_rows')).first().asDict())
    print(stats)
    checks.require('L4_ROWS', stats['rows'] == n_slots * len(hh), stats['rows'], rule='Lưới đầy đủ: số khe × số hộ')
    checks.require('MASKED_ROWS', stats['masked_rows'] == len(mask_ts) * len(hh), stats['masked_rows'], rule='Khe bị che × số hộ')
    checks.add('L4_WINDOW_COMPLETE_EXCEPT_MASK', stats['null_window_unmasked'] <= len(hh), stats['null_window_unmasked'], blocking=False,
               rule='Trong cửa sổ chọn hộ, ngoài mặt nạ, gần như không còn khe null sau khi điền (NB18)')

    attrs = F.broadcast(spark.createDataFrame(hh[['meter_id', 'tariff', 'acorn_grp', 'feeder_id']]))
    l4.join(attrs, 'meter_id').createOrReplaceTempView('l4_attr')
    agg = spark.sql('SELECT ds, tariff, acorn_grp, feeder_id, GROUPING_ID() AS gid, SUM(y) AS y, COUNT(y) AS n_meters, '
                    'COUNT(*) AS n_expected, MAX(CAST(is_masked AS INT)) AS masked FROM l4_attr GROUP BY ds, ROLLUP(tariff, acorn_grp, feeder_id)')
    level_of_gid = F.when(F.col('gid') == 0, 3).when(F.col('gid') == 1, 2).when(F.col('gid') == 3, 1).when(F.col('gid') == 7, 0)
    agg = (agg.withColumn('level', level_of_gid.cast('tinyint'))
           .withColumn('unique_id', F.when(F.col('level') == 0, F.lit('Total'))
                       .when(F.col('level') == 1, F.concat_ws('/', F.lit('Total'), 'tariff'))
                       .when(F.col('level') == 2, F.concat_ws('/', F.lit('Total'), 'tariff', 'acorn_grp'))
                       .otherwise(F.concat_ws('/', F.lit('Total'), 'feeder_id')))
           .select('unique_id', 'level', 'ds', F.col('y').cast('double').alias('y'), F.col('n_meters').cast('int'),
                   F.col('n_expected').cast('int'), (F.col('masked') == 1).alias('is_masked')))
    bottom = l4.select(F.col('l4_id').alias('unique_id'), F.lit(4).cast('tinyint').alias('level'), 'ds', 'y',
                       F.col('y').isNotNull().cast('int').alias('n_meters'), F.lit(1).alias('n_expected'), 'is_masked')
    series_w = (agg.unionByName(bottom)
                .withColumn('is_complete', (F.col('n_meters') == F.col('n_expected')) & ~F.col('is_masked'))
                .withColumn('y', F.when(F.col('is_masked'), F.lit(None)).otherwise(F.col('y'))))
    timed('P2_rollup_write', lambda: series_w.repartition(CONFIG['output_files_per_level'], 'level', 'unique_id')
          .sortWithinPartitions('unique_id', 'ds').write.mode('overwrite').partitionBy('level').option('compression', 'zstd')
          .parquet(str(data2 / 'series_all_levels')))
    series_r = read_series(data2 / 'series_all_levels')

    n_series_expected = 1 + hh['tariff'].nunique() + hh['l2_id'].nunique() + hh['feeder_id'].nunique() + len(hh)
    per_level = timed('P2_counts', lambda: series_r.groupBy('level').agg(F.countDistinct('unique_id').alias('series'),
                                                                        F.count('*').alias('rows')).toPandas().sort_values('level'))
    display(per_level)
    checks.require('SERIES_COUNT', int(per_level['series'].sum()) == n_series_expected, (int(per_level['series'].sum()), n_series_expected))
    checks.require('FULL_GRID', bool((per_level['rows'] == per_level['series'] * n_slots).all()), per_level.to_dict('records'))
    dups = timed('P2_unique', lambda: series_r.groupBy('unique_id', 'ds').count().filter('count > 1').count())
    checks.require('UNIQUE_KEY', dups == 0, dups, rule='(unique_id, ds) không trùng')
    parent_of = pd.concat([
        pd.DataFrame({'unique_id': hh['l4_id'], 'parent_id': hh['l3_id']}),
        hh[['l3_id', 'l2_id']].drop_duplicates().rename(columns={'l3_id': 'unique_id', 'l2_id': 'parent_id'}),
        hh[['l2_id', 'l1_id']].drop_duplicates().rename(columns={'l2_id': 'unique_id', 'l1_id': 'parent_id'}),
        hh[['l1_id']].drop_duplicates().rename(columns={'l1_id': 'unique_id'}).assign(parent_id='Total')])
    children = (series_r.join(F.broadcast(spark.createDataFrame(parent_of)), 'unique_id').groupBy('parent_id', 'ds')
                .agg(F.sum('y').alias('y_children'), F.sum('n_meters').alias('n_children')))
    parents = series_r.select(F.col('unique_id').alias('parent_id'), 'ds', 'y', 'n_meters')
    coh = timed('P2_coherence', lambda: parents.join(children, ['parent_id', 'ds']).agg(
        F.max(F.abs(F.col('y') - F.col('y_children'))).alias('max_abs_err'),
        F.sum((F.col('n_meters') != F.col('n_children')).cast('long')).alias('n_mismatch'),
        F.sum((F.col('y').isNull() != F.col('y_children').isNull()).cast('long')).alias('null_mismatch'),
        F.count('*').alias('pairs')).first().asDict())
    checks.require('COHERENT_HIERARCHY', (coh['max_abs_err'] or 0.0) < CONFIG['coherence_tolerance'] and coh['n_mismatch'] == 0
                   and coh['null_mismatch'] == 0, coh, rule='|y_cha − Σ y_con| < 1e-6 ở mọi khe (toàn bảng), n_meters cộng đúng')
    mask_ok = timed('P2_mask', lambda: series_r.filter(F.col('is_masked')).agg(F.sum(F.col('y').isNotNull().cast('long'))).first()[0])
    checks.require('MASK_NULL_EVERYWHERE', (mask_ok or 0) == 0, mask_ok, rule='Khe bị che có y null ở mọi chuỗi')

    s0, s1 = [pd.Timestamp(x) for x in CONFIG['scale_window_ts_end']]
    lagw = Window.partitionBy('unique_id').orderBy('ds')
    scale = (series_r.filter((F.col('ds') >= ntz(s0 - pd.Timedelta(days=1))) & (F.col('ds') <= ntz(s1)))
             .withColumn('ok', ~F.col('is_masked') & (F.col('n_meters') >= F.ceil(F.col('n_expected') * CONFIG['scale_min_present_share']))
                         & (F.col('n_meters') > 0))
             .withColumn('ybar', F.when(F.col('ok'), F.col('y') / F.col('n_meters')))
             .withColumn('ybar48', F.lag('ybar', 48).over(lagw))
             .filter(F.col('ds') >= ntz(s0)))
    pair = F.col('ybar').isNotNull() & F.col('ybar48').isNotNull()
    d28 = s1 - pd.Timedelta(days=28)
    scale_stats = timed('P2_scale', lambda: scale.groupBy('unique_id').agg(
        (F.first('n_expected') * F.avg(F.when(pair, F.abs(F.col('ybar') - F.col('ybar48'))))).alias('s48_mae'),
        (F.first('n_expected') ** 2 * F.avg(F.when(pair, (F.col('ybar') - F.col('ybar48')) ** 2))).alias('s48_mse'),
        F.sum(pair.cast('int')).alias('s48_pairs'),
        (F.first('n_expected') * F.avg('ybar')).alias('mean_load_scale'),
        (F.first('n_expected') * F.avg(F.when(F.col('ds') > ntz(d28), F.col('ybar'))) * 28 * 48).alias('energy_28d'),
        F.avg(F.col('is_complete').cast('double')).alias('complete_share_scale'),
        F.avg(F.col('ok').cast('double')).alias('eligible_share_scale')).toPandas())
    rows = [{'unique_id': 'Total', 'level': 0, 'parent_id': None, 'tariff': None, 'acorn_grp': None, 'feeder_id': None, 'n_households': len(hh)}]
    for t, g in hh.groupby('tariff'):
        rows.append({'unique_id': f'Total/{t}', 'level': 1, 'parent_id': 'Total', 'tariff': t, 'acorn_grp': None, 'feeder_id': None, 'n_households': len(g)})
    for (t, a), g in hh.groupby(['tariff', 'acorn_grp']):
        rows.append({'unique_id': f'Total/{t}/{a}', 'level': 2, 'parent_id': f'Total/{t}', 'tariff': t, 'acorn_grp': a, 'feeder_id': None,
                     'n_households': len(g)})
    for (t, a, f), g in hh.groupby(['tariff', 'acorn_grp', 'feeder_id']):
        rows.append({'unique_id': f'Total/{f}', 'level': 3, 'parent_id': f'Total/{t}/{a}', 'tariff': t, 'acorn_grp': a, 'feeder_id': f,
                     'n_households': len(g)})
    l4_dim = hh.assign(unique_id=hh['l4_id'], level=4, parent_id=hh['l3_id'], n_households=1)[
        ['unique_id', 'level', 'parent_id', 'tariff', 'acorn_grp', 'feeder_id', 'n_households']]
    dim_series = pd.concat([pd.DataFrame(rows), l4_dim], ignore_index=True).merge(scale_stats, on='unique_id', how='left')
    dim_series['is_public'] = (dim_series['level'] <= 3) & (dim_series['n_households'] >= k)
    dim_series['is_proxy_feeder'] = dim_series['level'] == 3
    dim_series['mase_eligible'] = dim_series['s48_mae'].gt(0)
    dim_series = dim_series.sort_values(['level', 'unique_id']).reset_index(drop=True)
    dim_series.to_parquet(data2 / 'dim_series.parquet', index=False)
    agg_s = dim_series[dim_series['level'] < 4]
    checks.add('SCALE_DEFINED_ALL_AGGREGATES', bool(agg_s['s48_mae'].gt(0).all()),
               {'undefined': agg_s.loc[~agg_s['s48_mae'].gt(0), 'unique_id'].tolist()}, rule='s48 > 0 cho mọi chuỗi L0–L3 (D6)', blocking=False)
    no_scale = dim_series.loc[~dim_series['mase_eligible'], ['unique_id', 'level', 's48_mae', 'mean_load_scale', 's48_pairs']]
    no_scale.to_csv(out / 'tables' / 'NB29_series_without_mase_scale.csv', index=False)
    checks.add('MASE_ELIGIBLE_REPORTED', True, {'not_eligible': int(len(no_scale)), 'by_level': no_scale['level'].value_counts().to_dict()},
               rule='D7: s48 = 0 hoặc không có cặp khe → mase_eligible = false; báo số chuỗi')
    need_pairs = 0.5 * 48 * (s1 - s0).days
    checks.add('SCALE_PAIRS_AGGREGATES', bool(agg_s['s48_pairs'].min() >= need_pairs),
               {'min_pairs': int(agg_s['s48_pairs'].min()), 'median_pairs': float(agg_s['s48_pairs'].median()), 'rule_pairs': need_pairs,
                'L0_pairs': int(agg_s.loc[agg_s['level'] == 0, 's48_pairs'].iloc[0])}, blocking=False,
               rule='NB18: chuỗi tổng hợp có ≥ 50% cặp khe đủ điều kiện trong cửa sổ thang đo; fold 2 dự kiến thấp hơn vì công tơ bắt đầu muộn')

    order = dim_series['unique_id'].tolist()
    bottom_ids = dim_series.loc[dim_series['level'] == 4, 'unique_id'].tolist()
    col_of = {u: i for i, u in enumerate(bottom_ids)}
    row_of = {u: i for i, u in enumerate(order)}
    anc = hh.set_index('l4_id')[['l3_id', 'l2_id', 'l1_id']]
    ri, ci = [], []
    for b in bottom_ids:
        for u in ['Total', anc.at[b, 'l1_id'], anc.at[b, 'l2_id'], anc.at[b, 'l3_id'], b]:
            ri.append(row_of[u]); ci.append(col_of[b])
    S = sp.csr_matrix((np.ones(len(ri)), (ri, ci)), shape=(len(order), len(bottom_ids)))
    checks.require('S_SHAPE', S.shape == (n_series_expected, len(hh)) and S.nnz == 5 * len(hh), (S.shape, S.nnz))
    sp.save_npz(data2 / 'S.npz', S)
    (data2 / 'series_order.json').write_text(json.dumps({'rows': order, 'columns': bottom_ids}), encoding='utf-8')
    (data2 / 'tags.json').write_text(json.dumps({f'L{l}': dim_series.loc[dim_series['level'] == l, 'unique_id'].tolist() for l in range(5)}),
                                     encoding='utf-8')

    lvl = dim_series.groupby('level').agg(series=('unique_id', 'size'), households_min=('n_households', 'min'),
                                          households_max=('n_households', 'max'), public=('is_public', 'sum'),
                                          mase_eligible=('mase_eligible', 'sum'), s48_median=('s48_mae', 'median'),
                                          s48_pairs_min=('s48_pairs', 'min')).reset_index()
    cl = fsz.groupby(['tariff', 'acorn_grp']).agg(households=('households', 'sum'), feeders=('feeder_id', 'nunique'),
                                                  feeder_households_min=('households', 'min'),
                                                  feeder_households_max=('households', 'max')).reset_index()
    counts = pd.concat([lvl.assign(section='level'), cl.assign(section='l2_cell')], ignore_index=True)
    counts = counts[['section'] + [c for c in counts.columns if c != 'section']]
    counts.to_csv(out / 'tables' / 'NB29_hierarchy_counts.csv', index=False)
    display(counts)
    man = write_manifest(data2, 'DATA_MANIFEST.json', 'data_files_manifest_sha256',
                         {'run_id': run_id, 'notebook': NOTEBOOK, 'fold': 2, 'protocol_tag': CONFIG['protocol_tag'],
                          'protocol_commit': CONFIG['protocol_commit'], 'history': [CONFIG['grid_start'], CONFIG['grid_end']],
                          'n_slots': n_slots, 'n_series': int(per_level['series'].sum()), 'households': len(hh),
                          'feeders_main_seed': int(fsz['feeder_id'].nunique()), 'panel_step': PANEL['step'], 'fixture': FIXTURE})
    return {'n_series': int(per_level['series'].sum()), 'households': len(hh), 'feeders': int(fsz['feeder_id'].nunique()),
            'merged_L2_cells': merged_cells, 'n_slots': n_slots, 'per_level': per_level.to_dict('records'), 'coherence': coh,
            'L4_stats': stats, 'mase_not_eligible': int(len(no_scale)), 'scale_pairs_L0': int(agg_s.loc[agg_s['level'] == 0, 's48_pairs'].iloc[0]),
            'data2_manifest_sha256': man['data_files_manifest_sha256']}


HIER = run_stage('hierarchy', stage_hierarchy)
dims = pd.read_parquet(data2 / 'dim_series.parquet')
hh = pd.read_parquet(data2 / 'dim_household.parquet')
series = read_series(data2 / 'series_all_levels')
N_SERIES, N_HH = len(dims), len(hh)
N_AGG = int((dims['level'] < 4).sum())
print({k: HIER[k] for k in ('n_series', 'households', 'feeders', 'data2_manifest_sha256')})
'''))

# ---------------------------------------------------------------- step 3 baselines + local
CELLS.append(md(r'''
## Bước 3 — Baseline và mô hình local

**SN48, SN336, SWA7** (`dayahead_baselines` của harness, đầu vào theo D8) cho mọi chuỗi và mọi origin của SEL₂ ∪ EVAL₂. Thứ tự dự phòng theo R3.

**AutoETS_ZZA, AutoTheta** (`local_forecasts` của harness, D9) cho L0–L3:

- cửa sổ 8 tuần;
- ngày refit là origin đầu tiên, mỗi 7 ngày sau đó, và 01/11/2012;
- các ngày khác gọi `forward()`;
- khe thiếu được điền nhân quả theo D9(a).

Lần fit hoặc forward nào lỗi thì lùi về SN48 (status `fallback_sn48`).

**Check:** đủ dòng, khóa không trùng, không dữ liệu sau origin (`info_max_ds ≤ origin`), và mọi lần fit ETS có thành phần mùa vụ (D10). Tỷ lệ dự phòng là check thông tin. Đầu tháng 9/2012, chuỗi tổng hợp có thể thiếu đầu vào vì công tơ bắt đầu muộn.
'''))

CELLS.append(code(r'''
def fc_audit(models, exact_origin):
    fcs = spark.read.parquet(str(fc_path)).filter(F.col('model').isin(list(models)))
    la = (F.col('info_max_ds') != F.col('origin')) if exact_origin else (F.col('info_max_ds') > F.col('origin'))
    a = fcs.join(cal_s.select('origin', 'window'), 'origin').groupBy('model', 'level', 'window').agg(
        F.count('*').alias('rows'), F.countDistinct('unique_id').alias('series'), F.sum(la.cast('long')).alias('lookahead'),
        F.sum((F.col('ds') != F.expr('timestampadd(MINUTE, 30 * h, origin)')).cast('long')).alias('bad_ds'),
        F.sum(F.col('yhat').isNull().cast('long')).alias('null_yhat'), F.min('yhat').alias('min_yhat')).toPandas()
    st = fcs.groupBy('model', 'status').count().toPandas()
    dups = fcs.groupBy('model', 'unique_id', 'origin', 'h').count().filter('count > 1').count()
    return a.sort_values(['model', 'level', 'window']), st, dups


def stage_baselines():
    fc = dayahead_baselines(series, cal, cal_s, run_id, SHARE)
    timed('P3_baselines', lambda: write_forecasts(fc, fc_path, CONFIG['forecast_write_partitions']))
    audit, st, dups = timed('P3_audit', lambda: fc_audit(['SN48', 'SN336', 'SWA7'], exact_origin=False))
    audit.to_csv(out / 'tables' / 'NB29_forecast_audit_baselines.csv', index=False)
    st.to_csv(out / 'tables' / 'NB29_forecast_status_baselines.csv', index=False)
    display(st)
    rows = audit.groupby('model')['rows'].sum().to_dict()
    exp = N_SERIES * len(cal) * DA_H
    checks.require('BASELINE_ROWS', rows == {m: exp for m in ('SN48', 'SN336', 'SWA7')}, {'got': rows, 'expected_each': exp})
    checks.require('BASELINE_KEY_UNIQUE', dups == 0, dups)
    checks.require('BASELINE_NO_LOOKAHEAD', int(audit[['lookahead', 'bad_ds']].to_numpy().sum()) == 0,
                   audit[['lookahead', 'bad_ds']].sum().to_dict(), rule='info_max_ds ≤ origin; ds = origin + 30·h phút')
    miss = st[st['status'] == 'missing'].groupby('model')['count'].sum().to_dict()
    checks.add('BASELINE_STATUS', True, {'missing_rows': miss, 'status': st.to_dict('records')}, blocking=False,
               rule='Báo dòng dự phòng/thiếu theo R3 (không chặn)')
    return {'rows': rows, 'missing': miss}


BASE = run_stage('baselines', stage_baselines)

SERIES_COLS = ['unique_id', 'level', F.col('ds').cast('string').alias('ds'), 'y', 'n_meters', 'n_expected', 'is_masked', 'is_complete']


def stage_local():
    refit = ((cal['origin'] - FIRST2).dt.days % 7 == 0) | (cal['origin'] == EVAL2_FIRST)
    origins_b, refits_b = cal['origin'].tolist(), cal.loc[refit, 'origin'].tolist()
    models_b, share = list(CONFIG['local_models']), SHARE
    max_level = CONFIG['local_max_level']
    n_loc = int((dims['level'] <= max_level).sum())
    print(f'{n_loc} chuỗi L0–L{max_level} × {len(cal)} origin × {models_b}; refit {len(refits_b)} ngày')

    def udf_local(pdf):
        return local_forecasts(pdf, origins_b, refits_b, models_b, share)

    spark.conf.set('spark.sql.shuffle.partitions', str(int(min(n_loc, CONFIG['max_local_partitions']))))
    inp = series.filter((F.col('level') <= max_level) & (F.col('ds') >= ntz(CONFIG['local_history_start'])) & (F.col('ds') <= ntz(cal['origin'].max())))
    raw = to_store(inp.select(*SERIES_COLS).groupBy('unique_id').applyInPandas(udf_local, LOCAL_OUT_SCHEMA), run_id)
    raw_path = scratch / 'local_raw'
    spark.sparkContext.setJobGroup('P3_local', 'local models')
    timed('P3_local_models', lambda: raw.write.mode('overwrite').parquet(str(raw_path)))
    spark.conf.set('spark.sql.shuffle.partitions', str(CONFIG['shuffle_partitions']))
    raw = spark.read.parquet(str(raw_path))
    timed('P3_local_store', lambda: write_forecasts(raw.select(*FORECAST_COLUMNS), fc_path, CONFIG['forecast_write_partitions']))
    cost = raw.groupBy('model', 'level', 'status').agg(F.count('*').alias('rows'), F.sum('cost_s').alias('core_s')).toPandas()
    cost.to_csv(out / 'tables' / 'NB29_local_status_cost.csv', index=False)
    specs = raw.filter((F.col('model') == 'AutoETS_ZZA') & (F.col('h') == 1)).groupBy('fitted_spec').count().toPandas()
    specs.to_csv(out / 'tables' / 'NB29_ets_fitted_specs.csv', index=False)
    audit, st, dups = timed('P3_local_audit', lambda: fc_audit(models_b, exact_origin=True))
    audit.to_csv(out / 'tables' / 'NB29_forecast_audit_local.csv', index=False)
    display(st)
    rows = audit.groupby('model')['rows'].sum().to_dict()
    exp = n_loc * len(cal) * DA_H
    checks.require('LOCAL_ROWS', rows == {m: exp for m in models_b}, {'got': rows, 'expected_each': exp})
    checks.require('LOCAL_KEY_UNIQUE', dups == 0, dups)
    checks.require('LOCAL_NO_LOOKAHEAD', int(audit[['lookahead', 'bad_ds']].to_numpy().sum()) == 0, audit[['lookahead', 'bad_ds']].sum().to_dict(),
                   rule='info_max_ds = origin (cửa sổ 8 tuần kết thúc tại origin)')
    fitted = specs[specs['fitted_spec'] != '']
    checks.require('SEASONAL_COMPONENT', len(fitted) > 0 and bool(fitted['fitted_spec'].str.match(r'^ETS\(.,.+,[AM]\)$').all()),
                   specs.set_index('fitted_spec')['count'].to_dict(), rule='D10: mọi lần fit AutoETS_ZZA có thành phần mùa vụ')
    fbm = st.assign(fb=st['status'].isin(['fallback_sn48', 'missing']) * st['count']).groupby('model')[['fb', 'count']].sum()
    fb = (fbm['fb'] / fbm['count']).astype(float).to_dict()
    checks.add('LOCAL_FALLBACK_SHARE', all(v < 0.05 for v in fb.values()), fb, blocking=False,
               rule='NB20: tỷ lệ dự phòng < 5% (thông tin; đầu SEL2 có thể thiếu đầu vào vì công tơ bắt đầu muộn)')
    return {'rows': rows, 'fallback_share': fb, 'refit_days': [str(d) for d in refits_b],
            'core_s': float(cost['core_s'].sum())}


LOCAL = run_stage('local', stage_local)
'''))

# ---------------------------------------------------------------- step 4 GBM
CELLS.append(md(r'''
## Bước 4 — GBM (NB21, NB21b) và check thông tin sau origin

**Đặc trưng.** `dayahead_features` của harness dựng đặc trưng cho mọi chuỗi, với ds từ 23/11/2011 đến 28/02/2013. Lịch ngày lễ lấy theo sửa đổi A1.

**`NO_INFO_AFTER_ORIGIN`.** Notebook chọn 50 cặp (chuỗi, origin) ngẫu nhiên với seed 20131101. Với mỗi cặp:

- `reference_features` (pandas) tính lại đặc trưng từ **chỉ** các dòng `ds ≤ origin`, rồi so với bảng đặc trưng Spark;
- `reference_dayahead` cũng tính lại SN48/SN336/SWA7 từ các dòng đó, rồi so với kho.

Notebook ghi lại max(ts_end) đã đọc. Hai bên khớp nghĩa là các dự báo đó không dùng dữ liệu sau origin.

**Fit.** Siêu tham số cố định (D11b). Mỗi mô hình được fit hai lần:

- **mô hình cho SEL₂:** nhãn có `ds ≤ 01/09/2012 00:00`;
- **mô hình cho EVAL₂:** nhãn có `ds ≤ 01/11/2012 00:00`.

| Mô hình | Dữ liệu | Mất mát, trọng số |
|---|---|---|
| GBM_agg | L0–L3, 100% (thiếu bộ nhớ thì 30%, rồi 10%) | MAE, ν/s48 |
| GBM_L4 | L4, 100% (thiếu bộ nhớ thì 30%, rồi 10%) | MAE, ν/s48 |
| GBM_L4_kwh | L4, 30% (D12) | bình phương, `weight_kwh` |
| GBM_L4_kwh_BU | tổng GBM_L4_kwh của các hộ con | — |

Mỗi lần fit thử SparkXGB hai lần, rồi chuyển sang XGBoost một nút (D11h). Đường train và mức dữ liệu thực dùng đều được ghi lại.

**`GBM_TRAIN_BEFORE_SEL2`** đọc max(ds) thật của từng tập train.
'''))

CELLS.append(code(r'''
def stage_gbm():
    G = {}
    tail = [x for x in CONFIG['holidays'] if x >= ENGLAND_BANK_HOLIDAYS[0]]
    checks.require('HOLIDAYS_MATCH_HARNESS', tail == ENGLAND_BANK_HOLIDAYS, {'config_from_2012_08_27': tail, 'harness': ENGLAND_BANK_HOLIDAYS},
                   rule='A1: danh sách NB29 trùng ENGLAND_BANK_HOLIDAYS của harness ở mọi ngày từ 27/08/2012')
    try:
        import holidays as _hol
        pkg = sorted(str(d) for d in _hol.country_holidays('GB', subdiv='ENG', years=[2011, 2012, 2013, 2014])
                     if '2011-11-01' <= str(d) <= '2014-02-28' and pd.Timestamp(d).dayofweek < 5)
        checks.add('HOLIDAYS_MATCH_PACKAGE', pkg == list(CONFIG['holidays']), {'package': pkg},
                   rule='A1: danh sách = gói holidays (GB, ENG, ngày thường, 01/11/2011–28/02/2014)')
    except ImportError:
        checks.add('HOLIDAYS_MATCH_PACKAGE', True, 'gói holidays không có', skip=True)

    static = series_static(dims)
    feat_path = scratch / 'features_dayahead'
    spark.sparkContext.setJobGroup('P4_features', 'day-ahead feature table')
    fdf = dayahead_features(spark, series, static, CONFIG['gbm_train_start'], LAST_TARGET2, SHARE, holidays=list(CONFIG['holidays']))
    fdf = fdf.withColumn('grp', F.when(F.col('level') == 4, F.lit('L4')).otherwise(F.lit('AGG')))
    timed('P4_features', lambda: fdf.repartition(CONFIG['feature_files'], 'grp', 'unique_id').write.mode('overwrite')
          .partitionBy('grp').option('compression', 'zstd').parquet(str(feat_path)))
    feat = spark.read.parquet(str(feat_path))
    n_slots_f = int((LAST_TARGET2 - pd.Timestamp(CONFIG['gbm_train_start'])) / pd.Timedelta(minutes=30))
    fa = timed('P4_feature_audit', lambda: feat.groupBy('grp').agg(
        F.count('*').alias('rows'), F.countDistinct('unique_id').alias('series'),
        F.sum(F.col('label').isNull().cast('long')).alias('no_label'),
        F.sum((F.col('label').isNull() != F.col('y').isNull()).cast('long')).alias('label_mismatch')).toPandas())
    display(fa)
    checks.require('FEATURE_ROWS', int(fa['rows'].sum()) == N_SERIES * n_slots_f, {'rows': int(fa['rows'].sum()), 'expected': N_SERIES * n_slots_f})
    checks.require('LABEL_MATCHES_Y', int(fa['label_mismatch'].sum()) == 0, fa[['grp', 'no_label', 'label_mismatch']].to_dict('records'))
    G['feature_rows'] = int(fa['rows'].sum())

    # ---- NO_INFO_AFTER_ORIGIN: 50 random (series, origin) pairs
    rng = np.random.default_rng(CONFIG['no_info_seed'])
    uids = np.sort(dims['unique_id'].to_numpy())
    pick = rng.choice(len(uids) * len(cal), CONFIG['no_info_pairs'], replace=False)     # 50 distinct (series, origin) pairs
    pairs = pd.DataFrame({'unique_id': uids[pick // len(cal)], 'origin': cal['origin'].to_numpy()[pick % len(cal)]})
    pairs['lo'] = pairs['origin'] - pd.Timedelta(days=9)
    psdf = F.broadcast(spark.createDataFrame(pairs.assign(origin=pairs['origin'].dt.strftime('%Y-%m-%d %H:%M:%S'),
                                                          lo=pairs['lo'].dt.strftime('%Y-%m-%d %H:%M:%S')))
                       .withColumn('origin', F.col('origin').cast('timestamp_ntz')).withColumn('lo', F.col('lo').cast('timestamp_ntz')))
    hist = (series.join(psdf, 'unique_id').filter((F.col('ds') > F.col('lo')) & (F.col('ds') <= F.col('origin')))
            .select('unique_id', F.col('origin').alias('pair_origin'), 'ds', 'y', 'n_meters', 'n_expected', 'is_masked', 'is_complete').toPandas())
    got = (feat.join(psdf.select('unique_id', 'origin'), ['unique_id', 'origin']).select('unique_id', 'origin', 'ds', *DATA_FEATURES).toPandas())
    gotb = (spark.read.parquet(str(fc_path)).filter(F.col('model').isin('SN48', 'SN336', 'SWA7'))
            .join(psdf.select('unique_id', 'origin'), ['unique_id', 'origin']).select('unique_id', 'origin', 'h', 'model', 'yhat').toPandas())
    norm_of = static.set_index('unique_id')['norm']
    worst, compared, nan_mis, max_read, base_err, base_cmp = 0.0, 0, 0, pd.Timedelta(days=-999), 0.0, 0
    for p in pairs.itertuples():
        hp = hist[(hist['unique_id'] == p.unique_id) & (hist['pair_origin'] == p.origin)].drop(columns='pair_origin')
        if len(hp):
            max_read = max(max_read, hp['ds'].max() - p.origin)
        ref = reference_features(hp, p.origin, float(norm_of[p.unique_id]), SHARE)
        gg = got[(got['unique_id'] == p.unique_id) & (got['origin'] == p.origin)].sort_values('ds').reset_index(drop=True)
        if len(gg) != DA_H or not (gg['ds'].to_numpy() == ref['ds'].to_numpy()).all():
            nan_mis += 1000
            continue
        for c in DATA_FEATURES:
            a, b = gg[c].astype(float).to_numpy(), ref[c].astype(float).to_numpy()
            nan_mis += int((np.isnan(a) != np.isnan(b)).sum())
            if (~np.isnan(b)).any():
                worst = max(worst, float(np.nanmax(np.abs(a - b) / np.maximum(1.0, np.abs(b)))))
            compared += int((~np.isnan(b)).sum())
        rb = reference_dayahead(hp, p.origin, SHARE).merge(
            gotb[(gotb['unique_id'] == p.unique_id) & (gotb['origin'] == p.origin)], on=['h', 'model'], how='left')
        a, b = rb['yhat'].astype(float).to_numpy(), rb['yhat_ref'].astype(float).to_numpy()
        nan_mis += int((np.isnan(a) != np.isnan(b)).sum())
        ok = ~np.isnan(b) & ~np.isnan(a)
        if ok.any():
            base_err = max(base_err, float(np.max(np.abs(a[ok] - b[ok]) / np.maximum(1.0, np.abs(b[ok])))))
        base_cmp += int(ok.sum())
    G['no_info'] = {'pairs': len(pairs), 'pairs_L4': int(pairs['unique_id'].map(dims.set_index('unique_id')['level']).eq(4).sum()),
                    'max_ts_end_read_minus_origin_h': max_read / pd.Timedelta(hours=1), 'feature_values_compared': compared,
                    'baseline_values_compared': base_cmp, 'nan_mismatch': nan_mis, 'feature_max_rel_diff': worst,
                    'baseline_max_rel_diff': base_err}
    pairs.drop(columns='lo').to_csv(out / 'tables' / 'NB29_no_info_pairs.csv', index=False)
    checks.require('NO_INFO_AFTER_ORIGIN', max_read <= pd.Timedelta(0) and nan_mis == 0 and worst < 1e-5 and base_err < 1e-5
                   and compared > 0 and base_cmp > 0, G['no_info'],
                   rule='50 cặp (chuỗi, origin), seed 20131101: max ts_end đọc ≤ origin; đặc trưng Spark và SN48/SN336/SWA7 trùng bản pandas chỉ nhận ds ≤ origin')

    # ---- training (NB21 fit_any, fraction ladder of interpretation 7)
    def train_rows(grp, end, fraction, seed=CONFIG['sample_seed']):
        df = feat.filter((F.col('grp') == grp) & (F.col('ds') <= ntz(end)) & F.col('label').isNotNull())
        if fraction < 1.0:
            df = df.filter(F.abs(F.xxhash64('unique_id', 'ds', F.lit(seed))) % 100000 < int(round(fraction * 100000)))
        return assemble(df)

    global NUM_WORKERS, OOM_SHIELD_LOG
    pilot_params = dict(CONFIG['xgb_params'], n_estimators=min(100, CONFIG['xgb_params']['n_estimators']))
    pilot_df = train_rows('L4', CONFIG['selection_train_end'], CONFIG['pilot_fraction']).cache()
    pilot_n = pilot_df.count()
    NUM_WORKERS, pilot_log, OOM_SHIELD_LOG = None, [], []
    for nw in [n for n in CONFIG['num_workers_try'] if n <= CONFIG['cores']]:
        OOM_SHIELD_LOG.append({'fit': f'pilot_nw{nw}', **protect_jvm_from_oom()})
        t0 = time.perf_counter()
        model, error = fit_xgb(spark, pilot_df, pilot_params, nw, CONFIG['pilot_timeout_s'], f'pilot_nw{nw}')
        pilot_log.append({'num_workers': nw, 'seconds': round(time.perf_counter() - t0, 1), 'ok': model is not None, 'error': error})
        print(pilot_log[-1])
        if model is not None:
            NUM_WORKERS = nw
            break
    pilot_df.unpersist()
    pd.DataFrame(pilot_log).to_csv(out / 'tables' / 'NB29_pilot_num_workers.csv', index=False)
    checks.add('PILOT_NUM_WORKERS', NUM_WORKERS is not None, {'rows': pilot_n, 'log': pilot_log}, blocking=False,
               rule='Thông tin: số worker SparkXGB chạy được; None thì mọi fit dùng XGBoost một nút (D11h)')

    def fit_any(df, tag, params, weighted):
        errors, use_spark = [], bool(NUM_WORKERS)
        shield = protect_jvm_from_oom()
        if use_spark and shield['status'] not in ('ok', 'not_linux'):
            n = df.count()
            if n > CONFIG['spark_max_rows_without_shield']:
                use_spark = False
                errors.append(f"spark skipped: {n} rows > {CONFIG['spark_max_rows_without_shield']} and no OOM shield ({shield})")
        if use_spark:
            for attempt in (1, 2):
                OOM_SHIELD_LOG.append({'fit': f'{tag}_a{attempt}', **protect_jvm_from_oom()})
                t0 = time.perf_counter()
                m, err = fit_xgb(spark, df, params, NUM_WORKERS, CONFIG['fit_timeout_s'], f'{tag}_a{attempt}', weighted=weighted)
                if m is not None:
                    return m, f'spark_xgb_nw{NUM_WORKERS}', time.perf_counter() - t0, errors
                errors.append(err)
                if not jvm_alive(spark):
                    raise RuntimeError(f'{tag}: JVM của Spark đã chết khi train SparkXGB ({err})')
                if str(err).startswith('timeout') or any(k in str(err) for k in WORKER_DIED):
                    break
        t0 = time.perf_counter()
        try:
            m, _ = fit_xgb_local(df, params, CONFIG['cores'], scratch / f'train_{tag}', weighted=weighted)
            return m, 'single_node_xgb', time.perf_counter() - t0, errors
        except Exception as error:
            errors.append(f'{type(error).__name__}: {str(error)[:300]}')
            return None, 'failed', time.perf_counter() - t0, errors

    def fit_ladder(grp, end, tag, params, weighted, fractions):
        log = []
        for f in fractions:
            df = train_rows(grp, end, f)
            span = df.agg(F.count('*').alias('rows'), F.max('ds').alias('max_ds'), F.min('ds').alias('min_ds')).first().asDict()
            m, path, secs, errors = fit_any(df, f'{tag}_f{int(f * 100)}', params, weighted)
            info = {'fit': tag, 'group': grp, 'train_end': end, 'fraction': f, 'rows': int(span['rows']), 'min_ds': str(span['min_ds']),
                    'max_ds': str(span['max_ds']), 'train_path': path, 'train_s': round(secs, 1), 'errors': errors}
            log.append(info)
            print(info)
            if m is not None:
                return m, info, log
        raise RuntimeError(f'{tag}: không fit được ở mọi mức dữ liệu {fractions}: {log}')

    def predict_and_write(model, grp, window, name, path):
        o = cal.loc[cal['window'] == window, 'origin']
        rows = feat.filter((F.col('grp') == grp) & (F.col('ds') > ntz(o.min())) & (F.col('ds') <= ntz(o.max() + pd.Timedelta(days=1))))
        write_forecasts(gbm_forecasts(model, rows, run_id, name), path, CONFIG['forecast_write_partitions'])

    KWH = dict(CONFIG['xgb_params'], **CONFIG['xgb_params_kwh'])
    fits, tmp = [], {}
    plan = [('GBM_L4', 'L4', CONFIG['xgb_params'], True, list(CONFIG['fraction_ladder'])),
            ('GBM_agg', 'AGG', CONFIG['xgb_params'], True, list(CONFIG['fraction_ladder'])),
            ('GBM_L4_kwh', 'L4', KWH, 'weight_kwh', [f for f in CONFIG['fraction_ladder'] if f <= CONFIG['kwh_fraction']])]
    for name, grp, params, weighted, ladder in plan:
        for window, end in (('SEL', CONFIG['selection_train_end']), ('EVAL', CONFIG['evaluation_train_end'])):
            T = time.perf_counter()
            spark.sparkContext.setJobGroup(f'P4_{name}_{window}', f'fit {name} for {window}2')
            m, info, log = fit_ladder(grp, end, f'{name}_{window}', params, weighted, ladder)
            fits += log
            ladder = [f for f in ladder if f <= info['fraction']]    # the EVAL refit starts at the level the SEL fit reached
            p = scratch / f'fc_{name}_{window}'
            timed(f'P4_predict_{name}_{window}', lambda: predict_and_write(m, grp, window, name, p))
            tmp[(name, window)] = p
            save_model(m, out / 'models' / f'{name}_{window}2')
            STAGE_LOG.append({'job': f'gbm_fit_{name}_{window}', 'start_utc': None, 'end_utc': utc_now(),
                              'wall_s': round(time.perf_counter() - T, 2), 'resumed_from': None})
            pd.DataFrame(fits).to_csv(out / 'tables' / 'NB29_gbm_fits.csv', index=False)
    fits_df = pd.DataFrame(fits)
    used = fits_df[fits_df['train_path'] != 'failed'].copy()
    display(used[['fit', 'fraction', 'rows', 'max_ds', 'train_path', 'train_s']])
    lim = {'SEL': pd.Timestamp(CONFIG['selection_train_end']), 'EVAL': pd.Timestamp(CONFIG['evaluation_train_end'])}
    used['limit'] = used['fit'].str.rsplit('_', n=1).str[1].map(lim)
    viol = used[pd.to_datetime(used['max_ds']) > used['limit']]
    checks.require('GBM_TRAIN_BEFORE_SEL2', viol.empty and len(used) == 6,
                   used[['fit', 'max_ds', 'limit']].astype(str).to_dict('records'),
                   rule='max ts_end của dữ liệu train cho SEL2 ≤ 01/09/2012 00:00; cho EVAL2 ≤ 01/11/2012 00:00')
    frac = used.set_index('fit')['fraction'].to_dict()
    want = {f'{n}_{w}': (CONFIG['kwh_fraction'] if n == 'GBM_L4_kwh' else 1.0) for n in ('GBM_L4', 'GBM_agg', 'GBM_L4_kwh') for w in ('SEL', 'EVAL')}
    checks.add('GBM_DATA_FRACTION', frac == want, {'used': frac, 'planned': want}, blocking=False,
               rule='GBM_agg, GBM_L4: 100% nếu đủ bộ nhớ (không thì 30%, 10%); GBM_L4_kwh: 30% (D12). Ghi mức thực dùng')
    paths = used.set_index('fit')['train_path'].to_dict()
    checks.add('DISTRIBUTED_TRAINING', all(str(v).startswith('spark_xgb') for v in paths.values()), paths, blocking=False,
               rule='Thông tin: SparkXGB hay XGBoost một nút (D11h); dự báo luôn chạy phân tán')

    read = lambda p: spark.read.parquet(str(p)).select(*FORECAST_COLUMNS)
    l4 = read(tmp[('GBM_L4', 'SEL')]).unionByName(read(tmp[('GBM_L4', 'EVAL')]))
    agg = read(tmp[('GBM_agg', 'SEL')]).unionByName(read(tmp[('GBM_agg', 'EVAL')]))
    kwh = read(tmp[('GBM_L4_kwh', 'SEL')]).unionByName(read(tmp[('GBM_L4_kwh', 'EVAL')]))
    bu = bottom_up(spark, kwh, hh, 'GBM_L4_kwh_BU')
    nh = F.broadcast(spark.createDataFrame(dims[['unique_id', 'n_households']]))
    bu_bad = timed('P4_bu_check', lambda: bu.join(nh, 'unique_id').filter(F.col('n_children') != F.col('n_households')).count())
    checks.require('BU_SUMS_ALL_CHILDREN', bu_bad == 0, bu_bad, rule='Mỗi dòng GBM_L4_kwh_BU cộng đúng n_households hộ')
    timed('P4_store', lambda: write_forecasts(l4.unionByName(agg).unionByName(kwh).unionByName(bu.select(*FORECAST_COLUMNS)),
                                              fc_path, CONFIG['forecast_write_partitions']))
    gm = ['GBM_L4', 'GBM_agg', 'GBM_L4_kwh', 'GBM_L4_kwh_BU']
    audit, st, dups = timed('P4_audit', lambda: fc_audit(gm, exact_origin=True))
    audit.to_csv(out / 'tables' / 'NB29_forecast_audit_gbm.csv', index=False)
    rows = audit.groupby('model')['rows'].sum().to_dict()
    n_l4, n_agg = N_HH * len(cal) * DA_H, N_AGG * len(cal) * DA_H
    exp = {'GBM_L4': n_l4, 'GBM_L4_kwh': n_l4, 'GBM_agg': n_agg, 'GBM_L4_kwh_BU': n_agg}
    checks.require('GBM_ROWS', rows == exp, {'got': rows, 'expected': exp})
    checks.require('GBM_KEY_UNIQUE', dups == 0, dups)
    checks.require('GBM_NO_LOOKAHEAD', int(audit[['lookahead', 'bad_ds']].to_numpy().sum()) == 0, audit[['lookahead', 'bad_ds']].sum().to_dict(),
                   rule='info_max_ds = origin')
    checks.add('GBM_NO_NULL_OR_NEGATIVE', int(audit['null_yhat'].sum()) == 0 and float(audit['min_yhat'].min()) >= 0,
               {'null': int(audit['null_yhat'].sum()), 'min_yhat': float(audit['min_yhat'].min())})
    G.update({'fits': used.drop(columns='limit').to_dict('records'), 'num_workers': NUM_WORKERS, 'fractions': frac, 'train_paths': paths,
              'oom_shield': OOM_SHIELD_LOG[-3:]})
    return G


GBM = run_stage('gbm', stage_gbm)
'''))

# ---------------------------------------------------------------- REPRO + V1
CELLS.append(md(r'''
## REPRO_FOLD1_SN48 và V1_EXCLUDED

- **`REPRO_FOLD1_SN48`** kiểm đường mã. Notebook chạy đúng hàm của bước 3 (`dayahead_baselines`, `scored_rows`, `aggregate_eval`, `series_metrics`) cho SN48 ở L0 trên DATA fold 1, cửa sổ EVAL 01/11/2013–27/02/2014. Kết quả phải tái lập MASE48 = 1,2755 trong sai số 10⁻⁴. Phép chấm này chỉ dùng dữ liệu fold 1.
- **`V1_EXCLUDED`:** kho STORE2 chỉ có các mô hình V2 day-ahead được phép, và không đầu vào nào lấy từ kho V1 hay NB22.
'''))

CELLS.append(code(r'''
def stage_repro():
    dims1 = pd.read_parquet(fold1_root / 'dim_series.parquet')
    s1 = read_series(fold1_root / 'series_all_levels').filter(F.col('level') == 0)
    cal1 = origin_calendar(ORIGINS1)
    cal1_s = calendar_sdf(spark, cal1)
    fc1 = dayahead_baselines(s1, cal1, cal1_s, run_id, SHARE, models=('SN48',))
    ev1 = aggregate_eval(spark, scored_rows(fc1, s1, cal1, cal1_s, ['EVAL']), 'ev_repro_fold1').filter(F.col('h_bucket') == 'all')
    per1 = timed('R_repro_fold1', lambda: series_metrics(ev1, dims1))
    v = float(per1.loc[(per1['unique_id'] == 'Total') & (per1['window'] == 'EVAL'), 'mase48'].iloc[0])
    r = {'mase48_L0_eval_fold1': v, 'expected': CONFIG['repro_fold1_expected'], 'abs_diff': abs(v - CONFIG['repro_fold1_expected']),
         'origins': int(per1['n_origins'].max())}
    checks.require('REPRO_FOLD1_SN48', r['abs_diff'] <= CONFIG['repro_fold1_tolerance'], r,
                   rule='SN48 trên fold 1 (EVAL 2013–2014) tái lập MASE48 L0 = 1,2755 trong sai số 1e-4 (kiểm đường mã)')
    models = sorted(spark.read.parquet(str(fc_path)).select('model').distinct().toPandas()['model'])
    allowed = {'SN48', 'SN336', 'SWA7', 'AutoETS_ZZA', 'AutoTheta', 'GBM_agg', 'GBM_L4', 'GBM_L4_kwh', 'GBM_L4_kwh_BU'}
    data_inputs = sorted(k for k, v in INPUTS.items() if isinstance(v, dict) and 'path' in v)
    checks.require('V1_EXCLUDED', set(models) <= allowed and data_inputs == ['fold1_data', 'nb17_household_dims', 'silver'],
                   {'store_models': models, 'data_inputs': data_inputs},
                   rule='Kho fold 2 chỉ có mô hình V2 day-ahead; đầu vào chỉ là Silver NB01, bảng hộ NB17, DATA fold 1 (không kho V1/NB22; checklist #17)')
    return {'repro': r, 'store_models': models}


REPRO = run_stage('repro', stage_repro)
'''))

# ---------------------------------------------------------------- package
CELLS.append(md(r'''
## Đầu ra: manifest, `runs.parquet`, `summary.json`, `README.md`, bảng check

- `STORE2/STORE_MANIFEST.json` ghi run_id, hash của DATA2, danh sách mô hình và sha256 từng tệp. NB29b tìm STORE2 qua manifest này.
- `runs.parquet` ghi một dòng cho mỗi bước, gồm cấu hình và môi trường theo quy ước chung.
- `README.md` là đoạn tóm tắt sinh tự động từ chính kết quả, kèm các hạn chế đã chốt (cách hiểu 18).
'''))

CELLS.append(code(r'''
cal.to_parquet(store2 / 'origins.parquet', index=False)
smodels = REPRO['store_models']
sman = write_manifest(store2, 'STORE_MANIFEST.json', 'store_files_manifest_sha256',
                      {'run_id': run_id, 'notebook': NOTEBOOK, 'fold': 2, 'input_data_manifest_sha256': HIER['data2_manifest_sha256'],
                       'models': smodels, 'gbm_fractions': GBM['fractions'], 'gbm_train_paths': GBM['train_paths'],
                       'origins': ORIGINS2, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
                       'scored_fold2': False, 'fixture': FIXTURE})
END_UTC, WALL = utc_now(), time.perf_counter() - T0
runs = pd.DataFrame([run_row(run_id, NOTEBOOK, s['job'], CONFIG, ENV, s.get('start_utc'), s.get('end_utc'), s['wall_s'],
                             {'resumed_from': s.get('resumed_from')}) for s in STAGE_LOG]
                    + [run_row(run_id, NOTEBOOK, 'total', CONFIG, ENV, T0_UTC, END_UTC, WALL, {'query_seconds': query_seconds,
                                                                                               'resume_root': CONFIG['resume_root'] or None})])
runs.to_parquet(out / 'runs.parquet', index=False)
ct = checks.table()
counts = ct['status'].value_counts().to_dict()
nonblocking_fail = ct[(ct['status'] == 'FAIL') & ~ct['blocking']]['name'].tolist()
summary = {
    'run_id': run_id, 'notebook': NOTEBOOK, 'fixture': FIXTURE, 'protocol_tag': CONFIG['protocol_tag'],
    'protocol_commit': CONFIG['protocol_commit'], 'build_commit': CONFIG['build_commit'], 'start_utc': T0_UTC, 'end_utc': END_UTC,
    'wall_s': round(WALL, 1), 'origins': ORIGINS2,
    'panel': {k: PANEL[k] for k in ('households', 'step', 'min_coverage', 'system_gap_slots', 'deviation', 'overlap_with_v2_households',
                                    'v2_households', 'excluded_only_by_eval2', 'households_spanning_window')},
    'hierarchy': {k: HIER[k] for k in ('n_series', 'households', 'feeders', 'merged_L2_cells', 'mase_not_eligible', 'scale_pairs_L0',
                                       'data2_manifest_sha256')},
    'local': LOCAL, 'gbm': {k: GBM[k] for k in ('fractions', 'train_paths', 'num_workers', 'no_info', 'feature_rows')},
    'repro_fold1_sn48': REPRO['repro'], 'store2': {'models': smodels, 'store_files_manifest_sha256': sman['store_files_manifest_sha256']},
    'checks': counts, 'blocking_failures': checks.blocking_failures(), 'nonblocking_failures': nonblocking_fail,
    'stages': STAGE_LOG}
(out / 'summary.json').write_text(json.dumps(jsonable(summary), ensure_ascii=False, indent=2), encoding='utf-8')
p, h = PANEL, HIER
vn = lambda n: f'{int(n):,}'.replace(',', '.')
fr = ', '.join(f'{k} {v:.0%}' for k, v in GBM['fractions'].items())
readme = f"""# {run_id} — NB29a, fold 2 mùa đông 2012–2013 (P1, D20){' — FIXTURE (dữ liệu giả)' if FIXTURE else ''}

Tập hộ cố định fold 2 trên cửa sổ (01/09/2012, 28/02/2013] có **{vn(p['households'])} hộ**, theo bậc {p['step']} (độ phủ ≥ {p['min_coverage']:.0%}, {p['system_gap_slots']} khe sự cố bị che). Trong số này, {vn(p['overlap_with_v2_households'])} hộ cũng thuộc {vn(p['v2_households'])} hộ của V2, và {vn(p['excluded_only_by_eval2'])} hộ bị loại chỉ vì dữ liệu của EVAL₂. Phân cấp có {vn(h['n_series'])} chuỗi: {vn(h['households'])} hộ, {h['feeders']} lộ giả lập, {h['mase_not_eligible']} chuỗi không có MASE48 (D7). Kho STORE2 chứa {', '.join(smodels)} cho {len(cal)} origin (SEL₂ và EVAL₂); chưa có origin fold 2 nào được chấm, vì việc chấm nằm ở NB29b, sau khóa SEL₂. Mức dữ liệu GBM thực dùng: {fr}. REPRO_FOLD1_SN48: MASE48 L0 fold 1 = {REPRO['repro']['mase48_L0_eval_fold1']:.6f} (mong đợi {REPRO['repro']['expected']}). Check: {counts}.{(' Check không chặn bị FAIL (độ lệch được ghi lại): ' + ', '.join(nonblocking_fail) + '.') if nonblocking_fail else ''}

**Hạn chế đã chốt (cách hiểu 18).** V1 đã dùng 01–02/2013 để dừng sớm và chọn mô hình, nên thành phần V1 bị loại khỏi fold 2. Một số lựa chọn thiết kế chung của V2 có gốc từ bằng chứng V1. Thang đo s48 của fold 2 tính trên (01/03/2012, 01/09/2012], khi nhiều công tơ mới bắt đầu ghi; L0 có {vn(h['scale_pairs_L0'])} cặp khe đủ điều kiện.
"""
(out / 'README.md').write_text(readme, encoding='utf-8')
archive = out.with_name(run_id + '_EVIDENCE.zip')
with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as z:
    for f in sorted(out.rglob('*')):
        rel = f.relative_to(out)
        if f.is_file() and rel.parts[0] not in ('DATA2', 'STORE2', 'eventlog', 'models'):
            z.write(f, f'{run_id}/{rel.as_posix()}')
    for f in ('DATA2/DATA_MANIFEST.json', 'DATA2/dim_series.parquet', 'STORE2/STORE_MANIFEST.json', 'STORE2/origins.parquet'):
        z.write(out / f, f'{run_id}/{f}')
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
    cell['id'] = f'nb29a-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol', PROTOCOL_COMMIT, '| build', BUILD_COMMIT)
