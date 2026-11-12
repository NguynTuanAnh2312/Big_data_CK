"""Build 28_report_pack.ipynb: collect the committed V2 evidence into REPORT_PACK_<date>.zip for writing the V2 report.

The notebook runs locally and recomputes nothing: tables and figures are copied byte for byte, every number of
03_NUMBERS.json is the raw text of one cell (or JSON value) of a source file, and the last cell re-reads each source to
prove it. Household-level data and raw forecasts are never copied.
"""
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '28_report_pack.ipynb'


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


CELLS = []
CELLS.append(md(r'''
# NB28 — Gói bằng chứng cho báo cáo V2 (chạy local, không tính lại)

Notebook gom các bằng chứng đã commit của NB17–NB27 thành `REPORT_PACK_<ngày>.zip` (mục tiêu dưới 50 MB):

| Mục | Nội dung |
|---|---|
| `00_INDEX.md` | Mỗi notebook: run chính thức, ngày, môi trường, thời gian, số check, mục đích, kết luận, tệp trong pack |
| `01_PROTOCOL.md` | Toàn văn protocol V2 (D1–D19), định nghĩa SEL/EVAL, độ đo, quy tắc chọn, các quyết định sau khi thấy EVAL |
| `02_SETUP.md` | Phân cấp, mô hình (đặc trưng, siêu tham số, mất mát, trọng số, seed), reconcile, khoảng dự báo, môi trường |
| `03_NUMBERS.json` | Các con số dự định dùng trong báo cáo, mỗi số kèm tệp nguồn và vị trí ô |
| `tables/`, `figures/` | CSV và PNG gốc, đổi tên `NBxx_<tên>`, kèm README |
| `corrections/` | Mọi `CORRECTION.md` và bảng tóm tắt |
| `app/` | Ảnh chụp 8 trang, mô tả chức năng, kiến trúc, lệnh chạy |
| `04_OPEN_ISSUES.md` | Việc chưa xong, FAIL/SKIP, số liệu còn thiếu, hạn chế |

Quy tắc: không làm tròn, không gõ lại số; giá trị là đúng chuỗi ký tự trong ô của tệp nguồn. Không đưa dữ liệu cấp hộ hay dự báo thô vào pack. Ô cuối đọc lại mọi nguồn và đối chiếu.
'''))

CELLS.append(code(r'''
CONFIG = {
    'root': '.',                       # research_renewal/
    'pack_date': '20261112',
    'out_dir': 'report_pack',
    'max_pack_mb': 50,
    'screenshots': True,               # needs streamlit (app requirements) + Playwright with an installed Edge/Chrome
    'browser_channel': 'msedge',
    'app_port': 8621,
    'app_python_path': '',             # extra PYTHONPATH for streamlit when it is not installed in this kernel
    'dashboard_url': '',               # fill after deploying to Streamlit Community Cloud
}
'''))

CELLS.append(md(r'''
## Khởi tạo: các run chính thức và hàm đọc ô nguồn
'''))

CELLS.append(code(r'''
import ast, csv, hashlib, io, json, os, re, shutil, subprocess, sys, time, zipfile
from datetime import datetime
from pathlib import Path
import pandas as pd
from PIL import Image

ROOT = Path(CONFIG['root']).resolve()
assert (ROOT / 'protocol_v2.json').is_file(), ROOT
PACK = ROOT / CONFIG['out_dir'] / f"REPORT_PACK_{CONFIG['pack_date']}"
if PACK.exists():
    shutil.rmtree(PACK)
for sub in ('tables', 'figures', 'corrections', 'app/screenshots'):
    (PACK / sub).mkdir(parents=True)

# Official run per notebook. evidence = local committed folder (None when only the Kaggle run exists).
RUNS = {
    'NB17': {'run': 'V2_17_AUDIT_PANEL_20261109T103746Z', 'evidence': 'V2_17_AUDIT_PANEL_20261109T103746Z', 'nb': '17_audit_panel_protocol_cpu.ipynb'},
    'NB18': {'run': 'V2_18_HIERARCHY_20261109T141121Z', 'evidence': 'V2_18_HIERARCHY_20261109T130633Z', 'nb': '18_hierarchy_build_cpu.ipynb',
             'note': 'Run chính thức 141121Z (dataset Kaggle v2-hierarchy-data, DATA 196a0b01…) có cùng nội dung với run 130633Z; thư mục bằng chứng trong repo là 130633Z.'},
    'NB19': {'run': 'V2_19_BACKTEST_20261110T154501Z', 'evidence': 'V2_19_BACKTEST_20261110T143019Z', 'nb': '19_backtest_harness_cpu.ipynb',
             'note': 'Run chính thức 154501Z (STORE 63a0487b…, được NB20–NB26 kiểm hash) không có thư mục bằng chứng trong repo; bảng và hình của NB19 trong pack lấy từ run 143019Z (cùng DATA 196a0b01…; build có thể khác, chưa đối chiếu được).'},
    'NB20': {'run': 'V2_20_LOCAL_20261110T203647Z', 'evidence': 'V2_20_LOCAL_20261110T203647Z', 'nb': '20_local_models_cpu.ipynb'},
    'NB21': {'run': 'V2_21_GBM_20261111T075233Z', 'evidence': 'V2_21_GBM_20261111T075233Z', 'nb': '21_global_gbm_spark_cpu.ipynb'},
    'NB21b': {'run': 'V2_21B_GBMID_20261111T133333Z', 'evidence': 'V2_21B_GBMID_20261111T133333Z', 'nb': '21b_gbm_intraday_kwh_cpu.ipynb'},
    'NB22': {'run': 'V2_22_V1ID_20261111T185419Z', 'evidence': 'V2_22_V1ID_20261111T185419Z', 'nb': '22_v1_intraday_component_cpu.ipynb'},
    'NB23': {'run': 'V2_23_SELREC_20261111T195548Z', 'evidence': 'V2_23_SELREC_20261111T195548Z', 'nb': '23_select_reconcile_stats_cpu.ipynb'},
    'NB23b': {'run': 'V2_23B_FINAL_20261112T080352Z', 'evidence': 'V2_23B_FINAL_20261112T080352Z', 'nb': '23b_final_system_intervals_cpu.ipynb'},
    'NB24': {'run': 'V2_24_AGGCURVE_20261111T211604Z', 'evidence': 'V2_24_AGGCURVE_20261111T211604Z', 'nb': '24_aggregation_curve_cpu.ipynb'},
    'NB25': {'run': 'V2_25_SCALING_20261112T041015Z', 'evidence': 'V2_25_SCALING_20261112T041015Z', 'nb': '25_scaling_throughput_cpu.ipynb'},
    'NB25b': {'run': 'V2_25B_ETL_20261112T082157Z', 'evidence': 'V2_25B_ETL_20261112T082157Z', 'nb': '25b_etl_throughput_cpu.ipynb'},
    'NB26': {'run': 'V2_26_SERVE_20261112T094224Z', 'evidence': 'V2_26_SERVE_20261112T094224Z', 'nb': '26_serving_dashboard_cpu.ipynb'},
    'NB27': {'run': 'V2_27_APISTREAM_20261112T100026Z', 'evidence': 'V2_27_APISTREAM_20261112T100026Z', 'nb': '27_api_streaming_cpu.ipynb'},
}
for k, r in RUNS.items():
    assert (ROOT / r['evidence']).is_dir(), (k, r['evidence'])
EV = {k: r['evidence'] for k, r in RUNS.items()}
PACK_FILES = {k: [] for k in RUNS}          # files of the pack that belong to each notebook


def raw_csv(src):
    return pd.read_csv(ROOT / src, dtype=str, keep_default_na=False)


def csv_cell(src, row, col):
    df = raw_csv(src)
    sel = df
    for c, v in row.items():
        sel = sel[sel[c] == str(v)]
    assert len(sel) == 1, (src, row, col, len(sel))
    return sel[col].iloc[0]


def json_get(src, path):
    obj = json.loads((ROOT / src).read_text(encoding='utf-8'))
    for p in path:
        obj = obj[p]
    return obj


def check_detail(src, check, key):
    v = csv_cell(src, {'check': check}, 'detail')
    return ast.literal_eval(v)[key] if key is not None else v


def resolve(spec):
    kind = spec['kind']
    if kind == 'csv':
        return csv_cell(spec['source_file'], spec['row'], spec['col'])
    if kind == 'json':
        return json_get(spec['source_file'], spec['path'])
    if kind == 'check':
        return check_detail(spec['source_file'], spec['check'], spec['field'])
    raise ValueError(kind)


def as_text(v):
    return v if isinstance(v, str) else json.dumps(v, ensure_ascii=False)
'''))

# ---------------------------------------------------------------- numbers
CELLS.append(md(r'''
## 1. `03_NUMBERS.json`

Mỗi số: `value` là đúng chuỗi trong ô nguồn (CSV đọc dạng chuỗi) hoặc giá trị JSON nguyên dạng; `unit`; `source_file`; vị trí (`row` + `col`, `path`, hoặc `check` + `key`). Không có số nào được làm tròn hay tính lại.
'''))

CELLS.append(code(r'''
def C(nb, rel):
    return f'{EV[nb]}/{rel}'


SPECS = []


def num(key, desc, unit, nb, rel, kind='csv', **loc):
    SPECS.append({'key': key, 'notebook': nb, 'description': desc, 'unit': unit, 'source_file': C(nb, rel), 'kind': kind, **loc})


# --- data and ETL (NB25b)
for q, d in [('raw_rows', 'Bản ghi CSV nguồn'), ('rejected_rows', 'Dòng bị loại'), ('collapsed_duplicate_rows', 'Dòng trùng được gộp'),
             ('conflict_rows', 'Dòng thuộc khóa xung đột'), ('silver_rows', 'Dòng Silver')]:
    num(f'etl.ledger.{q}', d + ' (NB25b, khớp NB01)', 'dòng', 'NB25b', 'tables/row_ledger_vs_nb01.csv', row={'quantity': q}, col='nb25b')
for k in ('1', '2', '4'):
    num(f'etl.total_s.k{k}', f'Thời gian ETL đầu-cuối, median, local[{k}]', 'giây', 'NB25b', 'tables/etl_summary.csv', row={'k': k}, col='etl_s_median')
for c, d in [('E1_total_median', 'CSV → Silver (E1)'), ('E2_l4_grid_fill_median', 'Silver → lưới L4 (E2)'), ('E3_rollup_write_median', 'ROLLUP L0–L3 (E3)'),
             ('raw_rows_per_s_total', 'Dòng CSV/giây toàn bộ ETL'), ('csv_MB_per_s_E1', 'MB CSV/giây của E1')]:
    num(f'etl.k4.{c}', d + ', local[4]', 'giây' if c.endswith('median') else ('dòng/giây' if 'rows' in c else 'MB/giây'), 'NB25b', 'tables/etl_summary.csv', row={'k': '4'}, col=c)
num('etl.speedup.k4', 'Tăng tốc ETL toàn bộ local[4] so với local[1]', 'lần', 'NB25b', 'tables/etl_scaling.csv', row={'stage': 'etl_s', 'k': '4'}, col='speedup')
num('etl.karp_flatt_phys.k4', 'Karp–Flatt ETL toàn bộ, p vật lý, local[4]', '', 'NB25b', 'tables/etl_scaling.csv', row={'stage': 'etl_s', 'k': '4'}, col='karp_flatt_physical')
num('etl.bytes_silver', 'Dung lượng Silver Parquet', 'byte', 'NB25b', 'tables/etl_runs_raw.csv', row={'k': '4', 'rep': '1'}, col='bytes_silver')
num('etl.bytes_l4', 'Dung lượng lưới L4 Parquet', 'byte', 'NB25b', 'tables/etl_runs_raw.csv', row={'k': '4', 'rep': '1'}, col='bytes_l4')
num('etl.cpu', 'CPU của máy đo NB25b', '', 'NB25b', 'summary.json', kind='json', path=['env', 'cpu_model'])
num('feat.rows', 'Số dòng bảng đặc trưng day-ahead (J7)', 'dòng', 'NB21', 'tables/runs_progress.csv', row={'job': 'J7_features'}, col='n_rows_out')
num('feat.wall_s', 'Thời gian dựng bảng đặc trưng (J7)', 'giây', 'NB21', 'tables/runs_progress.csv', row={'job': 'J7_features'}, col='wall_s')
# --- panel and hierarchy
for s in ('F0', 'F1'):
    num(f'panel.{s}', f'Số hộ của panel ở bậc {s}', 'hộ', 'NB17', 'tables/D_panel_ladder.csv', row={'step': s}, col='households')
num('panel.excl_gap', 'Hộ bị loại vì khoảng thiếu dài hơn 2 khe', 'hộ', 'NB17', 'tables/D_panel_exclusion_reasons.csv', row={'reason': 'GAP_LONGER_THAN_FILL'}, col='households')
for i, lv in enumerate(range(5)):
    num(f'hier.series.L{lv}', f'Số chuỗi cấp L{lv}', 'chuỗi', 'NB18', 'summary.json', kind='json', path=['per_level', i, 'series'])
num('hier.rows.L4', 'Số dòng cấp L4', 'dòng', 'NB18', 'summary.json', kind='json', path=['per_level', 4, 'rows'])
num('hier.coherence_max_abs', 'Sai lệch coherent lớn nhất cha – tổng con', 'kWh', 'NB18', 'summary.json', kind='json', path=['coherence', 'max_abs_err'])
# --- day-ahead MASE48 (NB23, EVAL)
for m, lv in [('SN48', 0), ('SN48', 4), ('SWA7', 0), ('AutoETS_ZZA', 0), ('GBM_agg', 0), ('GBM_agg', 3), ('GBM_L4', 4), ('GBM_L4_kwh_BU', 0),
              ('RB_SEL', 0), ('RB_SEL', 4), ('RB_GBM/MinT-shrink', 0), ('RB_GBM/MinT-shrink', 3), ('RB_GBM/MinT-shrink', 4), ('RB_SEL/BU', 0)]:
    num(f'da.mase48.eval.{m}.L{lv}', f'MASE48 day-ahead EVAL, {m}, L{lv}', '', 'NB23', 'tables/dayahead_mase48_eval.csv', row={'level': lv}, col=m)
num('da.mase48.eval.SEL_DA.L4.corrected', 'MASE48 EVAL của SEL_DA ở L4 (đã hiệu chỉnh)', '', 'NB23', 'correction/dayahead_sel_models_mase48_eval_corrected.csv', row={'level': 4}, col='SEL_DA')
num('da.skill.eval.GBM_agg.L0', 'Mức giảm MAE so với SN48, GBM_agg, L0', 'tỷ lệ', 'NB23', 'tables/dayahead_skill_mae_vs_sn48_eval.csv', row={'level': 0}, col='GBM_agg')
num('da.skill.eval.GBM_L4.L4', 'Mức giảm MAE so với SN48, GBM_L4, L4', 'tỷ lệ', 'NB23', 'tables/dayahead_skill_mae_vs_sn48_eval.csv', row={'level': 4}, col='GBM_L4')
num('sys.d14g.sel_nb23', 'MASE48 trung bình năm cấp, RB_SEL/base, SEL (quy tắc D14g)', '', 'NB23', 'tables/system_choice_mean_level_mase48.csv', row={'model': 'RB_SEL', 'reconciler': 'base'}, col='SEL')
num('sys.mint.sel_nb23', 'MASE48 trung bình năm cấp, RB_GBM/MinT-shrink, SEL', '', 'NB23', 'tables/system_choice_mean_level_mase48.csv', row={'model': 'RB_GBM', 'reconciler': 'MinT-shrink'}, col='SEL')
for t, cols in [('H2', ['a_better', 'series', 'mean_diff', 'boot_lo', 'boot_hi', 'week_lo', 'week_hi']), ('H3', ['a_better', 'series', 'mean_diff', 'boot_lo', 'boot_hi'])]:
    for c in cols:
        num(f'test.{t}.{c}', f'Kiểm định {t}: {c}', '', 'NB23', 'tables/tests_h2_h3_f1.csv', row={'test': t}, col=c)
num('test.F1.shrink_L3.a_better', 'MinT-shrink tốt hơn RB_GBM gốc ở L3 (số feeder)', 'chuỗi', 'NB23', 'tables/tests_h2_h3_f1.csv',
    row={'test': 'F1_RB_GBM', 'A': 'RB_GBM/MinT-shrink', 'level': '3'}, col='a_better')
num('test.dm.final_vs_sn48', 'DM–HLN L0–L2: hệ thống chọn tốt hơn SN48 có ý nghĩa (số chuỗi / 11)', 'chuỗi', 'NB23', 'tables/tests_dm_hln_summary.csv',
    row={'family': 'F3_final', 'B': 'SN48'}, col='sig_better')
num('test.dm.shrink_vs_base', 'DM–HLN L0–L2: MinT-shrink tốt hơn RB_GBM gốc có ý nghĩa (số chuỗi / 11)', 'chuỗi', 'NB23', 'tables/tests_dm_hln_summary.csv',
    row={'family': 'F2_RB_GBM', 'A': 'RB_GBM/MinT-shrink'}, col='sig_better')
num('sel.share.L4.GBM_L4', 'Tỷ lệ hộ chọn GBM_L4 (day-ahead)', 'tỷ lệ', 'NB23', 'tables/selection_share_by_level.csv',
    row={'horizon_type': 'dayahead', 'level': '4', 'chosen_model': 'GBM_L4'}, col='share')
num('recon.d14g.incoherence', 'Lệch coherent của RB_SEL/base', 'tỷ lệ', 'NB23', 'tables/reconcile_diag_summary.csv', row={'model': 'RB_SEL', 'reconciler': 'base'}, col='incoherence_base')
num('recon.shrink.neg_share', 'Tỷ lệ dự báo âm sau MinT-shrink (RB_GBM), không chặn', 'tỷ lệ', 'NB23', 'tables/reconcile_diag_summary.csv', row={'model': 'RB_GBM', 'reconciler': 'MinT-shrink'}, col='neg_share_mean')
num('recon.shrink.lambda', 'λ trung vị của MinT-shrink (RB_GBM)', '', 'NB23', 'tables/reconcile_diag_summary.csv', row={'model': 'RB_GBM', 'reconciler': 'MinT-shrink'}, col='lam_median')
for m, lv in [('GBM_ID_agg', 0), ('GBM_ID', 4), ('Persistence', 0), ('V1_gate', 4)]:
    num(f'id.mase48.eval.{m}.L{lv}', f'MASE48 intraday EVAL, {m}, L{lv}', '', 'NB23', 'tables/intraday_mase48_eval.csv', row={'level': lv}, col=m)
# --- final system and intervals (NB23b)
for sysname, key in [('D14g RB_SEL/base', 'd14g'), ('RB_GBM/MinT-shrink (L0-L4)', 'mint'), ('D18 two-product (A + B)', 'd18')]:
    for w in ('SEL', 'EVAL'):
        num(f'sys.{key}.{w}', f'MASE48 trung bình năm cấp, {sysname}, {w}', '', 'NB23b', 'tables/final_system_mean_level_mase48.csv', row={'system': sysname}, col=w)
for w in ('SEL', 'EVAL'):
    num(f'bias.sum_B.{w}', f'Độ lệch tổng dự báo B (hộ) so với tổng thật, {w}', '%', 'NB23b', 'tables/median_vs_mean_sum.csv', row={'window': w}, col='bias_sum_B_vs_actual_pct')
    num(f'bias.A_L0.{w}', f'Độ lệch chuỗi L0 của A (MinT-shrink) so với thật, {w}', '%', 'NB23b', 'tables/median_vs_mean_sum.csv', row={'window': w}, col='bias_A_L0_vs_actual_pct')
for m in ('FINAL', 'FINAL_static', 'FINAL_r28level'):
    for c in ('err80', 'err95'):
        num(f'calib.{m}.L0-L3.{c}', f'Sai lệch coverage trung bình (cấp × tháng EVAL), {m}, L0–L3, {c}', '', 'NB23b', 'tables/calibration_error_eval.csv', row={'model': m, 'levels': 'L0-L3'}, col=c)
for m in ('FINAL', 'FINAL_static'):
    num(f'calib.{m}.L0-L4.err80', f'Sai lệch coverage80 trung bình, {m}, L0–L4', '', 'NB23b', 'tables/calibration_error_eval.csv', row={'model': m, 'levels': 'L0-L4'}, col='err80')
    num(f'cov.{m}.EVAL.L0.c80', f'Coverage80 EVAL L0, {m}', 'tỷ lệ', 'NB23b', 'tables/interval_scores_by_level.csv', row={'model': m, 'window': 'EVAL', 'level': '0'}, col='Coverage80')
    num(f'cov.{m}.EVAL.L0.winkler', f'Winkler80/s48 EVAL L0, {m}', '', 'NB23b', 'tables/interval_scores_by_level.csv', row={'model': m, 'window': 'EVAL', 'level': '0'}, col='Winkler80_s48')
    num(f'cov.{m}.2014-01.L0', f'Coverage80 tháng 01/2014, L0, {m}', 'tỷ lệ', 'NB23b', 'tables/coverage_by_level_month.csv', row={'model': m, 'level': '0', 'window': 'EVAL', 'month': '2014-01'}, col='coverage80')
num('cov.FINAL.EVAL.L4.c95', 'Coverage95 EVAL L4, FINAL', 'tỷ lệ', 'NB23b', 'tables/interval_scores_by_level.csv', row={'model': 'FINAL', 'window': 'EVAL', 'level': '4'}, col='Coverage95')
# --- GBM details (NB21, NB21b)
for f in ('0.1', '0.3', '1.0'):
    num(f'gbm.frac{f}.mase48_L4_SEL', f'MASE48 L4 trên SEL khi train {f} dữ liệu', '', 'NB21', 'tables/data_fraction_curve.csv', row={'fraction': f}, col='mase48_L4_SEL')
num('gbm.frac1.0.train_s', 'Thời gian train GBM_L4 với 100% dữ liệu', 'giây', 'NB21', 'tables/data_fraction_curve.csv', row={'fraction': '1.0'}, col='train_s')
num('gbm.frac1.0.rows', 'Số dòng train GBM_L4 với 100% dữ liệu', 'dòng', 'NB21', 'tables/data_fraction_curve.csv', row={'fraction': '1.0'}, col='rows_train')
num('bias.GBM_L4_BU_med.EVAL', 'Sai số trung bình (y − ŷ) của BU từ GBM_L4 (trung vị), L0, EVAL', '% tải', 'NB21', 'tables/gbm_mean_error_by_level.csv',
    row={'model': 'GBM_L4_BU_med', 'window': 'EVAL', 'level': '0'}, col='mean_error_pct_of_load')
num('bias.GBM_L4_BU.EVAL', 'Sai số trung bình (y − ŷ) của BU từ GBM_L4_mean, L0, EVAL', '% tải', 'NB21', 'tables/gbm_mean_error_by_level.csv',
    row={'model': 'GBM_L4_BU', 'window': 'EVAL', 'level': '0'}, col='mean_error_pct_of_load')
num('bias.GBM_L4_kwh_BU.EVAL', 'Sai số trung bình (y − ŷ) của BU từ GBM_L4_kwh, L0, EVAL', '% tải', 'NB21b', 'tables/gbm_mean_error_by_level.csv',
    row={'horizon_type': 'dayahead', 'model': 'GBM_L4_kwh_BU', 'window': 'EVAL', 'level': '0'}, col='mean_error_pct_of_load')
# --- V1 (NB22)
num('v1.mae.gate', 'MAE TEST của phối hợp thích nghi V1 (tái tạo)', 'kWh', 'NB22', 'tables/v1_reproduction.csv', row={'model': 'Phối hợp thích nghi LSTM–LightGBM'}, col='MAE_kwh')
num('v1.absdiff.gate', 'Chênh lệch MAE tái tạo so với NB10', 'kWh', 'NB22', 'tables/v1_reproduction.csv', row={'model': 'Phối hợp thích nghi LSTM–LightGBM'}, col='abs_diff_MAE')
num('v1.l4h1.gate.mase48', 'MASE48 trung bình, gate V1, L4 h=1, tập khóa chung', '', 'NB22', 'tables/l4_h1_common_set.csv', row={'model': 'V1_gate'}, col='MASE48_mean')
num('v1.l4h1.persistence.mase48', 'MASE48 trung bình, Persistence, L4 h=1, tập khóa chung', '', 'NB22', 'tables/l4_h1_common_set.csv', row={'model': 'Persistence'}, col='MASE48_mean')
num('v1.sign.vs_lightgbm', 'Số hộ gate V1 tốt hơn LightGBM V1', 'hộ', 'NB22', 'tables/l4_h1_sign_tests.csv', row={'reference': 'V1_LightGBM'}, col='gate_better_households')
num('v1.bias.gate.L4', 'Sai số trung bình (y − ŷ) gate V1 ở L4', '% tải', 'NB22', 'tables/v1_mean_error_by_level.csv', row={'model': 'V1_gate', 'level': '4'}, col='mean_error_pct_of_load')
# --- aggregation curve (NB24)
for c in ('p', 'p_lo', 'p_hi', 'sqrt_a1', 'sqrt_a1_lo', 'sqrt_a1_hi', 'W_star_kwh_per_h', 'W_star_households', 'households_lo', 'households_hi', 'supported'):
    num(f'h1.{c}', f'H1 (GBM_L4_kwh_BU, EVAL, CV(RMSE)): {c}', '', 'NB24', 'tables/h1.csv', row={'model': 'GBM_L4_kwh_BU'}, col=c)
for c in ('p', 'sqrt_a1', 'W_star_households'):
    num(f'h1.sn48.{c}', f'Đường cong SN48 EVAL CV(RMSE): {c}', '', 'NB24', 'tables/curve_fit_params.csv', row={'model': 'SN48', 'window': 'EVAL', 'metric': 'cv_rmse'}, col=c)
for n in ('1', '5', '50', '4000'):
    num(f'curve.gbm.cv.N{n}', f'CV(RMSE) median GBM_L4_kwh_BU EVAL, N = {n}', 'tỷ lệ', 'NB24', 'tables/curve_by_N.csv', row={'model': 'GBM_L4_kwh_BU', 'window': 'EVAL', 'N': n}, col='cv_median')
for n in ('1', '4000'):
    num(f'curve.skill.N{n}', f'Mức lợi CV của GBM so với SN48, median, EVAL, N = {n}', 'tỷ lệ', 'NB24', 'tables/skill_by_N.csv', row={'window': 'EVAL', 'N': n}, col='median')
num('curve.l3_inside', 'Tỷ lệ pseudo-feeder nằm trong dải 5–95% của nhóm ngẫu nhiên cùng cỡ (GBM)', 'tỷ lệ', 'NB24', 'tables/robustness_l3_summary.csv', row={'model': 'GBM_L4_kwh_BU'}, col='inside_share')
# --- throughput (NB25)
for cfg, c in [('J6_k4_p8', 'median_s'), ('J6_k4_p8', 'forecasts_per_s'), ('J6_k1_p8', 'median_s'), ('J6_k4_p8', 'median_S5_reconcile'), ('J2_k2_p8', 'median_s'), ('J6_k4_p32', 'median_s')]:
    num(f'j.{cfg}.{c}', f'{cfg}: {c}', 'giây' if c.startswith('median') else 'dự báo/giây', 'NB25', 'tables/bench_summary.csv', row={'config': cfg}, col=c)
num('j6.n_forecasts', 'Số dự báo của J6 (một ngày, mọi chuỗi)', 'dự báo', 'NB25', 'tables/bench_summary.csv', row={'config': 'J6_k4_p8'}, col='n_forecasts')
for job, k, c in [('J6', '4', 'speedup'), ('J6', '2', 'karp_flatt_physical'), ('J6', '4', 'karp_flatt_physical'), ('J2', '2', 'speedup')]:
    num(f'strong.{job}.k{k}.{c}', f'Strong scaling {job}, k = {k}: {c}', '', 'NB25', 'tables/scaling_strong_karp_flatt.csv', row={'job': job, 'k': k}, col=c)
for c in ('a_fixed_s', 'b_s_per_household', 'r2'):
    num(f'sizeup.{c}', f'Size-up pipeline hộ: {c}', '', 'NB25', 'tables/sizeup_fit.csv', row={'points': '4'}, col=c)
num('j2.overhead_pct', 'Spark local[1] chậm hơn pandas thuần (J2)', '%', 'NB25', 'checks.csv', kind='check', check='J2_SPARK_OVERHEAD_VS_PANDAS', field='overhead_pct')
num('nb25.cpu', 'CPU của máy đo NB25', '', 'NB25', 'summary.json', kind='json', path=['env', 'cpu_model'])
# --- serving (NB26, NB27)
num('serve.mb', 'Dung lượng bản trích serve/', 'MB', 'NB26', 'checks.csv', kind='check', check='SERVE_SIZE_UNDER_LIMIT', field='MB')
num('serve.public', 'Số chuỗi công khai (L0–L3, ≥ 5 hộ)', 'chuỗi', 'NB26', 'checks.csv', kind='check', check='PUBLIC_FLAG_CONSISTENT', field='public')
num('serve.recompute_rel', 'Sai lệch tương đối lớn nhất khi DuckDB tính lại sai số', '', 'NB26', 'checks.csv', kind='check', check='SERVE_EVAL_RECOMPUTE', field='max_rel_sae')
for c in ('p50_ms', 'p95_ms', 'requests'):
    num(f'api.{c}', f'API FastAPI: {c}', 'ms' if c.endswith('ms') else 'request', 'NB27', 'tables/api_latency.csv', row={'requests': '300'}, col=c)
num('stream.rows', 'Số cặp chuỗi × ngày được chấm qua streaming', 'dòng', 'NB27', 'checks.csv', kind='check', check='STREAM_RESTART_EXACTLY_ONCE', field='rows')
num('stream.duplicates', 'Số dòng trùng sau khi khởi động lại streaming', 'dòng', 'NB27', 'checks.csv', kind='check', check='STREAM_RESTART_EXACTLY_ONCE', field='duplicates')
num('stream.match_rel', 'Sai lệch tương đối streaming so với batch', '', 'NB27', 'checks.csv', kind='check', check='STREAM_MATCHES_BATCH_EVAL', field='max_rel_sae')
num('stream.alerts', 'Số lần vượt P90 ghi bởi streaming (bằng batch)', 'lần', 'NB27', 'checks.csv', kind='check', check='STREAM_ALERTS_MATCH', field='stream')

NUM = {}
for s in SPECS:
    v = resolve(s)
    NUM[s['key']] = dict({k: s[k] for k in s if k not in ('kind',)}, value=v, locator=s['kind'])
    PACK_FILES[s['notebook']].append('03_NUMBERS.json')
V = lambda key: as_text(NUM[key]['value'])
(PACK / '03_NUMBERS.json').write_text(json.dumps({'generated_by': '28_report_pack.ipynb', 'rule': 'value = chuỗi ký tự trong ô nguồn, không làm tròn',
                                                  'numbers': list(NUM.values())}, ensure_ascii=False, indent=1), encoding='utf-8')
print(len(NUM), 'số')
'''))

# ---------------------------------------------------------------- tables
CELLS.append(md(r'''
## 2. `tables/`: CSV gốc và README

Sao chép nguyên byte. Bảng chứa dữ liệu theo từng hộ (danh sách hộ của panel, độ phủ V1 theo hộ, chỉ số theo hộ) không được đưa vào. Bảng `ETL_throughput_overview.csv` chỉ chép lại các ô từ các bảng nguồn kèm cột nguồn; ô không có trong bằng chứng ghi "THIẾU".
'''))

CELLS.append(code(r'''
T = [
    ('NB17', 'tables/D_panel_ladder.csv', 'Bậc dự phòng chọn panel (F0, F1, F2) và số hộ.'),
    ('NB17', 'tables/D_panel_exclusion_reasons.csv', 'Lý do hộ không vào panel và số hộ.'),
    ('NB17', 'tables/D_system_gap_slots.csv', 'Các khe "thiếu hệ thống" bị che (ngày 19/01/2014).'),
    ('NB17', 'tables/A2_behavioural_shift.csv', 'Độ dịch hồ sơ tải quanh ngày đổi giờ (kiểm định quy ước giờ, D3).'),
    ('NB17', 'tables/G_tariff_response.csv', 'Phản ứng tải của hộ ToU quanh mốc giá High.'),
    ('NB17', 'tables/C_acorn_counts.csv', 'Số hộ theo nhóm ACORN.'),
    ('NB18', 'tables/feeder_sizes_main_seed.csv', 'Số hộ mỗi pseudo-feeder và cỡ ô biểu giá × ACORN.'),
    ('NB18', 'tables/scale_L0_L2.csv', 's48 và thang đo của các chuỗi L0–L2.'),
    ('NB19', 'tables/mase48_by_level.csv', 'MASE48 của baseline theo cấp, SEL và EVAL.'),
    ('NB19', 'tables/nmae_by_level.csv', 'nMAE của baseline theo cấp.'),
    ('NB19', 'tables/total_daily_dayahead.csv', 'Sai số theo ngày của chuỗi Total.'),
    ('NB19', 'tables/forecast_status_audit.csv', 'Kiểm trạng thái dự báo (ok, fallback) của baseline.'),
    ('NB19', 'tables/reference_mismatches.csv', 'Dòng lệch giữa Spark và cài đặt tham chiếu (rỗng = không lệch).'),
    ('NB20', 'tables/mase48_by_level.csv', 'MASE48 của mô hình local và baseline theo cấp.'),
    ('NB20', 'tables/nmae_by_level.csv', 'nMAE của mô hình local theo cấp.'),
    ('NB20', 'tables/skill_mae_vs_sn48_by_level.csv', 'Mức giảm MAE so với SN48.'),
    ('NB20', 'tables/coverage_by_level.csv', 'Coverage 80/95 của khoảng phân tích AutoETS/AutoTheta.'),
    ('NB20', 'tables/cost_core_seconds.csv', 'Core-giây cho 1.000 dự báo.'),
    ('NB20', 'tables/best_on_sel_by_level.csv', 'Mô hình tốt nhất trên SEL theo cấp.'),
    ('NB20', 'tables/ets_fitted_specs.csv', 'Dạng ETS được chọn (kiểm thành phần mùa vụ, D10).'),
    ('NB21', 'tables/mase48_by_level.csv', 'MASE48 của GBM và baseline theo cấp.'),
    ('NB21', 'tables/nmae_by_level.csv', 'nMAE của GBM theo cấp.'),
    ('NB21', 'tables/skill_mae_vs_sn48_by_level.csv', 'Mức giảm MAE so với SN48.'),
    ('NB21', 'tables/best_by_level.csv', 'Mô hình tốt nhất theo cấp.'),
    ('NB21', 'tables/data_fraction_curve.csv', 'Đường cong theo tỷ lệ dữ liệu train GBM_L4: MASE48 SEL, thời gian.'),
    ('NB21', 'tables/feature_importance_gain.csv', 'Tỷ trọng gain của đặc trưng, GBM_L4 và GBM_agg.'),
    ('NB21', 'tables/gbm_mean_error_by_level.csv', 'Sai số trung bình (bias) của GBM và BU theo cấp.'),
    ('NB21', 'tables/pilot_num_workers.csv', 'Pilot số worker SparkXGB.'),
    ('NB21', 'tables/runs_progress.csv', 'Thời gian từng tác vụ Spark của NB21 (đặc trưng, train, ghi).'),
    ('NB21b', 'tables/dayahead_mase48_by_level.csv', 'MASE48 day-ahead của GBM_L4_kwh và BU.'),
    ('NB21b', 'tables/dayahead_nmae_by_level.csv', 'nMAE day-ahead.'),
    ('NB21b', 'tables/dayahead_skill_mae_vs_sn48_by_level.csv', 'Mức giảm MAE day-ahead so với SN48.'),
    ('NB21b', 'tables/intraday_mase48_by_level.csv', 'MASE48 intraday theo cấp.'),
    ('NB21b', 'tables/intraday_nmae_by_level.csv', 'nMAE intraday theo cấp.'),
    ('NB21b', 'tables/intraday_skill_mae_vs_sn48_by_level.csv', 'Mức giảm MAE intraday so với SN48.'),
    ('NB21b', 'tables/intraday_by_h.csv', 'MASE48 intraday theo bước h = 1..4.'),
    ('NB21b', 'tables/id_data_fraction_curve.csv', 'Đường cong theo tỷ lệ dữ liệu train GBM_ID.'),
    ('NB21b', 'tables/feature_importance_gain.csv', 'Tỷ trọng gain của đặc trưng GBM_ID, GBM_ID_agg.'),
    ('NB21b', 'tables/gbm_mean_error_by_level.csv', 'Bias của GBM_L4_kwh, BU, GBM_ID theo cấp.'),
    ('NB21b', 'tables/best_by_level.csv', 'Mô hình tốt nhất theo cấp.'),
    ('NB21b', 'tables/runs_progress.csv', 'Thời gian từng tác vụ Spark của NB21b.'),
    ('NB22', 'tables/v1_reproduction.csv', 'Tái tạo MAE/RMSE 14 phương pháp V1.'),
    ('NB22', 'tables/v1_alignment.csv', 'Khớp khóa thời gian V1 với V2.'),
    ('NB22', 'tables/l4_h1_common_set.csv', 'L4 h=1 trên tập khóa chung: MAE, nMAE, MASE48.'),
    ('NB22', 'tables/l4_h1_sign_tests.csv', 'Kiểm định dấu theo hộ: gate V1 so với các mô hình (xem corrections/NB22).'),
    ('NB22', 'tables/h1_mase48_by_level.csv', 'MASE48 intraday h=1 theo cấp, gồm V1 và BU của V1.'),
    ('NB22', 'tables/h1_nmae_by_level.csv', 'nMAE intraday h=1 theo cấp.'),
    ('NB22', 'tables/v1_mean_error_by_level.csv', 'Bias của V1 và BU của V1.'),
    ('NB22', 'tables/bu_fallback_share.csv', 'Tỷ lệ khe phải dùng dự phòng khi cộng V1.'),
]
for f in sorted((ROOT / EV['NB23'] / 'tables').glob('*.csv')):
    T.append(('NB23', f'tables/{f.name}', None))
for f in sorted((ROOT / EV['NB23'] / 'correction').glob('*.csv')):
    T.append(('NB23', f'correction/{f.name}', 'Giá trị đã hiệu chỉnh của các dòng SEL_* (xem corrections/NB23).'))
for f in sorted((ROOT / EV['NB23b'] / 'tables').glob('*.csv')):
    T.append(('NB23b', f'tables/{f.name}', None))
for name in ('curve_by_N', 'curve_fit_params', 'h1', 'skill_by_N', 'robustness_l3_summary', 'robustness_l3_vs_random', 'runs_progress'):
    T.append(('NB24', f'tables/{name}.csv', None))
for f in sorted((ROOT / EV['NB25'] / 'tables').glob('*.csv')):
    T.append(('NB25', f'tables/{f.name}', None))
for f in sorted((ROOT / EV['NB25b'] / 'tables').glob('*.csv')):
    T.append(('NB25b', f'tables/{f.name}', None))
T += [('NB26', 'tables/app_page_tests.csv', 'Kiểm thử 8 trang app: thời gian tải lần đầu và lần sau, số phần tử, RSS.'),
      ('NB27', 'tables/api_latency.csv', 'Độ trễ API p50/p95 trên 300 request.'),
      ('NB27', 'tables/stream_batches.csv', 'Từng micro-batch của streaming: số dòng, thời gian.')]
TDESC = {
    'coverage_by_month': 'Coverage 80/95 theo tháng của mọi hệ thống, khoảng tĩnh từ SEL (trước hiệu chỉnh).',
    'dayahead_mase48_eval': 'MASE48 day-ahead EVAL theo cấp × mô hình (dòng SEL_* bị lỗi, dùng bản correction).',
    'dayahead_mase48_sel': 'MASE48 day-ahead SEL theo cấp × mô hình (dòng SEL_* bị lỗi, dùng bản correction).',
    'dayahead_skill_mae_vs_sn48_eval': 'Mức giảm MAE so với SN48, EVAL.', 'dayahead_skill_mae_vs_sn48_sel': 'Mức giảm MAE so với SN48, SEL.',
    'reconciliation_delta_mase48_pct': 'ΔMASE48 (%) của từng phương pháp reconcile so với bản gốc, theo cấp và cửa sổ.',
    'reconcile_diag_summary': 'Chẩn đoán reconcile: λ, tỷ lệ âm, lệch coherent của bản gốc, thời gian.',
    'selection_share_by_level': 'Tỷ lệ chuỗi chọn mỗi mô hình theo cấp (quy tắc R1–R3 trên SEL).',
    'system_choice_mean_level_mase48': 'Chọn hệ thống D14g: MASE48 trung bình năm cấp, SEL và EVAL.',
    'tests_h2_h3_f1': 'Kiểm định H2, H3 và họ F1: kiểm định dấu, bootstrap, bootstrap khối tuần, Holm.',
    'tests_dm_hln_l0_l2': 'Diebold–Mariano với hiệu chỉnh HLN cho từng chuỗi L0–L2.', 'tests_dm_hln_summary': 'Tóm tắt DM–HLN: số chuỗi tốt hơn/kém hơn có ý nghĩa.',
    'interval_quantiles_sel': 'Quantile tĩnh của e/s48 trên SEL (khoảng trước hiệu chỉnh).',
    'final_system_mean_level_mase48': 'Ba cách ghép hệ thống cuối: MASE48 trung bình năm cấp, SEL và EVAL.',
    'final_system_by_level': 'MASE48 và nMAE theo cấp của D14g, MinT-shrink trọn gói và D18.',
    'median_vs_mean_sum': 'Tổng dự báo B (hộ) và A (L0) so với tổng thật: bài học trung vị và trung bình.',
    'calibration_error_eval': 'Sai lệch coverage trung bình trên EVAL theo phương pháp khoảng (sau hiệu chỉnh).',
    'coverage_by_level_month': 'Coverage 80/95 theo cấp × tháng cho khoảng tĩnh, trượt theo cấp, trượt theo chuỗi.',
    'interval_scores_by_level': 'Coverage, Winkler, pinball theo cấp và cửa sổ cho ba phương pháp khoảng.',
    'interval_method_rows': 'Số dòng dùng mỗi phương pháp khoảng (R28 theo chuỗi, theo cấp, tĩnh).',
    'curve_by_N': 'Đường cong theo cỡ nhóm N: W, CV, nMAE, MASE48 (median, p05, p95).', 'curve_fit_params': 'Tham số fit Sevlian–Rajagopal và bootstrap.',
    'h1': 'Kết luận H1.', 'skill_by_N': 'Mức lợi CV của GBM so với SN48 theo N.', 'robustness_l3_summary': 'Pseudo-feeder thật so với dải nhóm ngẫu nhiên.',
    'robustness_l3_vs_random': 'Từng pseudo-feeder so với dải 5–95% của nhóm ngẫu nhiên cùng cỡ.',
    'bench_raw': 'Từng lần đo NB25.', 'bench_summary': 'Median, CI theo hạng, throughput từng cấu hình NB25.',
    'scaling_strong_karp_flatt': 'Strong scaling, hiệu suất, Karp–Flatt (p logic, p vật lý).', 'scaling_weak': 'Weak scaling.',
    'sizeup_fit': 'Size-up T = a + b·n.', 'partition_sweep': 'Quét số partition shuffle của J6.', 'runs_all_T9': 'Bảng runs gộp của mọi notebook (T9).',
    'etl_summary': 'ETL NB25b theo k: median/min/max từng bước, thông lượng.', 'etl_scaling': 'Speedup và Karp–Flatt của ETL theo bước.',
    'etl_runs_raw': 'Từng lần chạy ETL: thời gian bước, dung lượng đầu ra.', 'etl_inherited_measurements': 'Số đo ETL kế thừa (NB01, NB18, NB06) kèm phạm vi.',
    'row_ledger_vs_nb01': 'Sổ dòng NB25b so với NB01.', 'reference_fingerprint_nb18': 'Dấu vân tay dữ liệu NB18 theo cấp.',
    'eval_level_wide': 'Mọi chỉ số theo cấp × mô hình × cửa sổ × nhóm h (dạng rộng).', 'r4_flags_by_level': 'Cờ R4 theo cấp.',
    'selection_level_choice': 'Phương án chọn theo cấp (SEL_level).', 'wmase_m5_dayahead': 'WMASE kiểu M5.',
    'runs_progress': 'Thời gian từng tác vụ của notebook.', 'dayahead_mase48_median_eval': 'Trung vị MASE48 theo cấp, EVAL.',
    'dayahead_mase48_median_sel': 'Trung vị MASE48 theo cấp, SEL.', 'dayahead_nmae_eval': 'nMAE day-ahead EVAL.', 'dayahead_nmae_sel': 'nMAE day-ahead SEL.',
    'dayahead_rmsse48_eval': 'RMSSE48 day-ahead EVAL.', 'dayahead_rmsse48_sel': 'RMSSE48 day-ahead SEL.', 'intraday_mase48_eval': 'MASE48 intraday EVAL.',
    'intraday_mase48_sel': 'MASE48 intraday SEL.', 'intraday_nmae_eval': 'nMAE intraday EVAL.', 'intraday_nmae_sel': 'nMAE intraday SEL.',
    'intraday_skill_mae_vs_sn48_eval': 'Mức giảm MAE intraday EVAL.', 'intraday_skill_mae_vs_sn48_sel': 'Mức giảm MAE intraday SEL.',
}
GLOSS = {
    'level': 'Cấp phân cấp (0 = Tổng … 4 = hộ)', 'model': 'Tên mô hình hoặc hệ thống', 'reconciler': 'Phương pháp reconcile (base = không reconcile)',
    'window': 'Cửa sổ: SEL, EVAL, SEL_late', 'h_bucket': 'Nhóm bước h (01-12 … 37-48) hoặc all', 'horizon_type': 'dayahead hoặc intraday',
    'MASE48': 'MAE chia s48, trung bình đều trên chuỗi của cấp', 'MASE48_median': 'Trung vị MASE48 trên chuỗi của cấp', 'nMAE': 'Σ|e| / Σ|y|',
    'MAE': 'Sai số tuyệt đối trung bình (kWh/nửa giờ)', 'RMSE': 'Căn sai số bình phương trung bình', 'CV_RMSE': 'RMSE / tải trung bình',
    'RMSSE48': 'Căn MSE chia MSE của SN48 trong cửa sổ thang đo', 'WMASE48': 'MASE48 trọng số năng lượng 28 ngày', 'MAPE': 'Sai số phần trăm (chỉ L0–L2)',
    'Skill_MAE_vs_SN48': '1 − MAE/MAE(SN48)', 'Skill_MASE48_vs_SN48': '1 − MASE48/MASE48(SN48)', 'Coverage80': 'Tỷ lệ y nằm trong khoảng 80%',
    'Coverage95': 'Tỷ lệ y nằm trong khoảng 95%', 'coverage80': 'Tỷ lệ y nằm trong khoảng 80%', 'coverage95': 'Tỷ lệ y nằm trong khoảng 95%',
    'Winkler80_s48': 'Điểm Winkler 80% chia s48', 'Pinball_s48': 'Pinball trung bình 5 phân vị chia s48', 'n_series': 'Số chuỗi', 'n_origins': 'Số origin',
    'n': 'Số khe được chấm', 'n_missing_fc': 'Khe có y nhưng thiếu dự báo', 'n_not_ok': 'Khe dùng dự báo dự phòng', 'month': 'Tháng (yyyy-mm)',
    'test': 'Mã kiểm định', 'A': 'Phương án A', 'B': 'Phương án B', 'series': 'Số chuỗi so sánh', 'a_better': 'Số chuỗi A tốt hơn B', 'a_worse': 'Số chuỗi A kém hơn B',
    'share_a_better': 'Tỷ lệ chuỗi A tốt hơn', 'sign_p': 'p của kiểm định dấu', 'mean_diff': 'Chênh lệch MASE48 trung bình A − B',
    'boot_lo': 'Cận dưới bootstrap 95%', 'boot_hi': 'Cận trên bootstrap 95%', 'mean_a': 'MASE48 trung bình của A', 'mean_b': 'MASE48 trung bình của B',
    'week_lo': 'Cận dưới bootstrap khối tuần', 'week_hi': 'Cận trên bootstrap khối tuần', 'week_blocks': 'Số khối tuần', 'supported': 'Giả thuyết được ủng hộ',
    'p_holm': 'p sau hiệu chỉnh Holm', 'family': 'Họ kiểm định', 'sig_better': 'Số chuỗi A tốt hơn có ý nghĩa', 'sig_worse': 'Số chuỗi A kém hơn có ý nghĩa',
    'chosen_model': 'Mô hình được chọn', 'share': 'Tỷ lệ chuỗi', 'unique_id': 'Mã chuỗi (chỉ L0–L3)', 'fraction': 'Tỷ lệ dữ liệu train',
    'train_path': 'Đường train (SparkXGB hay một nút)', 'train_s': 'Thời gian train (giây)', 'predict_s': 'Thời gian dự báo (giây)', 'rows_train': 'Số dòng train',
    'mase48_L4_SEL': 'MASE48 L4 trên SEL', 'nmae_L4_SEL': 'nMAE L4 trên SEL', 'ok': 'Chạy thành công', 'errors': 'Lỗi (nếu có)',
    'feature': 'Đặc trưng', 'gain': 'Gain', 'gain_share': 'Tỷ trọng gain', 'sum_err': 'Σ(y − ŷ)', 'say': 'Σ|y|', 'mean_error_pct_of_load': '100·Σ(y − ŷ)/Σy (dương = dự báo thiếu)',
    'job': 'Tác vụ', 'stage': 'Bước', 'wall_s': 'Thời gian (giây)', 'n_rows_in': 'Dòng vào', 'n_rows_out': 'Dòng ra', 'master': 'Spark master',
    'k': 'Số lõi logic (local[k])', 'rep': 'Lần lặp', 'median_s': 'Median thời gian (giây)', 'min_s': 'Nhỏ nhất (giây)', 'max_s': 'Lớn nhất (giây)',
    'ci_lo_s': 'Cận dưới CI95 theo hạng', 'ci_hi_s': 'Cận trên CI95 theo hạng', 'speedup': 'T(1)/T(k)', 'efficiency': 'speedup / k',
    'karp_flatt_logical': 'Karp–Flatt với p = k', 'karp_flatt_physical': 'Karp–Flatt với p = min(k, lõi vật lý)', 'p_physical': 'Số lõi vật lý dùng',
    'N': 'Số hộ trong nhóm', 'groups': 'Số nhóm', 'W_median': 'Tải trung bình nhóm (kWh/h)', 'cv_median': 'CV(RMSE) median', 'cv_p05': 'CV p05', 'cv_p95': 'CV p95',
    'nmae_median': 'nMAE median', 'mase48_median': 'MASE48 median', 'p': 'Số mũ p của đường cong', 'a0': 'α₀', 'a1': 'α₁', 'sqrt_a1': 'Sàn √α₁',
    'W_star': 'Tải tới hạn W*', 'W_star_kwh_per_h': 'W* (kWh/h)', 'W_star_households': 'W* quy ra số hộ', 'p_lo': 'p, cận dưới 95%', 'p_hi': 'p, cận trên 95%',
    'sqrt_a1_lo': '√α₁ cận dưới 95%', 'sqrt_a1_hi': '√α₁ cận trên 95%', 'households_lo': 'Số hộ W* cận dưới', 'households_hi': 'Số hộ W* cận trên',
    'config': 'Cấu hình đo', 'partitions': 'Số partition shuffle', 'reps': 'Số lần lặp', 'forecasts_per_s': 'Dự báo/giây', 'series_per_s': 'Chuỗi/giây',
    'core_s_per_1000_forecasts': 'Core-giây cho 1.000 dự báo', 'a_fixed_s': 'Phần cố định a (giây)', 'b_s_per_household': 'Hệ số b (giây/hộ)', 'r2': 'R²',
    'quantity': 'Đại lượng', 'nb25b': 'Giá trị NB25b', 'nb01': 'Giá trị NB01', 'err80': '|coverage80 − 0,80| trung bình', 'err95': '|coverage95 − 0,95| trung bình',
    'levels': 'Nhóm cấp', 'system': 'Hệ thống', 'SEL': 'Giá trị trên SEL', 'EVAL': 'Giá trị trên EVAL', 'interval_method': 'Phương pháp khoảng',
    'households': 'Số hộ', 'reason': 'Lý do', 'step': 'Bậc', 'requests': 'Số request', 'p50_ms': 'p50 (ms)', 'p95_ms': 'p95 (ms)', 'max_ms': 'Lớn nhất (ms)',
    'page': 'Trang app', 'round': 'cold = lần đầu, warm = lần sau', 'seconds': 'Giây', 'exceptions': 'Exception', 'n_elements': 'Số phần tử', 'rss_max_mb': 'RSS đỉnh (MB)',
}


def describe_columns(df):
    out = []
    for c in df.columns:
        g = GLOSS.get(c)
        if g is None and c.startswith(('median_', 'min_', 'max_')):
            g = f"{ {'median_': 'Median', 'min_': 'Nhỏ nhất', 'max_': 'Lớn nhất'}[c.split('_')[0] + '_'] } của {c.split('_', 1)[1]}"
        if g is None and c.startswith('speedup_'):
            g = f'Speedup của bước {c[8:]}'
        if g is None and c.startswith('bytes_'):
            g = f'Dung lượng thư mục {c[6:]} (byte)'
        out.append(f'`{c}`: {g or "cột của bảng nguồn (tên mô hình hoặc tham số; xem notebook nguồn)"}')
    return out


readme = ['# tables/', '', 'CSV sao chép nguyên byte từ thư mục bằng chứng. Tên tệp: `NBxx_<tên gốc>.csv`. Mỗi mục: nguồn, mô tả, các cột.', '']
copied = set()
for nb, rel, desc in T:
    src = ROOT / EV[nb] / rel
    assert src.is_file(), src
    dst = f"{nb}_{Path(rel).stem}{'_corrected' if rel.startswith('correction/') and not Path(rel).stem.endswith('corrected') else ''}.csv"
    assert dst not in copied, dst
    copied.add(dst)
    shutil.copyfile(src, PACK / 'tables' / dst)
    PACK_FILES[nb].append(f'tables/{dst}')
    df = pd.read_csv(src, nrows=5)
    d = desc or TDESC.get(Path(rel).stem.replace('_corrected', ''), 'Bảng kết quả của notebook (xem notebook nguồn).')
    readme += [f'## {dst}', f'- Nguồn: `{EV[nb]}/{rel}`', f'- Mô tả: {d}', '- Cột:'] + [f'  - {x}' for x in describe_columns(df)] + ['']

# ETL overview: cells copied from the source tables, with their source; nothing computed
es = raw_csv(f"{EV['NB25b']}/tables/etl_summary.csv").set_index('k')
er = raw_csv(f"{EV['NB25b']}/tables/etl_runs_raw.csv")
r21 = raw_csv(f"{EV['NB21']}/tables/runs_progress.csv").set_index('job')
inh = raw_csv(f"{EV['NB25b']}/tables/etl_inherited_measurements.csv")
nb06 = ROOT / 'results/06_systems_20261104/timing_summary.csv'
rows = []
for k in ('1', '2', '4'):
    rows += [
        {'stage': 'CSV → Silver (E1)', 'config': f'local[{k}]', 'rows': V('etl.ledger.raw_rows'), 'seconds_median': es.loc[k, 'E1_total_median'],
         'rows_per_s': es.loc[k, 'raw_rows_per_s_E1'], 'bytes_out': er[(er['k'] == k)]['bytes_silver'].iloc[0], 'ram_peak': 'THIẾU (NB25b không đo RAM)', 'source': f"{EV['NB25b']}/tables/etl_summary.csv; etl_runs_raw.csv"},
        {'stage': 'Silver → Gold L4 (E2)', 'config': f'local[{k}]', 'rows': V('hier.rows.L4'), 'seconds_median': es.loc[k, 'E2_l4_grid_fill_median'],
         'rows_per_s': es.loc[k, 'l4_rows_per_s_E2'], 'bytes_out': er[(er['k'] == k)]['bytes_l4'].iloc[0], 'ram_peak': 'THIẾU (NB25b không đo RAM)', 'source': f"{EV['NB25b']}/tables/etl_summary.csv; etl_runs_raw.csv"},
        {'stage': 'Gold L4 → phân cấp L0–L4 (E3)', 'config': f'local[{k}]', 'rows': 'xem etl.ledger / hier', 'seconds_median': es.loc[k, 'E3_rollup_write_median'],
         'rows_per_s': es.loc[k, 'out_rows_per_s_E3'], 'bytes_out': er[(er['k'] == k)]['bytes_series_all_levels'].iloc[0], 'ram_peak': 'THIẾU (NB25b không đo RAM)', 'source': f"{EV['NB25b']}/tables/etl_summary.csv; etl_runs_raw.csv"}]
rows.append({'stage': 'Gold → bảng đặc trưng day-ahead (J7)', 'config': 'local[4]', 'rows': r21.loc['J7_features', 'n_rows_out'], 'seconds_median': r21.loc['J7_features', 'wall_s'],
             'rows_per_s': 'THIẾU (không có trong runs_progress)', 'bytes_out': 'THIẾU', 'ram_peak': 'THIẾU', 'source': f"{EV['NB21']}/tables/runs_progress.csv (một lần chạy)"})
for _, r in inh.iterrows():
    rows.append({'stage': 'Kế thừa: ' + r['what'], 'config': r['master'], 'rows': r['rows'], 'seconds_median': r['seconds'], 'rows_per_s': r['rows_per_s'],
                 'bytes_out': 'THIẾU', 'ram_peak': 'THIẾU', 'source': f"{EV['NB25b']}/tables/etl_inherited_measurements.csv ({r['source']})"})
if nb06.is_file():
    t6 = raw_csv('results/06_systems_20261104/timing_summary.csv')
    for _, r in t6[t6['family'] == 'core'].iterrows():
        rows.append({'stage': f"NB06 quét + tổng hợp Parquet, {r['target_rows']} dòng", 'config': r['condition'], 'rows': r['actual_rows'], 'seconds_median': r['median_seconds'],
                     'rows_per_s': r['rows_per_second_at_mean_seconds'] + ' (theo mean)', 'bytes_out': 'không áp dụng', 'ram_peak': r['max_sampled_process_tree_rss_bytes'] + ' byte (RSS cây tiến trình)',
                     'source': 'results/06_systems_20261104/timing_summary.csv'})
pd.DataFrame(rows).to_csv(PACK / 'tables' / 'NB25b_ETL_throughput_overview.csv', index=False)
PACK_FILES['NB25b'].append('tables/NB25b_ETL_throughput_overview.csv')
readme += ['## NB25b_ETL_throughput_overview.csv', '- Nguồn: chép ô từ các bảng ghi ở cột `source`; ô không có trong bằng chứng ghi "THIẾU".',
           '- Mô tả: thông lượng ETL theo tầng CSV → Silver → Gold → bảng đặc trưng, kèm số đo kế thừa (NB01, NB18, NB06).',
           '- Cột: `stage` bước; `config` cấu hình Spark; `rows` số dòng; `seconds_median` thời gian (giây; median 2 lần ở NB25b, một lần ở NB21/NB01/NB18, median 5 lần ở NB06); '
           '`rows_per_s` dòng/giây như trong nguồn; `bytes_out` dung lượng đầu ra; `ram_peak` RAM đỉnh nếu được đo; `source` tệp nguồn.', '']
(PACK / 'tables' / 'README.md').write_text('\n'.join(readme), encoding='utf-8')
print(len(copied) + 1, 'bảng')
'''))

# ---------------------------------------------------------------- figures
CELLS.append(md(r'''
## 3. `figures/`: PNG gốc và README

Ưu tiên bản trong `correction/`. Ảnh được sao chép nguyên byte, không vẽ lại; README ghi số pixel, dpi trong tệp và dpi thực khi in rộng 15 cm (= số pixel ngang / 5,906 inch). Ảnh dưới 300 dpi thực được đánh dấu và liệt kê trong `04_OPEN_ISSUES.md`.
'''))

CELLS.append(code(r'''
F = [  # (notebook, source, new name, description, key message)
    ('NB17', 'figures/A2_transition_profiles.png', 'A2_transition_profiles', 'Hồ sơ tải ngày thường trước và sau bốn lần đổi giờ.',
     'Độ dịch quanh ±2 bước cho thấy nhãn nguồn có ảnh hưởng của đổi giờ; quy tắc D3 bản 2 kết luận GMT, báo cáo nêu cả hai.'),
    ('NB17', 'figures/D_missing_share_by_slot.png', 'D_missing_share_by_slot', 'Tỷ lệ hộ thiếu số đo ở từng khe của cửa sổ panel.',
     'Chỉ một ngày (19/01/2014) vượt ngưỡng 10%, là "thiếu hệ thống" và bị che khỏi mọi chuỗi (D1, D2).'),
    ('NB17', 'figures/D_panel.png', 'D_panel', 'Độ phủ của hộ trên cửa sổ panel và lý do hộ bị loại.', 'Panel cố định 4.367 hộ; lý do loại lớn nhất là khoảng thiếu dài.'),
    ('NB17', 'figures/G_tariff_response.png', 'G_tariff_response', 'Tỷ số tải ToU/Std quanh mốc giá High.', 'Hộ ToU giảm tải khi giá High bắt đầu, có độ lệch giữa mùa GMT và BST.'),
    ('NB18', 'figures/H1_H2_hierarchy.png', 'H1_H2_hierarchy', 'Số chuỗi theo cấp và cỡ pseudo-feeder theo ô biểu giá × ACORN.', 'Phân cấp 4.467 chuỗi; hầu hết feeder có đúng 50 hộ.'),
    ('NB18', 'figures/H3_top_levels.png', 'H3_top_levels', 'Chuỗi L0–L1 theo thời gian.', 'Chu kỳ năm và tuần của tải tổng hợp.'),
    ('NB19', 'figures/B1_mase_by_level.png', 'B1_mase_by_level', 'MASE48 của SN48, SN336, SWA7 theo cấp, SEL và EVAL (run 143019Z).', 'Baseline mùa vụ đều quanh hoặc trên 1; SWA7 tốt nhất ở L3–L4.'),
    ('NB19', 'figures/B2_mase_by_horizon.png', 'B2_mase_by_horizon', 'SN48 theo nhóm h và Persistence intraday theo h.', 'Sai số SN48 lớn nhất ở h 25–36 (buổi tối); Persistence xấu nhanh theo h ở chuỗi tổng hợp.'),
    ('NB19', 'figures/B3_total_daily_nmae.png', 'B3_total_daily_nmae', 'nMAE theo ngày của chuỗi Total, SN48 và SWA7.', 'Sai số theo ngày dao động mạnh; ngày lễ và đổi thời tiết tạo đỉnh.'),
    ('NB19', 'figures/B4_household_mase_ecdf.png', 'B4_household_mase_ecdf', 'Phân bố MASE48 cấp hộ của ba baseline, EVAL.', 'SWA7 tốt hơn SN48 ở phần lớn hộ.'),
    ('NB20', 'figures/C1_mase_by_level.png', 'C1_mase_by_level', 'MASE48 của AutoETS_ZZA, AutoTheta so với baseline.', 'Mô hình local không vượt baseline ở L0–L1.'),
    ('NB20', 'figures/C2_interval_coverage.png', 'C2_interval_coverage', 'Coverage của khoảng phân tích AutoETS/AutoTheta, EVAL.', 'AutoETS có khoảng gần danh định; AutoTheta quá rộng ở L2–L3.'),
    ('NB20', 'figures/C3_cost.png', 'C3_cost', 'Core-giây cho 1.000 dự báo.', 'Mô hình local đắt hơn baseline khoảng ba bậc độ lớn.'),
    ('NB20', 'figures/C4_total_daily_nmae.png', 'C4_total_daily_nmae', 'nMAE theo ngày của Total, SN48 và AutoETS_ZZA.', 'AutoETS không ổn định hơn SN48 ở chuỗi Total.'),
    ('NB21', 'figures/G1_mase_by_level.png', 'G1_mase_by_level', 'MASE48 của GBM và baseline theo cấp, SEL và EVAL.', 'GBM_agg và GBM_L4 vượt mọi baseline; BU của mô hình trung vị và mô hình bình phương không trọng số rất kém.'),
    ('NB21', 'figures/G2_data_fraction_curve.png', 'G2_data_fraction_curve', 'MASE48 L4 trên SEL và thời gian train theo tỷ lệ dữ liệu.', 'Đường cong phẳng: 10% dữ liệu cho cùng độ chính xác với thời gian thấp hơn nhiều.'),
    ('NB21', 'figures/G3_feature_importance.png', 'G3_feature_importance', 'Tỷ trọng gain của đặc trưng, GBM_L4 và GBM_agg.', 'sw_mean và lag1 chiếm phần lớn gain.'),
    ('NB21', 'figures/G4_total_daily_nmae.png', 'G4_total_daily_nmae', 'nMAE theo ngày của Total: SN48, SN336, GBM_agg.', 'GBM_agg thấp và ổn định hơn baseline gần như mọi ngày.'),
    ('NB21b', 'figures/G1_intraday_mase_by_level.png', 'G1_intraday_mase_by_level', 'MASE48 intraday h = 1..4 theo cấp.', 'GBM_ID_agg tốt nhất ở chuỗi tổng hợp; Persistence rất kém ở L0.'),
    ('NB21b', 'figures/G2_intraday_by_h.png', 'G2_intraday_by_h', 'MASE48 intraday theo h ở L0 và L4.', 'GBM_ID giữ sai số thấp khi h tăng; Persistence xấu nhanh.'),
    ('NB21b', 'figures/G3_dayahead_bu_kwh.png', 'G3_dayahead_bu_kwh', 'BU cũ và BU theo kWh ở L0–L3; bias của GBM_L4_kwh_BU.', 'Mất mát theo kWh sửa độ lệch của BU.'),
    ('NB21b', 'figures/G4_feature_importance.png', 'G4_feature_importance', 'Tỷ trọng gain của đặc trưng GBM_ID, GBM_ID_agg.', 't_sw_mean và o_x0 quan trọng nhất.'),
    ('NB22', 'figures/G1_l4_common_mae.png', 'G1_l4_common_mae', 'MAE cấp hộ, h = 1, trên tập khóa chung V1–V2.', 'Gate V1 có MAE thấp nhất.'),
    ('NB22', 'figures/G2_v1_coverage.png', 'G2_v1_coverage', 'Tỷ lệ khe EVAL có dự báo V1 theo hộ.', 'Phần lớn hộ có dự báo V1 cho trên 90% khe.'),
    ('NB22', 'figures/G3_h1_by_level.png', 'G3_h1_by_level', 'MASE48 intraday h = 1 theo cấp, gồm V1 và BU của V1.', 'V1 tốt ở L4 nhưng BU của V1 rất kém: bài học trung vị–trung bình.'),
    ('NB23', 'correction/G1_dayahead_by_level_corrected.png', 'G1_dayahead_by_level', 'Hệ thống chọn so với mô hình đơn theo cấp (bản đã sửa SEL_DA).', 'Hệ thống chọn tốt hơn SN48 rõ ở mọi cấp.'),
    ('NB23', 'figures/G2_reconciliation_delta.png', 'G2_reconciliation_delta', 'ΔMASE48 (%) của các phương pháp reconcile so với bản gốc, EVAL.', 'MinT-shrink cải thiện L0–L3 với nền RB_GBM; cộng thẳng RB_SEL rất kém.'),
    ('NB23', 'figures/G3_selection_share.png', 'G3_selection_share', 'Tỷ lệ chuỗi chọn mỗi mô hình theo cấp.', 'GBM được chọn gần như mọi nơi.'),
    ('NB23', 'figures/G4_coverage_by_month.png', 'G4_coverage_by_month', 'Coverage theo tháng của RB_SEL với khoảng tĩnh (trước hiệu chỉnh).', 'Coverage 80% giảm còn khoảng 0,65–0,71 vào mùa đông.'),
    ('NB23b', 'figures/G1_coverage_by_month.png', 'G1_coverage_by_month', 'Coverage 80% theo tháng: tĩnh, trượt theo cấp, trượt theo chuỗi.', 'Khoảng trượt 28 ngày giữ coverage gần 0,8 suốt mùa đông.'),
    ('NB23b', 'figures/G2_winkler_by_level.png', 'G2_winkler_by_level', 'Winkler80/s48 theo cấp, EVAL, ba phương pháp.', 'Khoảng trượt có Winkler thấp hơn khoảng tĩnh.'),
    ('NB23b', 'figures/G3_l0_week_bands.png', 'G3_l0_week_bands', 'L0 tuần 10–16/02/2014: thực tế, dự báo A, khoảng 80% tĩnh và trượt.', 'Dự báo bám sát tải; khoảng trượt rộng hơn khi cần.'),
    ('NB23b', 'figures/G4_final_system_by_level.png', 'G4_final_system_by_level', 'MASE48 theo cấp của D14g, D18 và MinT-shrink trọn gói.', 'D18 ghép phần tốt nhất: MinT-shrink ở L0–L3, chọn theo hộ ở L4.'),
    ('NB24', 'figures/G1_aggregation_curve.png', 'G1_aggregation_curve', 'CV(RMSE) theo tải nhóm: nhóm ngẫu nhiên, đường fit, chuỗi phân cấp.', 'Sai số giảm với p < 1 và chạm sàn khoảng 4%: H1 được ủng hộ.'),
    ('NB24', 'figures/G2_model_vs_sn48_by_N.png', 'G2_model_vs_sn48_by_N', 'CV của GBM và SN48 theo N; mức lợi của GBM.', 'Lợi thế của GBM tăng theo cỡ nhóm.'),
    ('NB24', 'figures/G3_mase48_by_N.png', 'G3_mase48_by_N', 'MASE48 theo N, median và dải 5–95%.', 'MASE48 của GBM giảm dần theo N, của SN48 không.'),
    ('NB25', 'correction/G1_strong_scaling_corrected.png', 'G1_strong_scaling', 'Strong scaling J6, J2 với Amdahl theo lõi vật lý (bản đã sửa).', 'Tăng tốc dừng ở số lõi vật lý; J6 có phần tuần tự khoảng một phần ba.'),
    ('NB25', 'correction/G2_j6_stages_corrected.png', 'G2_j6_stages', 'Thời gian từng bước của J6 theo số lõi (bản đã sửa).', 'Reconcile và tạo đặc trưng là hai bước lớn nhất.'),
    ('NB25', 'figures/G3_sizeup_weak.png', 'G3_sizeup_weak', 'Size-up pipeline hộ và weak scaling.', 'Thời gian tăng tuyến tính theo số hộ; phần cố định lớn ở cỡ này.'),
    ('NB25', 'figures/G4_partition_sweep.png', 'G4_partition_sweep', 'J6 theo số partition shuffle.', '4–16 partition như nhau; 32 chậm hơn.'),
    ('NB25b', 'figures/G1_etl_stages.png', 'G1_etl_stages', 'Thời gian từng bước ETL theo số lõi.', 'ETL toàn bộ 167,9 triệu dòng giảm từ khoảng một giờ xuống dưới nửa giờ.'),
    ('NB25b', 'figures/G2_etl_speedup.png', 'G2_etl_speedup', 'Speedup ETL theo bước.', 'ETL tăng tốc vượt số lõi vật lý nhờ các bước nặng đọc ghi.'),
]
fr = ['# figures/', '', 'PNG sao chép nguyên byte, không vẽ lại. Bản trong `correction/` được ưu tiên. dpi thực khi in = số pixel ngang / (15 cm / 2,54).', '',
      '| Tệp | Mô tả | Thông điệp chính | Pixel (ngang × dọc) | dpi trong tệp | dpi thực khi in rộng 15 cm |', '|---|---|---|---|---|---|']
LOW_DPI = []
for nb, rel, name, desc, msg in F:
    src = ROOT / EV[nb] / rel
    assert src.is_file(), src
    dst = f'{nb}_{name}.png'
    shutil.copyfile(src, PACK / 'figures' / dst)
    PACK_FILES[nb].append(f'figures/{dst}')
    im = Image.open(src)
    w, h = im.size
    dpi = im.info.get('dpi', ('—', '—'))[0]
    eff = w / (15 / 2.54)
    if eff < 300:
        LOW_DPI.append((dst, round(eff)))
    fr.append(f"| {dst} | {desc} | {msg} | {w} × {h} | {dpi if dpi == '—' else round(float(dpi))} | {round(eff)}{' ⚠' if eff < 300 else ''} |")
extra = ROOT / 'report_v2_assets' / 'F_models_by_level.png'
if extra.is_file():
    shutil.copyfile(extra, PACK / 'figures' / 'REPORT_F_models_by_level.png')
    im = Image.open(extra); w, h = im.size; eff = w / (15 / 2.54)
    fr.append(f"| REPORT_F_models_by_level.png | MASE48 day-ahead theo cấp của các mô hình và hệ thống cuối D18 (vẽ bởi build_report_v2.py từ CSV NB23/NB23b). | "
              f"Hệ thống cuối thấp nhất ở mọi cấp. | {w} × {h} | 170 | {round(eff)}{' ⚠' if eff < 300 else ''} |")
    if eff < 300:
        LOW_DPI.append(('REPORT_F_models_by_level.png', round(eff)))
fr += ['', 'Không có hình riêng cho NB26 và NB27; xem `app/screenshots/` và các bảng NB26_*, NB27_*.']
(PACK / 'figures' / 'README.md').write_text('\n'.join(fr), encoding='utf-8')
print(len(F) + 1, 'hình;', len(LOW_DPI), 'hình dưới 300 dpi thực khi in 15 cm')
'''))

# ---------------------------------------------------------------- corrections
CELLS.append(md(r'''
## 4. `corrections/`
'''))

CELLS.append(code(r'''
CORR = [
    ('NB22', 'Cột gate_worse_households của dòng GBM_ID trong l4_h1_sign_tests.csv ghi 10 (lấy nhầm biến của vòng lặp trước).',
     'Chỉ dòng so gate V1 với GBM_ID; các bảng khác không bị ảnh hưởng.', 'Giá trị đúng 302 ghi trong CORRECTION.md, tính lại độc lập; builder đã sửa.'),
    ('NB23', 'Các dòng SEL_* trong eval giữ run_id của run nguồn; series_metrics và level_metrics nhóm theo run_id nên chỉ số SEL_* theo cấp sai.',
     'Chỉ các cột/dòng SEL_* trong bảng dayahead_*, intraday_*, wmase, eval_level_wide và hình G1; lựa chọn, reconcile, kiểm định, khoảng không ảnh hưởng.',
     'correction/recompute_sel_tables.py tính lại từ eval_series; bảng *_corrected.csv và G1 đã sửa; builder đặt run_id mới và thêm check SERIES_ROWS_UNIQUE.'),
    ('NB25', 'Đường Amdahl trong G1 tính theo lõi logic nên nằm dưới điểm đo; chú thích G2 có mục S_local_fit thừa.',
     'Chỉ hai hình; số đo, bảng và check không đổi.', 'correction/redraw_figures.py vẽ lại từ bảng của run; builder đã sửa.'),
]
lines = ['# corrections/', '', 'Mọi tệp CORRECTION.md của các run V2, kèm script tính lại. Ngoài ra có hai sửa đổi không có CORRECTION.md (ghi ở cuối).', '',
         '| Notebook | Lỗi | Ảnh hưởng | Đã sửa thế nào | Tệp |', '|---|---|---|---|---|']
for nb, err, eff, fix in CORR:
    src = ROOT / EV[nb] / 'CORRECTION.md'
    assert src.is_file(), src
    files = [f'{nb}_CORRECTION.md']
    shutil.copyfile(src, PACK / 'corrections' / files[0])
    for s in sorted((ROOT / EV[nb] / 'correction').glob('*.py')) if (ROOT / EV[nb] / 'correction').is_dir() else []:
        shutil.copyfile(s, PACK / 'corrections' / f'{nb}_{s.name}')
        files.append(f'{nb}_{s.name}')
    PACK_FILES[nb] += [f'corrections/{f}' for f in files]
    lines.append(f"| {nb} | {err} | {eff} | {fix} | {', '.join(files)} |")
lines += ['', '## Sửa đổi không có CORRECTION.md', '',
          '- **NB26, quy tắc cảnh báo đỉnh (bổ sung D17d).** Quy tắc ban đầu cảnh báo gần như mọi feeder-ngày; quy tắc mới so với 28 đỉnh ngày gần nhất. '
          'Ghi trong protocol_v2.json (D17) và PROTOCOL_V2.md; run NB26 090846Z bị thay bởi 094224Z, cùng dữ liệu serve.',
          '- **NB25, nạp booster** (lỗi chạy, không phải lỗi kết quả): run Kaggle đầu dừng ở bước nạp mô hình; sửa trước khi có kết quả.']
(PACK / 'corrections' / 'README.md').write_text('\n'.join(lines), encoding='utf-8')
print('corrections:', sorted(p.name for p in (PACK / 'corrections').iterdir()))
'''))

# ---------------------------------------------------------------- app
CELLS.append(md(r'''
## 5. `app/`: ảnh chụp, chức năng, kiến trúc, lệnh chạy

Ảnh được chụp từ chính app trong repo (`v2_app/`, bản trích `serve/` của NB26 run 094224Z) bằng trình duyệt headless qua Playwright, khung 1600 × 2400 px, giao diện sáng (Streamlit cuộn trong khung chính, nên phần dưới khung không có trong ảnh). Nếu thiếu streamlit hoặc Playwright, ô này ghi lý do và bỏ qua phần chụp.
'''))

CELLS.append(code(r'''
APP = ROOT / 'v2_app'
PAGES = [('overview', '', 'Tổng quan', 'Dự báo ngày mai của chuỗi Total với khoảng 80/95%, số chuỗi, thời gian phát hành (J6), nMAE 7 ngày; chế độ Vận hành chỉ hiện dữ liệu đã biết lúc phát hành, chế độ Đánh giá hiện thêm số thực.'),
         ('drilldown', 'drilldown', 'Drill-down', 'Chọn nút từ L0 xuống pseudo-feeder; so các phương án (final D18, d14g, rbgbm, bu, sn48); độ chính xác của nút trên 119 origin EVAL.'),
         ('alerts', 'alerts', 'Cảnh báo đỉnh', 'Feeder có P90 của nửa giờ cao nhất ngày mai vượt quantile 28 đỉnh ngày gần nhất; khung tự đánh giá tỷ lệ cảnh báo, precision, recall trên EVAL.'),
         ('heatmap', 'heatmap', 'Heatmap', 'Lưới 48 khe × ngày cho một nút: tải thực, sai số (thực − P50) hoặc lần vượt P90.'),
         ('monitoring', 'monitoring', 'Giám sát mô hình', 'Bảng xếp hạng cấp × mô hình (MASE48, nMAE, RMSSE48, coverage), nMAE trượt 7 ngày, tỷ lệ chọn mô hình, cờ R4, hiệu chỉnh khoảng theo tháng, kiểm định đăng ký trước.'),
         ('scale', 'scale', 'Vì sao quy mô lớn', 'Đường cong H1: CV(RMSE) theo tải nhóm, tham số p, sàn √α₁, W*.'),
         ('throughput', 'throughput', 'Throughput hệ thống', 'Kết quả NB25: J6 "ngày mai", thời gian theo bước, strong scaling với Amdahl theo lõi vật lý, size-up và ngoại suy, weak scaling, partition.'),
         ('lineage', 'lineage', 'Lineage', 'Nguồn dữ liệu, panel, quy tắc riêng tư k = 5, tag protocol, các run nguồn và hash manifest của từng bảng.')]
shots, shot_note = [], ''
SHOOT = """import json, sys, time
from playwright.sync_api import sync_playwright
job = json.loads(sys.argv[1])
with sync_playwright() as pw:
    b = pw.chromium.launch(channel=job['channel'], headless=True)
    errors = []
    for slug, path in job['pages']:
        pg = b.new_page(viewport={'width': 1600, 'height': 2400}, color_scheme='light')
        try:
            pg.goto(f"http://localhost:{job['port']}/{path}", wait_until='load', timeout=120000)
            pg.wait_for_selector('h1', timeout=120000)
            for _ in range(60):
                time.sleep(2)
                if pg.locator('[data-testid="stSpinner"]').count() == 0 and pg.locator('[data-testid="stSkeleton"]').count() == 0:
                    break
            time.sleep(5)
            pg.screenshot(path=f"{job['out']}/{slug}.png", full_page=True)
        except Exception as e:
            errors.append(f'{slug}: {type(e).__name__}')
        pg.close()
    b.close()
    print('; '.join(errors))
"""
if CONFIG['screenshots']:
    env = dict(os.environ, V2_SERVE_DIR=str(APP / 'serve'))
    if CONFIG['app_python_path']:
        env['PYTHONPATH'] = CONFIG['app_python_path'] + os.pathsep + env.get('PYTHONPATH', '')
    proc = None
    try:
        import importlib.util
        assert importlib.util.find_spec('playwright') is not None, 'chưa cài playwright'
        assert (APP / 'serve' / 'lineage.json').is_file(), 'v2_app/serve chưa có bản trích của NB26'
        proc = subprocess.Popen([sys.executable, '-m', 'streamlit', 'run', 'streamlit_app.py', '--global.developmentMode', 'false', '--server.headless', 'true',
                                 '--server.port', str(CONFIG['app_port']), '--browser.gatherUsageStats', 'false', '--client.toolbarMode', 'viewer',
                                 '--theme.base', 'light'], cwd=APP, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        import urllib.request
        for _ in range(60):
            try:
                urllib.request.urlopen(f"http://localhost:{CONFIG['app_port']}/_stcore/health", timeout=2)
                break
            except Exception:
                time.sleep(1)
        # Playwright's sync API cannot run inside the notebook's asyncio loop: shoot from a child process.
        job = {'port': CONFIG['app_port'], 'channel': CONFIG['browser_channel'], 'out': str(PACK / 'app' / 'screenshots'),
               'pages': [[slug, path] for slug, path, _, _ in PAGES]}
        script = PACK.parent / '_shoot.py'
        script.write_text(SHOOT, encoding='utf-8')
        r = subprocess.run([sys.executable, str(script), json.dumps(job)], env=env, capture_output=True, text=True, timeout=900)
        script.unlink()
        if r.returncode != 0:
            raise RuntimeError(r.stderr[-800:])
        if r.stdout.strip():
            shot_note = 'Trang không chụp được: ' + r.stdout.strip()
        shots = [f'{slug}.png' for slug, _, _, _ in PAGES if (PACK / 'app' / 'screenshots' / f'{slug}.png').is_file()]
    except Exception as e:
        shot_note = f'Không chụp được ảnh: {type(e).__name__}: {e}'
        print(shot_note)
    finally:
        if proc is not None:
            proc.terminate()
            proc.wait(timeout=30)
lin = json.loads((APP / 'serve' / 'lineage.json').read_text(encoding='utf-8')) if (APP / 'serve' / 'lineage.json').is_file() else {}
app_md = ['# app/', '', f"**URL dashboard:** {CONFIG['dashboard_url'] or 'CHƯA DEPLOY (xem 04_OPEN_ISSUES.md)'}", '',
          f"Bản trích: run `{lin.get('run_id', '?')}`, app_sha256 `{lin.get('app_sha256', '?')[:12]}`; {V('serve.public')} chuỗi công khai; {V('serve.mb')} MB.", '',
          '## Các trang', '', '| Trang | Ảnh | Chức năng |', '|---|---|---|']
for slug, path, title, desc in PAGES:
    app_md.append(f"| {title} (`/{path}`) | {'screenshots/' + slug + '.png' if slug + '.png' in shots else 'không có'} | {desc} |")
app_md += ['', shot_note, '', '## Kiến trúc', '',
           '- Dữ liệu: thư mục `serve/` gồm các tệp Parquet do NB26 trích (dim_public, agg_actuals, agg_forecasts, eval_daily_level, eval_daily_series, eval_level, '
           'selection_*, tests, recon_delta, curve_*, scaling_*, runs, interval_calibration) và `lineage.json`.',
           '- Truy vấn: DuckDB in-process đọc Parquet qua view; mỗi truy vấn dùng một cursor riêng; kết quả cache bằng `st.cache_data`.',
           '- Riêng tư: chỉ chuỗi L0–L3 có ít nhất 5 hộ; hàm `privacy_guard` trong `lib.py` kiểm lúc nạp và dừng app nếu gặp chuỗi L4 hoặc nút dưới 5 hộ '
           '(NB26 thử trên hai bản sao cố tình cài lỗi). Không có chuỗi hộ hay chuỗi tải của nhóm ngẫu nhiên.',
           '- API (`api/main.py`, FastAPI): /health, /series, /forecast; L4 trả 403, chuỗi không công khai trả 404.',
           '- Streaming (`stream/monitor.py`): file source Parquet theo ngày, maxFilesPerTrigger = 1, availableNow, foreachBatch, checkpoint.', '',
           '## Lệnh chạy', '', '```bash', 'cd research_renewal/v2_app', 'pip install -r requirements.txt', 'streamlit run streamlit_app.py            # http://localhost:8501',
           'pip install fastapi uvicorn && uvicorn api.main:app --port 8000', '```', '', 'Docker (Dockerfile trong v2_app/):', '', '```bash',
           'cd research_renewal/v2_app', 'docker build -t v2-forecast-app .', 'docker run --rm -p 8501:8501 v2-forecast-app', '```', '',
           'Dockerfile chưa được build thử trên máy làm pack (Docker daemon không chạy); xem 04_OPEN_ISSUES.md.']
(PACK / 'app' / 'README.md').write_text('\n'.join(app_md), encoding='utf-8')
PACK_FILES['NB26'] += ['app/README.md'] + [f'app/screenshots/{s}' for s in shots]
print('ảnh:', shots)
'''))

# ---------------------------------------------------------------- protocol
CELLS.append(md(r'''
## 6. `01_PROTOCOL.md`
'''))

CELLS.append(code(r'''
proto = json.loads((ROOT / 'protocol_v2.json').read_text(encoding='utf-8'))
pmd = (ROOT / 'PROTOCOL_V2.md').read_text(encoding='utf-8')
harness_src = (ROOT / 'v2_harness.py').read_text(encoding='utf-8')
tree = ast.parse(harness_src)
fn = {n.name: ast.get_source_segment(harness_src, n) for n in tree.body if isinstance(n, ast.FunctionDef)}
AFTER = [('D3', 'Quy tắc kết luận quy ước giờ (NB17) sửa sau lần chạy đầu; cả hai kết luận được báo cáo.'),
         ('D10', 'Đặc tả AutoETS đổi sau khi NB20 run 1 đã chấm SEL và EVAL; run 1 được giữ trong hồ sơ.'),
         ('D12', 'Lỗi GBM_L4_mean phát hiện sau khi NB21 đã chấm SEL và EVAL (SEL đã đủ thấy lỗi); quy tắc NB21b chốt trước khi NB21b chấm.'),
         ('D17 (bổ sung d)', 'Quy tắc cảnh báo đỉnh sửa sau khi bản trích NB26 (có EVAL) đã dựng; chỉ đổi app.'),
         ('D18', 'Hệ thống cuối hai sản phẩm và khoảng trượt đề xuất sau khi NB23 đã chấm EVAL; quy tắc chốt trước khi NB23b chạy; được ủng hộ riêng trên SEL.')]
out = ['# 01_PROTOCOL — Protocol V2 và nhật ký quyết định', '',
       '> Đối chiếu đánh số: mục "D15 – coherence tie-break" trong danh sách việc cần làm tương ứng **D18** của protocol này (hệ thống cuối hai sản phẩm: MinT-shrink cho L0–L3, '
       'lựa chọn theo hộ cho L4, đã đăng ký và đã chạy ở NB23b). D15 của protocol này là quy tắc của NB24 (đường cong tổng hợp H1). Vì vậy không có mục "đề xuất" nào còn treo.', '',
       '## A. Định nghĩa', '', '### Cửa sổ và origin (protocol_v2.json → origins)', '', '```json', json.dumps(proto['origins'], ensure_ascii=False, indent=1), '```', '',
       '- Day-ahead: origin D lúc 00:00 UTC, dữ liệu có nhãn ≤ D 00:00, dự báo h = 1..48 (D 00:30 đến D+1 00:00).',
       '- Intraday: mọi nửa giờ o, dữ liệu ≤ o, h = 1..4.', '- Cửa sổ thang đo (mẫu số s48): ' + ' → '.join(proto['scale_window_ts_end']) + '.',
       '- Ngày 19/01/2014 bị che ở mọi chuỗi (D1, D2), nên EVAL còn 118 origin được chấm.', '',
       '### Độ đo (protocol_v2.json → metrics)', '', '```json', json.dumps(proto['metrics'], ensure_ascii=False, indent=1), '```', '',
       'Cách tính theo chuỗi (v2_harness.py, nguyên văn):', '', '```python', fn['series_metrics'], '```', '',
       'MASE48 của một cấp là trung bình đều trên chuỗi của cấp (`level_metrics`). s48 = MAE của dự báo lặp ngày hôm trước trên cửa sổ thang đo (D6 cho chuỗi tổng hợp); '
       'RMSSE48 dùng MSE tương ứng (s48_mse).', '',
       '### Quy tắc chọn mô hình (protocol_v2.json → selection_rules)', '', '```json', json.dumps(proto['selection_rules'], ensure_ascii=False, indent=1), '```', '',
       '### Giả thuyết và kiểm định', '', '```json', json.dumps({'hypotheses': proto['hypotheses'], 'tests': proto['tests']}, ensure_ascii=False, indent=1), '```', '',
       '### Khoảng dự báo và reconcile (bản gốc; khoảng được thay bằng D18b)', '', '```json',
       json.dumps({'intervals': proto['intervals'], 'reconciliation': proto['reconciliation']}, ensure_ascii=False, indent=1), '```', '',
       '## B. Các quyết định đưa ra sau khi đã thấy kết quả', '', '| Mục | Nội dung |', '|---|---|'] + [f'| {a} | {b} |' for a, b in AFTER] + [
       '', 'Mọi mục khác được ghi vào protocol trước khi notebook tương ứng chấm hoặc đo.', '',
       '## C. Toàn văn PROTOCOL_V2.md (tiếng Việt)', '', pmd, '',
       '## D. Nguyên văn các mục D1–D19 trong protocol_v2.json (tiếng Anh)', '']
for dv in proto['deviations']:
    out += [f"### {dv['id']} ({dv.get('date', 'không ghi ngày')})", '', dv['what'], '']
(PACK / '01_PROTOCOL.md').write_text('\n'.join(out), encoding='utf-8')
print('01_PROTOCOL.md', len('\n'.join(out)), 'ký tự')
'''))

# ---------------------------------------------------------------- setup
CELLS.append(md(r'''
## 7. `02_SETUP.md`
'''))

CELLS.append(code(r'''
ns = {}
WANT = ('SLOTS_PER_DAY', 'DA_H', 'SWA_K', 'DA_BUCKETS', 'QUANTILE_COLUMNS', 'LAG_FEATURES', 'GBM_FEATURES', 'DATA_FEATURES', 'LOCAL_WINDOW', 'ID_HORIZON',
        'ID_ORIGIN_FEATURES', 'ID_TARGET_FEATURES', 'ID_DATA_FEATURES', 'ID_FEATURES', 'ID_STATIC', 'RECONCILERS')
for node in tree.body:
    if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id in WANT for t in node.targets):
        exec(compile(ast.Module(body=[node], type_ignores=[]), 'v2_harness', 'exec'), ns)
cfg = {k: json.loads((ROOT / EV[k] / 'config.json').read_text(encoding='utf-8')) for k in ('NB19', 'NB20', 'NB21', 'NB21b', 'NB23', 'NB23b', 'NB24', 'NB18')}
env25 = json_get(f"{EV['NB25']}/summary.json", ['env'])
env25b = json_get(f"{EV['NB25b']}/summary.json", ['env'])
req = (ROOT / 'v2_app' / 'requirements.txt').read_text(encoding='utf-8').strip()
exc = raw_csv(f"{EV['NB17']}/tables/D_panel_exclusion_reasons.csv")
v1a = raw_csv(f"{EV['NB22']}/tables/v1_alignment.csv").set_index('Unnamed: 0')['0']
fs = raw_csv(f"{EV['NB18']}/tables/feeder_sizes_main_seed.csv")
s = ['# 02_SETUP — Thiết lập thực nghiệm', '',
     '## 1. Phân cấp L0–L4', '', '| Cấp | Nội dung | Số chuỗi (NB18 summary.json) |', '|---|---|---|']
names = ['Tổng', 'Biểu giá (Std, ToU)', 'Biểu giá × nhóm ACORN', 'Pseudo-feeder (proxy)', 'Hộ trong panel']
for lv in range(5):
    s.append(f"| L{lv} | {names[lv]} | {V(f'hier.series.L{lv}')} |")
s += ['', 'Quy tắc pseudo-feeder và nhóm ACORN (protocol_v2.json → hierarchy, nguyên văn):', '', '```json', json.dumps(proto['hierarchy'], ensure_ascii=False, indent=1), '```', '',
      f"Cỡ pseudo-feeder: xem tables/NB18_feeder_sizes_main_seed.csv ({len(fs)} feeder).", '',
      '### Vì sao 4.367 hộ', '',
      f"- Silver có 5.561 công tơ có dòng hợp lệ (bảng ledger NB01/NB25b). V1 chấm {v1a['v1_meters']} công tơ trên TEST 11/2013–02/2014 (NB22 v1_alignment.csv, `v1_meters`): "
      'mọi công tơ có ít nhất một cửa sổ đủ 336 bước lịch sử.',
      f"- V2 cần một panel cố định có dữ liệu gần đầy đủ trên cả cửa sổ {' → '.join(proto['panel']['window_ts_end'])} để phân cấp coherent ở mọi khe. "
      f"Quy tắc F0 giữ {V('panel.F0')} hộ; bậc F1 (che 48 khe của 19/01/2014) giữ {V('panel.F1')} hộ. Lý do loại (NB17):", ''] + \
     [f"  - {r['reason']}: {r['households']}" for _, r in exc.iterrows()] + ['',
      '## 2. Mô hình', '', '### Baseline (NB19, v2_harness.dayahead_baselines)', '',
      '- SN48: giá trị cùng nửa giờ của ngày trước; SN336: của tuần trước; SWA7: trung bình cùng nửa giờ 7 ngày trước. Dự phòng theo R3 khi thiếu lag.',
      f"- Cấu hình NB19: `{json.dumps({k: cfg['NB19'][k] for k in ('dayahead_models', 'intraday_horizon', 'input_min_present_share', 'reference_seed')}, ensure_ascii=False)}`", '',
      '### Mô hình local (NB20)', '',
      f"- Cấu hình: `{json.dumps({k: cfg['NB20'][k] for k in ('candidate_models', 'ets_model', 'l4_models', 'history_start', 'seed')}, ensure_ascii=False)}`",
      f"- Cửa sổ fit: LOCAL_WINDOW = {ns['LOCAL_WINDOW']} nửa giờ (8 tuần); AutoETS dạng 'ZZA' (mùa vụ cộng bắt buộc, D10); season_length 48; refit hằng tuần (D9).",
      '- Áp dụng cho L0–L3; L4 không chạy theo quy tắc chi phí D9(c).', '',
      '### GBM day-ahead (NB21, NB21b)', '',
      f"- Đặc trưng (GBM_FEATURES, nguyên văn): `{ns['GBM_FEATURES']}`",
      f"- Nhóm h: `{ns['DA_BUCKETS']}`; phân vị: `{ns['QUANTILE_COLUMNS']}`",
      f"- Siêu tham số NB21 (GBM_agg, GBM_L4): `{json.dumps(cfg['NB21']['xgb_params'], ensure_ascii=False)}`; biến thể mean: `{json.dumps(cfg['NB21']['xgb_params_mean'])}`",
      f"- Siêu tham số NB21b (GBM_L4_kwh): `{json.dumps(cfg['NB21b']['xgb_params_kwh'])}` trên nền `xgb_params`; tỷ lệ dữ liệu `da_kwh_fraction` = {cfg['NB21b']['da_kwh_fraction']}",
      f"- Tỷ lệ dữ liệu NB21: `{cfg['NB21']['fractions']}` (đường cong dữ liệu); seed lấy mẫu `{cfg['NB21']['sample_seed']}`; random_state XGBoost `{cfg['NB21']['xgb_params']['random_state']}`.",
      '- Chuẩn hóa và trọng số (v2_harness.series_static, nguyên văn):', '', '```python', fn['series_static'], '```', '',
      '- GBM_L4, GBM_agg: mất mát tuyệt đối, trọng số norm/s48 (tử số MASE48). GBM_L4_mean (NB21): bình phương, không trọng số. GBM_L4_kwh (NB21b): bình phương trên y/norm với '
      'trọng số norm² chuẩn hóa về trung bình 1 (sai số bình phương theo kWh). Dự báo = max(0, ŷ)·norm.', '',
      '### GBM intraday (NB21b)', '',
      f"- Đặc trưng (ID_FEATURES, nguyên văn): `{ns['ID_FEATURES']}`; h = 1..{ns['ID_HORIZON']}",
      f"- Tỷ lệ dữ liệu `id_fractions` = {cfg['NB21b']['id_fractions']}; seed {cfg['NB21b']['sample_seed']}.", '',
      '## 3. Reconcile (NB23, v2_harness.reconcile_origin)', '',
      f"- Phương pháp: `{ns['RECONCILERS']}` trên hai nền RB_GBM và RB_SEL. W: ols = I; wls = số hộ của chuỗi; wlsvar = phương sai sai số; shrink = hiệp phương sai co về đường chéo "
      f"với λ Schäfer–Strimmer. Phần dư lấy từ {cfg['NB23']['resid_origins']} origin trước (tối thiểu {cfg['NB23']['resid_min_origins']}); thiếu thì dùng wls cấu trúc.",
      f"- Giá trị âm: dự báo điểm sau reconcile **không** bị chặn tại 0; tỷ lệ âm được ghi (MinT-shrink nền RB_GBM: {V('recon.shrink.neg_share')}). Cận dưới của khoảng được chặn tại 0.",
      '', '```python', fn['reconcile_origin'], '```', '',
      '## 4. Khoảng dự báo', '',
      '- Gốc (NB23): quantile của e/s48 trên SEL theo (cấp × nhóm h × mô hình); lo/hi = max(0, ŷ + q·s48).',
      f"- Hiệu chỉnh (NB23b, D18b): quantile trượt theo chuỗi × nhóm h trên {cfg['NB23b']['window_origins']} origin trước D, cần ≥ {cfg['NB23b']['min_z']} giá trị, "
      'thiếu thì gộp theo cấp rồi tĩnh; numpy linear quantile 0,025/0,1/0,9/0,975.', '',
      '## 5. Môi trường', '',
      f"- NB25 (đo J6): `{json.dumps(env25, ensure_ascii=False)}`", f"- NB25b (đo ETL): `{json.dumps(env25b, ensure_ascii=False)}`",
      '- Các notebook NB17–NB24, NB26, NB27 chạy trên Kaggle CPU; phiên bản thư viện của từng run không được ghi riêng ngoài NB25/NB25b (xem 04_OPEN_ISSUES).',
      f"- App (v2_app/requirements.txt): `{req.replace(chr(10), '; ')}`; API thêm fastapi, uvicorn.",
      '- hierarchicalforecast: **không dùng**; MinT, shrinkage và TD được cài trong v2_harness.py (mint_general, shrink_lambda, top_down_fp).']
(PACK / '02_SETUP.md').write_text('\n'.join(s), encoding='utf-8')
print('02_SETUP.md ok')
'''))

# ---------------------------------------------------------------- index
CELLS.append(md(r'''
## 8. `00_INDEX.md`
'''))

CELLS.append(code(r'''
idx = raw_csv('V2_EVIDENCE_INDEX.csv').set_index('run_id')
PURPOSE = {
    'NB17': ('Kiểm toán dữ liệu và chọn panel hộ cố định cho V2.',
             f"Panel {V('panel.F1')} hộ sau bậc dự phòng F1 (F0 chỉ {V('panel.F0')}). Ba check FAIL là D1 (dưới mục tiêu 4.500) và D4 (tệp ngày lễ), đã xử lý theo protocol."),
    'NB18': ('Dựng phân cấp L0–L4 coherent từ Silver.',
             f"{V('hier.series.L0')}/{V('hier.series.L1')}/{V('hier.series.L2')}/{V('hier.series.L3')}/{V('hier.series.L4')} chuỗi ở L0–L4; sai lệch coherent lớn nhất {V('hier.coherence_max_abs')} kWh."),
    'NB19': ('Harness chung, lịch origin và baseline SN48/SN336/SWA7.',
             f"Baseline Spark khớp cài đặt tham chiếu; MASE48 EVAL của SN48 ở L0 là {V('da.mase48.eval.SN48.L0')}, ở L4 là {V('da.mase48.eval.SN48.L4')} (NB23)."),
    'NB20': ('Mô hình local AutoETS_ZZA và AutoTheta cho L0–L3.', f"AutoETS_ZZA không vượt SN48 ở L0 (MASE48 EVAL {V('da.mase48.eval.AutoETS_ZZA.L0')}) và đắt hơn baseline nhiều bậc."),
    'NB21': ('GBM toàn cục trên Spark (GBM_agg, GBM_L4) và đường cong dữ liệu.',
             f"GBM_L4 MASE48 L4 SEL {V('gbm.frac1.0.mase48_L4_SEL')} với 100% dữ liệu, {V('gbm.frac0.1.mase48_L4_SEL')} với 10%; BU từ mô hình trung vị lệch {V('bias.GBM_L4_BU_med.EVAL')}% tải."),
    'NB21b': ('GBM theo kWh cho BU và GBM intraday.', f"BU theo kWh lệch {V('bias.GBM_L4_kwh_BU.EVAL')}% tải ở L0 EVAL; GBM_ID_agg intraday MASE48 L0 {V('id.mase48.eval.GBM_ID_agg.L0')}."),
    'NB22': ('Tái tạo V1 trong khung V2 và so sánh intraday cấp hộ.',
             f"V1 tái tạo với chênh lệch MAE {V('v1.absdiff.gate')}; gate V1 MASE48 L4 h=1 {V('v1.l4h1.gate.mase48')}, tốt nhất ở cấp hộ; tốt hơn LightGBM V1 ở {V('v1.sign.vs_lightgbm')} hộ."),
    'NB23': ('Chọn mô hình, reconcile, khoảng dự báo và kiểm định H2/H3.',
             f"H2: GBM_L4 tốt hơn SN48 ở {V('test.H2.a_better')}/{V('test.H2.series')} hộ. H3: MinT-wls tốt hơn ở {V('test.H3.a_better')}/{V('test.H3.series')} feeder. "
             f"D14g chọn RB_SEL/base ({V('sys.d14g.sel_nb23')} trên SEL) nhưng lệch coherent {V('recon.d14g.incoherence')}."),
    'NB23b': ('Hệ thống cuối hai sản phẩm (D18) và khoảng trượt 28 ngày.',
             f"MASE48 trung bình SEL {V('sys.d18.SEL')}, EVAL {V('sys.d18.EVAL')} (D14g: {V('sys.d14g.SEL')}, {V('sys.d14g.EVAL')}). Sai lệch coverage80 EVAL L0–L4 "
             f"{V('calib.FINAL_static.L0-L4.err80')} → {V('calib.FINAL.L0-L4.err80')}. Tổng dự báo hộ lệch {V('bias.sum_B.EVAL')}% so với tổng thật."),
    'NB24': ('Đường cong sai số theo cỡ tổng hợp (H1).',
             f"p = {V('h1.p')} [{V('h1.p_lo')}, {V('h1.p_hi')}], √α₁ = {V('h1.sqrt_a1')} [{V('h1.sqrt_a1_lo')}, {V('h1.sqrt_a1_hi')}], W* ≈ {V('h1.W_star_households')} hộ; H1 supported = {V('h1.supported')}."),
    'NB25': ('Thông lượng và scaling của dự báo "ngày mai" (J6) và fit local (J2).',
             f"J6 median {V('j.J6_k4_p8.median_s')} s ở local[4] ({V('j6.n_forecasts')} dự báo); speedup {V('strong.J6.k4.speedup')}; Karp–Flatt vật lý {V('strong.J6.k2.karp_flatt_physical')}."),
    'NB25b': ('Thông lượng ETL đầu-cuối CSV → Silver → phân cấp ở local[1/2/4].',
             f"ETL toàn bộ {V('etl.total_s.k1')} s → {V('etl.total_s.k4')} s (speedup {V('etl.speedup.k4')}); 6 lần chạy đều khớp sổ dòng NB01 và dữ liệu NB18."),
    'NB26': ('Bản trích phục vụ k ≥ 5 và dashboard Streamlit.', f"Bản trích {V('serve.mb')} MB, {V('serve.public')} chuỗi công khai; DuckDB tính lại sai số khớp NB23b ({V('serve.recompute_rel')})."),
    'NB27': ('API FastAPI và Structured Streaming.', f"API p50 {V('api.p50_ms')} ms, p95 {V('api.p95_ms')} ms; streaming {V('stream.rows')} dòng, {V('stream.duplicates')} trùng, khớp batch {V('stream.match_rel')}."),
}


def run_env(nb):
    ev = ROOT / EV[nb]
    c = json.loads((ev / 'config.json').read_text(encoding='utf-8')) if (ev / 'config.json').is_file() else {}
    text = (ev / 'checks.csv').read_text(encoding='utf-8') if (ev / 'checks.csv').is_file() else ''
    where = 'Kaggle' if ('/kaggle/' in text or c.get('input_root') == '/kaggle/input') else 'local'
    env = None
    for p in (ev / 'summary.json', ev / 'STORE' / 'STORE_MANIFEST.json'):
        if p.is_file():
            j = json.loads(p.read_text(encoding='utf-8'))
            env = j.get('env') or j.get('environment') or env
    parts = [where, f"spark_master={c.get('spark_master', '—')}", f"driver_memory={c.get('driver_memory', '—')}"]
    keys = ('cores_logical', 'cores_physical', 'ram_kb', 'cpu_model', 'cpu_count', 'logical_cpus', 'physical_cpus', 'ram_bytes')
    found = [f'{k}={env[k]}' for k in keys if isinstance(env, dict) and k in env]
    parts += found or ['số lõi/RAM của máy: không ghi trong bằng chứng']
    if isinstance(env, dict) and env.get('python'):
        parts.append(f"python={str(env['python']).split()[0]}")
    return '; '.join(parts)


ix = ['# 00_INDEX — Gói bằng chứng báo cáo V2', '', f"Sinh bởi 28_report_pack.ipynb ngày {datetime.now():%d/%m/%Y %H:%M}. Mọi số là chuỗi nguyên văn từ tệp nguồn (03_NUMBERS.json).", '',
      '| Tệp | Nội dung |', '|---|---|', '| 01_PROTOCOL.md | Protocol, định nghĩa, nhật ký D1–D19 |', '| 02_SETUP.md | Phân cấp, mô hình, reconcile, khoảng, môi trường |',
      '| 03_NUMBERS.json | Các số dùng trong báo cáo kèm vị trí nguồn |', '| 04_OPEN_ISSUES.md | Việc chưa xong, FAIL/SKIP, số thiếu |',
      '| tables/, figures/, corrections/, app/ | Bảng, hình, hiệu chỉnh, app (mỗi thư mục có README.md) |', '']
for nb, r in RUNS.items():
    ev_id = EV[nb]
    row = idx.loc[ev_id] if ev_id in idx.index else None
    ts = re.search(r'(\d{8}T\d{6}Z)', r['run'])
    when = datetime.strptime(ts.group(1), '%Y%m%dT%H%M%SZ').strftime('%d/%m/%Y %H:%M UTC') if ts else '—'
    files = sorted(set(PACK_FILES[nb]))
    ix += [f"## {nb} — {r['nb']}", '', f"- **Run chính thức:** `{r['run']}` ({when})" + (f"; thư mục bằng chứng `{ev_id}`" if ev_id != r['run'] else '')]
    if r.get('note'):
        ix.append(f"- **Ghi chú:** {r['note']}")
    ix += [f"- **Môi trường:** {run_env(nb)}",
           f"- **Thời gian chạy:** {row['minutes'] + ' phút (' + row['minutes_source'] + ')' if row is not None and row['minutes'] else 'không ghi trong bằng chứng'}",
           f"- **Check:** {'PASS ' + row['PASS'] + ' / FAIL ' + row['FAIL'] + ' / SKIP ' + row['SKIP'] if row is not None else '—'}"
           + (f" (không PASS: {row['non_pass']})" if row is not None and row['non_pass'] else ''),
           f"- **Mục đích:** {PURPOSE[nb][0]}", f"- **Kết luận chính:** {PURPOSE[nb][1]}",
           f"- **Tệp trong pack:** {', '.join('`' + f + '`' for f in files) if files else '—'}", '']
(PACK / '00_INDEX.md').write_text('\n'.join(ix), encoding='utf-8')
print('00_INDEX.md ok')
'''))

# ---------------------------------------------------------------- open issues
CELLS.append(md(r'''
## 9. `04_OPEN_ISSUES.md`
'''))

CELLS.append(code(r'''
np_rows = idx[(idx['FAIL'] != '0') | (idx['SKIP'] != '0')]
oi = ['# 04_OPEN_ISSUES — Việc chưa xong và hạn chế đã biết', '',
      '## Chưa xong', '',
      f"- Dashboard chưa deploy (không có URL); `v2_app/serve/` ({V('serve.mb')} MB) chưa commit vào git.",
      '- Báo cáo V2 (BAO_CAO_BIG_DATA_V2.docx): Hình 1.1 (mô hình tổng quát) và Hình 1.3 (mô hình đề xuất) còn là khung chờ vẽ lại.',
      '- Chưa có lượt soát chéo độc lập toàn bộ số trong báo cáo với bằng chứng.',
      '- Dockerfile của v2_app chưa được build thử (Docker daemon không chạy trên máy làm pack).',
      '- Chưa chạy ETL trên cụm (Dataproc); job và cấu hình mẫu nằm trong V2_25B_ETL_*/dataproc/.',
      f"- Run NB19 chính thức (`{RUNS['NB19']['run']}`) không có thư mục bằng chứng trong repo; bảng/hình NB19 trong pack lấy từ run `{EV['NB19']}`.", '',
      '## Check FAIL / SKIP', '', '| Run | FAIL | SKIP | Check | Giải thích |', '|---|---|---|---|---|'] + \
     [f"| {rid} | {r['FAIL']} | {r['SKIP']} | {r['non_pass']} | {r['note'] or ''} |" for rid, r in np_rows.iterrows()] + ['',
      '## Số liệu còn thiếu', '',
      '- RAM đỉnh của các bước ETL CSV → Silver → Gold → bảng đặc trưng: THIẾU (NB25b, NB21 không đo; chỉ NB06 có RSS cho phép quét/tổng hợp).',
      '- Thông lượng dòng/giây và dung lượng của bước dựng bảng đặc trưng (NB21 J7): THIẾU (chỉ có số dòng và thời gian).',
      '- Thời gian chạy của NB27: không ghi trong summary.json.',
      '- Phiên bản thư viện của từng run ngoài NB25/NB25b: không ghi riêng.',
      '- Hình 300 dpi: ảnh được sao chép nguyên bản, không vẽ lại; các hình sau dưới 300 dpi thực khi in rộng 15 cm:', ''] + \
     [f'  - {n}: {e} dpi' for n, e in LOW_DPI] + ['',
      '## Hạn chế đã biết (giữ nguyên trong báo cáo, Bảng 1.21)', '',
      '- Dữ liệu dừng 02/2014; D10, D12, bổ sung D17 và D18 có sau khi đã thấy kết quả (xem 01_PROTOCOL.md mục B).',
      '- Vận hành mô phỏng trên dữ liệu lịch sử; một thành phố, một giai đoạn thử nghiệm biểu giá.',
      '- Pseudo-feeder là proxy, không phải feeder thật.',
      f"- Panel {V('panel.F1')} hộ < 4.500 mục tiêu; ngày 19/01/2014 bị che.",
      f"- Spark đo trên một máy 2 lõi vật lý; NB25 ({V('nb25.cpu')}) và NB25b ({V('etl.cpu')}) chạy trên hai loại CPU khác nhau.",
      f"- Coverage 95% EVAL còn dưới danh định (L4: {V('cov.FINAL.EVAL.L4.c95')}); khoảng không coherent giữa các cấp.",
      '- Chưa dùng thời tiết và tín hiệu giá động làm đặc trưng.', '- V1 chỉ có dự báo trên EVAL (D13c).']
(PACK / '04_OPEN_ISSUES.md').write_text('\n'.join(oi), encoding='utf-8')
print('04_OPEN_ISSUES.md ok')
'''))

# ---------------------------------------------------------------- checks + zip
CELLS.append(md(r'''
## 10. Kiểm tra cuối và đóng gói

1. Mọi `source_file` trong 03_NUMBERS.json tồn tại, và đọc lại ô nguồn cho đúng giá trị đã ghi.
2. Mọi tệp được 00_INDEX.md liệt kê có trong pack.
3. Không có dữ liệu cấp hộ trong `tables/` (không có mã hộ `MAC` + 6 chữ số).
4. Pack nhỏ hơn 50 MB.
'''))

CELLS.append(code(r'''
checks = []
nums = json.loads((PACK / '03_NUMBERS.json').read_text(encoding='utf-8'))['numbers']
bad = []
for n in nums:
    if not (ROOT / n['source_file']).is_file():
        bad.append((n['key'], 'missing file'))
        continue
    spec = {'kind': n['locator'], **{k: n[k] for k in ('source_file', 'row', 'col', 'path', 'check', 'field') if k in n}}
    again = resolve(spec)
    if as_text(again) != as_text(n['value']):
        bad.append((n['key'], as_text(n['value']), as_text(again)))
checks.append(('NUMBERS_MATCH_SOURCES', not bad, f'{len(nums)} số; lệch: {bad[:5]}'))
listed = sorted({f for fs_ in PACK_FILES.values() for f in fs_})
missing = [f for f in listed if not (PACK / f).is_file()]
checks.append(('INDEX_FILES_EXIST', not missing, f'{len(listed)} tệp; thiếu: {missing[:5]}'))
leak = []
for p in (PACK / 'tables').glob('*.csv'):
    if re.search(r'MAC\d{6}', p.read_text(encoding='utf-8', errors='ignore')):
        leak.append(p.name)
checks.append(('NO_HOUSEHOLD_DATA_IN_TABLES', not leak, leak))
zpath = PACK.parent / f"REPORT_PACK_{CONFIG['pack_date']}.zip"
with zipfile.ZipFile(zpath, 'w', zipfile.ZIP_DEFLATED) as z:
    for p in sorted(PACK.rglob('*')):
        if p.is_file():
            z.write(p, PACK.name + '/' + p.relative_to(PACK).as_posix())
mb = zpath.stat().st_size / 1e6
checks.append(('PACK_UNDER_LIMIT', mb < CONFIG['max_pack_mb'], f'{mb:.2f} MB'))
checks.append(('SCREENSHOTS', len(shots) == len(PAGES), f'{len(shots)}/{len(PAGES)} {shot_note}'))
for c in checks:
    print('PASS' if c[1] else 'FAIL', c[0], c[2])
pd.DataFrame(checks, columns=['check', 'ok', 'detail']).to_csv(PACK.parent / f"REPORT_PACK_{CONFIG['pack_date']}_checks.csv", index=False)
assert all(c[1] for c in checks if c[0] != 'SCREENSHOTS'), checks
print(zpath, f'{mb:.2f} MB')
'''))

notebook = {'cells': CELLS,
            'metadata': {'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'}, 'language_info': {'name': 'python'}},
            'nbformat': 4, 'nbformat_minor': 5}
for i, cell in enumerate(notebook['cells']):
    cell['id'] = f'nb28-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET)
