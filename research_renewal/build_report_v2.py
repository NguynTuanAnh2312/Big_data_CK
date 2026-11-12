"""Build BAO_CAO_BIG_DATA_V2.docx: the V2 report on top of the team's Word layout (BAO_CAO_BIG_DATA.docx, R5).

Kept from the base file: cover, acknowledgements, declaration, lecturer page, TOC field, team-work tables, self-assessment
rubric, and the Silver EDA figures and tables that remain valid for V2 (NB11). Rewritten: abstract, abbreviations,
Chapter 1 (organised by research question), references and appendices. The V1 TEST table and V1 architecture figure move
to Appendix C. Every number comes from report_v2_data.E (evidence CSV/JSON); figures come from the evidence folders or
are drawn here from evidence CSVs into report_v2_assets/.

Run from research_renewal/ (python-docx and matplotlib required): python build_report_v2.py
"""
from copy import deepcopy
import hashlib
import re
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from docx import Document
from docx.enum.table import WD_CELL_VERTICAL_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Cm, Pt, RGBColor
from docx.text.paragraph import Paragraph

from report_v2_data import D, E, RUNS

HERE = Path(__file__).resolve().parent
BASE = HERE / 'BAO_CAO_BIG_DATA.docx'
OUT = HERE / 'BAO_CAO_BIG_DATA_V2.docx'
ASSETS = HERE / 'report_v2_assets'
ASSETS.mkdir(exist_ok=True)
BASE_SHA = hashlib.sha256(BASE.read_bytes()).hexdigest()


# ----------------------------------------------------------------------------- number formatting (Vietnamese)
def vn(x, d=0):
    s = f'{float(x):,.{d}f}'
    return s.translate(str.maketrans({',': '.', '.': ','}))


def pc(x, d=1):
    """x is a fraction."""
    return vn(100 * float(x), d) + '%'


SUP = str.maketrans('-0123456789', '⁻⁰¹²³⁴⁵⁶⁷⁸⁹')


def sci(x):
    m, e = f'{float(x):.1e}'.split('e')
    return f"{m.replace('.', ',')}×10{str(int(e)).translate(SUP)}"


# ----------------------------------------------------------------------------- figures drawn from evidence
INK, INK2, GRID = '#1f2328', '#59636e', '#e6e8eb'
plt.rcParams.update({'axes.spines.top': False, 'axes.spines.right': False, 'axes.edgecolor': INK2, 'axes.grid': True,
                     'grid.color': GRID, 'grid.linewidth': 0.8, 'font.size': 9.5, 'font.family': 'DejaVu Sans'})


def fig_models_by_level():
    da = E['da']
    rows = [('SN48', 'SN48', '#d4a017', 'o'), ('SWA7', 'SWA7', '#e0662f', 'o'), ('AutoETS_ZZA', 'AutoETS_ZZA (local)', '#8a5cd1', 'o'),
            ('GBM_agg', 'GBM_agg', '#5c6b7a', 's'), ('GBM_L4_kwh_BU', 'GBM_L4_kwh_BU', '#2f9e6e', 's'), ('GBM_L4', 'GBM_L4 (hộ)', '#c2408a', 's'),
            ('RB_SEL', 'D14g (RB_SEL/base)', '#9aa4ae', 'D')]
    fig, ax = plt.subplots(figsize=(7.6, 3.9))
    names = ['L0 Tổng', 'L1 Biểu giá', 'L2 Biểu giá×ACORN', 'L3 Pseudo-feeder', 'L4 Hộ']
    for i, (key, lab, col, mk) in enumerate(rows):
        v = da.loc[key]
        ax.scatter(v.values, [4 - lv + (i - 3) * 0.07 for lv in v.index], s=34, color=col, marker=mk, label=lab, zorder=3)
    fin = E['fin']
    xs = [fin.loc[('EVAL', lv), 'MASE48'] for lv in range(5)]
    ax.scatter(xs, [4 - lv + 0.32 for lv in range(5)], s=70, color='#2a78d6', marker='*', label='Hệ thống cuối D18', zorder=4)
    ax.axvline(1.0, color=INK2, lw=0.8, ls='--')
    ax.set_yticks(range(5), names[::-1]); ax.set_xlabel('MASE48 trên EVAL (thấp hơn là tốt; 1 = bằng sai số SN48 trong cửa sổ thang đo)')
    ax.set_title('Sai số day-ahead theo cấp của các mô hình', loc='left', fontsize=10)
    ax.legend(frameon=False, fontsize=8, loc='upper left', bbox_to_anchor=(1.01, 1.0))
    p = ASSETS / 'F_models_by_level.png'
    fig.tight_layout(); fig.savefig(p, dpi=170, bbox_inches='tight'); plt.close(fig)
    return p


FIG_MODELS = fig_models_by_level()

# ----------------------------------------------------------------------------- document mechanics
d = Document(BASE)
orig = list(d.element.body)
assert ''.join(t.text or '' for t in orig[68].iter(qn('w:t'))).startswith('CHƯƠNG 1')
assert ''.join(t.text or '' for t in orig[302].iter(qn('w:t'))).startswith('LÀM VIỆC NHÓM')
assert ''.join(t.text or '' for t in orig[333].iter(qn('w:t'))).startswith('PHỤ LỤC')
assert ''.join(t.text or '' for t in orig[343].iter(qn('w:t'))).startswith('TỰ ĐÁNH GIÁ')
KEEP = {k: deepcopy(orig[i]) for k, i in {'fig_month': 137, 'fig_profile': 143, 'fig_acf': 148, 'fig_meter': 151, 'fig_rows': 167,
                                          'tab_fields': 128, 'tab_tariff': 154, 'fig_v1': 119, 'tab_v1': 230}.items()}


def para_at(i):
    return Paragraph(orig[i], d._body)


def replace(i, text):
    p = para_at(i)
    props = deepcopy(p.runs[0]._r.rPr) if p.runs and p.runs[0]._r.rPr is not None else None
    p.clear()
    run = p.add_run(text)
    if props is not None:
        run._r.insert(0, props)


anchor = orig[302]
TABLES, FIGS = [], []          # (key, caption) in document order
TAB_PREFIX = {'main': '1', 'A': 'A', 'C': 'C'}
counters = {'main': 0, 'A': 0, 'C': 0, 'fig_main': 0, 'fig_C': 0}
LABEL = {}


def place(el):
    anchor.addprevious(el)


def p(text='', style=None, keep=False, align=None):
    para = d.add_paragraph(text, style=style)
    place(para._p)
    if keep:
        para.paragraph_format.keep_with_next = True
    if align is not None:
        para.alignment = align
    return para


def lead(head, text):
    para = d.add_paragraph()
    place(para._p)
    para.add_run(head).bold = True
    para.add_run(text)
    return para


def bullet(text, head=None):
    para = d.add_paragraph(style='List Bullet')
    place(para._p)
    if head:
        para.add_run(head).bold = True
    para.add_run(text)
    return para


def h2(text):
    return p(text, 'Heading 2')


def h3(text):
    return p(text, 'Heading 3')


def set_cell(cell, text, header, align, size=10.0):
    cell.text = str(text)
    cell.vertical_alignment = WD_CELL_VERTICAL_ALIGNMENT.CENTER
    para = cell.paragraphs[0]
    para.alignment = align
    pf = para.paragraph_format
    pf.space_after, pf.space_before, pf.line_spacing = Pt(1.5), Pt(1.5), 1.0
    pf.first_line_indent = Cm(0)
    for run in para.runs:
        run.font.name = 'Times New Roman'
        run.font.size = Pt(size)
        run.font.bold = header
        run.font.color.rgb = RGBColor(0, 0, 0)
    if header:
        shd = OxmlElement('w:shd')
        shd.set(qn('w:fill'), 'E5E8EC')
        cell._tc.get_or_add_tcPr().append(shd)


NUMERIC = re.compile(r'^[\d.,+−\-–%×^ /:\[\];()≤≥<>a-zA-Z]*\d[\d.,+−\-–%×^ /:\[\];()≤≥<>]*$')


def caption_label(series):
    counters[series] += 1
    return f'Bảng {TAB_PREFIX[series]}.{counters[series]}.'


def table(key, title, headers, widths, rows, source=None, series='main', bold_first=None, size=10.0):
    label = caption_label(series)
    LABEL[('tab', key)] = label[len('Bảng '):-1]
    TABLES.append(label + ' ' + title)
    p(label + ' ' + title, 'Caption', keep=True)
    t = d.add_table(rows=1, cols=len(headers))
    place(t._tbl)
    t.style = 'Table Grid'
    t.autofit = False
    for col, w in zip(t.columns, widths):
        col.width = Cm(w)
    t.rows[0]._tr.get_or_add_trPr().append(OxmlElement('w:tblHeader'))
    for i, (cell, text, w) in enumerate(zip(t.rows[0].cells, headers, widths)):
        cell.width = Cm(w)
        set_cell(cell, text, True, WD_ALIGN_PARAGRAPH.LEFT if i == 0 else WD_ALIGN_PARAGRAPH.CENTER, size)
    for values in rows:
        row = t.add_row()
        row._tr.get_or_add_trPr().append(OxmlElement('w:cantSplit'))
        for i, (cell, value, w) in enumerate(zip(row.cells, values, widths)):
            cell.width = Cm(w)
            num = i > 0 and bool(re.fullmatch(r'[\d.,+−\-–%×^ /\[\];()≤≥<>]+', str(value)))
            set_cell(cell, value, False, WD_ALIGN_PARAGRAPH.RIGHT if num else WD_ALIGN_PARAGRAPH.LEFT, size)
            if bold_first is not None and values[0] in bold_first:
                for run in cell.paragraphs[0].runs:
                    run.bold = True
    for row in t.rows[:-1]:
        for cell in row.cells:
            cell.paragraphs[0].paragraph_format.keep_with_next = True
    if source:
        note = p('Nguồn — ' + source)
        note.paragraph_format.space_before = Pt(3)
        for run in note.runs:
            run.font.size = Pt(9.5)
            run.italic = True
    return t


def kept_table(key, title, element, source=None, series='main'):
    label = caption_label(series)
    LABEL[('tab', key)] = label[len('Bảng '):-1]
    TABLES.append(label + ' ' + title)
    p(label + ' ' + title, 'Caption', keep=True)
    place(element)
    if source:
        note = p('Nguồn — ' + source)
        for run in note.runs:
            run.font.size = Pt(9.5)
            run.italic = True


def figure(key, title, image=None, width=15.5, element=None, series='main'):
    if element is not None:
        place(element)
    elif image is not None:
        para = p(keep=True, align=WD_ALIGN_PARAGRAPH.CENTER)
        para.paragraph_format.first_line_indent = Cm(0)
        para.add_run().add_picture(str(image), width=Cm(width))
    cnt = 'fig_main' if series == 'main' else 'fig_C'
    counters[cnt] += 1
    label = f"Hình {'1' if series == 'main' else 'C'}.{counters[cnt]}."
    LABEL[('fig', key)] = label[len('Hình '):-1]
    FIGS.append(label + ' ' + title)
    p(label + ' ' + title, 'Caption')


def placeholder(key, title, spec):
    t = d.add_table(rows=1, cols=1)
    place(t._tbl)
    t.style = 'Table Grid'
    cell = t.rows[0].cells[0]
    cell.width = Cm(15.5)
    set_cell(cell, '[HÌNH SẼ ĐƯỢC VẼ LẠI CHO V2]\n' + spec, False, WD_ALIGN_PARAGRAPH.LEFT, 9.5)
    shd = OxmlElement('w:shd')
    shd.set(qn('w:fill'), 'F3F5F7')
    cell._tc.get_or_add_tcPr().append(shd)
    figure(key, title)


def equation(text, number):
    para = p(align=WD_ALIGN_PARAGRAPH.CENTER)
    para.paragraph_format.first_line_indent = Cm(0)
    eq = OxmlElement('m:oMath')
    run = OxmlElement('m:r')
    val = OxmlElement('m:t')
    val.text = text
    run.append(val)
    eq.append(run)
    para._p.append(eq)
    para.add_run(f'    ({number})')


T = lambda key: f'[[tab:{key}]]'
F = lambda key: f'[[fig:{key}]]'
C = lambda *keys: '[[ref:' + ','.join(keys) + ']]'

REFS = {
    'rodrigues': 'Rodrigues, F., Cardeira, C., Calado, J. M. F., & Melício, R. (2023). Short-Term Load Forecasting of Electricity Demand for the Residential Sector Based on Modelling Techniques: A Systematic Review. Energies, 16(10), 4098. https://doi.org/10.3390/en16104098',
    'li2025': 'Li, H., Heleno, M., Zhang, W., Sun, K., Garcia, L. R., & Hong, T. (2025). A Cross-Dimensional Analysis of Data-Driven Short-Term Load Forecasting Methods with Large-Scale Smart Meter Data. Energy and Buildings, 344, 115909. https://doi.org/10.1016/j.enbuild.2025.115909',
    'lcl': 'UK Power Networks / London Datastore. (2022). SmartMeter Energy Consumption Data in London Households [Data set]. https://data.london.gov.uk/dataset/smartmeter-energy-consumption-data-in-london-households-vqm0d',
    'ccby': 'Creative Commons. Attribution 4.0 International (CC BY 4.0). https://creativecommons.org/licenses/by/4.0/. Truy cập ngày 01/11/2026.',
    'sevlian': 'Sevlian, R., & Rajagopal, R. (2018). A scaling law for short term load forecasting on varying levels of aggregation. International Journal of Electrical Power & Energy Systems, 98, 350–361. https://doi.org/10.1016/j.ijepes.2017.10.032',
    'hyndman2011': 'Hyndman, R. J., Ahmed, R. A., Athanasopoulos, G., & Shang, H. L. (2011). Optimal combination forecasts for hierarchical time series. Computational Statistics & Data Analysis, 55(9), 2579–2589. https://doi.org/10.1016/j.csda.2011.03.006',
    'mint': 'Wickramasuriya, S. L., Athanasopoulos, G., & Hyndman, R. J. (2019). Optimal Forecast Reconciliation for Hierarchical and Grouped Time Series Through Trace Minimization. Journal of the American Statistical Association, 114(526), 804–819. https://doi.org/10.1080/01621459.2018.1448825',
    'taieb': 'Ben Taieb, S., Taylor, J. W., & Hyndman, R. J. (2021). Hierarchical Probabilistic Forecasting of Electricity Demand With Smart Meter Data. Journal of the American Statistical Association, 116(533), 27–43. https://doi.org/10.1080/01621459.2020.1736081',
    'montero': 'Montero-Manso, P., & Hyndman, R. J. (2021). Principles and algorithms for forecasting groups of time series: Locality and globality. International Journal of Forecasting, 37(4), 1632–1653. https://doi.org/10.1016/j.ijforecast.2021.03.004',
    'ali2024': 'Ali El-Sayed Ali, H., Alham, M. H., & Ibrahim, D. K. (2024). Big data resolving using Apache Spark for load forecasting and demand response in smart grid: a case study of Low Carbon London Project. Journal of Big Data, 11, 59. https://doi.org/10.1186/s40537-024-00909-6',
    'bose': 'Böse, J.-H., et al. (2017). Probabilistic Demand Forecasting at Scale. Proceedings of the VLDB Endowment, 10(12), 1694–1705. https://doi.org/10.14778/3137765.3137775',
    'zaharia': 'Zaharia, M., et al. (2016). Apache Spark: A Unified Engine for Big Data Processing. Communications of the ACM, 59(11), 56–65. https://doi.org/10.1145/2934664',
    'armbrust': 'Armbrust, M., et al. (2015). Spark SQL: Relational Data Processing in Spark. Proceedings of SIGMOD 2015, 1383–1394. https://doi.org/10.1145/2723372.2742797',
    'xgboost': 'Chen, T., & Guestrin, C. (2016). XGBoost: A Scalable Tree Boosting System. Proceedings of KDD 2016, 785–794. https://doi.org/10.1145/2939672.2939785',
    'mase': 'Hyndman, R. J., & Koehler, A. B. (2006). Another Look at Measures of Forecast Accuracy. International Journal of Forecasting, 22(4), 679–688. https://doi.org/10.1016/j.ijforecast.2006.03.001',
    'fpp3': 'Hyndman, R. J., & Athanasopoulos, G. (2021). Forecasting: Principles and Practice (3rd ed.). OTexts. https://otexts.com/fpp3/',
    'gneiting': 'Gneiting, T. (2011). Making and evaluating point forecasts. Journal of the American Statistical Association, 106(494), 746–762. https://doi.org/10.1198/jasa.2011.r10138',
    'schafer': 'Schäfer, J., & Strimmer, K. (2005). A Shrinkage Approach to Large-Scale Covariance Matrix Estimation and Implications for Functional Genomics. Statistical Applications in Genetics and Molecular Biology, 4(1), Article 32. https://doi.org/10.2202/1544-6115.1175',
    'dm': 'Diebold, F. X., & Mariano, R. S. (1995). Comparing Predictive Accuracy. Journal of Business & Economic Statistics, 13(3), 253–263. https://doi.org/10.1080/07350015.1995.10524599',
    'hln': 'Harvey, D., Leybourne, S., & Newbold, P. (1997). Testing the equality of prediction mean squared errors. International Journal of Forecasting, 13(2), 281–291. https://doi.org/10.1016/S0169-2070(96)00719-4',
    'aci': 'Gibbs, I., & Candès, E. (2021). Adaptive Conformal Inference Under Distribution Shift. Advances in Neural Information Processing Systems, 34, 1660–1672.',
    'hoefler': 'Hoefler, T., & Belli, R. (2015). Scientific Benchmarking of Parallel Computing Systems: Twelve Ways to Tell the Masses When Reporting Performance Results. Proceedings of SC15, Article 73. https://doi.org/10.1145/2807591.2807644',
    'karpflatt': 'Karp, A. H., & Flatt, H. P. (1990). Measuring Parallel Processor Performance. Communications of the ACM, 33(5), 539–543. https://doi.org/10.1145/78607.78614',
    'tindemans': 'Tindemans, S. H. (2023). Low Carbon London smart meter data (refactored) [Data set]. 4TU.ResearchData. https://doi.org/10.4121/FBBE775B-48D8-469F-A39B-B64488BFD6FD.',
    'lstm': 'Hochreiter, S., & Schmidhuber, J. (1997). Long Short-Term Memory. Neural Computation, 9(8), 1735–1780. https://doi.org/10.1162/neco.1997.9.8.1735',
    'lightgbm': 'Ke, G., et al. (2017). LightGBM: A Highly Efficient Gradient Boosting Decision Tree. Advances in Neural Information Processing Systems, 30. https://papers.neurips.cc/paper_files/paper/2017/hash/6449f44a102fde848669bdd9eb6b76fa-Abstract.html',
    'kong': 'Kong, W., Dong, Z. Y., Jia, Y., Hill, D. J., Xu, Y., & Zhang, Y. (2019). Short-Term Residential Load Forecasting Based on LSTM Recurrent Neural Network. IEEE Transactions on Smart Grid, 10(1), 841–851. https://doi.org/10.1109/TSG.2017.2753802',
    'shi': 'Shi, H., Xu, M., & Li, R. (2018). Deep Learning for Household Load Forecasting – A Novel Pooling Deep RNN. IEEE Transactions on Smart Grid, 9(5), 5271–5280. https://doi.org/10.1109/TSG.2017.2686012',
    'wang2023': 'Wang, X., Hyndman, R. J., Li, F., & Kang, Y. (2023). Forecast combinations: An over 50-year review. International Journal of Forecasting, 39(4), 1518–1547. https://doi.org/10.1016/j.ijforecast.2022.11.005',
}

# ----------------------------------------------------------------------------- values used in the text
L = E['levels']
led = E['ledger']
da, fin, sk = E['da'], E['fin'], E['skill']
etl = E['etl']
bench, strong, sizeup = E['bench'], E['strong'], E['sizeup']
h1, fit_g, fit_s = E['h1'], E['fit_gbm'], E['fit_sn48']
cbn = E['cbn']
mvm = E['mvm']
calib = E['calib'].set_index(['model', 'levels'])
isc = E['iscore']
covm = E['covm']
api = E['api']
H2, H3 = E['H2'], E['H3']
red = {lv: 1 - fin.loc[('EVAL', lv), 'MASE48'] / da.loc['SN48', lv] for lv in range(5)}
etl_min = {k: etl.loc[k, 'etl_s_median'] / 60 for k in etl.index}
e1_min = {k: etl.loc[k, 'E1_total_median'] / 60 for k in etl.index}
sp = E['etl_speedup']
j6 = {k: bench.loc[f'J6_k{k}_p8'] for k in (1, 2, 4)}
j6s = strong[strong['job'] == 'J6'].set_index('k')
j2s = strong[strong['job'] == 'J2'].set_index('k')
n_fc_day = int(j6[4]['n_forecasts'])
ext_1m = (sizeup['a_fixed_s'] + sizeup['b_s_per_household'] * 1e6) / 60
cbn_g = cbn[cbn['model'] == 'GBM_L4_kwh_BU'].set_index('N')
cbn_s = cbn[cbn['model'] == 'SN48'].set_index('N')
skn = E['skn']
ev_cov = covm[covm['window'] == 'EVAL']


def cov80(model, level, month):
    r = ev_cov[(ev_cov['model'] == model) & (ev_cov['level'] == level) & (ev_cov['month'] == month)]
    return float(r['coverage80'].iloc[0])


def isc_v(model, window, level, col):
    r = isc[(isc['model'] == model) & (isc['window'] == window) & (isc['level'] == level)]
    return float(r[col].iloc[0])


static_jan = [cov80('FINAL_static', lv, '2014-01') for lv in range(4)]
r28_jan = [cov80('FINAL', lv, '2014-01') for lv in range(4)]
static_feb = [cov80('FINAL_static', lv, '2014-02') for lv in range(5)]
r28_feb = [cov80('FINAL', lv, '2014-02') for lv in range(5)]
err80_static, err80_r28 = calib.loc[('FINAL_static', 'L0-L4'), 'err80'], calib.loc[('FINAL', 'L0-L4'), 'err80']

# ============================================================================= TÓM TẮT
replace(32, f'Đồ án xây dựng một nhà máy dự báo điện năng day-ahead cho toàn bộ phân cấp công tơ của Low Carbon London: '
            f'{vn(E["n_series"])} chuỗi gồm tổng hệ thống, hai nhóm biểu giá, {L[2]["series"]} nhóm biểu giá × ACORN, '
            f'{L[3]["series"]} pseudo-feeder và {vn(E["n_hh"])} hộ. Mỗi ngày hệ thống phát hành {vn(n_fc_day)} dự báo nửa giờ cho ngày '
            f'hôm sau, kèm khoảng 80% và 95%. Spark xử lý {vn(led["raw_rows"])} bản ghi nguồn; toàn bộ ETL từ CSV đến dữ liệu phân cấp '
            f'mất {vn(etl_min[4], 1)} phút trên local[4] và tái tạo đúng sổ dòng cùng dữ liệu phân cấp ở cả {E["etl_runs"]} lần đo.')
replace(33, f'Mô hình GBM toàn cục huấn luyện trên Spark vượt baseline mùa vụ SN48 ở mọi cấp. Ở cấp hộ, GBM tốt hơn SN48 tại '
            f'{vn(H2["a_better"])}/{vn(H2["series"])} hộ (giả thuyết H2). Reconcile MinT làm pseudo-feeder tốt hơn ở {int(H3["a_better"])}/{int(H3["series"])} '
            f'chuỗi (H3). Hệ thống cuối gồm hai sản phẩm: chuỗi tổng hợp coherent từ MinT-shrink và dự báo riêng cho từng hộ. '
            f'Hệ thống này đạt MASE48 trung bình {vn(E["sys_d18_eval"], 3)} trên EVAL, so với {vn(E["sys_d14g_eval"], 3)} của hệ thống chọn ban đầu, '
            f'và được ủng hộ ngay trên cửa sổ chọn mô hình ({vn(E["sys_d18_sel"], 4)} so với {vn(E["sys_d14g_sel"], 4)}).')
replace(34, f'Sai số giảm theo cỡ tổng hợp với số mũ p = {vn(h1["p"], 3)} (khoảng tin cậy 95% {vn(h1["p_lo"], 3)}–{vn(h1["p_hi"], 3)}) và '
            f'chạm sàn √α₁ = {pc(h1["sqrt_a1"], 2)} quanh {vn(h1["W_star_households"])} hộ, ủng hộ giả thuyết H1. Khoảng dự báo trượt 28 ngày '
            f'giảm sai lệch coverage 80% trên EVAL từ {vn(err80_static, 3)} xuống {vn(err80_r28, 3)}. Cộng dự báo trung vị của từng hộ thiếu '
            f'{pc(-mvm.loc["EVAL", "bias_sum_B_vs_actual_pct"] / 100)} so với tổng thật, trong khi chuỗi tổng từ MinT lệch '
            f'{pc(mvm.loc["EVAL", "bias_A_L0_vs_actual_pct"] / 100, 2)}.')
replace(35, f'Sản phẩm phục vụ là bản trích {vn(E["serve_mb"], 1)} MB chỉ gồm chuỗi có ít nhất 5 hộ, một dashboard Streamlit tám trang trên DuckDB, '
            f'API với độ trễ p95 {vn(api["p95_ms"], 0)} ms và luồng Structured Streaming bảo đảm mỗi ngày được chấm đúng một lần. '
            f'Toàn bộ {E["n_runs"]} lượt chạy có {vn(E["n_pass"])} kiểm tra tự động đạt; mọi quy tắc được đăng ký trước khi chấm.')
replace(37, 'Từ khóa — Dự báo phân cấp, công tơ thông minh, Spark, XGBoost, reconciliation MinT, quy luật tổng hợp, dữ liệu lớn.')

# ============================================================================= abbreviations
abbrev = orig[62]
rows = list(abbrev.findall(qn('w:tr')))
template = deepcopy(rows[1])
for r in rows[1:]:
    abbrev.remove(r)
ABBR = [('API', 'Application Programming Interface', 'Giao diện lập trình ứng dụng'),
        ('BU / TD', 'Bottom-up / Top-down', 'Cộng từ hộ lên / chia từ tổng xuống'),
        ('CSV', 'Comma-Separated Values', 'Tệp văn bản phân tách bằng dấu phẩy'),
        ('CV(RMSE)', 'Coefficient of Variation of RMSE', 'RMSE chia cho tải trung bình'),
        ('ETL', 'Extract, Transform, Load', 'Trích xuất, biến đổi và nạp dữ liệu'),
        ('EVAL', 'Evaluation window', 'Cửa sổ đánh giá cuối, 01/11/2013–27/02/2014'),
        ('GBM', 'Gradient Boosting Machine', 'Cây tăng cường gradient (XGBoost)'),
        ('LCL', 'Low Carbon London', 'Dự án thử nghiệm công tơ thông minh tại London'),
        ('MAE / RMSE', 'Mean Absolute / Root Mean Squared Error', 'Sai số tuyệt đối trung bình / căn sai số bình phương trung bình'),
        ('MASE48', 'Mean Absolute Scaled Error, lag 48', 'MAE chia cho MAE của dự báo lặp ngày hôm trước'),
        ('MinT', 'Minimum Trace reconciliation', 'Reconcile theo cực tiểu vết'),
        ('nMAE', 'Normalised Mean Absolute Error', 'Tổng sai số tuyệt đối chia tổng tải'),
        ('P10, P90', '10th, 90th percentile', 'Phân vị 10, phân vị 90'),
        ('SEL', 'Selection window', 'Cửa sổ chọn mô hình, 01/09–31/10/2013'),
        ('SN48, SN336', 'Seasonal Naive, lag 48 / 336', 'Lặp cùng nửa giờ hôm qua / tuần trước'),
        ('SWA7', 'Seasonal Window Average, 7 days', 'Trung bình cùng nửa giờ của 7 ngày trước'),
        ('Std, ToU', 'Standard / Time-of-Use tariff', 'Biểu giá cố định / biểu giá theo thời gian sử dụng'),
        ('UTC', 'Coordinated Universal Time', 'Giờ Phối hợp Quốc tế')]
for a, en, vi in ABBR:
    r = deepcopy(template)
    for cell, text in zip(r.findall(qn('w:tc')), (a, en, vi)):
        nodes = list(cell.iter(qn('w:t')))
        nodes[0].text = text
        for n in nodes[1:]:
            n.text = ''
    abbrev.append(r)
replace(63, 'Ký hiệu: y là điện năng thực và ŷ là dự báo (kWh mỗi nửa giờ); L0–L4 là năm cấp của phân cấp; D là ngày phát hành '
            '(origin), h = 1..48 là bước nửa giờ của ngày D; N là số hộ của một nhóm và W là tải trung bình của nhóm (kWh/h).')

# ============================================================================= CHAPTER 1
for el in orig[69:302]:
    d.element.body.remove(el)

h2('1.1. Giới thiệu về bài toán')
h3('1.1.1. Bối cảnh và ý nghĩa')
p('Một đơn vị điện lực không cần một dự báo duy nhất mà cần dự báo ở nhiều mức: tổng hệ thống để cân bằng cung cầu, từng nhóm '
  'khách hàng theo biểu giá để đánh giá chương trình giá, từng feeder hạ thế để phát hiện quá tải, và từng hộ để quản lý nhu cầu. '
  'Các mức này phải khớp với nhau: tổng các feeder phải bằng tổng hệ thống. Sai số của từng hộ rất lớn, nhưng giảm nhanh khi cộng '
  f'nhiều hộ lại {C("sevlian", "li2025")}. Vì vậy câu hỏi thực tế không chỉ là mô hình nào tốt nhất mà là hệ thống nào cho ra dự báo '
  'tốt và nhất quán ở mọi mức, trong thời gian cho phép.')
p(f'Dữ liệu Low Carbon London do UK Power Networks công bố gồm số đo nửa giờ của hơn 5.500 hộ trong giai đoạn 2011–2014 {C("lcl", "ccby")}. '
  f'Tệp CSV nguồn có {vn(led["raw_rows"])} bản ghi, dung lượng {vn(E["csv_bytes"] / 1e9, 2)} GB. Khi dự báo cho {vn(E["n_series"])} chuỗi, '
  f'mỗi ngày 48 nửa giờ trên 180 ngày đánh giá, mỗi mô hình sinh khoảng {vn(E["n_series"] * 180 * 48 / 1e6, 1)} triệu dòng dự báo; '
  'bảng đặc trưng huấn luyện vượt 100 triệu dòng. Quy mô này là lý do dự án dùng Spark cho cả xử lý dữ liệu, huấn luyện và chấm điểm.')
lead('Quá trình phát triển. ',
     'Giai đoạn đầu (V1) giải bài toán dự báo một bước, 30 phút tới, cho từng công tơ bằng phối hợp thích nghi LSTM–LightGBM và đạt '
     'MAE thấp nhất trong 14 phương pháp trên 27,7 triệu cửa sổ kiểm tra (Phụ lục C). V1 trả lời tốt câu hỏi "nửa giờ tới của một hộ", '
     'nhưng chưa trả lời các câu hỏi vận hành: dự báo cả ngày mai cho mọi cấp, giữ các cấp nhất quán, có khoảng dự báo, và chi phí tăng '
     'thế nào theo quy mô. Phiên bản V2 trong báo cáo này thiết kế lại thành một nhà máy dự báo phân cấp. V1 không bị bỏ: nó được tái '
     f'tạo trong khung đánh giá của V2 đến sai lệch {sci(E["v1_rep_maxdiff"])} và là thành phần tốt nhất ở cấp hộ cho bước 30 phút đầu (mục 1.5.5).')
h3('1.1.2. Phát biểu bài toán')
p(f'Phân cấp gồm năm cấp: L0 là tổng của {vn(E["n_hh"])} hộ; L1 chia theo biểu giá (Std, ToU); L2 chia tiếp theo nhóm ACORN; '
  f'L3 là {L[3]["series"]} pseudo-feeder, mỗi feeder khoảng 50 hộ trong cùng một ô L2; L4 là từng hộ. Với chuỗi cha p và các chuỗi con c, '
  'mọi khe thời gian t thỏa:')
equation('y_(p,t)=∑_(c∈con(p))▒y_(c,t) ,   y_t=S b_t', '1.1')
p('trong đó b_t là vector tải của các hộ và S là ma trận tổng hợp. Tại mỗi ngày D, lúc 00:00 UTC, hệ thống dùng mọi số đo có nhãn '
  'thời gian không muộn hơn mốc này để dự báo 48 nửa giờ của ngày D (h = 1..48). Đầu ra cho mỗi chuỗi là dự báo điểm và bốn phân vị '
  '(2,5%, 10%, 90%, 97,5%). Dự báo của các chuỗi tổng hợp phải coherent theo (1.1). Một nhánh intraday dự báo 1–4 nửa giờ tới tại mỗi '
  'nửa giờ. Chuỗi công bố ra ngoài phải gộp ít nhất 5 hộ.')
h3('1.1.3. Mục tiêu nghiên cứu')
p('Báo cáo trả lời bốn câu hỏi, mỗi câu gắn với một giả thuyết hoặc một phép đo đã đăng ký trước:')
bullet(' Mô hình GBM toàn cục, học chung cho mọi hộ, có sai số thấp hơn baseline mùa vụ SN48 ở cấp hộ không? Giả thuyết H2: MASE48 của GBM thấp hơn SN48, kiểm định dấu theo hộ.', 'Câu 1 (mô hình).')
bullet(' Reconcile có cải thiện chuỗi feeder không, và hệ thống cuối nên ghép như thế nào? Giả thuyết H3: MinT-wls không kém bản gốc ở L3.', 'Câu 2 (hệ thống).')
bullet(' Sai số giảm theo cỡ tổng hợp ra sao và có chạm sàn không? Giả thuyết H1: số mũ p < 1 và sàn √α₁ > 0, cả hai theo khoảng tin cậy 95%.', 'Câu 3 (quy mô tổng hợp).')
bullet(' Nhà máy chạy được ở quy mô nào: ETL toàn bộ dữ liệu, dự báo "ngày mai" cho mọi chuỗi và mức tăng tốc theo số lõi?', 'Câu 4 (hệ thống dữ liệu lớn).')
p('Ngoài bốn câu hỏi, đồ án giao một sản phẩm dùng được: bản trích công khai có kiểm soát riêng tư, dashboard, API và luồng streaming.')

h2('1.2. Phân tích yêu cầu của bài toán')
h3('1.2.1. Yêu cầu của bài toán')
lead('Yêu cầu chức năng. ', 'Hệ thống phải (1) làm sạch và đối soát toàn bộ dữ liệu nguồn; (2) dựng phân cấp coherent từ một panel hộ cố định; '
     '(3) mỗi ngày dự báo 48 nửa giờ cho mọi chuỗi, chỉ dùng dữ liệu đã biết lúc phát hành; (4) chọn mô hình cho từng chuỗi trên dữ liệu '
     'chọn riêng, rồi reconcile; (5) kèm khoảng dự báo có độ phủ gần danh định; (6) phục vụ kết quả qua dashboard và API mà không lộ chuỗi '
     'của hộ.')
lead('Yêu cầu phi chức năng. ', 'Kết quả phải tái lập được: mỗi notebook kiểm hash của mọi đầu vào và ghi manifest cho đầu ra. Quy tắc chọn '
     'mô hình, kiểm định và cách đo phải được ghi vào protocol trước khi chấm. Cửa sổ đánh giá cuối bị khóa bằng tag của protocol. '
     'Thời gian phát hành "ngày mai" phải dưới 60 phút trên một máy 4 lõi.')
h3('1.2.2. Các phương pháp giải quyết bài toán và công trình liên quan')
p(f'Rodrigues và cộng sự (2023) tổng quan 38 công trình dự báo tải dân cư ngắn hạn và nhận định việc so sánh trực tiếp bị hạn chế vì '
  f'dữ liệu, giai đoạn và độ đo khác nhau {C("rodrigues")}. Li và cộng sự (2025) đánh giá mười phương pháp trên 41.773 khách hàng tại '
  f'Portland và cho thấy sai số tỷ lệ phụ thuộc mạnh vào cấp tổng hợp {C("li2025")}. Sevlian và Rajagopal (2018) đưa ra quy luật '
  f'CV(W) = √(α₀/W^p + α₁): sai số tương đối giảm theo tải W của nhóm rồi chạm sàn α₁ {C("sevlian")}. Đây là cơ sở của giả thuyết H1.')
p(f'Với dự báo phân cấp, Hyndman và cộng sự (2011) đề xuất kết hợp tối ưu các dự báo cơ sở {C("hyndman2011")}, còn Wickramasuriya, '
  f'Athanasopoulos và Hyndman (2019) đưa ra MinT, ước lượng ma trận reconcile từ hiệp phương sai sai số {C("mint")}. Ben Taieb, Taylor '
  f'và Hyndman (2021) áp dụng dự báo xác suất phân cấp cho dữ liệu công tơ thông minh {C("taieb")}. Montero-Manso và Hyndman (2021) chỉ ra '
  f'mô hình toàn cục, học chung cho nhiều chuỗi, có thể tốt bằng hoặc hơn mô hình riêng từng chuỗi {C("montero")}.')
p(f'Về hệ thống, Spark và Spark SQL cung cấp nền tảng xử lý dữ liệu có cấu trúc {C("zaharia", "armbrust")}; XGBoost hỗ trợ huấn luyện '
  f'cây tăng cường phân tán {C("xgboost")}. Ali và cộng sự (2024) dùng Spark trên chính dữ liệu Low Carbon London {C("ali2024")}, còn Böse '
  f'và cộng sự (2017) mô tả hệ thống dự báo nhu cầu ở quy mô hàng triệu chuỗi {C("bose")}. Hoefler và Belli (2015) nêu các quy tắc báo '
  f'cáo hiệu năng song song mà phần đo của đồ án tuân theo {C("hoefler")}. {T("related")} tóm tắt các công trình gần nhất.')
p(f'Ở cấp hộ, các nghiên cứu dùng LSTM học chung từ nhiều hộ cho dự báo ngắn hạn {C("kong", "shi")}; đây là nền của V1. Về đánh giá, '
  f'Hyndman và Koehler (2006) đề xuất sai số chia thang theo dự báo ngây thơ để so được giữa các chuỗi khác cỡ {C("mase")}, còn Gneiting (2011) '
  f'chỉ ra mỗi hàm mất mát gắn với một hàm của phân phối dự báo: sai số tuyệt đối gắn với trung vị, sai số bình phương với trung bình {C("gneiting")}. '
  'Kết quả thứ hai trở thành trọng tâm của mục 1.5.3.')
table('related', 'Công trình liên quan và cách đồ án sử dụng', ['Công trình', 'Nội dung chính', 'Vai trò trong đồ án'], [4.0, 6.0, 5.5], [
    [f'Sevlian, Rajagopal (2018) {C("sevlian")}', 'Quy luật sai số theo cỡ tổng hợp trên dữ liệu công tơ.', 'Mô hình đường cong và giả thuyết H1 (mục 1.5.6).'],
    [f'Wickramasuriya và cộng sự (2019) {C("mint")}', 'Reconcile MinT với các ước lượng ols, wls, shrink.', 'Sáu phương pháp reconcile, chọn trên SEL (mục 1.5.2).'],
    [f'Montero-Manso, Hyndman (2021) {C("montero")}', 'Mô hình toàn cục cho nhóm chuỗi.', 'GBM chung cho mọi hộ và mọi chuỗi tổng hợp (H2).'],
    [f'Ben Taieb và cộng sự (2021) {C("taieb")}', 'Dự báo xác suất phân cấp từ công tơ thông minh.', 'Khoảng dự báo cho chuỗi đã reconcile (mục 1.5.4).'],
    [f'Ali và cộng sự (2024) {C("ali2024")}', 'Spark và hồi quy trên Low Carbon London ở nhiều cấp.', 'Đối chiếu: cùng dữ liệu, đồ án đo thêm thông lượng và scaling.'],
    [f'Hoefler, Belli (2015) {C("hoefler")}', 'Quy tắc báo cáo hiệu năng tính toán song song.', 'Lặp, median, CI theo hạng, Karp–Flatt (mục 1.4.2, 1.5.7).']],
    size=9.5)
h3('1.2.3. Phương pháp đề xuất giải quyết bài toán')
p('Đồ án đề xuất một nhà máy dự báo gồm năm tầng nối tiếp. Tầng dữ liệu dùng Spark đưa CSV thành Silver Parquet, chọn panel hộ cố định '
  'và dựng phân cấp. Tầng harness cố định lịch phát hành, cách đọc dữ liệu tại mốc phát hành và cách chấm, nên mọi mô hình được so trên '
  'cùng một tập. Tầng mô hình có baseline, mô hình local theo từng chuỗi và GBM toàn cục. Tầng hệ thống chọn mô hình cho từng chuỗi trên '
  'SEL, reconcile và gắn khoảng dự báo. Tầng phục vụ trích dữ liệu công khai cho dashboard, API và streaming.')
p('Mọi quyết định được khóa trước khi chấm. Protocol ghi các quy tắc thành 19 mục điều chỉnh (D1–D19); quyết định nào có sau khi đã '
  'nhìn kết quả được ghi rõ. Mỗi notebook chạy các kiểm tra tự động, ví dụ tái tạo dự báo đã lưu hay đối chiếu sổ dòng, và chỉ được dùng '
  'khi mọi kiểm tra chặn đều đạt.')

h2('1.3. Phương pháp giải quyết bài toán')
h3('1.3.1. Mô hình tổng quát')
p(f'{F("overview")} trình bày luồng tổng quát của nhà máy, từ CSV nguồn đến dashboard. Mỗi khối là một hoặc vài notebook trên Kaggle; '
  'các khối giao tiếp qua kho Parquet có manifest hash, nên một khối chỉ chạy lại khi đầu vào của nó thay đổi.')
placeholder('overview', 'Mô hình tổng quát của nhà máy dự báo V2',
            'Luồng trái → phải: CSV LCL 8,54 GB → Spark ETL (Silver, panel 4.367 hộ, phân cấp 4.467 chuỗi) → harness (lịch 61 origin SEL + '
            '119 origin EVAL, chấm chung) → mô hình (baseline SN48/SWA7, local AutoETS, GBM toàn cục trên Spark) → chọn trên SEL + '
            'reconcile MinT + khoảng trượt 28 ngày → kho dự báo → bản trích k ≥ 5 → Streamlit/DuckDB, FastAPI, Structured Streaming. '
            'Ghi chú bên dưới: protocol khóa EVAL; manifest hash giữa các khối.')
h3('1.3.2. Panel, phân cấp và biểu diễn dữ liệu')
p(f'Panel là tập hộ có dữ liệu đủ trong cửa sổ {E["panel_window"][0][:10]} đến {E["panel_window"][1][:10]}: độ phủ ít nhất 95% và mọi khoảng '
  f'thiếu không dài hơn 2 nửa giờ, được điền bằng giá trị trước đó. Quy tắc gốc chỉ giữ {vn(E["panel_F0"])} hộ, dưới mục tiêu 4.500. Bậc '
  f'dự phòng F1 đã đăng ký trước che 48 nửa giờ của ngày 19/01/2014, ngày thiếu dữ liệu ở hơn 10% số hộ, khỏi mọi chuỗi; panel tăng lên '
  f'{vn(E["panel_F1"])} hộ ({T("panel")}). Mặt nạ áp cho mọi cấp nên tính coherent được giữ.')
fs = pd.read_csv(D['18'] / 'tables/feeder_sizes_main_seed.csv')
cells = fs.groupby(['tariff', 'acorn_grp'])['cell_households'].first()
l1n = cells.groupby(level=0).sum()
p(f'Pseudo-feeder được tạo bằng cách sắp các hộ trong mỗi ô L2 theo xxhash64(mã hộ, seed) rồi cắt thành nhóm 50 hộ; nhóm cuối dưới 25 hộ '
  f'gộp vào nhóm trước. Ô L2 dưới 5 hộ được gộp vào nhóm Other/U cùng biểu giá. Đây là feeder giả lập, không phải feeder thật của lưới. '
  f'{T("hier")} và {F("hier")} mô tả phân cấp.')
table('hier', 'Phân cấp dự báo', ['Cấp', 'Nội dung', 'Số chuỗi', 'Số hộ mỗi chuỗi', 'Số dòng'], [2.0, 5.1, 2.0, 3.4, 3.0], [
    ['L0', 'Tổng hệ thống', vn(L[0]['series']), vn(E['n_hh']), vn(L[0]['rows'])],
    ['L1', 'Biểu giá Std, ToU', vn(L[1]['series']), f'{vn(l1n.min())}–{vn(l1n.max())}', vn(L[1]['rows'])],
    ['L2', 'Biểu giá × nhóm ACORN', vn(L[2]['series']), f'{vn(E["l2_min"])}–{vn(E["l2_max"])}', vn(L[2]['rows'])],
    ['L3', 'Pseudo-feeder (proxy)', vn(L[3]['series']), f'{vn(E["feeder"]["min"])}–{vn(E["feeder"]["max"])}, trung vị {vn(E["feeder"]["median"])}', vn(L[3]['rows'])],
    ['L4', 'Hộ trong panel', vn(L[4]['series']), '1', vn(L[4]['rows'])],
    ['Tổng', '', vn(E['n_series']), '', vn(E['n_rows_series'])]],
    source=f'NB18 ({RUNS["18"]}); lưới {vn(E["n_slots"])} nửa giờ từ 01/07/2012 đến 28/02/2014. Sai lệch coherent lớn nhất giữa cha và tổng con {sci(E["coherence_max_abs"])} kWh.',
    bold_first={'Tổng'})
figure('hier', 'Số chuỗi theo cấp và cỡ pseudo-feeder theo ô biểu giá × ACORN', D['18'] / 'figures/H1_H2_hierarchy.png', 15.5)
p(f'Mỗi chuỗi có thang đo s48, là MAE của dự báo lặp ngày hôm trước trong cửa sổ thang đo {E["scale_window"][0][:7].replace("-", "/")}–08/2013. '
  f'GBM dùng đặc trưng chia cho tải trung bình của chuỗi, nên một mô hình phục vụ được cả hộ 0,2 kWh lẫn tổng hệ thống hàng nghìn kWh {C("montero")}. '
  f'{T("features")} liệt kê các nhóm đặc trưng. Mọi đặc trưng chỉ đọc số đo có nhãn không muộn hơn 00:00 của ngày D.')
table('features', 'Đặc trưng của GBM day-ahead', ['Nhóm', 'Biến', 'Ý nghĩa'], [3.0, 5.0, 7.5], [
    ['Độ trễ ngày', 'lag1 … lag7', 'Cùng nửa giờ của 1–7 ngày trước, chia tải trung bình của chuỗi.'],
    ['Thống kê trượt', 'sw_mean, sw_std, d1_mean, d1_max, d7_mean', 'Trung bình, độ lệch của 7 độ trễ; trung bình, cực đại ngày D−1; trung bình 7 ngày.'],
    ['Lịch', 'slot, thứ, cuối tuần, ngày lễ, Giáng sinh, h', 'Giờ địa phương London; ngày lễ Anh theo gói holidays.'],
    ['Tĩnh của chuỗi', 'cấp, log số hộ, biểu giá, ACORN, mean_rel', 'Cho phép một mô hình học khác biệt giữa hộ và chuỗi tổng hợp.'],
    ['Intraday', 'x(o), x(o−1..3), trung bình 4 và 48 khe, chênh với hôm qua', 'Dùng cho GBM_ID dự báo 1–4 nửa giờ tại mỗi mốc o.']],
    source='v2_harness.py (GBM_FEATURES, ID_FEATURES), dán nguyên văn vào NB19–NB25.', size=9.5)
h3('1.3.3. Các mô hình dự báo')
p(f'{T("models")} liệt kê các mô hình được chấm. Ba baseline SN48, SN336 và SWA7 lặp lại cùng nửa giờ hôm qua, tuần trước, hoặc trung bình 7 '
  f'ngày {C("fpp3")}. Mô hình local AutoETS và AutoTheta fit riêng từng chuỗi tổng hợp. GBM toàn cục là XGBoost 300 cây, sâu 8, huấn luyện '
  f'phân tán bằng SparkXGBRegressor; siêu tham số cố định trước, không tinh chỉnh {C("xgboost")}.')
p('Ba biến thể GBM khác nhau ở hàm mất mát. GBM_agg học các chuỗi L0–L3. GBM_L4 dùng sai số tuyệt đối có trọng số, nên tối ưu đúng tử '
  'số của MASE48 cho từng hộ; về bản chất, nó dự báo trung vị có điều kiện. GBM_L4_kwh dùng sai số bình phương tính theo kWh, nên dự báo '
  'trung bình có điều kiện và cộng lại được. Sự khác nhau giữa trung vị và trung bình này quyết định cách ghép hệ thống cuối (mục 1.5.3).')
table('models', 'Các mô hình được chấm', ['Mô hình', 'Cấp', 'Cách học', 'Vai trò'], [3.2, 2.0, 5.3, 5.0], [
    ['SN48, SN336, SWA7', 'L0–L4', 'Quy tắc lặp mùa vụ', 'Baseline; dự phòng khi thiếu dữ liệu (quy tắc R3)'],
    ['AutoETS_ZZA, AutoTheta', 'L0–L3', 'statsforecast, fit theo chuỗi', 'Mô hình local'],
    ['GBM_agg', 'L0–L3', 'XGBoost, sai số tuyệt đối / s48', 'GBM toàn cục cho chuỗi tổng hợp'],
    ['GBM_L4', 'L4', 'XGBoost, sai số tuyệt đối / s48', 'Dự báo hộ (kiểu trung vị)'],
    ['GBM_L4_kwh và BU', 'L4 → L0–L3', 'XGBoost, sai số bình phương theo kWh', 'Dự báo hộ cộng được; đầu vào BU và MinT'],
    ['GBM_ID, GBM_ID_agg, GBM_ID_kwh', 'L0–L4', 'XGBoost, mỗi nửa giờ một mốc', 'Intraday, h = 1..4'],
    ['Gate V1', 'L4, h = 1', 'Phối hợp LSTM–LightGBM (V1)', 'Đối chứng intraday, chỉ có trên EVAL']],
    source='NB19–NB22; protocol D9–D13.', size=9.5)
p(f'Huấn luyện là tác vụ Spark nặng nhất của nhà máy. Bảng đặc trưng day-ahead có {vn(E["feat_rows"])} dòng cho {vn(E["n_series"])} chuỗi từ 07/2012 '
  f'và được dựng trong {vn(E["feat_s"] / 60, 1)} phút bằng hàm cửa sổ theo chuỗi. GBM_L4 học trên {vn(E["fit_l4_rows"])} dòng của mọi hộ bằng '
  f'SparkXGBRegressor với 4 worker, mất {vn(E["fit_l4_full_s"] / 60, 1)} phút; lần huấn luyện lại cho EVAL mất {vn(E["refit_l4_s"] / 60, 1)} phút. Dự '
  'báo được chấm qua mapInPandas với booster đã lưu, nên không phải thu bảng đặc trưng về driver. Hai cơ chế bảo vệ được thêm sau khi lần chạy đầu '
  'của NB21 hết bộ nhớ: tiến trình worker Python được đánh dấu để hệ điều hành dừng trước JVM, và nếu SparkXGB lỗi hai lần, huấn luyện chuyển sang '
  'XGBoost một nút đọc Parquet theo lô (D11).')
p(f'Nhánh intraday đặt mốc ở mọi nửa giờ o. Đặc trưng gồm bốn giá trị gần nhất, trung bình 4 và 48 khe, chênh lệch với cùng giờ hôm qua, cùng độ '
  f'trễ 48 và 336 của khe đích; mỗi dòng là một bộ (chuỗi, mốc, h). Chỉ riêng bước dự báo của nhánh này đã sinh {vn(E["id_pred_rows"])} dòng trong '
  f'{vn(E["id_pred_s"] / 60, 1)} phút. Để giữ kho gọn, dự báo intraday của baseline không được lưu từng dòng mà đi thẳng vào thống kê chấm điểm.')
h3('1.3.4. Chọn mô hình, reconcile và hệ thống cuối')
p('Với mỗi chuỗi, mô hình được chọn trên SEL theo ba quy tắc đăng ký trước: giữ SN48 nếu mô hình tốt nhất không hơn nó ít nhất 1% MASE48 '
  '(R1); khi hai mô hình chênh dưới 0,5%, chọn mô hình rẻ hơn theo core-giây đo được (R2); khi fit lỗi hoặc thiếu dữ liệu, rơi về SN48, '
  'SN336, rồi SWA7 (R3). Dự báo cơ sở của các chuỗi sau đó được reconcile:')
equation('ỹ=S(S^⊤ W^(-1) S)^(-1) S^⊤ W^(-1) ŷ ,   W_shrink=λ diag(Σ̂)+(1-λ)Σ̂', '1.2')
p(f'trong đó Σ̂ là hiệp phương sai sai số của 28 origin trước mốc phát hành và λ được ước lượng theo Schäfer–Strimmer {C("mint", "schafer")}. '
  f'Đồ án chấm sáu phương pháp: BU, TD theo tỷ lệ dự báo, MinT-ols, MinT-wls theo cấu trúc, MinT-wls theo phương sai và MinT-shrink, '
  f'trên hai nền dự báo cơ sở: RB_GBM (toàn GBM) và RB_SEL (mô hình được chọn cho từng chuỗi).')
p('BU cộng dự báo của hộ lên; TD chia dự báo L0 xuống theo tỷ lệ dự báo của các chuỗi con. Ba biến thể MinT khác nhau ở W: ols dùng ma trận đơn vị; '
  'wls theo cấu trúc dùng số hộ của từng chuỗi; wls theo phương sai dùng phương sai sai số của từng chuỗi; shrink dùng toàn bộ hiệp phương sai, co '
  f'về đường chéo với λ trung vị {vn(E["shrink_lambda"], 2)}. Với {vn(E["n_series"])} chuỗi, W có kích thước {vn(E["n_series"])} × {vn(E["n_series"])}. '
  'Notebook dùng dạng tương đương chỉ cần nghịch đảo ma trận 100 × 100 theo số chuỗi tổng hợp, và reconcile từng origin trong một tác vụ applyInPandas, '
  'nên MinT-shrink chạy được cho cả 180 origin.')
p('Hai quy tắc phụ được báo cáo nhưng không đổi mô hình: R4 gắn cờ khi MAE trượt 7 ngày của mô hình được chọn vượt SN48 trong EVAL; R5 là biến thể '
  'chọn lại mỗi ngày theo MAE 7 ngày gần nhất, dùng để kiểm tra việc chọn cố định trên SEL có quá cứng hay không.')
p(f'Hệ thống cuối ban đầu (D14g) được chọn trên SEL bằng MASE48 trung bình của năm cấp, chỉ so các hệ thống trọn gói. Kết quả là RB_SEL '
  f'không reconcile, tốt hơn RB_GBM/MinT-shrink với chênh lệch rất nhỏ ({vn(E["sys_d14g_sel"], 5)} so với {vn(E["sys_mint_sel"], 5)}), nhưng '
  f'lệch coherent {pc(E["incoh_d14g"])}. Hệ thống cuối D18 tách thành hai sản phẩm ({F("proposed")}): A là chuỗi tổng hợp L0–L3 từ '
  'RB_GBM/MinT-shrink, coherent; B là dự báo từng hộ từ lựa chọn của NB23, chủ yếu là GBM_L4, và không dùng để cộng lại. Mục 1.5.2 trình '
  'bày căn cứ của quyết định này.')
placeholder('proposed', 'Mô hình đề xuất: hệ thống cuối hai sản phẩm (D18)',
            'Trên: ETL Spark → bảng đặc trưng ~130 triệu dòng → SparkXGB huấn luyện GBM_agg, GBM_L4, GBM_L4_kwh. Giữa: nhánh A = GBM_agg + BU '
            'của GBM_L4_kwh cho 100 chuỗi L0–L3 → MinT-shrink (Σ̂ từ 28 origin trước, λ Schäfer–Strimmer) → chuỗi coherent; nhánh B = lựa chọn '
            'theo hộ (97% GBM_L4) cho 4.367 hộ, không cộng. Dưới: khoảng P10/P90, P2,5/P97,5 từ quantile sai số trượt 28 ngày theo chuỗi '
            '→ bản trích k ≥ 5 → dashboard/API/streaming.')
h3('1.3.5. Khoảng dự báo')
p('Cách gốc lấy quantile của sai số chuẩn hóa e/s48 trên toàn bộ SEL, theo cấp và nhóm bước h. Vì SEL là mùa thu, khoảng này hẹp dần khi '
  f'tải mùa đông tăng. Cách mới tính quantile trượt theo từng chuỗi s và nhóm h b {C("aci")}:')
equation('[ŷ+Q_0.1 , ŷ+Q_0.9 ] ,   Q_τ=quantile_τ {e_(s,d,b) : d∈[D-28, D-1]}', '1.3')
p('Dự báo của origin D−1 kết thúc đúng 00:00 ngày D, nên mọi sai số trong cửa sổ đều đã biết lúc phát hành. Khi cửa sổ có ít hơn 168 '
  'giá trị, khoảng dùng quantile gộp theo cấp rồi đến quantile tĩnh. Cận dưới được chặn tại 0.')
h3('1.3.6. Tầng phục vụ')
p(f'Bản trích serve/ chỉ chứa chuỗi L0–L3 có ít nhất 5 hộ: {E["serve_public"]} chuỗi, dự báo của năm phương án trên 119 origin EVAL, các bảng '
  'chỉ số đã gộp và kết quả đường cong, không có chuỗi của hộ hay của nhóm ngẫu nhiên. Dashboard Streamlit tám trang đọc bản trích qua '
  'DuckDB; hàm chặn riêng tư dừng app nếu gặp chuỗi L4 hoặc nút dưới 5 hộ. API FastAPI trả dự báo theo chuỗi và ngày. Luồng Structured '
  'Streaming phát lại số thực theo ngày, chấm với dự báo và ghi cảnh báo.')

# ============================================================================= 1.4 EXPERIMENTS
h2('1.4. Thực nghiệm')
h3('1.4.1. Dữ liệu')
p(f'Nguồn thực nghiệm là CSV Low Carbon London trên London Datastore, giấy phép CC BY 4.0 {C("lcl", "ccby")}. {T("fields")} mô tả các '
  f'trường dữ liệu; {T("ledger")} đối soát số dòng qua các tầng. Nhãn thời gian Silver trải từ 23/11/2011 09:00 đến 28/02/2014 00:00.')
kept_table('fields', 'Các trường dữ liệu nguồn và kiểu sau xử lý', KEEP['tab_fields'])
table('ledger', 'Quy mô và đối soát số dòng từ CSV đến phân cấp', ['Thành phần', 'Số lượng', 'Ghi chú'], [5.0, 3.2, 7.3], [
    ['Bản ghi nguồn', vn(led['raw_rows']), f'Tệp CSV chính thức, {vn(E["csv_bytes"] / 1e9, 2)} GB, CRC32 kiểm khi đọc.'],
    ['Dòng bị loại', vn(led['rejected_rows']), 'Điện năng không hợp lệ (chuỗi "Null").'],
    ['Dòng trùng được gộp', vn(led['collapsed_duplicate_rows']), 'Cùng khóa (hộ, thời điểm), cùng điện năng và biểu giá.'],
    ['Khóa xung đột', vn(led['conflict_rows']), 'Cùng khóa nhưng khác giá trị: không có.'],
    ['Dòng Silver', vn(led['silver_rows']), f'Parquet {vn(E["silver_bytes"] / 1e6)} MB, nhỏ hơn CSV {vn(E["csv_bytes"] / E["silver_bytes"], 1)} lần.'],
    ['Hộ trong panel', vn(E['n_hh']), 'Sau bậc dự phòng F1 (mặt nạ ngày 19/01/2014).'],
    ['Dòng L4 (lưới đầy đủ)', vn(E['l4_rows']), f'{vn(E["n_hh"])} hộ × {vn(E["n_slots"])} nửa giờ; {vn(E["l4_filled"])} khe được điền.'],
    ['Dòng mọi cấp L0–L4', vn(E['n_rows_series']), f'{vn(E["n_series"])} chuỗi.']],
    source=f'NB01 (V1) và NB25b ({RUNS["25b"]}): {E["etl_runs"]} lần chạy lại ETL đều ra đúng sổ dòng của NB01 và đúng dấu vân tay dữ liệu của NB18.')
p('Phân phối tải lệch phải và có chu kỳ năm rõ. Theo khám phá dữ liệu của NB11, trung bình trên toàn Silver 0,212 kWh gấp 1,81 lần trung vị '
  f'0,117 kWh. Tải cao nhất vào tháng 02/2012 và thấp nhất vào tháng 08/2013 ({F("month")}). Cửa sổ EVAL 11/2013–02/2014 vì vậy rơi vào mùa '
  'tải cao nhất trong năm, còn SEL 09–10/2013 rơi vào giai đoạn chuyển mùa; đây là nguồn gốc của hiện tượng khoảng dự báo hẹp dần ở mục 1.5.4.')
figure('month', 'Tải trung bình theo tháng của mọi công tơ và của nhóm 5.191 công tơ cố định', element=KEEP['fig_month'])
p(f'Theo {F("profile")}, tải thấp nhất trong khoảng 03:00–05:00 và đạt đỉnh khoảng 19:00–19:30; cuối tuần cao hơn ngày thường vào buổi sáng. '
  'Chu kỳ ngày và tuần là căn cứ cho độ trễ cùng nửa giờ của 1–7 ngày trước và các biến lịch ở mục 1.3.2.')
figure('profile', 'Tải trung bình theo nửa giờ của ngày thường và cuối tuần', element=KEEP['fig_profile'])
p(f'Thang tải khác nhau nhiều giữa các hộ: tải trung bình của hộ ở phân vị 95 gấp 8,2 lần phân vị 5 ({F("meter")}). Vì vậy GBM toàn cục chia '
  f'mọi đặc trưng cho tải trung bình của chuỗi, và mọi so sánh dùng MASE48 thay vì MAE tuyệt đối. {T("tariff")} so sánh hai nhóm biểu giá, '
  'cũng là hai chuỗi L1.')
figure('meter', 'Phân phối tải trung bình của từng công tơ theo nhóm biểu giá, trục log', element=KEEP['fig_meter'])
kept_table('tariff', 'Công tơ và mức tải theo nhóm biểu giá trên Silver', KEEP['tab_tariff'],
           source='NB11 (khám phá dữ liệu Silver). TRAIN là 11/2011–08/2013, TEST là 11/2013–02/2014 theo cách chia của V1; TEST trùng cửa sổ EVAL của V2.')
h3('1.4.2. Xử lý dữ liệu bằng Spark và đo thông lượng ETL')
p('Luồng dữ liệu gồm ba bước Spark. E1 đọc CSV, phân loại từng dòng, gom khóa (hộ, thời điểm), tách dòng lỗi và khóa xung đột, rồi ghi Silver '
  'phân vùng theo tháng và nhóm băm của hộ. E2 dựng lưới đầy đủ cho mọi hộ trong panel bằng cross join giữa khe thời gian và bảng hộ được '
  'broadcast, left join với Silver, điền khoảng thiếu tối đa 2 khe bằng hàm cửa sổ và áp mặt nạ. E3 gắn thuộc tính hộ bằng broadcast rồi dùng '
  f'GROUP BY ds, ROLLUP(biểu giá, ACORN, feeder) để sinh cả L3, L2, L1, L0 trong một lần shuffle {C("armbrust")}.')
p(f'Bảng hộ chỉ có {vn(E["n_hh"])} dòng nên được broadcast, tránh shuffle bảng {vn(E["l4_rows"] / 1e6, 1)} triệu dòng khi gắn thuộc tính. '
  'Kết quả ghi Parquet phân vùng theo cấp, sắp xếp theo (chuỗi, thời gian), không bao giờ phân vùng theo mã chuỗi để tránh hàng nghìn tệp nhỏ. '
  f'{F("rows")} cho thấy số hộ có dữ liệu tăng nhanh trong năm 2012 và ổn định từ cuối năm, nên panel lấy cửa sổ 09/2013–02/2014.')
figure('rows', 'Số dòng Silver và số công tơ có dữ liệu theo tháng', element=KEEP['fig_rows'])
p(f'NB18 kiểm dữ liệu phân cấp bằng Spark trên toàn bộ bảng, không lấy mẫu: khóa (chuỗi, thời điểm) không trùng; mỗi chuỗi đủ {vn(E["n_slots"])} khe; '
  f'mọi cặp cha và tổng các con lệch nhỏ hơn 10⁻⁶ kWh (lớn nhất {sci(E["coherence_max_abs"])}) với số hộ có mặt khớp nhau; ở khe bị che, mọi chuỗi đều rỗng. '
  f'Cả lưới L4 chỉ cần điền {vn(E["l4_filled"])} khe, phần còn lại là số đo gốc.')
table('panel', 'Chọn panel hộ theo bậc dự phòng đã đăng ký', ['Bậc / lý do', 'Quy tắc', 'Số hộ'], [3.5, 9.0, 3.0], [
    ['F0', 'Độ phủ ≥ 95%, mọi khoảng thiếu ≤ 2 khe', vn(E['panel_F0'])],
    ['F1 (dùng)', 'F0 sau khi che 48 khe của 19/01/2014 khỏi mọi chuỗi', vn(E['panel_F1'])],
    ['Loại: khoảng thiếu dài', 'Có khoảng thiếu dài hơn 2 khe', vn(E['panel_excl']['GAP_LONGER_THAN_FILL'])],
    ['Loại: không có dữ liệu', 'Không có số đo trong cửa sổ', vn(E['panel_excl']['NO_DATA_IN_WINDOW'])],
    ['Loại: độ phủ thấp', 'Độ phủ dưới 95%', vn(E['panel_excl']['COVERAGE_BELOW_MIN'])],
    ['Loại: rời hoặc vào giữa chừng', 'Kết thúc trước hoặc bắt đầu sau cửa sổ', vn(E['panel_excl']['ENDS_BEFORE_WINDOW_END'] + E['panel_excl']['STARTS_AFTER_WINDOW_START'])]],
    source=f'NB17 ({RUNS["17"]}); protocol D1–D2. Mục tiêu 4.500 hộ không đạt được và được báo cáo, không nới thêm quy tắc.', bold_first={'F1 (dùng)'})
p(f'Thông lượng ETL được đo trên toàn bộ dữ liệu theo D19 {C("hoefler")}. Mỗi cấu hình local[1], local[2], local[4] chạy hai lần theo thứ tự '
  f'4, 2, 1, 1, 2, 4, mỗi lần trong một tiến trình và một SparkSession riêng. Sau mỗi lần chạy, kết quả được đối chiếu với sổ dòng của NB01 và '
  f'dấu vân tay dữ liệu của NB18, nên mỗi phép đo đều làm lại đúng công việc thật. {T("etl")} và {F("etl")} trình bày kết quả.')
rows = []
for name, col in [('E1a CSV → khóa', 'E1a_csv_to_keys'), ('E1b khóa → Silver', 'E1b_keys_to_silver'), ('E1c tách dòng lỗi', 'E1c_quarantine'),
                  ('E1 tổng (CSV → Silver)', 'E1_total'), ('E2 lưới L4, điền, mặt nạ', 'E2_l4_grid_fill'), ('E3 ROLLUP L0–L3, ghi', 'E3_rollup_write'),
                  ('Toàn bộ ETL', 'etl_s')]:
    vals = [vn(etl.loc[k, f'{col}_median'] / 60, 1) for k in (1, 2, 4)]
    s4 = etl.loc[1, f'{col}_median'] / etl.loc[4, f'{col}_median']
    rows.append([name] + vals + [vn(s4, 2) + '×'])
rows.append(['Dòng CSV/giây (toàn bộ)'] + [vn(etl.loc[k, 'raw_rows_per_s_total']) for k in (1, 2, 4)] + [''])
table('etl', f'Thời gian ETL đầu-cuối trên {vn(led["raw_rows"] / 1e6, 1)} triệu dòng (phút, median của 2 lần)',
      ['Bước', 'local[1]', 'local[2]', 'local[4]', 'Tăng tốc k = 4'], [5.5, 2.4, 2.4, 2.4, 2.8], rows,
      source=f'NB25b ({RUNS["25b"]}); {E["env25b"]["cpu_model"]}, 4 lõi logic, 2 lõi vật lý, PySpark {E["env25b"]["pyspark"]}.',
      bold_first={'Toàn bộ ETL'})
p(f'ETL toàn bộ giảm từ {vn(etl_min[1], 1)} phút ở local[1] xuống {vn(etl_min[2], 1)} phút ở local[2] và {vn(etl_min[4], 1)} phút ở local[4], '
  f'tăng tốc {vn(sp[("etl_s", 4)], 2)} lần trên máy chỉ có 2 lõi vật lý. Mức tăng từ 2 lên 4 lõi logic đến từ việc các bước nặng về đọc ghi, '
  f'như phân tích CSV và shuffle, tận dụng được siêu phân luồng. Bước E1c đọc CSV lần thứ hai chỉ để ghi {vn(led["rejected_rows"])} dòng lỗi, '
  f'chiếm {pc(etl.loc[4, "E1c_quarantine_median"] / etl.loc[4, "E1_total_median"], 0)} thời gian của E1. Đây là chỗ có thể tối ưu bằng cách ghi '
  'dòng lỗi trong cùng lượt đọc; phép đo giữ nguyên logic của NB01 để so sánh công bằng.')
figure('etl', 'Thời gian từng bước ETL theo số lõi', D['25b'] / 'figures/G1_etl_stages.png', 15.0)
h3('1.4.3. Thiết kế đánh giá')
p(f'{T("windows")} trình bày các cửa sổ thời gian. Mô hình được chọn trên SEL và chỉ chấm trên EVAL sau khi protocol đã khóa; EVAL có '
  f'{E["origins"]["EVAL"][2]} origin, trong đó ngày 19/01/2014 bị che nên còn 118 origin được chấm. GBM cho SEL được huấn luyện trên dữ liệu đến '
  '01/09/2013; GBM cho EVAL huấn luyện lại đến 01/11/2013, cùng siêu tham số.')
table('windows', 'Các cửa sổ thời gian của đánh giá', ['Cửa sổ', 'Khoảng thời gian', 'Vai trò'], [3.4, 5.4, 6.7], [
    ['Thang đo', '01/03/2013 – 31/08/2013', 's48 của mỗi chuỗi, mẫu số của MASE48'],
    ['Huấn luyện GBM', '01/07/2012 – 31/08/2013 (SEL); đến 31/10/2013 (EVAL)', 'Bảng đặc trưng khoảng 130 triệu dòng'],
    ['SEL', f'{E["origins"]["SEL"][0]} – {E["origins"]["SEL"][1]}, {E["origins"]["SEL"][2]} origin', 'Chọn mô hình, chọn hệ thống, ước lượng khoảng tĩnh'],
    ['EVAL', f'{E["origins"]["EVAL"][0]} – {E["origins"]["EVAL"][1]}, {E["origins"]["EVAL"][2]} origin', 'Báo cáo kết quả; khóa bằng tag v2-protocol'],
    ['Phát hành', 'Origin D lúc 00:00 UTC', 'Dữ liệu có nhãn ≤ D 00:00; dự báo D 00:30 đến D+1 00:00']],
    source='protocol_v2.json (origins, scale_window_ts_end, gbm_training).', size=9.5)
p(f'Độ đo chính là MASE48 {C("mase")}: MAE của chuỗi chia cho s48 của chính chuỗi đó. MASE48 của một cấp là trung bình đều trên các chuỗi; '
  'giá trị dưới 1 nghĩa là tốt hơn việc lặp lại ngày hôm qua trong cửa sổ thang đo. nMAE gộp tổng sai số tuyệt đối chia cho tổng tải.')
equation('MASE48_i=(1/n ∑_t▒|y_(i,t)-ŷ_(i,t) | )/(s48_i ) ,   s48_i=mean_t |y_(i,t)-y_(i,t-48) |', '1.4')
equation('nMAE=(∑▒|y-ŷ| )/(∑▒|y| )', '1.5')
p(f'Khoảng dự báo được chấm bằng coverage 80%, 95% và điểm Winkler 80% chia s48 {C("gneiting")}. Kiểm định đã đăng ký: ở L3 và L4, kiểm định dấu '
  f'trên số chuỗi mà A tốt hơn B cùng bootstrap ghép cặp B = 2.000; ở L4 thêm bootstrap khối theo tuần; ở L0–L2, kiểm định Diebold–Mariano với '
  f'hiệu chỉnh Harvey–Leybourne–Newbold trên sai số theo ngày {C("dm", "hln")}. Các họ kiểm định phụ được hiệu chỉnh Holm.')
p(f'Đánh giá chạy trên một harness chung (v2_harness.py), dán nguyên văn vào mọi notebook từ NB19 đến NB25. Mọi mô hình ghi vào một kho dự báo cùng '
  f'schema: mỗi dòng là (mô hình, reconciler, chuỗi, origin, thời điểm, h, ŷ, bốn phân vị, trạng thái), phân vùng theo loại dự báo, mô hình và tháng của '
  f'origin, không phân vùng theo chuỗi. Riêng ba baseline của NB19 đã có {vn(E["baseline_rows_19"])} dòng. Chấm điểm không đọc lại kho nhiều lần: một truy '
  'vấn GROUPING SETS tính các thống kê đủ (số khe, tổng |e|, tổng e², tổng |y|, số lần nằm trong khoảng, pinball, Winkler) cho mỗi (chuỗi, origin, nhóm h) '
  'và cho cả ngày. Mọi chỉ số theo cấp, tháng hay cửa sổ đều là hàm chính xác của các tổng này.')
p(f'Harness có thêm một cài đặt tham chiếu bằng pandas; NB19 so baseline tính bằng Spark với cài đặt này trên các chuỗi chọn ngẫu nhiên và không có dòng '
  f'nào lệch ({E["ref_mismatch_19"]} dòng). Hàm khóa EVAL từ chối chấm cửa sổ này nếu tag v2-protocol không phân giải ra một commit, nên không thể vô tình '
  'chấm EVAL bằng quy tắc chưa đăng ký.')
h3('1.4.4. Công nghệ và môi trường')
table('tech', 'Công nghệ và vai trò trong nhà máy dự báo', ['Thành phần', 'Công nghệ', 'Vai trò'], [3.4, 4.6, 7.5], [
    ['Xử lý dữ liệu', f'PySpark {E["env25"]["pyspark"]}, Parquet', 'ETL, đặc trưng, chấm điểm, reconcile theo origin (applyInPandas)'],
    ['Huấn luyện', f'XGBoost {E["env25"]["xgboost"]} (SparkXGBRegressor)', 'GBM toàn cục, 4 worker; dự phòng XGBoost một nút'],
    ['Mô hình local', f'statsforecast {E["env25"]["statsforecast"]}', 'AutoETS, AutoTheta theo chuỗi'],
    ['Phục vụ', 'DuckDB, Streamlit, Plotly', 'Bản trích serve/ và dashboard tám trang'],
    ['API, streaming', 'FastAPI, Spark Structured Streaming', 'Truy vấn dự báo; phát lại số thực theo ngày'],
    ['Môi trường', f'Kaggle CPU, Python {E["env25"]["python"].split()[0]}, Java 21', '4 lõi logic, 2 lõi vật lý, khoảng 32 GB RAM'],
    ['Tái lập', 'Builder notebook, manifest SHA-256, git', 'Mỗi notebook sinh từ mã; protocol khóa EVAL']],
    source='STORE_MANIFEST.json của NB25 (môi trường đo), requirements của v2_app.', size=9.5)
p(f'Các lượt chạy được dùng trong báo cáo tiêu tốn khoảng {vn(E["used_hours"], 0)} giờ tính toán trên Kaggle, chủ yếu ở huấn luyện GBM (NB21, NB21b), các '
  'phép đo thông lượng (NB25, NB25b) và mô hình local (NB20). Mỗi notebook được thử toàn bộ trên một bộ dữ liệu thu nhỏ cùng dạng (311 hộ, 328 chuỗi) '
  'trên máy cá nhân trước khi chạy dữ liệu thật.')

# ============================================================================= 1.5 RESULTS
h2('1.5. Kết quả đạt được')
h3('1.5.1. Mô hình toàn cục so với baseline (H2)')
_w = [lv for lv in range(4) if da.loc['AutoETS_ZZA', lv] > da.loc['SN48', lv]]
ets_worse = 'L' + '–L'.join(str(x) for x in (_w[0], _w[-1])) if len(_w) > 1 else f'L{_w[0]}'
_b = [lv for lv in range(4) if lv not in _w]
ets_better = 'L' + '–L'.join(str(x) for x in (_b[0], _b[-1])) if len(_b) > 1 else f'L{_b[0]}'
assert all(da.loc['AutoETS_ZZA', lv] > da.loc['GBM_agg', lv] for lv in range(4))
p(f'{T("mase")} và {F("models")} so sánh sai số day-ahead trên EVAL. GBM_agg giảm MAE so với SN48 lần lượt '
  f'{pc(sk.loc["GBM_agg", 0], 0)}, {pc(sk.loc["GBM_agg", 1], 0)}, {pc(sk.loc["GBM_agg", 2], 0)} và {pc(sk.loc["GBM_agg", 3], 0)} ở L0–L3. '
  f'Ở cấp hộ, GBM_L4 giảm {pc(sk.loc["GBM_L4", 4], 0)}. Mô hình local AutoETS kém SN48 ở {ets_worse}, chỉ tốt hơn ở {ets_better} và luôn kém GBM, '
  f'trong khi chi phí {vn(E["cost_ets"], 1)} core-giây cho 1.000 dự báo, gấp khoảng {vn(round(E["cost_ets"] / E["cost_base"], -2))} lần ba baseline cộng lại.')
mase_rows = []
for key, name in [('SN48', 'SN48'), ('SWA7', 'SWA7'), ('AutoETS_ZZA', 'AutoETS_ZZA'), ('GBM_agg', 'GBM_agg'), ('GBM_L4_kwh_BU', 'GBM_L4_kwh_BU'),
                  ('GBM_L4', 'GBM_L4'), ('RB_SEL', 'D14g: RB_SEL/base'), ('RB_GBM/MinT-shrink', 'RB_GBM/MinT-shrink')]:
    mase_rows.append([name] + [('—' if pd.isna(da.loc[key, lv]) else vn(da.loc[key, lv], 3)) for lv in range(5)])
mase_rows.append(['D18: hệ thống cuối'] + [vn(fin.loc[('EVAL', lv), 'MASE48'], 3) for lv in range(5)])
table('mase', 'MASE48 day-ahead theo cấp trên EVAL', ['Mô hình', 'L0', 'L1', 'L2', 'L3', 'L4'], [5.0, 2.1, 2.1, 2.1, 2.1, 2.1], mase_rows,
      source=f'NB23 ({RUNS["23"]}) và NB23b ({RUNS["23b"]}). "—": mô hình không áp dụng cho cấp đó.', bold_first={'D18: hệ thống cuối'})
figure('models', 'MASE48 day-ahead theo cấp của các mô hình và của hệ thống cuối, EVAL', FIG_MODELS, 15.5)
H2k = E['H2kwh']
p(f'Giả thuyết H2 được ủng hộ: GBM_L4 có MASE48 thấp hơn SN48 ở {vn(H2["a_better"])}/{vn(H2["series"])} hộ, chênh lệch trung bình '
  f'{vn(H2["mean_diff"], 3)} (bootstrap 95%: {vn(H2["boot_lo"], 3)} đến {vn(H2["boot_hi"], 3)}; bootstrap khối theo tuần: {vn(H2["week_lo"], 3)} '
  f'đến {vn(H2["week_hi"], 3)}). Biến thể GBM_L4_kwh cũng tốt hơn SN48 ở {vn(H2k["a_better"])} hộ nhưng kém GBM_L4 về MASE48, đúng như dự '
  'kiến: MASE48 đo sai số tuyệt đối, phù hợp với mô hình dự báo trung vị.')
dfc = E['dfc']
p(f'Đường cong theo lượng dữ liệu huấn luyện gần như phẳng: dùng 10%, 30% hay 100% số dòng L4 cho MASE48 trên SEL lần lượt '
  f'{vn(dfc.loc[0.1, "mase48_L4_SEL"], 4)}, {vn(dfc.loc[0.3, "mase48_L4_SEL"], 4)} và {vn(dfc.loc[1.0, "mase48_L4_SEL"], 4)}, trong khi thời gian huấn '
  f'luyện tăng từ {vn(dfc.loc[0.1, "train_s"] / 60, 1)} lên {vn(dfc.loc[1.0, "train_s"] / 60, 1)} phút ({vn(E["fit_l4_rows"] / 1e6, 1)} triệu dòng, 4 worker). '
  'Với dữ liệu dạng này, mô hình toàn cục bão hòa sớm; chi phí huấn luyện có thể giảm mười lần mà không mất độ chính xác.')
sh = E['share']
sh_da = sh[sh['horizon_type'] == 'dayahead']
l4s = sh_da[sh_da['level'] == 4].set_index('chosen_model')['share']
l3s = sh_da[sh_da['level'] == 3].set_index('chosen_model')['share']
assert 'SN48' not in set(sh_da[sh_da['level'] <= 3]['chosen_model'])
p(f'Lựa chọn theo chuỗi trên SEL cho thấy GBM gần như thống trị. Ở L4, GBM_L4 được chọn cho {pc(l4s["GBM_L4"])} số hộ; baseline chỉ còn ở '
  f'{pc(l4s[[m for m in ("SN48", "SN336", "SWA7") if m in l4s.index]].sum())} số hộ có lịch sử bất thường. Ở L3, BU của GBM_L4_kwh được chọn cho '
  f'{pc(l3s["GBM_L4_kwh_BU"])} feeder, GBM_agg cho phần còn lại. Không chuỗi tổng hợp nào giữ SN48 theo quy tắc R1.')
dm = E['dm'].set_index(['family', 'A', 'B'])
p(f'Ở L0–L2, kiểm định DM–HLN trên 11 chuỗi cho thấy hệ thống được chọn tốt hơn SN48 có ý nghĩa ở {int(dm.loc[("F3_final", "RB_SEL", "SN48"), "sig_better"])}/11 '
  f'chuỗi, nhưng chỉ tốt hơn GBM_agg ở {int(dm.loc[("F3_final", "RB_SEL", "GBM_agg"), "sig_better"])}/11: ở các chuỗi rất lớn, GBM_agg và BU của GBM_L4_kwh gần '
  'như ngang nhau.')
h3('1.5.2. Reconcile và hệ thống cuối (H3)')
F1s = E['F1_shrink_L3']
F1bu = E['F1_sel_bu_L3']
p(f'Giả thuyết H3 được ủng hộ: MinT-wls tốt hơn bản gốc ở {int(H3["a_better"])}/{int(H3["series"])} pseudo-feeder, chênh lệch MASE48 trung bình '
  f'{vn(H3["mean_diff"], 4)} (bootstrap 95%: {vn(H3["boot_lo"], 4)} đến {vn(H3["boot_hi"], 4)}). MinT-shrink tốt hơn ở {int(F1s["a_better"])}/89 '
  f'feeder. Ngược lại, cộng thẳng dự báo được chọn theo hộ (RB_SEL/BU) kém hơn ở cả {int(F1bu["a_worse"])}/89 feeder, với MASE48 L0 tới '
  f'{vn(da.loc["RB_SEL/BU", 0], 2)}. Nguyên nhân được phân tích ở mục 1.5.3. Ở L0–L2, MinT-wls và MinT-shrink tốt hơn RB_GBM gốc có ý nghĩa ở '
  f'{int(dm.loc[("F2_RB_GBM", "RB_GBM/MinT-wls", "RB_GBM"), "sig_better"])}/11 và {int(dm.loc[("F2_RB_GBM", "RB_GBM/MinT-shrink", "RB_GBM"), "sig_better"])}/11 chuỗi, '
  f'không chuỗi nào kém có ý nghĩa; RB_SEL/BU kém có ý nghĩa ở {int(dm.loc[("F2_RB_SEL", "RB_SEL/BU", "RB_SEL"), "sig_worse"])}/11.')
p(f'{T("system")} so sánh ba cách ghép hệ thống. Theo quy tắc D14g, RB_SEL/base được chọn vì thấp hơn RB_GBM/MinT-shrink '
  f'{vn((E["sys_mint_sel"] - E["sys_d14g_sel"]) * 1e5, 1)}×10⁻⁵ trên SEL, một mức hòa thực tế, nhưng nó lệch coherent {pc(E["incoh_d14g"])}. '
  f'Phần thua của MinT-shrink nằm hoàn toàn ở L4, nơi dự báo hộ được điều chỉnh để cộng khớp. Vì vậy D18 ghép phần tốt nhất của mỗi bên: '
  f'MinT-shrink cho L0–L3 và lựa chọn theo hộ cho L4. Trên SEL, D18 tốt hơn D14g ở mọi cấp L0–L3 (L0: {vn(fin.loc[("SEL", 0), "MASE48"], 3)} so với '
  f'{vn(E["da_sel"].loc["RB_SEL", 0], 3)}), nên quyết định có căn cứ ngay trên dữ liệu chọn. D18 được đề xuất sau khi đã thấy EVAL của NB23, và '
  'điều này được ghi trong protocol.')
table('system', 'Ba cách ghép hệ thống cuối: MASE48 trung bình đều của năm cấp', ['Hệ thống', 'SEL', 'EVAL', 'Coherent L0–L3', 'Ghi chú'],
      [4.6, 1.9, 1.9, 2.6, 4.5], [
    ['D14g: RB_SEL/base', vn(E['sys_d14g_sel'], 4), vn(E['sys_d14g_eval'], 4), f'Không ({pc(E["incoh_d14g"])})', 'Chọn theo quy tắc ban đầu'],
    ['RB_GBM/MinT-shrink (L0–L4)', vn(E['sys_mint_sel'], 4), vn(E['sys_mint_eval'], 4), 'Có', 'L4 bị kéo theo ràng buộc cộng'],
    ['D18: A (MinT-shrink L0–L3) + B (hộ)', vn(E['sys_d18_sel'], 4), vn(E['sys_d18_eval'], 4), 'Có', 'Hệ thống cuối']],
    source=f'NB23b ({RUNS["23b"]}), bảng final_system_mean_level_mase48.csv.', bold_first={'D18: A (MinT-shrink L0–L3) + B (hộ)'})
figure('final', 'MASE48 theo cấp của D14g, D18 và RB_GBM/MinT-shrink trọn gói, EVAL', D['23b'] / 'figures/G4_final_system_by_level.png', 13.5)
h3('1.5.3. Trung vị và trung bình ở quy mô lớn')
p(f'Đây là phát hiện đặc trưng nhất của đồ án. Mô hình tối ưu sai số tuyệt đối dự báo trung vị có điều kiện, còn mô hình tối ưu sai số bình '
  f'phương dự báo trung bình {C("gneiting")}. Với tải của hộ lệch phải, trung vị thấp hơn trung bình. Sai lệch nhỏ ở từng hộ cộng dồn qua '
  f'{vn(E["n_hh"])} hộ thành một độ lệch hệ thống lớn ({T("bias")}).')
bias_rows = [
    ['Cộng dự báo B của mọi hộ (lựa chọn theo hộ)', pc(mvm.loc['SEL', 'bias_sum_B_vs_actual_pct'] / 100), pc(mvm.loc['EVAL', 'bias_sum_B_vs_actual_pct'] / 100), 'NB23b'],
    ['Chuỗi L0 của A (MinT-shrink)', pc(mvm.loc['SEL', 'bias_A_L0_vs_actual_pct'] / 100, 2), pc(mvm.loc['EVAL', 'bias_A_L0_vs_actual_pct'] / 100, 2), 'NB23b'],
    ['BU của GBM_L4 (trung vị)', '—', pc(-E['bias_bu_med'] / 100), 'NB21'],
    ['BU của GBM_L4_mean (bình phương, không trọng số)', '—', pc(-E['bias_bu_mean'] / 100), 'NB21'],
    ['BU của GBM_L4_kwh (bình phương theo kWh)', pc(-E['bias_bu_kwh_sel'] / 100, 2), pc(-E['bias_bu_kwh'] / 100, 2), 'NB21b'],
    ['Gate V1 ở cấp hộ, h = 1', '—', pc(-E['v1_gate_bias'] / 100), 'NB22']]
table('bias', 'Độ lệch của tổng dự báo so với tổng thật ở L0, (Σŷ − Σy)/Σy', ['Cách tạo tổng', 'SEL', 'EVAL', 'Nguồn'], [8.6, 2.2, 2.2, 2.5],
      bias_rows, source='Âm là dự báo thiếu. Tổng trên mọi nửa giờ có số thực của cửa sổ.')
p(f'Ba bài học rút ra. Thứ nhất, mô hình tốt nhất cho từng hộ (GBM_L4) là mô hình tệ nhất để cộng lên: thiếu {pc(-mvm.loc["EVAL", "bias_sum_B_vs_actual_pct"] / 100)}. '
  f'Thứ hai, đổi sang sai số bình phương chưa đủ. Bản không trọng số dư {pc(-E["bias_bu_mean"] / 100)}, vì vài hộ tải rất nhỏ chi phối hàm mất mát '
  f'sau khi chuẩn hóa; chỉ khi tính sai số bằng kWh (trọng số theo bình phương tải trung bình) thì tổng mới lệch {pc(-E["bias_bu_kwh"] / 100, 2)}. Thứ ba, '
  'hệ thống cuối phải tách hai sản phẩm: chuỗi tổng hợp lấy từ mô hình trung bình đã reconcile, còn dự báo từng hộ giữ mô hình trung vị và '
  'không được cộng. V1 cũng mang cùng hiện tượng: gate V1 tốt nhất ở cấp hộ nhưng tổng của nó có MASE48 L0 '
  f'{vn(E["intra"].loc["V1_gate_BU", 0], 2)}, kém xa SN48.')
h3('1.5.4. Khoảng dự báo')
p(f'Khoảng tĩnh lấy từ SEL mùa thu hẹp dần khi tải mùa đông tăng: coverage 80% của chuỗi tổng hợp chỉ còn '
  f'{vn(min(static_jan), 2)}–{vn(max(static_jan), 2)} vào tháng 01/2014. Khoảng trượt 28 ngày đưa coverage 80% tháng 01/2014 về '
  f'{vn(min(r28_jan), 2)}–{vn(max(r28_jan), 2)} và tháng 02/2014 về {vn(min(r28_feb), 2)}–{vn(max(r28_feb), 2)} ({F("coverage")}). Sai lệch '
  f'coverage 80% trung bình trên các cặp (cấp, tháng) của EVAL giảm từ {vn(err80_static, 3)} xuống {vn(err80_r28, 3)} ({T("calib")}).')
figure('coverage', 'Coverage 80% theo tháng và cấp: khoảng tĩnh từ SEL, khoảng trượt theo cấp và theo chuỗi', D['23b'] / 'figures/G1_coverage_by_month.png', 16.0)
cal_rows = []
for m, name in [('FINAL_static', 'Tĩnh (quantile SEL)'), ('FINAL_r28level', 'Trượt 28 ngày, gộp theo cấp'), ('FINAL', 'Trượt 28 ngày, theo chuỗi (dùng)')]:
    c3 = calib.loc[(m, 'L0-L3')]
    c4 = calib.loc[(m, 'L0-L4')] if (m, 'L0-L4') in calib.index and m != 'FINAL_r28level' else None
    cal_rows.append([name, vn(c3['err80'], 3), vn(c3['err95'], 3), '—' if c4 is None else vn(c4['err80'], 3),
                     vn(isc_v(m, 'EVAL', 0, 'Coverage80'), 3), vn(isc_v(m, 'EVAL', 3, 'Coverage80'), 3), vn(isc_v(m, 'EVAL', 0, 'Winkler80_s48'), 2)])
table('calib', 'Hiệu chỉnh khoảng dự báo trên EVAL', ['Phương pháp', '|cov80 − 0,8| L0–L3', '|cov95 − 0,95| L0–L3', '|cov80 − 0,8| L0–L4',
                                                      'Cov80 L0', 'Cov80 L3', 'Winkler80 L0'], [4.3, 2.0, 2.0, 2.0, 1.7, 1.7, 1.8], cal_rows,
      source=f'NB23b ({RUNS["23b"]}). Phương pháp chính được chốt trước (D18b); hai phương pháp còn lại chỉ để so sánh. Winkler chia s48, thấp hơn là tốt.',
      bold_first={'Trượt 28 ngày, theo chuỗi (dùng)'}, size=9.5)
c95 = [isc_v('FINAL', 'EVAL', lv, 'Coverage95') for lv in range(5)]
p(f'Khoảng trượt vẫn còn hai giới hạn. Coverage 95% đạt {vn(min(c95), 3)}–{vn(max(c95), 3)}, hơi dưới danh định. Bản gộp theo cấp có sai lệch nhỏ hơn '
  'bản theo chuỗi một chút; bản theo chuỗi vẫn được giữ vì đã chốt trước khi chạy. Khoảng được tính riêng cho từng chuỗi nên không coherent giữa các '
  f'cấp. {F("week")} minh họa khoảng 80% ở L0 trong một tuần tháng 02/2014.')
figure('week', 'Chuỗi L0 tuần 10–16/02/2014: số thực, dự báo A và khoảng 80% tĩnh và trượt', D['23b'] / 'figures/G3_l0_week_bands.png', 15.5)
h3('1.5.5. Dự báo intraday và thành phần V1')
idt = E['intra']
p(f'Ở nhánh intraday, GBM_ID_agg có MASE48 {vn(idt.loc["GBM_ID_agg", 0], 3)} ở L0, còn GBM_ID có {vn(idt.loc["GBM_ID", 4], 3)} ở cấp hộ, gộp các bước h = 1..4. '
  f'Persistence (lặp nửa giờ vừa qua) tốt ở cấp hộ nhưng rất kém ở chuỗi tổng hợp (L0: {vn(idt.loc["Persistence", 0], 2)}), vì chuỗi tổng hợp thay đổi '
  'trơn theo chu kỳ ngày.')
p(f'NB22 đưa V1 vào cùng khung chấm. Cả 14 phương pháp của V1 được tái tạo trên {vn(E["v1_rows"])} cửa sổ TEST với sai lệch MAE và RMSE tối đa '
  f'{sci(E["v1_rep_maxdiff"])}, và {pc(E["v1_match_share"], 0)} khóa của V1 khớp đúng nhãn thời gian của V2. Theo D13(c), V1 chỉ có dự báo trên EVAL nên '
  f'không vào bước chọn mô hình; nó chỉ là đối chứng. Trên tập khóa chung ở cấp hộ, h = 1, gate V1 có MASE48 {vn(E["l4h1"].loc["V1_gate", "MASE48_mean"], 3)}, '
  f'thấp nhất trong các mô hình, và tốt hơn GBM_ID ở {vn(E["v1_vs_gbmid"]["better"])}/{vn(E["v1_vs_gbmid"]["better"] + E["v1_vs_gbmid"]["worse"])} hộ ({T("intra")}). '
  'Kiến trúc và bảng kết quả đầy đủ của V1 nằm ở Phụ lục C.')
intra_rows = []
for key, name in [('Persistence', 'Persistence'), ('SN48', 'SN48'), ('GBM_ID_agg', 'GBM_ID_agg'), ('GBM_ID_kwh_BU', 'GBM_ID_kwh_BU'), ('GBM_ID', 'GBM_ID (hộ)'),
                  ('V1_gate', 'Gate V1 (chỉ h = 1)'), ('V1_gate_BU', 'Tổng của gate V1 (chỉ h = 1)')]:
    intra_rows.append([name] + [('—' if pd.isna(idt.loc[key, lv]) else vn(idt.loc[key, lv], 3)) for lv in range(5)])
table('intra', 'MASE48 intraday theo cấp trên EVAL', ['Mô hình', 'L0', 'L1', 'L2', 'L3', 'L4'], [5.0, 2.1, 2.1, 2.1, 2.1, 2.1], intra_rows,
      source=f'NB23 và NB22 ({RUNS["22"]}). Các dòng V1 chỉ gồm bước h = 1; các dòng khác gộp h = 1..4.', size=9.5)
h3('1.5.6. Sai số theo cỡ tổng hợp (H1)')
p(f'NB24 lấy {vn(E["n_groups"])} nhóm hộ ngẫu nhiên, 50 nhóm cho mỗi cỡ N trong 19 cỡ từ 1 đến 4.000, cộng tải bằng phép nhân ma trận thưa '
  f'trong Spark, rồi chấm SN48 và GBM_L4_kwh_BU. Đường cong CV(W) được fit trên thang log, bootstrap 1.000 lần phân tầng theo N {C("sevlian")}:')
equation('CV(W)=√(α_0/W^p +α_1 )', '1.6')
p(f'Giả thuyết H1 được ủng hộ ({T("h1")}, {F("curve")}). Với GBM trên EVAL, p = {vn(h1["p"], 3)} (95%: {vn(h1["p_lo"], 3)}–{vn(h1["p_hi"], 3)}) '
  f'nhỏ hơn 1, nghĩa là sai số của các hộ không độc lập mà có thành phần chung; sàn √α₁ = {pc(h1["sqrt_a1"], 2)} '
  f'({pc(h1["sqrt_a1_lo"], 2)}–{pc(h1["sqrt_a1_hi"], 2)}) lớn hơn 0. Khi tải nhóm vượt mức tới hạn W* ≈ {vn(h1["W_star_kwh_per_h"])} kWh/h, tương đương khoảng '
  f'{vn(h1["W_star_households"])} hộ, thêm hộ hầu như không còn giảm sai số tương đối. SN48 có sàn {pc(fit_s["sqrt_a1"], 2)}, gần gấp đôi GBM.')
table('h1', 'Tham số đường cong sai số theo cỡ tổng hợp, CV(RMSE), EVAL', ['Mô hình', 'p (95%)', '√α₁ (95%)', 'W* (kWh/h)', 'W* (hộ, 95%)'],
      [3.4, 3.2, 3.2, 2.5, 3.2], [
    ['SN48', f'{vn(fit_s["p"], 3)} ({vn(fit_s["p_lo"], 3)}–{vn(fit_s["p_hi"], 3)})', f'{pc(fit_s["sqrt_a1"], 2)} ({pc(fit_s["sqrt_a1_lo"], 2)}–{pc(fit_s["sqrt_a1_hi"], 2)})',
     vn(fit_s['W_star_kwh_per_h']), f'{vn(fit_s["W_star_households"])} ({vn(fit_s["households_lo"])}–{vn(fit_s["households_hi"])})'],
    ['GBM_L4_kwh_BU', f'{vn(fit_g["p"], 3)} ({vn(fit_g["p_lo"], 3)}–{vn(fit_g["p_hi"], 3)})', f'{pc(fit_g["sqrt_a1"], 2)} ({pc(fit_g["sqrt_a1_lo"], 2)}–{pc(fit_g["sqrt_a1_hi"], 2)})',
     vn(fit_g['W_star_kwh_per_h']), f'{vn(fit_g["W_star_households"])} ({vn(fit_g["households_lo"])}–{vn(fit_g["households_hi"])})']],
    source=f'NB24 ({RUNS["24"]}); {vn(E["n_groups"])} nhóm, bootstrap B = 1.000. H1: cận trên của p < 1 và cận dưới của √α₁ > 0.', size=9.5)
figure('curve', 'CV(RMSE) day-ahead theo tải trung bình của nhóm: nhóm ngẫu nhiên, đường fit và các chuỗi của phân cấp', D['24'] / 'figures/G1_aggregation_curve.png', 15.5)
byN = []
for N in (1, 5, 10, 50, 100, 500, 1000, 4000):
    byN.append([vn(N), vn(cbn_g.loc[N, 'W_median'], 2), pc(cbn_s.loc[N, 'cv_median']), pc(cbn_g.loc[N, 'cv_median']),
                pc(cbn_g.loc[N, 'nmae_median']), pc(skn.loc[N, 'median'])])
table('byN', 'Sai số theo số hộ trong nhóm (median của 50 nhóm), EVAL', ['N hộ', 'W (kWh/h)', 'CV SN48', 'CV GBM', 'nMAE GBM', 'GBM tốt hơn SN48'],
      [2.0, 2.4, 2.4, 2.4, 2.6, 3.7], byN, source='NB24, curve_by_N.csv và skill_by_N.csv; mức giảm tính theo MAE.', size=9.5)
p(f'Hai hệ quả thực tế. Ở N = 5, ngưỡng công bố của dashboard, CV(RMSE) của GBM là {pc(cbn_g.loc[5, "cv_median"])}, so với {pc(cbn_g.loc[1, "cv_median"])} '
  f'ở một hộ và {pc(cbn_g.loc[50, "cv_median"])} ở một feeder 50 hộ. Lợi thế của GBM so với SN48 tăng theo cỡ nhóm, từ {pc(skn.loc[1, "median"])} ở một hộ '
  f'lên {pc(skn.loc[4000, "median"])} ở 4.000 hộ: mô hình học được thành phần chung mà baseline không có. Các pseudo-feeder thật của phân cấp nằm trong dải '
  f'5–95% của nhóm ngẫu nhiên cùng cỡ ở {pc(E["rob"].loc["GBM_L4_kwh_BU", "inside_share"], 0)} trường hợp, nên đường cong mô tả đúng cả các nhóm có cấu trúc.')
h3('1.5.7. Thông lượng và khả năng mở rộng')
p(f'NB25 đo thời gian phát hành "ngày mai" (J6): một origin, toàn bộ {vn(E["n_series"])} chuỗi, năm bước gồm tạo đặc trưng, chấm GBM bằng mô hình '
  f'đã lưu, baseline, BU và lắp hệ thống, rồi reconcile. Lượt tham chiếu tái tạo đúng dự báo đã lưu của NB23. Mỗi cấu hình chạy trong một tiến trình '
  f'riêng, bỏ lần khởi động, lặp 5–10 lần {C("hoefler")}. {T("j6")} và {F("scaling")} trình bày kết quả.')
j6rows = []
for job, name in [('J6', 'J6: dự báo ngày mai, mọi chuỗi'), ('J2', 'J2: fit AutoETS, 100 chuỗi')]:
    s = strong[strong['job'] == job].set_index('k')
    for k in (1, 2, 4):
        b = bench.loc[f'{job}_k{k}_p8']
        kf = s.loc[k, 'karp_flatt_physical']
        j6rows.append([f'{name}, local[{k}]', vn(b['median_s'], 1), f'{int(b["reps"])}', vn(b['forecasts_per_s']),
                       vn(s.loc[k, 'speedup'], 2) + '×', '—' if pd.isna(kf) else vn(kf, 2)])
table('j6', 'Thời gian và mức tăng tốc của các tác vụ dự báo', ['Tác vụ, cấu hình', 'Median (s)', 'Lần lặp', 'Dự báo/giây', 'Tăng tốc', 'Karp–Flatt'],
      [6.2, 2.0, 1.6, 2.2, 1.8, 1.9], j6rows,
      source=f'NB25 ({RUNS["25"]}); {E["env25"]["cpu_model"]}, 2 lõi vật lý. Karp–Flatt tính với p = min(k, 2).', size=9.5)
p(f'J6 mất {vn(j6[4]["median_s"], 0)} giây trên local[4], tức {vn(n_fc_day)} dự báo trong chưa tới một phút, so với mục tiêu thiết kế 60 phút. '
  f'Tăng tốc của J6 dừng ở {vn(j6s.loc[4, "speedup"], 2)} lần; hệ số Karp–Flatt {vn(j6s.loc[2, "karp_flatt_physical"], 2)} không đổi giữa 2 và 4 lõi logic '
  f'{C("karpflatt")}, nghĩa là khoảng một phần ba công việc thực sự tuần tự, chủ yếu ở reconcile theo origin và các bước ngắn. J2, việc fit mô hình theo '
  f'từng chuỗi, tăng tốc {vn(j2s.loc[2, "speedup"], 2)} lần ở 2 lõi rồi dừng: tác vụ nặng về tính toán không lợi từ siêu phân luồng. Spark local[1] chỉ '
  f'chậm hơn vòng lặp pandas thuần {pc(E["j2_overhead"] / 100)}.')
equation('e=(1/S-1/p)/(1-1/p) ,   S=T(1)/T(p)', '1.7')
b4 = bench.loc['J6_k4_p8']
p(f'Theo bước, J6 trên local[4] gồm tạo đặc trưng {vn(b4["median_S1_features"], 1)} s, chấm GBM {vn(b4["median_S2_gbm_score"], 1)} s, baseline '
  f'{vn(b4["median_S3_baselines"], 1)} s, BU và lắp hệ thống {vn(b4["median_S4_bu_assemble"], 1)} s, reconcile {vn(b4["median_S5_reconcile"], 1)} s. Reconcile là bước '
  f'lớn nhất vì phải ước lượng hiệp phương sai từ 28 origin trước. Số partition shuffle từ 4 đến 16 cho kết quả gần như nhau '
  f'({vn(bench.loc["J6_k4_p4", "median_s"], 1)}–{vn(bench.loc["J6_k4_p16", "median_s"], 1)} s); 32 partition chậm hơn {pc(bench.loc["J6_k4_p32", "median_s"] / b4["median_s"] - 1, 0)} '
  f'vì chi phí điều phối nhiều tác vụ nhỏ. Với 10 lần lặp, khoảng tin cậy theo hạng của median trùng với min–max, nên chỉ {E["ci5_points"]}/16 điểm đo có '
  'khoảng trong ±5%; median vẫn ổn định giữa các lần chạy.')
figure('scaling', 'Strong scaling của J6 và J2 với đường Amdahl trên số lõi vật lý', D['25'] / 'correction/G1_strong_scaling_corrected.png', 13.5)
p(f'Phép size-up cho pipeline hộ có dạng T = {vn(sizeup["a_fixed_s"], 1)} s + {vn(1000 * sizeup["b_s_per_household"], 2)} s cho mỗi 1.000 hộ, '
  f'R² = {vn(sizeup["r2"], 3)}. Ở cỡ dữ liệu này phần cố định chiếm phần lớn thời gian. Ngoại suy tuyến tính cho 1 triệu hộ trên cùng máy là khoảng '
  f'{vn(ext_1m, 0)} phút; đây chỉ là ước lượng bậc độ lớn, xa hơn 200 lần cỡ đã đo. NB25 và NB25b chạy trên hai loại CPU khác nhau của Kaggle '
  f'({E["env25"]["cpu_model"].replace("(R)", "")} và {E["env25b"]["cpu_model"]}), nên không so trực tiếp thời gian tuyệt đối giữa hai notebook.')
h3('1.5.8. Sản phẩm phục vụ')
p(f'{T("serve")} tóm tắt các kiểm tra của tầng phục vụ. Bản trích được kiểm bằng chính hàm chặn riêng tư của app, kể cả trên hai bản sao cố tình cài lỗi. '
  f'DuckDB tính lại sai số của hệ thống cuối từ bản trích, khớp NB23b đến {sci(E["serve_recompute"]["max_rel_sae"])}. Luồng streaming dừng sau 4 ngày rồi '
  'chạy tiếp trên cùng checkpoint; mỗi ngày vẫn được chấm đúng một lần và khớp kết quả batch.')
table('serve', 'Kết quả kiểm tra tầng phục vụ', ['Hạng mục', 'Kết quả'], [5.5, 10.0], [
    ['Bản trích serve/', f'{vn(E["serve_mb"], 1)} MB; {E["serve_public"]} chuỗi L0–L3 có ≥ 5 hộ; không có chuỗi L4 hay nhóm ngẫu nhiên'],
    ['Hàm chặn riêng tư', 'Chặn đúng bản sao có một dòng L4 và bản sao có một nút 3 hộ'],
    ['Tái tính sai số', f'{vn(E["serve_recompute"]["series_origins"])} cặp chuỗi × ngày khớp NB23b, sai lệch tương đối {sci(E["serve_recompute"]["max_rel_sae"])}'],
    ['Dashboard', f'{E["n_pages"]} trang chạy không lỗi; tải lần đầu ≤ {vn(E["page_cold_max"], 1)} s, các lần sau ≤ {vn(E["page_warm_max"], 2)} s'],
    ['Cảnh báo đỉnh feeder', f'{vn(E["alert"]["flag"], 1)}% feeder-ngày bị cảnh báo; precision {vn(E["alert"]["precision"], 2)} so với tỷ lệ nền '
                             f'{vn(E["alert"]["event"] / 100, 2)}; recall {vn(E["alert"]["recall"], 2)}'],
    ['API FastAPI', f'p50 {vn(api["p50_ms"], 1)} ms, p95 {vn(api["p95_ms"], 1)} ms trên {int(api["requests"])} request; L4 trả 403/404'],
    ['Structured Streaming', f'{E["stream_once"]["days"]} ngày, {E["stream_once"]["rows"]} cặp chuỗi × ngày, {E["stream_once"]["duplicates"]} trùng; '
                             f'khớp batch {sci(E["stream_match"]["max_rel_sae"])}; {vn(E["stream_alerts"]["stream"])} lần vượt P90 bằng số đếm batch']],
    source=f'NB26 ({RUNS["26"]}, {E["n_checks26"]} kiểm tra) và NB27 ({RUNS["27"]}, {E["n_checks27"]} kiểm tra).', size=9.5)
p('Dashboard có tám trang chia ba nhóm. Nhóm vận hành gồm Tổng quan (dự báo ngày mai của toàn hệ thống, sai số 7 ngày), Drill-down (đi từ L0 xuống từng '
  'feeder, so các phương án), Cảnh báo (feeder có nguy cơ đỉnh cao) và Heatmap (tải thực, sai số hoặc lần vượt P90 trên lưới 48 khe × ngày). Nhóm đánh giá gồm Giám sát (bảng xếp hạng '
  'theo cấp, coverage theo tháng, cờ R4) và Quy mô (đường cong H1). Nhóm hệ thống gồm Throughput (kết quả NB25) và Lineage (nguồn dữ liệu, quy tắc '
  'riêng tư, tag protocol, các run nguồn và hash manifest). Ở chế độ vận hành, app chỉ hiện dữ liệu đã biết lúc phát hành; chế độ đánh giá mới hiện số thực của ngày được dự báo.')
p('API có ba endpoint: /health, /series và /forecast; truy vấn chuỗi L4 trả 403, chuỗi không công khai trả 404. Luồng streaming dùng nguồn tệp của Spark, '
  'mỗi ngày một tệp Parquet, đọc từng tệp một (maxFilesPerTrigger = 1) với trigger availableNow. Mỗi micro-batch được chấm trong foreachBatch và ghi ba '
  'bảng: sai số theo chuỗi và ngày, các nửa giờ vượt P90, và nMAE trượt 7 ngày. Checkpoint cho phép dừng rồi chạy tiếp mà không đọc lại tệp đã xử lý.')
p(f'Quy tắc cảnh báo đỉnh ban đầu so P90 của ngày mai với quantile của mọi nửa giờ trong 28 ngày và cảnh báo {vn(E["alert"]["old_flag"], 1)}% '
  'feeder-ngày, tức không mang thông tin. Quy tắc đã sửa so với 28 đỉnh ngày gần nhất của chính feeder; sửa đổi này chỉ ảnh hưởng app và được ghi '
  'vào protocol.')
h3('1.5.9. Phạm vi và hiệu lực')
p(f'Mọi hạn chế sửa được đã được sửa trong V2. Các hạn chế còn lại được đo, khoanh phạm vi và liệt kê ở {T("limits")}, kèm ảnh hưởng tới kết luận.')
table('limits', 'Phạm vi và hiệu lực của kết luận', ['Hạn chế', 'Đã làm gì để giảm', 'Ảnh hưởng đến kết luận'], [4.6, 5.6, 5.3], [
    ['Dữ liệu dừng ở 02/2014; một số quyết định có sau khi đã thấy EVAL (D10, D12, D18, bổ sung D17)',
     'Quy tắc đăng ký trước; mọi quyết định sau EVAL được ghi rõ; D18 được ủng hộ riêng trên SEL',
     'Thứ hạng của hệ thống vững; giá trị tuyệt đối trên EVAL của D18 có thể hơi lạc quan'],
    ['Mô phỏng vận hành trên dữ liệu lịch sử', 'Phát lại theo ngày bằng Structured Streaming, kiểm đúng một lần', 'Chưa đo độ trễ dữ liệu thật hay lỗi công tơ trực tuyến'],
    ['Một thành phố, một giai đoạn thử nghiệm biểu giá', 'Báo cáo theo cấp và theo biểu giá', 'Khả năng khái quát sang lưới khác cần kiểm chứng'],
    ['Pseudo-feeder không phải feeder thật', 'Ghi rõ là proxy; so với nhóm ngẫu nhiên cùng cỡ', 'Kết luận ở L3 là về nhóm khoảng 50 hộ, không về hạ tầng thật'],
    [f'Panel {vn(E["n_hh"])} hộ < 4.500 mục tiêu; ngày 19/01/2014 bị che', 'Bậc dự phòng đăng ký trước; báo cáo thay vì nới quy tắc', 'EVAL có 118 origin được chấm'],
    ['Spark đo trên một máy, 2 lõi vật lý; hai CPU khác nhau', 'Lặp, median, Karp–Flatt theo lõi vật lý; job ETL chạy được trên cụm', 'Ngoại suy 1 triệu hộ chỉ là bậc độ lớn'],
    ['Coverage 95% còn 0,93–0,94; khoảng không coherent', 'Khoảng trượt theo chuỗi; báo cáo theo tháng', 'Khoảng 95% hơi hẹp ở mùa đông'],
    ['Chưa dùng thời tiết và tín hiệu giá động', 'Đã kiểm dữ liệu thời tiết ở NB17', 'Còn dư địa cải thiện ở ngày thời tiết bất thường'],
    [f'Quy ước giờ của CSV nguồn {C("tindemans")}', 'Quy tắc quyết định đăng ký (D3), báo cả hai kết quả', 'Không đổi kết quả day-ahead theo ngày'],
    ['V1 chỉ có dự báo trên EVAL', 'V1 là đối chứng, không vào bước chọn (D13c)', 'Kết luận về gate V1 chỉ có bằng chứng trên EVAL']],
    size=9.0)

h2('1.6. Kết luận')
p(f'Về dữ liệu lớn, Spark xử lý trọn {vn(led["raw_rows"])} bản ghi thành {vn(E["n_rows_series"])} dòng của {vn(E["n_series"])} chuỗi phân cấp trong '
  f'{vn(etl_min[4], 1)} phút trên local[4], tăng tốc {vn(sp[("etl_s", 4)], 2)} lần so với một lõi, và tái tạo đúng dữ liệu ở cả {E["etl_runs"]} lần đo. '
  f'Dự báo "ngày mai" cho mọi chuỗi mất {vn(j6[4]["median_s"], 0)} giây.')
p(f'Về dự báo, GBM toàn cục vượt baseline mùa vụ ở mọi cấp (H2: {vn(H2["a_better"])}/{vn(H2["series"])} hộ). Reconcile MinT cải thiện pseudo-feeder (H3: '
  f'{int(H3["a_better"])}/{int(H3["series"])}). Sai số giảm theo cỡ tổng hợp với p = {vn(h1["p"], 2)} và chạm sàn {pc(h1["sqrt_a1"], 1)} quanh '
  f'{vn(h1["W_star_households"])} hộ (H1). Hệ thống cuối hai sản phẩm đạt MASE48 trung bình {vn(E["sys_d18_eval"], 3)} trên EVAL, giảm sai số so với SN48 từ '
  f'{pc(red[4], 0)} ở hộ tới {pc(red[0], 0)} ở tổng hệ thống, và khoảng dự báo trượt giữ coverage 80% quanh danh định suốt mùa đông.')
p('Bài học chính là trung vị và trung bình không thay thế nhau ở quy mô lớn: mô hình tốt nhất cho từng hộ cộng lại thiếu khoảng 15% tổng. '
  'Hướng tiếp theo gồm chạy ETL trên cụm nhiều nút bằng job đã chuẩn bị, thêm thời tiết và tín hiệu giá động, reconcile cả khoảng dự báo, '
  'và kiểm chứng trên dữ liệu công tơ của khu vực khác.')

# ============================================================================= team-work captions (kept)
anchor = orig[333]
for i in range(313, 333):
    d.element.body.remove(orig[i])


def renum_caption(i, title):
    label = caption_label('main')
    TABLES.append(f'{label} {title}')
    replace(i, f'{label} {title}')


renum_caption(304, 'Phân công nhiệm vụ và tỷ lệ đóng góp của nhóm')
renum_caption(308, 'Sổ làm việc nhóm')

# ============================================================================= appendices
anchor = orig[343]
for i in range(334, 343):
    d.element.body.remove(orig[i])
h2('Phụ lục A. Nguồn số liệu và khả năng tái lập')
p('Mọi bảng số trong báo cáo được sinh tự động từ các tệp bằng chứng bằng build_report_v2.py, không gõ tay. Mỗi lượt chạy có checks.csv, '
  f'summary.json, bảng CSV, hình và manifest SHA-256 của kho đầu ra. {T("index")} liệt kê các lượt chạy; chỉ mục đầy đủ nằm ở V2_EVIDENCE_INDEX.md.')
idx = E['index']
idx_rows = []
for _, r in idx.iterrows():
    nb = str(r['notebook']).replace('.ipynb', '').replace('_cpu', '')
    idx_rows.append([nb, r['run_id'].replace('V2_', ''), f"{r['PASS']}/{r['FAIL']}/{r['SKIP']}", r['status'], 'Có' if isinstance(r['correction'], str) and r['correction'] else ''])
table('index', 'Các lượt chạy V2: số kiểm tra đạt/không đạt/bỏ qua và trạng thái', ['Notebook', 'Run', 'PASS/FAIL/SKIP', 'Trạng thái', 'Hiệu chỉnh'],
      [5.4, 4.8, 2.1, 1.8, 1.4], idx_rows, series='A',
      source=f'V2_EVIDENCE_INDEX.csv. Tổng {E["n_runs"]} lượt, {vn(E["n_pass"])} đạt; {E["n_fail"]} FAIL và {E["n_skip"]} SKIP đều đã được giải thích '
             '(panel dưới mục tiêu D1, tệp ngày lễ D4, run NB18 đầu bị thay theo D6, SKIP do store cũ ở NB22).', size=8.5)
p('Ba lượt chạy có tệp CORRECTION.md: NB22 (một dòng của kiểm định dấu), NB23 (các dòng SEL_* bị nhóm theo run nguồn) và NB25 (đường Amdahl tính '
  'theo lõi logic). Mỗi tệp nêu lỗi, phạm vi ảnh hưởng, script tính lại từ chính bằng chứng của lượt chạy và sửa đổi tương ứng ở builder. Báo cáo '
  f'này dùng giá trị đã hiệu chỉnh. {T("dev")} tóm tắt các điều chỉnh đã đăng ký trong protocol.')
dev_rows = []
DEV_VI = {'D1': 'Panel theo bậc dự phòng F1', 'D2': 'Mặt nạ ngày 19/01/2014', 'D3': 'Quy tắc quyết định quy ước giờ (sửa sau run đầu)',
          'D4': 'Lịch ngày lễ theo gói holidays', 'D5': 'Cỡ phân cấp thực tế', 'D6': 'Mẫu số s48 của chuỗi tổng hợp', 'D7': 'Hộ có s48 = 0',
          'D8': 'Quy tắc của harness NB19', 'D9': 'Quy tắc mô hình local NB20', 'D10': 'Đặc tả AutoETS (sửa sau run đầu)', 'D11': 'GBM toàn cục NB21',
          'D12': 'GBM theo kWh và intraday NB21b', 'D13': 'Thành phần V1 trong khung V2 (NB22)', 'D14': 'Chọn mô hình, reconcile, kiểm định (NB23)',
          'D15': 'Đường cong tổng hợp H1 (NB24)', 'D16': 'Thông lượng và scaling (NB25)', 'D17': 'Phục vụ NB26/NB27 và quy tắc cảnh báo',
          'D18': 'Hệ thống cuối hai sản phẩm, khoảng trượt (NB23b)', 'D19': 'Thông lượng ETL đầu-cuối (NB25b)'}
AFTER = {'D3': 'Sau run đầu', 'D10': 'Sau run đầu', 'D12': 'Trước NB21b; lỗi phát hiện sau EVAL của NB21', 'D17': 'Trước khi chạy; bổ sung (d) sau EVAL',
         'D18': 'Sau EVAL của NB23 (công bố)'}
for dv in E['deviations']:
    date = dv.get('date', '')
    date = '/'.join(reversed(date.split('-'))) if date else '—'
    dev_rows.append([dv['id'], DEV_VI.get(dv['id'], ''), date, AFTER.get(dv['id'], 'Trước khi chấm')])
table('dev', 'Các điều chỉnh đã đăng ký trong protocol V2', ['Mã', 'Nội dung', 'Ngày', 'Thời điểm'], [1.4, 8.6, 2.5, 3.0], dev_rows, series='A',
      source='protocol_v2.json và PROTOCOL_V2.md; nội dung chi tiết từng mục ghi trong protocol.', size=9.0)
h2('Phụ lục B. Hướng dẫn tái lập')
p('Tệp REPRODUCE_V2.md hướng dẫn chạy lại theo thứ tự: NB01 (CSV → Silver), NB17 (panel), NB18 (phân cấp), NB19 (harness và baseline), NB20 (local), '
  'NB21 và NB21b (GBM), NB22 (V1), NB23 (chọn, reconcile, kiểm định), NB23b (hệ thống cuối), NB24 (đường cong), NB25 và NB25b (thông lượng), NB26 '
  '(bản trích và dashboard), NB27 (API và streaming). Mỗi notebook được sinh từ một tệp build_*.py, tự tìm đầu vào theo hash manifest, kiểm hash '
  'từng tệp và chỉ chạy khi lượt nguồn đạt mọi kiểm tra chặn.')
p(f'Môi trường là Kaggle CPU với 4 lõi logic, 2 lõi vật lý, khoảng 32 GB RAM, Python {E["env25"]["python"].split()[0]}, PySpark {E["env25"]["pyspark"]}, '
  f'XGBoost {E["env25"]["xgboost"]}, statsforecast {E["env25"]["statsforecast"]}. Các seed được cố định trong cấu hình của từng notebook. Job ETL của '
  'NB25b (dataproc/nb25b_etl_job.py) tự chứa và chạy được trên cụm Spark với đường dẫn gs://.')
h2('Phụ lục C. Phiên bản V1: phối hợp thích nghi LSTM–LightGBM')
p(f'V1 dự báo điện năng của từng công tơ cho nửa giờ kế tiếp. Ba mô hình thành phần là LightGBM trên đặc trưng lịch sử, LSTM gốc và LSTM attention '
  f'{C("lightgbm", "lstm")}. Tầng phối hợp học trọng số theo bối cảnh tải và một số hạng hiệu chỉnh ({F("v1arch")}) {C("wang2023")}. Trên '
  f'{vn(E["v1_rows"])} cửa sổ TEST 11/2013–02/2014, V1 đạt MAE thấp nhất trong 14 phương pháp ({T("v1")}). Trong V2, NB22 tái tạo toàn bộ bảng này '
  f'đến sai lệch {sci(E["v1_rep_maxdiff"])} và dùng gate V1 làm đối chứng intraday ở cấp hộ (mục 1.5.5).')
figure('v1arch', 'Kiến trúc V1: phối hợp thích nghi LSTM–LightGBM', element=KEEP['fig_v1'], series='C')
kept_table('v1', 'MAE và RMSE của 14 phương pháp V1 trên cùng tập kiểm tra', KEEP['tab_v1'], series='C',
           source=f'NB10 (V1), tái tạo ở NB22 ({RUNS["22"]}), bảng v1_reproduction.csv.')

renum_caption(345, 'Thang tự đánh giá theo mẫu IUH')

# ============================================================================= lists, tokens, references
replace(65, '\n'.join(FIGS))
replace(67, '\n'.join(TABLES))
ref_order = []


def numbered(m):
    kind, keys = m.group(1), m.group(2)
    if kind == 'ref':
        nums = []
        for k in keys.split(','):
            assert k in REFS, k
            if k not in ref_order:
                ref_order.append(k)
            nums.append(ref_order.index(k) + 1)
        return '[' + ', '.join(str(n) for n in sorted(nums)) + ']'
    label = LABEL[(kind, keys)]
    return ('Bảng ' if kind == 'tab' else 'Hình ') + label


TOKEN = re.compile(r'\[\[(ref|tab|fig):([^\]]+)\]\]')
for node in d.element.body.iter(qn('w:t')):
    if node.text and '[[' in node.text:
        node.text = TOKEN.sub(numbered, node.text)
leftover = [n.text for n in d.element.body.iter(qn('w:t')) if n.text and '[[' in n.text]
assert not leftover, leftover[:3]
anchor = orig[333]
for i, k in enumerate(ref_order, start=1):
    p(f'[{i}] {REFS[k]}')
unused = sorted(set(REFS) - set(ref_order))

props = d.core_properties
props.title = 'Dự báo tiêu thụ điện năng ở quy mô lớn — V2'
props.subject = 'Đồ án cuối kỳ môn Giới thiệu về Dữ liệu lớn'
props.keywords = 'London, Spark, XGBoost, hierarchical forecasting, MinT, aggregation curve'
props.comments = f'Sinh tự động bởi build_report_v2.py từ bằng chứng V2; nền {BASE.name} sha256 {BASE_SHA[:12]}.'
import shutil, subprocess, sys
FINISH = HERE / 'report_v2_word_finish.ps1'
word = sys.platform == 'win32' and shutil.which('powershell') is not None
if not word:          # without Word, ask Word to refresh the TOC and fields when the file is first opened
    settings = d.settings.element
    fld = settings.find(qn('w:updateFields'))
    if fld is None:
        fld = OxmlElement('w:updateFields')
        settings.append(fld)
    fld.set(qn('w:val'), 'true')
d.save(OUT)
words = sum(len(pp.text.split()) for pp in Document(OUT).paragraphs)
print(OUT, '| tables', len(TABLES), '| figures', len(FIGS), '| refs', len(ref_order), '| unused refs', unused, '| words (paragraphs)', words)
if word:
    r = subprocess.run(['powershell', '-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', str(FINISH), '-docx', str(OUT),
                        '-pdf', str(OUT.with_suffix('.pdf'))], capture_output=True, text=True)
    print('Word finishing:', (r.stdout.strip() or r.stderr.strip()[-600:]))
