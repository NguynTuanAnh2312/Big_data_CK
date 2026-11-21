"""Design system of the V2 dashboard: colour tokens per mode, number formatting, figure chrome and the page furniture every
view shares (header, source line, table view with CSV download, shared origin filter, verdict badges).

Colours are the validated reference palette (dataviz skill): categorical slots 1-5 pass the adjacent CVD / normal-vision
gates in light and dark, slots 1-3 also pass all-pairs; light slots 3-5 sit below 3:1 on the light surface, so every chart
ships a table view (table_view) and direct labels where it has more than one series. Entities keep their colour across
pages: the final system is always slot 1, D14g slot 2, the GBM base slot 3, BU slot 5; baselines are the muted grey.
"""
import os
import re
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import lib

_LOADED_MTIME = os.path.getmtime(__file__)   # streamlit_app.py reloads this module when the file is newer

FONT = '"Be Vietnam Pro", system-ui, -apple-system, "Segoe UI", Roboto, sans-serif'   # served from static/fonts (OFL)
LIGHT = dict(mode='light', series=['#2a78d6', '#eb6834', '#1baf7a', '#eda100', '#e87ba4', '#008300', '#6250d6', '#e34948'],
             ink='#0b0b0b', ink2='#52514e', muted='#898781', grid='#e1e0d9', axis='#c3c2b7', surface='#fcfcfb', plane='#f9f9f7',
             neutral='#f0efec', good='#0ca30c', warning='#fab219', serious='#ec835a', critical='#d03b3b', good_text='#006300',
             seq=['#cde2fb', '#b7d3f6', '#9ec5f4', '#86b6ef', '#6da7ec', '#5598e7', '#3987e5', '#2a78d6', '#256abf', '#1c5cab',
                  '#184f95', '#104281', '#0d366b'],
             red='#e34948')
DARK = dict(mode='dark', series=['#3987e5', '#d95926', '#199e70', '#c98500', '#d55181', '#0ca30c', '#9085e9', '#e66767'],
            ink='#f0efec', ink2='#c3c2b7', muted='#898781', grid='#2c2c2a', axis='#383835', surface='#1a1a19', plane='#0d0d0d',
            neutral='#383835', good='#0ca30c', warning='#fab219', serious='#ec835a', critical='#d03b3b', good_text='#0ca30c',
            seq=['#0d366b', '#104281', '#184f95', '#1c5cab', '#256abf', '#2a78d6', '#3987e5', '#5598e7', '#6da7ec', '#86b6ef',
                 '#9ec5f4', '#b7d3f6', '#cde2fb'],
            red='#e66767')

# ---------------------------------------------------------------- public vocabulary
# The dashboard speaks to readers who have not seen the notebooks: no internal codes (notebook numbers, decision ids, model
# codes, window names) on the pages. Every code keeps one plain name here; the "Minh bạch và tái lập" page maps the plain
# names back to the codes used in the report and notebooks.
EVAL_SPAN = '01/11/2013 – 27/02/2014'
SEL_SPAN = '01/09 – 31/10/2013'
PERIOD = {'EVAL': 'Giai đoạn đánh giá', 'SEL': 'Giai đoạn chọn mô hình'}
HORIZON = {'dayahead': 'Ngày tới', 'intraday': 'Trong ngày'}
LEVEL_NAMES = {0: 'Toàn hệ thống', 1: 'Biểu giá', 2: 'Nhóm dân cư', 3: 'Lộ', 4: 'Hộ'}
LEVEL_SHORT = LEVEL_NAMES   # axis ticks and labels use the same plain names
LEVEL_ABOUT = {0: 'tổng của 4.367 hộ', 1: 'giá cố định và giá theo giờ', 2: 'biểu giá × nhóm dân cư ACORN, 8 nhóm',
               3: '89 lộ, mỗi lộ khoảng 50 hộ', 4: '4.367 hộ, không công bố'}
TARIFF = {'Std': 'Giá cố định', 'ToU': 'Giá theo giờ'}
ACORN = {'Affluent': 'Khá giả', 'Comfortable': 'Ổn định', 'Adversity': 'Khó khăn', 'Other-U': 'Chưa phân loại'}
VARIANT_SLOT = {'final': 0, 'd14g': 1, 'rbgbm': 2, 'bu': 4}
VARIANT_SHORT = {'final': 'Mô hình đề xuất', 'd14g': 'Chọn mô hình theo chuỗi', 'rbgbm': 'GBM chưa điều hòa', 'bu': 'Cộng từ hộ lên',
                 'sn48': 'Lặp lại hôm qua'}
MODEL_NAMES = {'GBM_L4_kwh_BU': 'GBM cấp hộ, cộng lên', 'GBM_agg': 'GBM cấp tổng hợp', 'GBM_L4': 'GBM cấp hộ (trung vị)',
               'GBM_L4_kwh': 'GBM cấp hộ (kỳ vọng)', 'GBM_ID_agg': 'GBM trong ngày, cấp tổng hợp', 'GBM_ID_kwh_BU': 'GBM trong ngày, cộng lên',
               'GBM_ID': 'GBM trong ngày, cấp hộ (trung vị)', 'GBM_ID_kwh': 'GBM trong ngày, cấp hộ (kỳ vọng)', 'SN48': 'Lặp lại hôm qua',
               'SN336': 'Lặp lại tuần trước', 'SWA7': 'TB cùng giờ 7 ngày', 'Persistence': 'Giữ giá trị vừa đo', 'Khác': 'Khác'}
CONFIG_BASE = {'FINAL': 'Mô hình đề xuất', 'FINAL_static': 'Mô hình đề xuất, khoảng tĩnh', 'FINAL_r28level': 'Mô hình đề xuất, khoảng trượt theo cấp',
               'RB_SEL': 'Chọn mô hình theo chuỗi', 'RB_GBM': 'GBM', 'SEL_DA': 'Chọn mô hình theo chuỗi', 'SEL_level_DA': 'Chọn mô hình theo cấp',
               'SEL_online_DA': 'Chọn mô hình trực tuyến', 'SEL_ID': 'Chọn mô hình theo chuỗi', 'SEL_level_ID': 'Chọn mô hình theo cấp',
               'SEL_online_ID': 'Chọn mô hình trực tuyến', 'AutoETS_ZZA': 'AutoETS (riêng từng chuỗi)', 'AutoTheta': 'AutoTheta (riêng từng chuỗi)',
               'V1_gate': 'Bộ phối hợp giai đoạn 1', 'V1_gate_BU': 'Bộ phối hợp giai đoạn 1, cộng lên', 'V1_LSTM': 'LSTM giai đoạn 1',
               'V1_LSTM_BU': 'LSTM giai đoạn 1, cộng lên', 'V1_LightGBM': 'LightGBM giai đoạn 1'}
RECON_NAMES = {'BU': 'cộng từ hộ lên', 'TD': 'chia từ tổng xuống', 'two_product': '', 'base': ''}
# claims that come from data files (robustness conclusions, labels) were written for the report: say them in plain words
_PLAIN = [(re.compile(r'\(W1: T\(A\)/T\(C\) = ([\d,]+) < ([\d,]+)\)'), r'(với ETL, chạy hai luồng trên cùng một lõi chỉ nhanh hơn \1 lần, dưới ngưỡng \2)'),
          (re.compile(r'fold mùa đông'), 'mùa đông'), (re.compile(r'hệ thống hai sản phẩm'), 'mô hình đề xuất'),
          (re.compile(r'\bD18\b'), 'mô hình đề xuất'), (re.compile(r'\bD14g\b'), 'phương án chọn mô hình theo chuỗi'),
          (re.compile(r'MinT-wls đều cải thiện cấp L3'), 'điều hòa MinT đều cải thiện cấp lộ'), (re.compile(r'\bMASE48\b'), 'MASE'),
          (re.compile(r'\bH([123])\b'), r'giả thuyết \1'), (re.compile(r' \(A[12]\)'), ''), (re.compile(r'\bcấp L3\b'), 'cấp lộ'),
          (re.compile(r'\bNB36\b'), 'kiểm tra này'), (re.compile(r'hạt giống'), 'lần khởi tạo ngẫu nhiên'),
          (re.compile(r'[Ss]àn √α₁'), 'sàn sai số')]


def plain(text):
    """Report wording -> dashboard wording, then a capital letter at the start of each sentence (not after ';')."""
    for pattern, repl in _PLAIN:
        text = pattern.sub(repl, text)
    return re.sub(r'(^|[.!?]\s+)([a-zà-ỹđ])', lambda m: m.group(1) + m.group(2).upper(), text)


def tariff_name(v):
    return TARIFF.get(v, v)


def acorn_name(v):
    return ACORN.get(v, v)


def config_label(code):
    """'RB_GBM/MinT-shrink' -> 'GBM + MinT-shrink'. The codes themselves are listed on the transparency page."""
    model, _, rec = code.partition('/')
    name = CONFIG_BASE.get(model) or MODEL_NAMES.get(model, model)
    rec_name = RECON_NAMES.get(rec, rec)
    return f'{name} + {rec_name}' if rec_name else name


VERDICT = {'yes': ('Đạt tiêu chí', 'green', ':material/check_circle:'),
           'no': ('Không đạt tiêu chí', 'orange', ':material/do_not_disturb_on:'),
           'one': ('Chỉ mô tả', 'gray', ':material/info:'),
           'notrun': ('Chưa chạy', 'gray', ':material/block:')}


def mode():
    try:
        t = st.context.theme.type
    except Exception:  # noqa: BLE001 - bare mode / AppTest
        t = None
    return 'dark' if t == 'dark' else 'light'


def T():
    return DARK if mode() == 'dark' else LIGHT


def variant_color(v):
    t = T()
    return t['muted'] if v == 'sn48' else t['series'][VARIANT_SLOT.get(v, 6)]


def level_color(level):
    return T()['series'][int(level) % 5]


def rgba(hex_color, alpha):
    h = hex_color.lstrip('#')
    return f'rgba({int(h[0:2], 16)},{int(h[2:4], 16)},{int(h[4:6], 16)},{alpha})'


# ---------------------------------------------------------------- numbers (Vietnamese: 1.234,5)
def vn(x, d=2, signed=False):
    if x is None or (isinstance(x, (float, np.floating)) and not np.isfinite(x)):
        return '—'
    s = f'{x:+,.{d}f}' if signed else f'{x:,.{d}f}'
    return s.replace(',', '\x00').replace('.', ',').replace('\x00', '.')


def pct(x, d=1, signed=False):
    return '—' if x is None or not np.isfinite(x) else vn(100 * x, d, signed) + '%'


def sci(x, d=1):
    """1.36e-12 -> '1,4·10⁻¹²' (readable tiny tolerances)."""
    if x is None or not np.isfinite(x) or x == 0:
        return '0' if x == 0 else '—'
    m, e = f'{x:.{d}e}'.split('e')
    sup = str.maketrans('-0123456789', '⁻⁰¹²³⁴⁵⁶⁷⁸⁹')
    return f"{m.replace('.', ',')}·10{str(int(e)).translate(sup)}"


def big(n):
    """Row counts: 167.932.474 -> '167,9 triệu'."""
    if n is None:
        return '—'
    n = float(n)
    if n >= 1e9:
        return vn(n / 1e9, 2) + ' tỷ'
    if n >= 1e6:
        return vn(n / 1e6, 1) + ' triệu'
    return vn(n, 0)


def gb(b):
    return vn(b / 1e9, 2) + ' GB' if b >= 1e9 else vn(b / 1e6, 0) + ' MB'


def slot_label(ds):
    """A forecast row is labelled by the END of its half hour; show the interval it covers."""
    e = pd.Timestamp(ds)
    s = e - pd.Timedelta(minutes=30)
    return f'{s:%H:%M}–{e:%H:%M}'


# ---------------------------------------------------------------- figure chrome
def style(fig, height=380, legend=True, xtitle=None, ytitle=None, hover='x unified', top=None):
    t = T()
    fig.update_layout(template='none', height=height, separators=',.', hovermode=hover, showlegend=legend,
                      margin=dict(l=8, r=12, t=top if top is not None else (40 if legend else 14), b=8),
                      font=dict(family=FONT, size=13, color=t['ink2']), paper_bgcolor='rgba(0,0,0,0)', plot_bgcolor='rgba(0,0,0,0)',
                      hoverlabel=dict(bgcolor=t['surface'], bordercolor=t['axis'], font=dict(family=FONT, color=t['ink'])),
                      legend=dict(orientation='h', yanchor='bottom', y=1.0, x=0, title_text='', font=dict(color=t['ink2']),
                                  bgcolor='rgba(0,0,0,0)'))
    axis = dict(gridcolor=t['grid'], linecolor=t['axis'], showline=True, zeroline=False, ticks='', automargin=True,
                tickfont=dict(color=t['muted']), title_font=dict(color=t['ink2']))
    fig.update_xaxes(showgrid=False, **axis)
    fig.update_yaxes(showgrid=True, **axis)
    if xtitle is not None:
        fig.update_xaxes(title_text=xtitle)
    if ytitle is not None:
        fig.update_yaxes(title_text=ytitle)
    if hover == 'x unified':   # crosshair: a thin vertical guide follows the cursor across the plot
        fig.update_xaxes(showspikes=True, spikemode='across', spikesnap='cursor', spikethickness=1, spikedash='solid', spikecolor=t['axis'])
    fig.for_each_annotation(lambda a: a.update(font=dict(color=t['ink2'])))
    return fig


def _span(values, log=False):
    v = pd.to_numeric(pd.Series(values), errors='coerce').dropna()
    v = v[v > 0] if log else v
    if v.empty:
        return None
    lo, hi = (np.log10(v.min()), np.log10(v.max())) if log else (v.min(), v.max())
    pad = (hi - lo) * (0.04 if log else 0.05) or 0.5
    return [lo - pad, hi + pad]


def player(fig, frames, labels, frame_ms=90, play='▶ Phát lại', pad_top=48, fix_x=True):
    """Plotly frames with a play/pause button and a scrubber, in the mode's tokens. The static figure keeps its full state
    (the last frame); pressing play replays it from the first frame. Each label is shown above the scrubber while its frame
    plays, so the running numbers need no annotation over the data. Axis ranges are pinned so the frame does not rescale."""
    t = T()
    xs = [x for tr in fig.data for x in (tr.x if tr.x is not None else [])]
    ys = [y for tr in fig.data for y in (tr.y if tr.y is not None else [])]
    xlog, ylog = fig.layout.xaxis.type == 'log', fig.layout.yaxis.type == 'log'
    if fix_x and xs:
        if isinstance(xs[0], (pd.Timestamp, np.datetime64)) or hasattr(xs[0], 'year'):
            dts = pd.to_datetime(pd.Series(xs))
            fig.update_xaxes(range=[dts.min(), dts.max()], autorange=False)
        elif (r := _span(xs, xlog)) is not None:
            fig.update_xaxes(range=r, autorange=False)
    if ys and (r := _span(ys, ylog)) is not None:
        fig.update_yaxes(range=r, autorange=False)
    # redraw=True: a partial frame (only the traces that change) with redraw=False makes Plotly drop the other traces
    still = dict(frame=dict(duration=0, redraw=True), mode='immediate', transition=dict(duration=0))
    fig.frames = frames
    fig.update_layout(
        updatemenus=[dict(type='buttons', direction='left', showactive=False, x=0, xanchor='left', y=0, yanchor='top', pad=dict(t=pad_top + 58, r=6),
                          bgcolor=t['surface'], bordercolor=t['axis'], borderwidth=1, font=dict(color=t['ink'], size=12),
                          buttons=[dict(label=play, method='animate',
                                        args=[None, dict(frame=dict(duration=frame_ms, redraw=True), mode='immediate', fromcurrent=False,
                                                         transition=dict(duration=0))]),
                                   dict(label='❚❚ Dừng', method='animate', args=[[None], dict(still, frame=dict(duration=0, redraw=False))])])],
        sliders=[dict(active=len(frames) - 1, x=0, len=1, y=0, yanchor='top', pad=dict(t=pad_top, b=0), ticklen=0, minorticklen=0,
                      bgcolor=t['neutral'], activebgcolor=t['series'][0], bordercolor=t['axis'], borderwidth=1,
                      font=dict(size=1, color='rgba(0,0,0,0)'), transition=dict(duration=0),
                      currentvalue=dict(visible=True, prefix='', xanchor='left', offset=6, font=dict(color=t['ink2'], size=12)),
                      steps=[dict(label=lab, method='animate', args=[[fr.name], still]) for fr, lab in zip(frames, labels)])])
    fig.update_layout(margin=dict(b=pad_top + 100))   # scrubber (with its running label) on one row, buttons below: fits a phone too
    return fig


def chart(fig, data=None, name=None, note=None, key=None, column_config=None, alt=None):
    """Plot + the chart's table-view twin (WCAG-clean equivalent) with a CSV download. The alt text (for screen readers)
    defaults to the y-axis title and the note."""
    if alt is None:
        ytitle = getattr(getattr(fig.layout.yaxis, 'title', None), 'text', None) or ''
        alt = ' — '.join(x for x in (ytitle, note) if x) or (name or 'Biểu đồ')
    st.plotly_chart(fig, theme=None, key=key, alt=alt[:400],
                    config={'displaylogo': False, 'modeBarButtonsToRemove': ['lasso2d', 'select2d'],
                            'toImageButtonOptions': {'format': 'png', 'filename': name or 'bieu_do', 'scale': 2}})
    if note:
        st.caption(note)
    if data is not None:
        table_view(data, name or key or 'bang', column_config=column_config)


JOBS = {'J6': 'Dự báo hằng ngày', 'J6_L4': 'Dự báo cấp hộ', 'J2': 'Huấn luyện 100 mô hình riêng (Spark)',
        'J2_pandas': 'Huấn luyện 100 mô hình riêng (pandas)'}
COLS = {'job': 'công việc', 'k': 'số lõi', 'partitions': 'số phân vùng', 'unique_id': 'nhóm', 'level': 'cấp', 'n_households': 'số hộ', 'origin': 'ngày phát hành', 'ds': 'cuối nửa giờ', 'yhat': 'dự báo',
        'y': 'thực tế', 'lo80': 'cận dưới 80%', 'hi80': 'cận trên 80%', 'lo95': 'cận dưới 95%', 'hi95': 'cận trên 95%', 'variant': 'phương án',
        'model': 'mô hình', 'reconciler': 'cách điều hòa', 'window': 'giai đoạn', 'horizon_type': 'bài toán', 'h_bucket': 'nhóm bước',
        'MASE48': 'MASE', 'MASE48_median': 'MASE (trung vị)', 'RMSSE48': 'RMSSE', 'WMASE48': 'MASE có trọng số', 'nmae': 'nMAE',
        'CV_RMSE': 'CV(RMSE)', 'Coverage80': 'tỷ lệ phủ 80%', 'Coverage95': 'tỷ lệ phủ 95%', 'coverage80': 'tỷ lệ phủ 80%',
        'coverage95': 'tỷ lệ phủ 95%', 'Winkler80_s48': 'Winkler 80% (chuẩn hóa)', 'Pinball_s48': 'Pinball (chuẩn hóa)',
        'Skill_MAE_vs_SN48': 'cải thiện MAE so với lặp lại hôm qua', 'Skill_MASE48_vs_SN48': 'cải thiện MASE so với lặp lại hôm qua',
        'n_series': 'số chuỗi', 'n_series_mase': 'số chuỗi tính được MASE', 'n_origins': 'số ngày', 'n': 'số điểm', 'n_missing_fc': 'thiếu dự báo',
        'n_not_ok': 'điểm lỗi', 'mean_load_scale': 'tải TB (kWh/nửa giờ)', 'sae': 'tổng |sai số|', 'say': 'tổng tải', 'median_s': 'giây (trung vị)',
        'min_s': 'giây (nhỏ nhất)', 'max_s': 'giây (lớn nhất)', 'chosen_model': 'mô hình được chọn', 'share': 'tỷ lệ', 'max_rel': 'lệch tương đối lớn nhất',
        'mean_rel': 'lệch tương đối TB', 'max_abs': 'lệch lớn nhất (kWh)', 'parent': 'nút cha (kWh)', 'child_sum': 'tổng nút con (kWh)',
        'month': 'tháng', 'N': 'số hộ mỗi nhóm', 'W_median': 'tải TB của nhóm (kWh/nửa giờ, trung vị)', 'med': 'trung vị', 'p05': 'phân vị 5%',
        'p95': 'phân vị 95%', 'delta_mase48_pct': 'thay đổi MASE (%)', 'mean_diff': 'chênh lệch TB', 'boot_lo': 'cận dưới 95%',
        'boot_hi': 'cận trên 95%', 'share_a_better': 'tỷ lệ tốt hơn', 'p_holm': 'p (Holm)', 'series': 'số chuỗi', 'A': 'phương án A', 'B': 'so với B'}
_VALUE_MAPS = {'variant': lambda v: VARIANT_SHORT.get(v, v), 'unique_id': lambda v: node_label(v) if isinstance(v, str) else v,
               'model': lambda v: config_label(v) if isinstance(v, str) else v, 'window': lambda v: PERIOD.get(v, v),
               'horizon_type': lambda v: HORIZON.get(v, v), 'A': lambda v: config_label(v) if isinstance(v, str) else v,
               'job': lambda v: JOBS.get(v, v),
               'reconciler': lambda v: {'base': 'không điều hòa', 'two_product': 'MinT (mô hình đề xuất)'}.get(v, RECON_NAMES.get(v, v)),
               'B': lambda v: config_label(v) if isinstance(v, str) else v,
               'level': lambda v: LEVEL_NAMES.get(int(v), v) if isinstance(v, (int, float, np.integer, np.floating)) and pd.notna(v)
               and float(v).is_integer() else v}


def friendly(df):
    """Raw extract columns and codes -> the dashboard's words, for the table views and their CSV downloads."""
    df = df.copy()
    for c, f in _VALUE_MAPS.items():
        if c in df.columns and (df[c].dtype == object or pd.api.types.is_string_dtype(df[c]) or c == 'level'):
            df[c] = df[c].map(f)
    return df.rename(columns={c: COLS[c] for c in df.columns if c in COLS})


def table_view(df, name, label='Bảng số liệu của biểu đồ', column_config=None, expanded=False):
    df = friendly(df)
    with st.expander(label, icon=':material/table_view:', expanded=expanded):
        st.dataframe(df, hide_index=True, width='stretch', column_config=column_config)
        st.download_button('Tải CSV', df.to_csv(index=False).encode('utf-8-sig'), file_name=f'{name}.csv', mime='text/csv',
                           key=f'dl_{name}', icon=':material/download:')


def add_band(fig, x, lo, hi, color, name, legendgroup=None):
    fig.add_trace(go.Scatter(x=x, y=hi, mode='lines', line=dict(width=0), hoverinfo='skip', showlegend=False, legendgroup=legendgroup))
    fig.add_trace(go.Scatter(x=x, y=lo, mode='lines', line=dict(width=0), fill='tonexty', fillcolor=color, hoverinfo='skip', name=name,
                             legendgroup=legendgroup))


def end_label(fig, x, y, text, color, xshift=6):
    """Selective direct label at a series end (identity never by colour alone)."""
    fig.add_annotation(x=x, y=y, text=text, showarrow=False, xanchor='left', xshift=xshift, font=dict(color=T()['ink2'], size=12),
                       bgcolor='rgba(0,0,0,0)')
    return fig


# ---------------------------------------------------------------- motion
ASSETS = Path(__file__).with_name('assets')


def _asset(name):
    # read on every run (a few KB): an edited asset shows up without restarting the server
    return (ASSETS / name).read_text(encoding='utf-8')


def motion():
    """Inject look + motion once per run (assets/app.css + motion.js): accents, hero, page entrance, charts that draw in
    when they scroll into view, KPI numbers that count up, cards that lift on hover. The sidebar toggle `motion_on` turns
    the moving part off; viewers whose OS asks for reduced motion never get it. Resets the per-run key counters."""
    st.session_state['_v2card'] = 0
    on = st.session_state.get('motion_on', True)
    t = T()
    shadow = '0 12px 26px -14px rgba(11,11,11,.38)' if t['mode'] == 'light' else '0 12px 28px -12px rgba(0,0,0,.85)'
    css = _asset('app.css')
    if not on:
        css = css.split('/* ==== MOTION ====')[0]
    tokens = (f":root{{--v2-motion:{1 if on else 0};--v2-accent:{t['series'][0]};--v2-accent2:{t['series'][2]};"
              f"--v2-accent-soft:{rgba(t['series'][0], 0.6)};--v2-muted:{t['muted']};--v2-track:{t['neutral']};--v2-shadow:{shadow};}}")
    st.html(f'<style>{tokens}\n{css}</style>')
    return on


def motion_script():
    """The script half of motion(); placed in the sidebar because an element that runs JavaScript takes a slot in its container."""
    js = _asset('motion.js')
    if re.search(r'<[/\w!]', js):   # DOMPurify (inside st.html) silently drops a script containing markup-like "<x", "</", "<!"
        raise ValueError('assets/motion.js contains "<" followed by a letter, "/" or "!"; rewrite that expression')
    st.html(f'<script>{js}</script>', unsafe_allow_javascript=True)


def _key(prefix):
    n = st.session_state.get('_v2card', 0)
    st.session_state['_v2card'] = n + 1
    return f'{prefix}_{n}'


def card(where=None, **kw):
    """A bordered container that lifts on hover (app.css matches the st-key-v2card* class Streamlit gives a keyed container)."""
    return (where or st).container(border=True, key=_key('v2card'), **kw)


def cta(links):
    """A row of call-to-action pills (page, label, icon); the first one is filled."""
    with st.container(key=_key('v2cta'), horizontal=True, gap='small'):
        for page, label, icon in links:
            st.page_link(page, label=label, icon=icon)


# ---------------------------------------------------------------- page furniture
def eyebrow():
    """Section name and the page's place in it, above the title (set by streamlit_app.py before the page runs)."""
    where = st.session_state.get('_v2_where')
    if not where:
        return
    section, i, n = where
    st.html(f'<div class="v2-eyebrow"><span class="dot"></span>{section}<span class="step">· {i}/{n}</span>'
            f'<span class="bar"><i style="width:{100 * i / n:.0f}%"></i></span></div>')


def header(title, lead=None, tags=()):
    eyebrow()
    st.title(title)
    if tags:
        st.markdown(' '.join(tags))
    if lead:
        st.markdown(lead)


def _smooth_path(xs, ys):
    """Catmull-Rom spline through the points as SVG cubic Béziers (a smooth load curve for the hero)."""
    pts = list(zip(xs, ys))
    d = [f'M{pts[0][0]:.1f},{pts[0][1]:.1f}']
    for i in range(len(pts) - 1):
        p0, p1, p2 = pts[max(i - 1, 0)], pts[i], pts[i + 1]
        p3 = pts[min(i + 2, len(pts) - 1)]
        c1 = (p1[0] + (p2[0] - p0[0]) / 6, p1[1] + (p2[1] - p0[1]) / 6)
        c2 = (p2[0] - (p3[0] - p1[0]) / 6, p2[1] - (p3[1] - p1[1]) / 6)
        d.append(f'C{c1[0]:.1f},{c1[1]:.1f} {c2[0]:.1f},{c2[1]:.1f} {p2[0]:.1f},{p2[1]:.1f}')
    return ' '.join(d)


def curve_svg(mean, lo, hi, animate=True, w=960, h=210):
    """The hero's glowing load curve as a self-contained SVG (data URI for an <img>: st.html keeps only HTML elements).
    mean/lo/hi: 48 half-hourly values. The line draws itself and the peak pulses (CSS inside the SVG, so it runs in an
    <img> too); both stop for viewers who prefer reduced motion or switched motion off."""
    import base64
    top, bot = 14, h - 10
    vmin, vmax = float(min(lo)), float(max(hi))
    sx = lambda i: 6 + i * (w - 12) / (len(mean) - 1)
    sy = lambda v: bot - (v - vmin) / (vmax - vmin) * (bot - top)
    xs = [sx(i) for i in range(len(mean))]
    line = _smooth_path(xs, [sy(v) for v in mean])
    upper = _smooth_path(xs, [sy(v) for v in hi])
    lower = _smooth_path(xs[::-1], [sy(v) for v in lo[::-1]])
    band = upper + ' L' + lower[1:] + ' Z'
    k = int(np.argmax(mean))
    px, py = sx(k), sy(mean[k])
    grid = ''.join(f'<line x1="{sx(i):.1f}" y1="{top}" x2="{sx(i):.1f}" y2="{bot}" stroke="#ffffff" stroke-opacity=".08"/>' for i in (0, 12, 24, 36, 47))
    motion_css = ('.ln{stroke-dasharray:1;stroke-dashoffset:1;animation:draw 2.2s cubic-bezier(.4,.1,.2,1) .2s forwards}'
                  '.bd{opacity:0;animation:fade 1.2s ease-out 1.2s forwards}'
                  '.pk{opacity:0;animation:fade .4s ease-out 2.1s forwards}'
                  '.ring{transform-origin:%.1fpx %.1fpx;animation:pulse 2.4s ease-out 2.3s infinite}'
                  '@keyframes draw{to{stroke-dashoffset:0}}@keyframes fade{to{opacity:1}}'
                  '@keyframes pulse{0%%{transform:scale(1);opacity:.9}100%%{transform:scale(3.2);opacity:0}}'
                  '@media (prefers-reduced-motion:reduce){.ln{animation:none;stroke-dashoffset:0}.bd,.pk{animation:none;opacity:1}.ring{animation:none}}'
                  % (px, py)) if animate else '.ring{opacity:0}'
    svg = (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" preserveAspectRatio="none">'
           f'<defs><linearGradient id="g" x1="0" x2="1"><stop offset="0" stop-color="#86b6ef"/><stop offset="1" stop-color="#5fd3a6"/></linearGradient>'
           f'<linearGradient id="b" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#3987e5" stop-opacity=".45"/>'
           f'<stop offset="1" stop-color="#3987e5" stop-opacity=".05"/></linearGradient>'
           f'<filter id="glow" x="-5%" y="-30%" width="110%" height="160%"><feGaussianBlur stdDeviation="5" result="b"/>'
           f'<feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge></filter>'
           f'<style>{motion_css}</style></defs>{grid}'
           f'<path class="bd" d="{band}" fill="url(#b)"/>'
           f'<path class="ln" d="{line}" pathLength="1" fill="none" stroke="url(#g)" stroke-width="3.2" stroke-linecap="round" filter="url(#glow)"/>'
           f'<g class="pk"><circle class="ring" cx="{px:.1f}" cy="{py:.1f}" r="6" fill="none" stroke="#fab219" stroke-width="2"/>'
           f'<circle cx="{px:.1f}" cy="{py:.1f}" r="5.5" fill="#fab219" stroke="#0d1f3c" stroke-width="2"/></g></svg>')
    return 'data:image/svg+xml;base64,' + base64.b64encode(svg.encode('utf-8')).decode('ascii'), k


def tag(text, color='blue', icon=None):
    return f":{color}-badge[{(icon + ' ') if icon else ''}{text}]"


def verdict(branch):
    label, color, icon = VERDICT.get(branch, VERDICT['one'])
    return tag(label, color, icon)


def source(text):
    st.caption(f':material/description: Nguồn: {text}')


def kpi(col, label, value, help=None, delta=None, delta_color='normal'):
    # an informational delta ("lúc 18:00", "trên 4.365 hộ") is not a change: no up/down arrow
    col.metric(label, value, delta=delta, delta_color=delta_color, help=help, border=True, delta_arrow='off' if delta_color == 'off' else 'auto')


def origin_picker(container, label='Ngày phát hành dự báo'):
    """One origin shared by every operations page (kept in session state across page switches)."""
    origins = lib.eval_origins()
    current = st.session_state.get('origin_shared') or lib.default_origin()
    d = container.date_input(label, value=pd.Timestamp(current).date(), min_value=origins[0].date(), max_value=origins[-1].date(),
                             format='DD/MM/YYYY', help='Dự báo phát hành lúc 00:00 (giờ London mùa đông) cho 48 nửa giờ của ngày đó, '
                                                      f'chỉ dùng dữ liệu đến hết ngày hôm trước. Chọn một ngày trong giai đoạn đánh giá {EVAL_SPAN}.')
    o = pd.Timestamp(d)
    if o not in origins:
        o = min(origins, key=lambda x: abs(x - o))
    st.session_state['origin_shared'] = o
    return o


def _part(i, p):
    """One step of a series path: tariff, ACORN group, then feeder F000 -> 'Lộ 01'."""
    if i == 0:
        return tariff_name(p)
    if i == 1:
        return acorn_name(p)
    return f'Lộ {int(p[1:]) + 1:02d}' if re.fullmatch(r'F\d+', p) else p


def node_label(uid):
    """'Total/Std/Affluent/F003' -> 'Giá cố định › Khá giả › Lộ 04'."""
    if uid == 'Total':
        return 'Toàn hệ thống'
    return ' › '.join(_part(i, p) for i, p in enumerate(uid.split('/')[1:]))


def short_label(uid):
    """The last step of the path only (children of one node, sunburst rings)."""
    if uid == 'Total':
        return 'Toàn hệ thống'
    parts = uid.split('/')[1:]
    return _part(len(parts) - 1, parts[-1])


def node_option(ps):
    """format_func for a node selectbox: 'Lộ · Giá cố định › Khá giả › Lộ 04'."""
    lv = dict(zip(ps['unique_id'], ps['level']))
    return lambda u: f'{LEVEL_NAMES[int(lv[u])]} · {node_label(u)}' if u != 'Total' else 'Toàn hệ thống'


def steps(items, per_row=4):
    """A pipeline as numbered step cards (legible at any width, unlike a long horizontal diagram)."""
    for start in range(0, len(items), per_row):
        cols = st.columns(per_row)
        for j, item in enumerate(items[start:start + per_row]):
            title, value, note = (list(item) + [None, None])[:3]
            with card(cols[j], height='stretch'):
                st.markdown(f'<span style="color:{T()["muted"]};font-size:0.8rem">BƯỚC {start + j + 1}</span>', unsafe_allow_html=True)
                st.markdown(f'**{title}**')
                if value:
                    st.markdown(value)
                if note:
                    st.caption(note)


def flow(nodes, edges, rankdir='LR', height=None, fontsize=11, flowing=False):
    """Small pipeline / hierarchy diagram (graphviz rendered in the browser) in the current mode's tokens. flowing=True: once
    drawn, dashes run along the edges like data moving through the pipeline (app.css, motion on only)."""
    t = T()
    lines = [f'digraph G {{ rankdir={rankdir}; bgcolor="transparent"; pad=0.2; nodesep=0.35; ranksep=0.45;',
             f'node [shape=box, style="rounded,filled", fillcolor="{t["surface"]}", color="{t["axis"]}", fontcolor="{t["ink"]}", '
             f'fontname="Segoe UI", fontsize={fontsize}, penwidth=1.2, margin="0.18,0.08"];',
             f'edge [color="{t["muted"]}", arrowsize=0.7, penwidth=1.1, fontname="Segoe UI", fontsize=10, fontcolor="{t["ink2"]}"];']
    for n, label, *accent in nodes:
        extra = f', color="{t["series"][0]}", penwidth=2' if accent and accent[0] else ''
        lines.append(f'"{n}" [label="{label}"{extra}];')
    for a, b, *lab in edges:
        lines.append(f'"{a}" -> "{b}"' + (f' [label="{lab[0]}"]' if lab else '') + ';')
    lines.append('}')
    if flowing:
        with st.container(key=_key('v2flow')):
            st.graphviz_chart('\n'.join(lines), width='stretch')
    else:
        st.graphviz_chart('\n'.join(lines), width='stretch')
