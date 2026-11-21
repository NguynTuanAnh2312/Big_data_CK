import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import lib
import ui
from ui import pct, vn

# D17d (amended): a feeder is flagged when the forecast P90 of tomorrow's peak half hour exceeds the q-quantile of its
# DAILY PEAKS over the 28 days before the origin. The first rule compared against the quantile of all half hours and
# flagged ~98% of feeder-days (the evening peak is above that quantile almost every day), so it carried no information.
PEAKS = """
WITH dp AS (SELECT unique_id, CAST(ds - INTERVAL 30 MINUTE AS DATE) AS d, max(y) AS peak FROM agg_actuals WHERE level = 3 GROUP BY ALL)
"""
EVAL_SQL = PEAKS + """,
     o AS (SELECT DISTINCT origin FROM agg_forecasts WHERE variant = 'final'),
     thr AS (SELECT o.origin, dp.unique_id, quantile_cont(dp.peak, ?) AS thr FROM o JOIN dp
             ON dp.d >= CAST(o.origin - INTERVAL 28 DAY AS DATE) AND dp.d < CAST(o.origin AS DATE) GROUP BY ALL),
     fp AS (SELECT unique_id, origin, max(hi80) AS p90 FROM agg_forecasts WHERE variant = 'final' AND level = 3 GROUP BY ALL),
     j AS (SELECT fp.p90 > thr.thr AS flag, dp.peak > thr.thr AS event FROM fp JOIN thr USING (origin, unique_id)
           JOIN dp ON dp.unique_id = fp.unique_id AND dp.d = CAST(fp.origin AS DATE))
SELECT count(*) AS n, avg(flag::INT) AS flag_rate, avg(event::INT) AS event_rate,
       sum((flag AND event)::INT) / nullif(sum(flag::INT), 0) AS precision,
       sum((flag AND event)::INT) / nullif(sum(event::INT), 0) AS recall FROM j
"""

ui.header('Cảnh báo đỉnh theo lộ',
          lead='Một lộ bị cảnh báo khi **mức cao P90 của nửa giờ cao nhất** ngày mai vượt **ngưỡng lịch sử** của chính lộ đó: phân vị của **28 đỉnh '
               'ngày** gần nhất. Nghĩa là ngày mai có khả năng là một trong những ngày tải đỉnh cao nhất của bốn tuần qua. Quy tắc chỉ dùng '
               'dữ liệu đã biết lúc phát hành.',
          )
c1, c2, c3 = st.columns([2, 2, 2], vertical_alignment='bottom')
origin = ui.origin_picker(c1)
qt = c2.slider('Phân vị ngưỡng', 0.80, 0.99, 0.95, 0.01, help='Ngưỡng càng cao thì càng ít cảnh báo, nhưng mỗi cảnh báo đáng tin hơn.')
evaluation = c3.toggle('Đối chiếu đỉnh thực tế', value=False, help='Chỉ có ý nghĩa sau khi ngày đã qua.')
o = pd.Timestamp(origin)
al = lib.q(PEAKS + """,
     thr AS (SELECT unique_id, quantile_cont(peak, ?) AS thr FROM dp WHERE d >= CAST(? AS DATE) AND d < CAST(? AS DATE) GROUP BY unique_id),
     f AS (SELECT unique_id, ds, yhat, hi80 FROM agg_forecasts WHERE variant = 'final' AND level = 3 AND origin = ?),
     a AS (SELECT unique_id, peak AS y_peak FROM dp WHERE d = CAST(? AS DATE))
SELECT f.unique_id, arg_max(f.ds, f.hi80) AS peak_ds, max(f.hi80) AS p90, arg_max(f.yhat, f.hi80) AS p50, thr.thr,
       max(f.hi80) - thr.thr AS margin, a.y_peak
FROM f JOIN thr USING (unique_id) LEFT JOIN a USING (unique_id)
GROUP BY f.unique_id, thr.thr, a.y_peak ORDER BY margin DESC
""", [qt, o - pd.Timedelta(days=28), o, o, o])
al['flag'] = al['margin'] > 0
n_l3 = len(al)
flagged = al[al['flag']].copy()
k = st.columns(3)
ui.kpi(k[0], 'Lộ bị cảnh báo', f'{len(flagged)} / {n_l3}', help='Số lộ có mức cao P90 (cận trên khoảng 80%) của đỉnh ngày mai vượt ngưỡng.')
if evaluation:
    hit = int((flagged['y_peak'] > flagged['thr']).sum())
    ui.kpi(k[1], 'Cảnh báo đúng (ngày này)', f'{hit} / {len(flagged)}' if len(flagged) else '—', help='Lộ bị cảnh báo mà đỉnh thực tế vượt ngưỡng.')
    miss = int(((al['y_peak'] > al['thr']) & ~al['flag']).sum())
    ui.kpi(k[2], 'Bỏ sót (ngày này)', f'{miss}', help='Lộ có đỉnh thực tế vượt ngưỡng nhưng không bị cảnh báo.')
else:
    ui.kpi(k[1], 'Cảnh báo đúng (ngày này)', '—', help='Bật "Đối chiếu đỉnh thực tế".')
    ui.kpi(k[2], 'Bỏ sót (ngày này)', '—', help='Bật "Đối chiếu đỉnh thực tế".')

t = ui.T()
if len(flagged):
    flagged['lộ'] = flagged['unique_id'].str.split('/', n=1).str[1]
    flagged['khung đỉnh'] = flagged['peak_ds'].map(ui.slot_label)
    flagged['vượt ngưỡng'] = flagged['margin'] / flagged['thr']
    d = flagged.sort_values('vượt ngưỡng').tail(20)
    fig = go.Figure()
    for _, r in d.iterrows():
        fig.add_trace(go.Scatter(x=[r['thr'], r['p90']], y=[r['lộ']] * 2, mode='lines', line=dict(color=t['axis'], width=2), showlegend=False,
                                 hoverinfo='skip'))
    fig.add_trace(go.Scatter(x=d['thr'], y=d['lộ'], mode='markers', name='Ngưỡng (28 đỉnh gần nhất)', marker=dict(color=t['muted'], size=10),
                             hovertemplate='%{y}: ngưỡng %{x:.1f} kWh<extra></extra>'))
    fig.add_trace(go.Scatter(x=d['p90'], y=d['lộ'], mode='markers', name='Mức cao P90 của đỉnh dự báo', marker=dict(color=t['serious'], size=11, symbol='diamond',
                             line=dict(color=t['surface'], width=2)), hovertemplate='%{y}: P90 %{x:.1f} kWh<extra></extra>'))
    if evaluation:
        fig.add_trace(go.Scatter(x=d['y_peak'], y=d['lộ'], mode='markers', name='Đỉnh thực tế', marker=dict(color=t['ink'], size=8, symbol='x-thin',
                                 line=dict(width=2, color=t['ink'])), hovertemplate='%{y}: thực tế %{x:.1f} kWh<extra></extra>'))
    ui.style(fig, height=80 + 26 * len(d), xtitle='kWh mỗi nửa giờ', hover='closest')
    fig.update_xaxes(showgrid=True)
    fig.update_yaxes(showgrid=False)
    st.markdown(f":orange-badge[:material/warning: Cảnh báo] **{len(flagged)} lộ** có thể vượt đỉnh lịch sử ngày {o:%d/%m/%Y}"
                + (' (hiển thị 20 lộ vượt nhiều nhất)' if len(flagged) > 20 else ''))
    cols = ['lộ', 'khung đỉnh', 'p50', 'p90', 'thr', 'vượt ngưỡng'] + (['y_peak'] if evaluation else [])
    ui.chart(fig, flagged[cols].rename(columns={'p50': 'P50 tại đỉnh', 'p90': 'P90 đỉnh', 'thr': 'ngưỡng', 'y_peak': 'đỉnh thực tế'}),
             name=f'canh_bao_{o:%Y%m%d}', note=lib.origin_caption(o) + ' P90 = cận trên khoảng 80% của mô hình đề xuất.')
    st.page_link('views/drilldown.py', label='Mở "Khám phá theo cấp" để xem chi tiết một lộ', icon=':material/account_tree:')
else:
    st.success('Không có lộ nào vượt ngưỡng ở ngày và phân vị đang chọn.', icon=':material/check_circle:')

# ---------------------------------------------------------------- how reliable is the rule
st.subheader('Quy tắc này đáng tin đến đâu? (cả giai đoạn đánh giá)')
ev = lib.q(EVAL_SQL, [qt])
if len(ev) and ev['n'].iloc[0]:
    r = ev.iloc[0]
    k = st.columns(4)
    ui.kpi(k[0], 'Tỷ lệ lộ-ngày bị cảnh báo', pct(r['flag_rate'], 1))
    ui.kpi(k[1], 'Tỷ lệ nền', pct(r['event_rate'], 1), help='Tỷ lệ lộ-ngày mà đỉnh thật vượt ngưỡng. Nếu cảnh báo ngẫu nhiên thì precision sẽ bằng tỷ lệ này.')
    ui.kpi(k[2], 'Precision', vn(r['precision'], 2), help='Trong các cảnh báo, bao nhiêu phần ngày đó đỉnh thật vượt ngưỡng.')
    ui.kpi(k[3], 'Recall', vn(r['recall'], 2), help='Trong các ngày đỉnh thật vượt ngưỡng, bao nhiêu phần đã được cảnh báo.')
    st.caption(f"{vn(r['n'], 0)} cặp lộ × ngày trong giai đoạn đánh giá. Precision cao hơn tỷ lệ nền nghĩa là cảnh báo mang thông tin, không phải đoán bừa.")

grid = pd.DataFrame([{'phân vị': g, **lib.q(EVAL_SQL, [g]).iloc[0].to_dict()} for g in (0.80, 0.85, 0.90, 0.95, 0.99)])
fig = go.Figure()
for i, (c, name) in enumerate((('precision', 'Precision'), ('recall', 'Recall'), ('event_rate', 'Tỷ lệ nền'))):
    color = t['muted'] if c == 'event_rate' else t['series'][i]
    fig.add_trace(go.Scatter(x=grid['phân vị'], y=grid[c], mode='lines+markers', name=name, marker=dict(size=8),
                             line=dict(color=color, width=2, dash='dash' if c == 'event_rate' else 'solid'), hovertemplate='%{y:.2f}'))
    ui.end_label(fig, grid['phân vị'].iloc[-1], grid[c].iloc[-1], name, color)
fig.add_vline(x=qt, line=dict(color=t['axis'], width=1))
ui.style(fig, height=320, xtitle='Phân vị ngưỡng', ytitle='Tỷ lệ')
fig.update_xaxes(range=[0.78, 1.03])
ui.chart(fig, grid, name='canh_bao_danh_doi', note='Đánh đổi khi chọn ngưỡng: ngưỡng cao hơn thì ít cảnh báo hơn (recall giảm). Vạch dọc là ngưỡng đang chọn.')
st.caption('Phiên bản đầu của quy tắc so dự báo với phân vị của mọi nửa giờ, nên đỉnh tối gần như ngày nào cũng vượt và khoảng 98% '
           'lộ-ngày bị cảnh báo, không còn mang thông tin. Phiên bản đang dùng so với các đỉnh ngày.')
