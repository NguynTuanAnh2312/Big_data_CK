import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

import lib
import ui
from ui import pct, vn

ui.header('Khoảng dự báo có đáng tin không?',
          lead='Khoảng 80% tốt thì khoảng 80% số nửa giờ thực tế nằm trong nó (**tỷ lệ phủ**). Khoảng tĩnh lấy sai số của giai đoạn chọn '
               'mô hình (tháng 9–10, tải thấp) nên quá hẹp khi mùa đông tới; mô hình đề xuất dùng **khoảng trượt**: tính lại mỗi ngày từ sai số '
               'của 28 lần phát hành ngay trước, chỉ dùng dữ liệu đã biết lúc phát hành.')
k = st.columns(4)
ui.kpi(k[0], 'Phủ 80%, toàn hệ thống', pct(lib.fact('cov.FINAL.EVAL.L0.c80'), 1),
       delta=f"khoảng tĩnh: {pct(lib.fact('cov.FINAL_static.EVAL.L0.c80'), 1)}", delta_color='off',
       help='Tỷ lệ nửa giờ có số thực nằm trong khoảng 80% của mô hình đề xuất (khoảng trượt), cả giai đoạn đánh giá. Lý tưởng: 80%.')
ui.kpi(k[1], 'Độ lệch khỏi 80%', f"{vn(100 * lib.fact('calib.FINAL.L0-L3.err80'), 1)} điểm %",
       delta=f"khoảng tĩnh: {vn(100 * lib.fact('calib.FINAL_static.L0-L3.err80'), 1)} điểm %", delta_color='off',
       help='Trung bình |tỷ lệ phủ − 80%| trên từng cấp (bốn cấp tổng hợp) × từng tháng của giai đoạn đánh giá.')
ui.kpi(k[2], 'Phủ 80% tháng 1/2014', pct(lib.fact('cov.FINAL.2014-01.L0'), 1),
       delta=f"khoảng tĩnh: {pct(lib.fact('cov.FINAL_static.2014-01.L0'), 1)}", delta_color='off',
       help='Toàn hệ thống, tháng 01/2014, tháng lạnh nhất: khoảng tĩnh hụt rõ.')
ui.kpi(k[3], 'Phủ 95%, cấp hộ', pct(lib.fact('cov.FINAL.EVAL.L4.c95'), 1), help='Khoảng 95% ở cấp hộ, cả giai đoạn đánh giá. Lý tưởng: 95%.')

t = ui.T()
METHODS = [('FINAL', 'Khoảng trượt 28 ngày, từng chuỗi (đang dùng)', t['series'][0], 'circle'),
           ('FINAL_r28level', 'Khoảng trượt 28 ngày, chung cho cấp', t['series'][2], 'square'),
           ('FINAL_static', 'Khoảng tĩnh (từ tháng 9–10)', t['series'][1], 'diamond')]
nominal = st.segmented_control('Khoảng', ['80%', '95%'], default='80%') or '80%'
col, target = ('Coverage80', 0.80) if nominal == '80%' else ('Coverage95', 0.95)

# ---------------------------------------------------------------- by level
lv = lib.q("SELECT model, level, Coverage80, Coverage95, Winkler80_s48, Pinball_s48 FROM eval_level WHERE horizon_type = 'dayahead' "
           "AND \"window\" = 'EVAL' AND h_bucket = 'all' AND list_contains(?, model)", [[m for m, *_ in METHODS]])
fig = go.Figure()
for m, name, color, sym in METHODS:
    g = lv[lv['model'] == m].sort_values('level')
    fig.add_trace(go.Scatter(x=g['level'].map(ui.LEVEL_NAMES), y=g[col], mode='markers+lines', name=name, line=dict(color=color, width=1.5),
                             marker=dict(size=11, symbol=sym, color=color, line=dict(color=t['surface'], width=2)),
                             hovertemplate='%{x}: %{y:.1%}<extra>' + name + '</extra>'))
fig.add_hline(y=target, line=dict(color=t['ink2'], width=1))
fig.add_annotation(x=1, xref='paper', xanchor='right', y=target, yanchor='bottom', text=f'lý tưởng {nominal}', showarrow=False,
                   font=dict(size=11, color=t['muted']))
ui.style(fig, height=340, xtitle='Cấp', ytitle=f'Tỷ lệ phủ khoảng {nominal}', hover='x unified')
fig.update_yaxes(tickformat='.0%')
ui.chart(fig, lv, name='ty_le_phu_theo_cap', note='Cả giai đoạn đánh giá. Bảng số liệu có thêm điểm Winkler và Pinball: thấp hơn là tốt hơn, '
                                                       'phạt cả khoảng quá rộng lẫn số thực rơi ra ngoài.')

# ---------------------------------------------------------------- by month (small multiples)
if lib.has('interval_calibration'):
    st.subheader('Theo tháng: khoảng tĩnh hụt dần khi trời lạnh')
    ic = lib.q('SELECT * FROM interval_calibration ORDER BY level, month')
    ic['month'] = pd.to_datetime(ic['month'] + '-01')
    levels = sorted(ic['level'].unique())
    sf = make_subplots(rows=1, cols=len(levels), shared_yaxes=True, subplot_titles=[ui.LEVEL_NAMES[int(x)] for x in levels], horizontal_spacing=0.03)
    for i, lvl in enumerate(levels, start=1):
        for m, name, color, sym in METHODS:
            g = ic[(ic['level'] == lvl) & (ic['model'] == m)]
            sf.add_trace(go.Scatter(x=g['month'], y=g[col.lower()], mode='lines+markers', name=name, legendgroup=m, showlegend=i == 1,
                                    line=dict(color=color, width=1.8), marker=dict(size=7, symbol=sym),
                                    hovertemplate='%{x}: %{y:.1%}<extra>' + name + '</extra>'), row=1, col=i)
        sf.add_hline(y=target, line=dict(color=t['ink2'], width=1), row=1, col=i)
    ui.style(sf, height=350, hover='closest', top=78)
    sf.update_layout(legend=dict(y=1.16))
    sf.update_yaxes(tickformat='.0%')
    sf.update_xaxes(tickangle=0, tickformat='%m/%y', dtick='M2')
    ui.chart(sf, ic, name='ty_le_phu_theo_thang', note='Đường ngang: mức lý tưởng.')

# ---------------------------------------------------------------- one node, day by day
st.subheader('Từng ngày của một nhóm')
ps = lib.public_series()
options = ps['unique_id'].tolist()
uid = st.selectbox('Nhóm', options, index=options.index(st.session_state.get('node_shared', 'Total')), format_func=ui.node_option(ps))
st.session_state['node_shared'] = uid
lo, hi = ('lo80', 'hi80') if nominal == '80%' else ('lo95', 'hi95')
dd = lib.q(f"SELECT f.variant, f.origin, avg(((a.y >= f.{lo}) AND (a.y <= f.{hi}))::INT) AS cov, avg(f.{hi} - f.{lo}) AS width "
           "FROM agg_forecasts f JOIN agg_actuals a USING (unique_id, ds) WHERE f.unique_id = ? AND list_contains(['final', 'd14g'], f.variant) "
           "AND a.y IS NOT NULL GROUP BY ALL ORDER BY f.origin", [uid])
dd = dd.sort_values(['variant', 'origin'])
dd['cov 7 ngày'] = dd.groupby('variant')['cov'].transform(lambda s: s.rolling(7, min_periods=1).mean())
lab = {'final': 'Khoảng trượt (mô hình đề xuất)', 'd14g': 'Khoảng tĩnh (chọn mô hình theo chuỗi)'}
df = go.Figure()
for v in ('final', 'd14g'):
    g = dd[dd['variant'] == v]
    df.add_trace(go.Scatter(x=g['origin'], y=g['cov 7 ngày'], mode='lines', name=lab[v], line=dict(color=ui.variant_color(v), width=2),
                            hovertemplate='%{x|%d/%m}: %{y:.0%}<extra>' + lab[v] + '</extra>'))
    ui.end_label(df, g['origin'].iloc[-1], g['cov 7 ngày'].iloc[-1], 'trượt' if v == 'final' else 'tĩnh', ui.variant_color(v))
df.add_hline(y=target, line=dict(color=t['ink2'], width=1))
ui.style(df, height=320, ytitle=f'Tỷ lệ phủ {nominal}, trung bình 7 ngày')
df.update_yaxes(tickformat='.0%')
df.update_xaxes(tickformat='%d/%m/%y')
ui.chart(df, dd.assign(**{'phương án': dd['variant'].map(lab)}).rename(columns={'cov': 'tỷ lệ phủ trong ngày', 'width': 'độ rộng TB (kWh)'})
         [['origin', 'phương án', 'tỷ lệ phủ trong ngày', 'cov 7 ngày', 'độ rộng TB (kWh)']], name=f"ty_le_phu_ngay_{uid.replace('/', '_')}",
         note='Tỷ lệ nửa giờ có số thực nằm trong khoảng, trung bình 7 ngày.')
ui.source('đánh giá khoảng dự báo theo cấp và theo tháng trong giai đoạn đánh giá.')
