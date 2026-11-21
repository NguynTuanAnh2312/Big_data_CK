import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

import lib
import ui
from ui import pct, vn

ui.header('Khoảng dự báo có đáng tin không?',
          lead='Khoảng 80% tốt thì khoảng 80% số nửa giờ thực tế nằm trong nó (**coverage**). Khoảng tĩnh lấy phân vị sai số của SEL '
               '(tháng 9–10, tải thấp) nên hẹp dần khi mùa đông tới; hệ thống cuối dùng **khoảng trượt**: phân vị sai số chuẩn hóa của '
               '28 lần phát hành ngay trước, chỉ từ dữ liệu đã biết lúc phát hành (D18b).')
k = st.columns(4)
ui.kpi(k[0], 'Coverage80 cấp L0', pct(lib.fact('cov.FINAL.EVAL.L0.c80'), 1),
       delta=f"khoảng tĩnh: {pct(lib.fact('cov.FINAL_static.EVAL.L0.c80'), 1)}", delta_color='off', help='Khoảng trượt của hệ thống cuối, danh định 80%, EVAL.')
ui.kpi(k[1], 'Lệch coverage80 L0–L3', f"{vn(100 * lib.fact('calib.FINAL.L0-L3.err80'), 1)} điểm %",
       delta=f"khoảng tĩnh: {vn(100 * lib.fact('calib.FINAL_static.L0-L3.err80'), 1)} điểm %", delta_color='off',
       help='Trung bình |coverage − 0,80| trên các ô cấp × tháng của EVAL.')
ui.kpi(k[2], 'Coverage80 L0, T1/14', pct(lib.fact('cov.FINAL.2014-01.L0'), 1),
       delta=f"khoảng tĩnh: {pct(lib.fact('cov.FINAL_static.2014-01.L0'), 1)}", delta_color='off', help='Tháng 01/2014, tháng lạnh nhất: khoảng tĩnh hụt rõ.')
ui.kpi(k[3], 'Coverage95 cấp hộ', pct(lib.fact('cov.FINAL.EVAL.L4.c95'), 1), help='Danh định 95%, L4, EVAL.')

t = ui.T()
METHODS = [('FINAL', 'Trượt 28 ngày theo chuỗi (đang dùng)', t['series'][0], 'circle'),
           ('FINAL_r28level', 'Trượt 28 ngày theo cấp', t['series'][2], 'square'),
           ('FINAL_static', 'Tĩnh theo SEL', t['series'][1], 'diamond')]
nominal = st.segmented_control('Mức danh định', ['80%', '95%'], default='80%') or '80%'
col, target = ('Coverage80', 0.80) if nominal == '80%' else ('Coverage95', 0.95)

# ---------------------------------------------------------------- by level
lv = lib.q("SELECT model, level, Coverage80, Coverage95, Winkler80_s48, Pinball_s48 FROM eval_level WHERE horizon_type = 'dayahead' "
           "AND \"window\" = 'EVAL' AND h_bucket = 'all' AND list_contains(?, model)", [[m for m, *_ in METHODS]])
fig = go.Figure()
for m, name, color, sym in METHODS:
    g = lv[lv['model'] == m].sort_values('level')
    fig.add_trace(go.Scatter(x=g['level'].map(ui.LEVEL_SHORT), y=g[col], mode='markers+lines', name=name, line=dict(color=color, width=1.5),
                             marker=dict(size=11, symbol=sym, color=color, line=dict(color=t['surface'], width=2)),
                             hovertemplate='%{x}: %{y:.1%}<extra>' + name + '</extra>'))
fig.add_hline(y=target, line=dict(color=t['ink2'], width=1))
fig.add_annotation(x=1, xref='paper', xanchor='right', y=target, yanchor='bottom', text=f'danh định {nominal}', showarrow=False,
                   font=dict(size=11, color=t['muted']))
ui.style(fig, height=340, xtitle='Cấp', ytitle=f'{col} trên EVAL', hover='x unified')
fig.update_yaxes(tickformat='.0%')
ui.chart(fig, lv, name='coverage_theo_cap', note='Winkler và Pinball (chuẩn hóa theo s48) trong bảng số liệu: thấp hơn là tốt hơn, phạt cả khoảng rộng lẫn điểm rơi ngoài.')

# ---------------------------------------------------------------- by month (small multiples)
if lib.has('interval_calibration'):
    st.subheader('Theo tháng: khoảng tĩnh hụt dần khi trời lạnh')
    ic = lib.q('SELECT * FROM interval_calibration ORDER BY level, month')
    ic['month'] = pd.to_datetime(ic['month'] + '-01')
    levels = sorted(ic['level'].unique())
    sf = make_subplots(rows=1, cols=len(levels), shared_yaxes=True, subplot_titles=[ui.LEVEL_SHORT[int(x)] for x in levels], horizontal_spacing=0.03)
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
    ui.chart(sf, ic, name='coverage_theo_thang')

# ---------------------------------------------------------------- one node, day by day
st.subheader('Từng ngày của một nút')
ps = lib.public_series()
options = ps['unique_id'].tolist()
uid = st.selectbox('Nút', options, index=options.index(st.session_state.get('node_shared', 'Total')),
                   format_func=lambda u: f"{ui.LEVEL_SHORT[int(ps.loc[ps['unique_id'] == u, 'level'].iloc[0])]} · {ui.node_label(u)}")
st.session_state['node_shared'] = uid
lo, hi = ('lo80', 'hi80') if nominal == '80%' else ('lo95', 'hi95')
dd = lib.q(f"SELECT f.variant, f.origin, avg(((a.y >= f.{lo}) AND (a.y <= f.{hi}))::INT) AS cov, avg(f.{hi} - f.{lo}) AS width "
           "FROM agg_forecasts f JOIN agg_actuals a USING (unique_id, ds) WHERE f.unique_id = ? AND list_contains(['final', 'd14g'], f.variant) "
           "AND a.y IS NOT NULL GROUP BY ALL ORDER BY f.origin", [uid])
dd = dd.sort_values(['variant', 'origin'])
dd['cov 7 ngày'] = dd.groupby('variant')['cov'].transform(lambda s: s.rolling(7, min_periods=1).mean())
lab = {'final': 'Khoảng trượt (hệ thống cuối)', 'd14g': 'Khoảng tĩnh (D14g, NB23)'}
df = go.Figure()
for v in ('final', 'd14g'):
    g = dd[dd['variant'] == v]
    df.add_trace(go.Scatter(x=g['origin'], y=g['cov 7 ngày'], mode='lines', name=lab[v], line=dict(color=ui.variant_color(v), width=2),
                            hovertemplate='%{x|%d/%m}: %{y:.0%}<extra>' + lab[v] + '</extra>'))
    ui.end_label(df, g['origin'].iloc[-1], g['cov 7 ngày'].iloc[-1], 'trượt' if v == 'final' else 'tĩnh', ui.variant_color(v))
df.add_hline(y=target, line=dict(color=t['ink2'], width=1))
ui.style(df, height=320, ytitle=f'Coverage{nominal[:2]} trượt 7 ngày')
df.update_yaxes(tickformat='.0%')
df.update_xaxes(tickformat='%d/%m/%y')
ui.chart(df, dd.assign(phương_án=dd['variant'].map(lab))[['origin', 'phương_án', 'cov', 'cov 7 ngày', 'width']], name=f"coverage_ngay_{uid.replace('/', '_')}",
         note='Tỷ lệ nửa giờ thực tế nằm trong khoảng, trung bình trượt 7 ngày. Cột "width" trong bảng là độ rộng trung bình của khoảng (kWh).')
ui.source('NB23b (interval_calibration, eval_level); RP1/03_NUMBERS.json → cov.*, calib.*.')
