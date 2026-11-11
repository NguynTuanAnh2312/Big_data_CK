import numpy as np
import plotly.graph_objects as go
import streamlit as st

from lib import COLORS, lineage, q, rgba

L = lineage()
st.title('Vì sao quy mô lớn: sai số theo cỡ tổng hợp')
st.write('Mỗi điểm là một nhóm hộ ngẫu nhiên (19 cỡ N từ 1 đến 4.000, mỗi cỡ 50 nhóm). Sai số tương đối giảm theo luật lũy thừa '
         'khi cộng nhiều hộ, rồi chạm sàn: phần sai số không giảm được bằng cách cộng thêm hộ.')
c1, c2 = st.columns(2)
models = q('SELECT DISTINCT model FROM curve_fit ORDER BY model')['model'].tolist()
model = c1.selectbox('Mô hình', models, index=models.index(L.get('curve_primary_model', models[0])) if L.get('curve_primary_model') in models else 0)
metric = c2.radio('Chỉ số', ['cv_rmse', 'nmae'], horizontal=True, format_func={'cv_rmse': 'CV(RMSE)', 'nmae': 'nMAE'}.get)
g = q(f"SELECT N, W, {metric} AS v, level FROM curve_groups WHERE model = ? AND \"window\" = 'EVAL'", [model])
rnd, nodes = g[g['level'] == 9], g[g['level'] <= 3]
b = q(f"SELECT N, W_median, {'cv' if metric == 'cv_rmse' else 'nmae'}_median AS med FROM curve_by_N WHERE model = ? AND \"window\" = 'EVAL' ORDER BY N",
      [model])
band = rnd.groupby('N')['v'].quantile([0.05, 0.95]).unstack().reset_index().merge(b, on='N')
f = q('SELECT * FROM curve_fit WHERE model = ? AND "window" = \'EVAL\' AND metric = ?', [model, metric]).iloc[0]
fig = go.Figure()
fig.add_trace(go.Scatter(x=2 * rnd['W'], y=100 * rnd['v'], mode='markers', marker=dict(size=4, color=rgba(COLORS['forecast'], 0.25)),
                         name='Một nhóm ngẫu nhiên', hovertemplate='N=%{customdata}<br>W=%{x:.2f} kWh/h<br>%{y:.1f}%<extra></extra>',
                         customdata=rnd['N']))
fig.add_trace(go.Scatter(x=2 * band['W_median'], y=100 * band[0.95], mode='lines', line=dict(width=0), hoverinfo='skip', showlegend=False))
fig.add_trace(go.Scatter(x=2 * band['W_median'], y=100 * band[0.05], mode='lines', line=dict(width=0), fill='tonexty',
                         fillcolor=rgba(COLORS['forecast'], 0.16), hoverinfo='skip', name='Dải 5–95% theo N'))
fig.add_trace(go.Scatter(x=2 * b['W_median'], y=100 * b['med'], mode='lines+markers', line=dict(color=COLORS['forecast'], width=2),
                         name='Trung vị theo N'))
wg = np.logspace(np.log10(rnd['W'].min()), np.log10(rnd['W'].max() * 1.5), 200)
fig.add_trace(go.Scatter(x=2 * wg, y=100 * np.sqrt(f['a0'] * wg ** -f['p'] + f['a1']), mode='lines', line=dict(color=COLORS['actual'], width=1.6),
                         name=f"Fit √(α₀/W^p + α₁), p = {f['p']:.2f}"))
w0, c0 = float(b['W_median'].iloc[0]), float(b['med'].iloc[0])
fig.add_trace(go.Scatter(x=2 * wg, y=100 * c0 * (wg / w0) ** -0.5, mode='lines', line=dict(color=COLORS['muted'], width=1, dash='dash'),
                         name='Độ dốc −½ (sai số các hộ độc lập)'))
if metric == 'cv_rmse':
    fig.add_trace(go.Scatter(x=2 * wg, y=np.sqrt(3562.0 / (2 * wg) + 41.9), mode='lines', line=dict(color='#5c6b7a', width=1.4, dash='dot'),
                             name='Sevlian & Rajagopal, day-ahead (PG&E)'))
sym = {0: ('star', 14, '#e0662f', 'L0 Tổng'), 1: ('diamond', 10, '#8a5cd1', 'L1 Tariff'), 2: ('triangle-up', 10, '#c2408a', 'L2 Tariff×ACORN'),
       3: ('square', 7, '#2f9e6e', 'L3 pseudo-feeder')}
for lvl, (s, size, col, name) in sym.items():
    nd = nodes[nodes['level'] == lvl]
    fig.add_trace(go.Scatter(x=2 * nd['W'], y=100 * nd['v'], mode='markers', marker=dict(symbol=s, size=size, color=col,
                             line=dict(color='white', width=0.6)), name=name))
fig.update_xaxes(type='log', title='Tải trung bình W (kWh/h, EVAL)')
fig.update_yaxes(type='log', title=('CV(RMSE)' if metric == 'cv_rmse' else 'nMAE') + ' day-ahead (%)')
fig.update_layout(height=560, margin=dict(l=10, r=10, t=10, b=10))
st.plotly_chart(fig, width='stretch')
st.caption('Cảnh báo chồng lấn: ở N ≥ 1.000 các nhóm lấy từ pool 4.367 hộ chồng lấn rất nhiều, nên dải ở đầu lớn đánh giá thấp '
           'biến thiên của quần thể và không được đọc là bất định của quần thể.')

ci = lambda lo, hi, fmt: f' [{fmt.format(lo)}; {fmt.format(hi)}]' if np.isfinite(lo) and np.isfinite(hi) else ''
m1, m2, m3 = st.columns(3)
m1.metric('Số mũ p', f"{f['p']:.3f}", help='p = 1 nếu sai số các hộ độc lập; p < 1 nghĩa là giảm chậm hơn.')
m1.caption('CI95' + ci(f.get('p_lo', np.nan), f.get('p_hi', np.nan), '{:.3f}'))
m2.metric('Sàn √α₁', f"{100 * f['sqrt_a1']:.2f}%")
m2.caption('CI95' + ci(100 * f.get('sqrt_a1_lo', np.nan), 100 * f.get('sqrt_a1_hi', np.nan), '{:.2f}%'))
m3.metric('Tải tới hạn W*', f"{f['W_star_kwh_per_h']:.0f} kWh/h", help='Tải mà tại đó phần giảm được bằng phần sàn.')
m3.caption(f"≈ {f['W_star_households']:.0f} hộ" + ci(f.get('households_lo', np.nan), f.get('households_hi', np.nan), '{:.0f}'))
h1 = L.get('h1')
if h1 and model == h1['model'] and metric == 'cv_rmse':
    st.success(f"H1 {'được ủng hộ' if h1['supported'] else 'không được ủng hộ'}: cận trên CI của p = {h1['p_hi']:.3f} "
               f"{'<' if h1['p_below_1'] else '≥'} 1 và cận dưới của sàn = {100 * h1['sqrt_a1_lo']:.2f}% "
               f"{'>' if h1['floor_positive'] else '='} 0 (run `{L['runs'].get('NB24', '?')}`).")
