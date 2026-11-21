import numpy as np
import plotly.graph_objects as go
import streamlit as st

import lib
import ui
from ui import pct, vn

L = lib.lineage()
ui.header('Gộp hộ và sàn sai số',
          lead='Mỗi điểm nhỏ là một **nhóm hộ chọn ngẫu nhiên** (19 cỡ nhóm từ 1 đến 4.000 hộ, mỗi cỡ 50 nhóm). Sai số tương đối giảm theo '
               '**luật lũy thừa** khi gộp thêm hộ, rồi chạm **sàn**: phần sai số chung của mọi hộ (thời tiết, sự kiện) không triệt tiêu khi gộp.',
          tags=[ui.tag('Giả thuyết 1 · tiêu chí đặt trước', 'green', ':material/check_circle:')])
c1, c2 = st.columns(2, vertical_alignment='bottom')
models = lib.q('SELECT DISTINCT model FROM curve_fit ORDER BY model')['model'].tolist()
names = {'GBM_L4_kwh_BU': 'GBM cấp hộ, cộng lên', 'SN48': 'Lặp lại hôm qua'}
primary = L.get('curve_primary_model', models[0])
model = c1.selectbox('Mô hình', models, index=models.index(primary) if primary in models else 0, format_func=lambda m: names.get(m, m))
metric = c2.segmented_control('Chỉ số', ['cv_rmse', 'nmae'], default='cv_rmse', format_func={'cv_rmse': 'CV(RMSE)', 'nmae': 'nMAE'}.get) or 'cv_rmse'
g = lib.q(f"SELECT N, W, {metric} AS v, level FROM curve_groups WHERE model = ? AND \"window\" = 'EVAL'", [model])
rnd, nodes = g[g['level'] == 9], g[g['level'] <= 3]
b = lib.q(f"SELECT N, W_median, {'cv' if metric == 'cv_rmse' else 'nmae'}_median AS med FROM curve_by_N WHERE model = ? AND \"window\" = 'EVAL' ORDER BY N", [model])
band = rnd.groupby('N')['v'].quantile([0.05, 0.95]).unstack().reset_index().merge(b, on='N')
f = lib.q('SELECT * FROM curve_fit WHERE model = ? AND "window" = \'EVAL\' AND metric = ?', [model, metric]).iloc[0]

k = st.columns(4)
ci = lambda lo, hi, fn: f'khoảng tin cậy 95%: [{fn(lo)}; {fn(hi)}]' if np.isfinite(lo) and np.isfinite(hi) else None
ui.kpi(k[0], 'Số mũ p', vn(f['p'], 3), help='p = 1 nếu sai số các hộ độc lập; p < 1 nghĩa là giảm chậm hơn vì các hộ cùng chịu tác động chung.')
k[0].caption(ci(f.get('p_lo', np.nan), f.get('p_hi', np.nan), lambda x: vn(x, 3)) or '')
ui.kpi(k[1], 'Sàn sai số', pct(f['sqrt_a1'], 2), help='Mức sai số còn lại khi số hộ tiến tới vô cùng (√α₁ trong công thức).')
k[1].caption(ci(f.get('sqrt_a1_lo', np.nan), f.get('sqrt_a1_hi', np.nan), lambda x: pct(x, 2)) or '')
ui.kpi(k[2], 'Điểm cân bằng', f"≈ {vn(f['W_star_households'], 0)} hộ",
       help=f"Tải {vn(f['W_star_kwh_per_h'], 0)} kWh/giờ: tại đây phần sai số riêng của từng hộ bằng phần sàn chung. Trên mức này, gộp thêm hộ ít tác dụng.")
k[2].caption(ci(f.get('households_lo', np.nan), f.get('households_hi', np.nan), lambda x: vn(x, 0)) or '')
ui.kpi(k[3], 'CV(RMSE) 1 → 4.000 hộ', f"{pct(lib.fact('curve.gbm.cv.N1'), 0)} → {pct(lib.fact('curve.gbm.cv.N4000'), 1)}",
       help='Trung vị các nhóm ngẫu nhiên, GBM cấp hộ cộng lên, giai đoạn đánh giá.')

t = ui.T()
fig = go.Figure()
fig.add_trace(go.Scatter(x=2 * rnd['W'], y=100 * rnd['v'], mode='markers', marker=dict(size=4, color=ui.rgba(t['series'][0], 0.28)),
                         name='Một nhóm hộ ngẫu nhiên', customdata=rnd['N'], hovertemplate='%{customdata} hộ<br>tải %{x:.2f} kWh/giờ<br>sai số %{y:.1f}%<extra></extra>'))
fig.add_trace(go.Scatter(x=2 * band['W_median'], y=100 * band[0.95], mode='lines', line=dict(width=0), hoverinfo='skip', showlegend=False))
fig.add_trace(go.Scatter(x=2 * band['W_median'], y=100 * band[0.05], mode='lines', line=dict(width=0), fill='tonexty',
                         fillcolor=ui.rgba(t['series'][0], 0.14), hoverinfo='skip', name='Dải 5–95% theo cỡ nhóm'))
fig.add_trace(go.Scatter(x=2 * b['W_median'], y=100 * b['med'], mode='lines+markers', line=dict(color=t['series'][0], width=2),
                         marker=dict(size=7), name='Trung vị theo cỡ nhóm', customdata=b['N'], hovertemplate='%{customdata} hộ: %{y:.1f}%<extra></extra>'))
wg = np.logspace(np.log10(rnd['W'].min()), np.log10(rnd['W'].max() * 1.5), 200)
fig.add_trace(go.Scatter(x=2 * wg, y=100 * np.sqrt(f['a0'] * wg ** -f['p'] + f['a1']), mode='lines', line=dict(color=t['ink'], width=1.8),
                         name=f"Đường khớp √(α₀/W^p + α₁), p = {vn(f['p'], 2)}", hoverinfo='skip'))
w0, c0 = float(b['W_median'].iloc[0]), float(b['med'].iloc[0])
fig.add_trace(go.Scatter(x=2 * wg, y=100 * c0 * (wg / w0) ** -0.5, mode='lines', line=dict(color=t['muted'], width=1.2, dash='dash'),
                         name='Độ dốc −½ (nếu sai số các hộ độc lập)', hoverinfo='skip'))
if metric == 'cv_rmse':
    fig.add_trace(go.Scatter(x=2 * wg, y=np.sqrt(3562.0 / (2 * wg) + 41.9), mode='lines', line=dict(color=t['muted'], width=1.4, dash='dot'),
                             name='Sevlian & Rajagopal, PG&E (tham chiếu)', hoverinfo='skip'))
fig.add_hline(y=100 * f['sqrt_a1'], line=dict(color=t['axis'], width=1))
fig.add_annotation(x=0, xref='paper', xanchor='left', y=np.log10(100 * f['sqrt_a1']), yanchor='top', showarrow=False,
                   text=f"sàn √α₁ = {pct(f['sqrt_a1'], 2)}", font=dict(size=11, color=t['muted']))
# real nodes: at most three hues in an all-pairs scatter; the level is carried by the marker shape as well
sym = {0: ('star', 16, t['series'][1], 'Toàn hệ thống'), 1: ('diamond', 11, t['series'][2], 'Biểu giá'),
       2: ('triangle-up', 11, t['series'][2], 'Nhóm dân cư'), 3: ('square-open', 8, t['ink2'], 'Lộ')}
for lvl, (s, size, col, name) in sym.items():
    nd = nodes[nodes['level'] == lvl]
    fig.add_trace(go.Scatter(x=2 * nd['W'], y=100 * nd['v'], mode='markers', name=name,
                             marker=dict(symbol=s, size=size, color=col, line=dict(color=t['surface'] if 'open' not in s else col, width=1.5)),
                             hovertemplate=name + '<br>tải %{x:.1f} kWh/giờ<br>sai số %{y:.1f}%<extra></extra>'))
ui.style(fig, height=580, hover='closest', xtitle='Tải trung bình của nhóm (kWh/giờ, thang log)',
         ytitle=('CV(RMSE)' if metric == 'cv_rmse' else 'nMAE') + ' ngày tới (%, thang log)')
fig.update_xaxes(type='log', showgrid=True, dtick=1)
fig.update_yaxes(type='log', tickvals=[1, 2, 5, 10, 20, 50, 100, 200], ticktext=['1', '2', '5', '10', '20', '50', '100', '200'])
# replay: households are pooled step by step; the median walks down the power law and flattens on the floor
mname = 'CV(RMSE)' if metric == 'cv_rmse' else 'nMAE'
frames, labels = [], []
for k, n in enumerate(b['N']):
    r, bb, bd = rnd[rnd['N'] <= n], b.iloc[:k + 1], band.iloc[:k + 1]
    frames.append(go.Frame(name=str(k), traces=[0, 1, 2, 3], data=[
        go.Scatter(x=2 * r['W'], y=100 * r['v'], customdata=r['N']),
        go.Scatter(x=2 * bd['W_median'], y=100 * bd[0.95]),
        go.Scatter(x=2 * bd['W_median'], y=100 * bd[0.05]),
        go.Scatter(x=2 * bb['W_median'], y=100 * bb['med'], customdata=bb['N'])]))
    labels.append(f"Nhóm {vn(n, 0)} hộ · {mname} trung vị {pct(float(bb['med'].iloc[-1]), 1)} · sàn {pct(f['sqrt_a1'], 2)}")
ui.player(fig, frames, labels, frame_ms=380, play='▶ Gộp dần hộ', pad_top=78)
fig.update_layout(height=720)
ui.chart(fig, b.merge(band[['N', 0.05, 0.95]], on='N').rename(columns={0.05: 'p05', 0.95: 'p95'}), name=f'duong_cong_quy_mo_{model}_{metric}',
         note='Từ 1.000 hộ trở lên, các nhóm lấy từ cùng 4.367 hộ nên chồng lấn nhiều, và dải ở đầu lớn đánh giá thấp biến thiên thật. '
              'Giả thuyết 1 đã được kiểm lại với nhóm không chồng lấn và bootstrap theo tuần (trang "Kiểm tra độ vững").')
h1 = L.get('h1')
if h1 and model == h1['model'] and metric == 'cv_rmse':
    ok = h1['supported']
    (st.success if ok else st.warning)(
        f"Giả thuyết 1 {'đạt tiêu chí' if ok else 'không đạt tiêu chí'}: cận trên khoảng tin cậy của số mũ p = {vn(h1['p_hi'], 3)} "
        f"{'<' if h1['p_below_1'] else '≥'} 1 và cận dưới của sàn = {pct(h1['sqrt_a1_lo'], 2)} {'>' if h1['floor_positive'] else '='} 0.",
        icon=':material/check_circle:' if ok else ':material/warning:')
st.markdown(f"**Ý nghĩa vận hành:** ở một lộ khoảng 50 hộ, sai số còn khoảng {pct(lib.fact('curve.gbm.cv.N50'), 0)}; với trạm trên "
            f"khoảng {vn(lib.fact('h1.W_star_households'), 0)} hộ, muốn giảm sai số phải thêm **thông tin mới** chứ gộp thêm hộ không còn mấy tác dụng. "
            f"GBM tốt hơn cách lặp lại hôm qua ở mọi cỡ nhóm: giảm sai số {pct(lib.fact('curve.skill.N1'), 0)} ở 1 hộ, "
            f"{pct(lib.fact('curve.skill.N4000'), 0)} ở 4.000 hộ.")
