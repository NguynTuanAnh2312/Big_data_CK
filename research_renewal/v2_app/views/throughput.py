import numpy as np
import plotly.graph_objects as go
import streamlit as st

from lib import COLORS, has, lineage, q

STAGE_COLORS = ['#2a78d6', '#d4a017', '#2f9e6e', '#c2408a', '#8a5cd1', '#e0662f']

L = lineage()
st.title('Throughput và scaling của hệ thống')
if not has('scaling_summary'):
    st.info('Bản trích chưa có kết quả NB25 (throughput và scaling).')
    st.stop()
env = L.get('scaling_env', {})
phys = env.get('cores_physical')
st.caption(f"Máy đo: {env.get('cpu_model', '?')} · {env.get('cores_logical', '?')} lõi logic, {phys or '?'} lõi vật lý · "
           f"Spark {env.get('pyspark', '?')} · run `{L['runs'].get('NB25', '?')}`")
s = q('SELECT * FROM scaling_summary ORDER BY job, k, partitions, n')
j6 = s[s['job'] == 'J6']
# the strong-scaling series shares one partition count with the k = 1 run; the partition sweep only varies it at the largest k
p_strong = int(j6.loc[j6['k'] == j6['k'].min(), 'partitions'].iloc[0]) if len(j6) else None
j6_strong = j6[j6['partitions'] == p_strong].sort_values('k')
if len(j6_strong):
    best = j6_strong.iloc[-1]
    c1, c2, c3 = st.columns(3)
    c1.metric('J6 "ngày mai" (median)', f"{best['median_s']:.0f} giây",
              help=f"Toàn bộ chu kỳ một ngày: đặc trưng → GBM → baseline → BU → MinT-shrink, {int(best['n_series'])} chuỗi; "
                   f"local[{int(best['k'])}], {p_strong} partition")
    c2.metric('Throughput', f"{best['forecasts_per_s']:,.0f} dự báo/s".replace(',', '.'))
    c3.metric('Chi phí', f"{best['core_s_per_1000_forecasts']:.2f} core-giây / 1.000 dự báo")

stage_cols = [c for c in j6_strong.columns if c.startswith('median_S') and j6_strong[c].notna().any()]
if stage_cols:
    st.subheader('J6 theo bước')
    fig = go.Figure()
    for i, c in enumerate(stage_cols):
        fig.add_trace(go.Bar(y=[f'local[{int(k)}]' for k in j6_strong['k']], x=j6_strong[c], orientation='h',
                             name=c.replace('median_', ''), marker_color=STAGE_COLORS[i % len(STAGE_COLORS)],
                             hovertemplate='%{y}: %{x:.1f} s<extra>' + c.replace('median_', '') + '</extra>'))
    fig.update_layout(barmode='stack', height=260, margin=dict(l=10, r=10, t=10, b=10), xaxis_title='Giây (median theo bước)')
    st.plotly_chart(fig, width='stretch')

if has('scaling_strong'):
    st.subheader('Strong scaling và Karp–Flatt')
    st_ = q('SELECT * FROM scaling_strong ORDER BY job, k')
    fig = go.Figure()
    kk = np.array(sorted(st_['k'].unique()), float)
    fig.add_trace(go.Scatter(x=kk, y=kk, mode='lines', line=dict(color=COLORS['muted'], dash='dash'), name='Tuyến tính'))
    j6s = st_[st_['job'] == 'J6']
    col = 'karp_flatt_physical' if phys and 'karp_flatt_physical' in st_ else 'karp_flatt_logical'
    if len(j6s) and np.isfinite(j6s[col].iloc[-1]):
        f = float(np.clip(j6s[col].iloc[-1], 0, 1))
        kg = np.linspace(1, kk.max(), 61)
        pe = np.minimum(kg, phys) if phys else kg
        fig.add_trace(go.Scatter(x=kg, y=1 / (f + (1 - f) / pe), mode='lines', line=dict(color='#5c6b7a', dash='dot'),
                                 name=f'Amdahl trên min(k, {phys or "k"}) lõi, f(J6) = {f:.2f}'))
    for job, c in (('J6', COLORS['forecast']), ('J2', COLORS['sn48'])):
        d = st_[st_['job'] == job]
        if len(d):
            fig.add_trace(go.Scatter(x=d['k'], y=d['speedup'], mode='lines+markers', line=dict(color=c, width=2), name=f'{job} (đo)'))
    if phys:
        fig.add_hline(y=phys, line=dict(color='#c2408a', dash='dashdot'), annotation_text='trần lõi vật lý')
    fig.update_layout(height=380, margin=dict(l=10, r=10, t=10, b=10), xaxis_title='Số lõi logic k', yaxis_title='Speedup T(1)/T(k)')
    st.plotly_chart(fig, width='stretch')
    st.dataframe(st_, hide_index=True, width='stretch')
    st.caption('Karp–Flatt e = (1/S − 1/p)/(1 − 1/p), tính với p = lõi logic và p = lõi vật lý. e không đổi theo p là phần tuần tự thật; '
               'e tăng theo p là overhead hoặc trần phần cứng. J6 là pipeline nhiều bước ngắn nên phần cố định lớn; J2 (fit mô hình '
               'local theo chuỗi) gần như song song hoàn toàn đến trần lõi vật lý.')

c4, c5 = st.columns(2)
with c4:
    if has('sizeup'):
        st.subheader('Size-up (pipeline hộ)')
        su_fit = q('SELECT * FROM sizeup').iloc[0]
        a, b = float(su_fit['a_fixed_s']), float(su_fit['b_s_per_household'])
        pts = s[s['job'] == 'J6_L4']
        pts = pts[pts['k'] == pts['k'].max()].sort_values('n')
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=pts['n'], y=pts['median_s'], mode='markers', marker=dict(color=COLORS['forecast'], size=9),
                                 error_y=dict(type='data', symmetric=False, array=pts['max_s'] - pts['median_s'],
                                              arrayminus=pts['median_s'] - pts['min_s']), name='median (min–max)'))
        ng = np.linspace(0, float(pts['n'].max()) * 1.05, 50)
        fig.add_trace(go.Scatter(x=ng, y=a + b * ng, mode='lines', line=dict(color=COLORS['actual'], width=1.5),
                                 name=f'T = {a:.1f} s + {1000 * b:.2f} s/1.000 hộ (R² = {su_fit["r2"]:.3f})'))
        fig.update_layout(height=320, margin=dict(l=10, r=10, t=10, b=10), xaxis_title='Số hộ n', yaxis_title='Giây',
                          legend=dict(orientation='h', y=-0.25))
        st.plotly_chart(fig, width='stretch')
        n_target = st.select_slider('Ngoại suy tuyến tính cho', options=[10_000, 100_000, 1_000_000, 10_000_000], value=1_000_000,
                                    format_func=lambda n: f'{n:,} hộ'.replace(',', '.'))
        st.metric('Thời gian dự kiến (cùng máy)', f'{(a + b * n_target) / 60:.1f} phút',
                  help='Ngoại suy từ 4 điểm đo ≤ 4.367 hộ; chỉ phần pipeline hộ (đặc trưng + chấm GBM), giả định chi phí tuyến tính.')
with c5:
    if has('scaling_weak'):
        st.subheader('Weak scaling')
        st.dataframe(q('SELECT config, k, n, median_s, weak_efficiency FROM scaling_weak ORDER BY k'), hide_index=True)
        st.caption('Hiệu suất > 1 nghĩa là phần cố định (đọc dữ liệu, dựng đặc trưng) chiếm phần lớn thời gian ở cỡ này, '
                   'nên tăng lõi rút ngắn cả phần cố định; weak scaling chỉ có ý nghĩa khi phần tỉ lệ với n trội hơn.')
    if has('partition_sweep'):
        st.subheader('Số partition (J6)')
        ps = q('SELECT partitions, median_s, min_s, max_s FROM partition_sweep ORDER BY partitions')
        st.dataframe(ps, hide_index=True)

st.subheader('Các điểm đo (median, CI95 theo hạng)')
st.dataframe(s, hide_index=True, width='stretch')
if has('runs'):
    st.subheader('Bảng `runs` (T9)')
    r = q('SELECT * FROM runs')
    src = st.multiselect('Nguồn', sorted(r['source'].dropna().unique()) if 'source' in r else [])
    st.dataframe(r[r['source'].isin(src)] if src else r, hide_index=True, width='stretch', height=360)
