import numpy as np
import plotly.graph_objects as go
import streamlit as st

from lib import COLORS, has, lineage, q

L = lineage()
st.title('Throughput và scaling của hệ thống')
if not has('scaling_summary'):
    st.info('Bản trích chưa có kết quả NB25 (throughput và scaling).')
    st.stop()
env = L.get('scaling_env', {})
st.caption(f"Máy đo: {env.get('cpu_model', '?')} · {env.get('cores_logical', '?')} lõi logic, {env.get('cores_physical', '?')} lõi vật lý · "
           f"Spark {env.get('pyspark', '?')} · run `{L['runs'].get('NB25', '?')}`")
s = q('SELECT * FROM scaling_summary ORDER BY job, k, partitions, n')
j6 = s[(s['job'] == 'J6')].sort_values(['k', 'partitions'])
if len(j6):
    best = j6.sort_values('k').iloc[-1]
    c1, c2, c3 = st.columns(3)
    c1.metric('J6 "ngày mai" (median)', f"{best['median_s'] / 60:.2f} phút", help=f"local[{int(best['k'])}], {int(best['partitions'])} partition")
    c2.metric('Throughput', f"{best['forecasts_per_s']:,.0f} dự báo/s".replace(',', '.'))
    c3.metric('Chi phí', f"{best['core_s_per_1000_forecasts']:.3f} core-giây / 1.000 dự báo")

if has('scaling_strong'):
    st.subheader('Strong scaling và Karp–Flatt')
    st_ = q('SELECT * FROM scaling_strong ORDER BY job, k')
    fig = go.Figure()
    kk = np.array(sorted(st_['k'].unique()), float)
    fig.add_trace(go.Scatter(x=kk, y=kk, mode='lines', line=dict(color=COLORS['muted'], dash='dash'), name='Tuyến tính'))
    j6s = st_[st_['job'] == 'J6']
    if len(j6s) and np.isfinite(j6s['karp_flatt_logical'].iloc[-1]):
        f = float(np.clip(j6s['karp_flatt_logical'].iloc[-1], 0, 1))
        kg = np.linspace(1, kk.max(), 50)
        fig.add_trace(go.Scatter(x=kg, y=1 / (f + (1 - f) / kg), mode='lines', line=dict(color='#5c6b7a', dash='dot'),
                                 name=f'Amdahl, f = {f:.2f}'))
    for job, col in (('J6', COLORS['forecast']), ('J2', COLORS['sn48'])):
        d = st_[st_['job'] == job]
        if len(d):
            fig.add_trace(go.Scatter(x=d['k'], y=d['speedup'], mode='lines+markers', line=dict(color=col, width=2), name=f'{job} (đo)'))
    if env.get('cores_physical'):
        fig.add_hline(y=env['cores_physical'], line=dict(color='#c2408a', dash='dashdot'), annotation_text='trần lõi vật lý')
    fig.update_layout(height=380, margin=dict(l=10, r=10, t=10, b=10), xaxis_title='Số lõi logic k', yaxis_title='Speedup T(1)/T(k)')
    st.plotly_chart(fig, width='stretch')
    st.dataframe(st_, hide_index=True, width='stretch')
    st.caption('Karp–Flatt e = (1/S − 1/p)/(1 − 1/p), tính với p = lõi logic và p = lõi vật lý. e không đổi theo p là phần tuần tự thật; '
               'e tăng theo p là overhead hoặc trần phần cứng.')

st.subheader('Các điểm đo (median, CI95 theo hạng)')
st.dataframe(s, hide_index=True, width='stretch')
c4, c5 = st.columns(2)
with c4:
    if has('sizeup'):
        st.subheader('Size-up')
        st.dataframe(q('SELECT * FROM sizeup'), hide_index=True)
with c5:
    if has('scaling_weak'):
        st.subheader('Weak scaling')
        st.dataframe(q('SELECT * FROM scaling_weak'), hide_index=True)
if has('runs'):
    st.subheader('Bảng `runs` (T9)')
    r = q('SELECT * FROM runs')
    src = st.multiselect('Nguồn', sorted(r['source'].dropna().unique()) if 'source' in r else [])
    st.dataframe(r[r['source'].isin(src)] if src else r, hide_index=True, width='stretch', height=360)
