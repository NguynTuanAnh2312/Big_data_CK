import numpy as np
import pandas as pd
import plotly.express as px
import streamlit as st

from lib import public_series, q

st.title('Heatmap 48 khe × ngày')
ps = public_series()
c1, c2 = st.columns([3, 2])
node = c1.selectbox('Nút', ps['unique_id'].tolist(), index=0)
metric = c2.radio('Chỉ số', ['Thực tế', 'Sai số (thực tế − P50)', 'Vượt P90'], horizontal=True)
d = q("SELECT f.ds, f.yhat, f.hi80, a.y FROM agg_forecasts f JOIN agg_actuals a USING (unique_id, ds) "
      "WHERE f.variant = 'final' AND f.unique_id = ? ORDER BY f.ds", [node])
if d.empty:
    st.info('Không có dữ liệu cho nút này.')
    st.stop()
d['ds'] = pd.to_datetime(d['ds'])
d['day'] = (d['ds'] - pd.Timedelta(minutes=30)).dt.date
d['slot'] = ((d['ds'] - pd.Timedelta(minutes=30)).dt.hour * 2 + (d['ds'] - pd.Timedelta(minutes=30)).dt.minute // 30)
if metric == 'Thực tế':
    d['v'], scale, mid = d['y'], 'Blues', None
elif metric.startswith('Sai số'):
    d['v'], scale, mid = d['y'] - d['yhat'], 'RdBu_r', 0.0
else:
    d['v'], scale, mid = (d['y'] > d['hi80']).astype(float), [[0, '#f2f4f7'], [1, '#e0662f']], None
m = d.pivot_table(index='slot', columns='day', values='v')
kw = dict(color_continuous_midpoint=mid) if mid is not None else {}
if mid is not None:
    lim = float(np.nanmax(np.abs(m.to_numpy())))
    kw.update(zmin=-lim, zmax=lim)
fig = px.imshow(m, aspect='auto', color_continuous_scale=scale, origin='lower',
                labels=dict(x='Ngày (origin)', y='Khe nửa giờ (UTC, 0 = 00:00–00:30)', color=metric), **kw)
fig.update_layout(height=520, margin=dict(l=10, r=10, t=10, b=10))
st.plotly_chart(fig, width='stretch')
if metric == 'Vượt P90':
    st.caption(f"Tỷ lệ khe vượt P90: {100 * d['v'].mean():.1f}% (danh định 10%).")
st.caption('Dự báo của hệ thống cuối, origin trên EVAL; mỗi cột là một ngày được dự báo lúc 00:00 cùng ngày.')
