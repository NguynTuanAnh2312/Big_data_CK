import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import lib
import ui
from ui import pct, vn

ui.header('Bản đồ nhiệt 48 nửa giờ × 119 ngày',
          lead='Mỗi cột là một ngày của giai đoạn đánh giá, mỗi hàng là một nửa giờ. Bản đồ cho thấy nhịp ngày (đáy rạng sáng, đỉnh tối), nhịp mùa đông '
               'và những ngày dự báo sai nhiều (Giáng sinh, đợt lạnh).')
ps = lib.public_series()
c1, c2 = st.columns([3, 3], vertical_alignment='bottom')
options = ps['unique_id'].tolist()
uid = c1.selectbox('Nhóm trong phân cấp', options, index=options.index(st.session_state.get('node_shared', 'Total')),
                   format_func=ui.node_option(ps))
st.session_state['node_shared'] = uid
metric = c2.segmented_control('Chỉ số', ['Tải thực tế', 'Sai số (thực − dự báo)', 'Vượt cận trên'], default='Tải thực tế',
                              help='Vượt cận trên: số thực cao hơn cận trên của khoảng dự báo 80% (mức P90).') or 'Tải thực tế'
d = lib.q("SELECT f.ds, f.yhat, f.hi80, a.y FROM agg_forecasts f JOIN agg_actuals a USING (unique_id, ds) "
          "WHERE f.variant = 'final' AND f.unique_id = ? ORDER BY f.ds", [uid])
if d.empty:
    st.info('Không có dữ liệu cho nút này.')
    st.stop()
t = ui.T()
d['ds'] = pd.to_datetime(d['ds'])
start = d['ds'] - pd.Timedelta(minutes=30)
d['ngày'] = start.dt.date
d['khung'] = start.dt.strftime('%H:%M')
if metric == 'Tải thực tế':
    d['v'] = d['y']
    scale, zmid, unit = [[i / (len(t['seq']) - 1), c] for i, c in enumerate(t['seq'])], None, 'kWh'
elif metric.startswith('Sai số'):
    d['v'] = d['y'] - d['yhat']
    blue, red = t['seq'][-2], t['red']
    scale, zmid, unit = [[0, blue], [0.5, t['neutral']], [1, red]], 0.0, 'kWh'
else:
    d['v'] = (d['y'] > d['hi80']).astype(float)
    scale, zmid, unit = [[0, t['neutral']], [0.5, t['neutral']], [0.5, t['serious']], [1, t['serious']]], None, ''
m = d.pivot_table(index='khung', columns='ngày', values='v')
kw = {}
if zmid is not None:
    lim = float(np.nanpercentile(np.abs(m.to_numpy()), 99))
    kw = dict(zmin=-lim, zmax=lim, zmid=0)
fig = go.Figure(go.Heatmap(z=m.to_numpy(), x=[pd.Timestamp(c) for c in m.columns], y=m.index, colorscale=scale, xgap=1, ygap=1,
                           hovertemplate='%{x|%d/%m/%Y} · %{y}<br>%{z:.2f} ' + unit + '<extra></extra>',
                           colorbar=dict(title=unit or 'vượt', len=0.8, tickvals=[0, 1] if metric == 'Vượt cận trên' else None,
                                         ticktext=['không vượt', 'vượt'] if metric == 'Vượt cận trên' else None), **kw))
ui.style(fig, height=560, legend=False, hover='closest', top=10)
fig.update_yaxes(autorange='reversed', title='Nửa giờ bắt đầu (giờ London)', showgrid=False, dtick=4)
fig.update_xaxes(title='Ngày được dự báo', tickformat='%d/%m')
k = st.columns(3)
if metric == 'Vượt cận trên':
    ui.kpi(k[0], 'Tỷ lệ nửa giờ vượt cận trên', pct(d['v'].mean(), 1), help='Kỳ vọng khoảng 10% nếu khoảng 80% được hiệu chỉnh tốt.')
elif metric.startswith('Sai số'):
    ui.kpi(k[0], 'Sai số TB, thực − dự báo (kWh)', vn(d['v'].mean(), 2), help='Dương: dự báo thấp hơn thực tế.')
else:
    ui.kpi(k[0], 'Tải trung bình (kWh/nửa giờ)', vn(d['v'].mean(), 1))
daily = d.groupby('ngày').apply(lambda g: (g['y'] - g['yhat']).abs().sum() / g['y'].abs().sum(), include_groups=False)
ui.kpi(k[1], 'Ngày dự báo tốt nhất', f"{pd.Timestamp(daily.idxmin()):%d/%m/%Y}", help=f'Sai số nMAE {pct(daily.min(), 1)}')
ui.kpi(k[2], 'Ngày dự báo kém nhất', f"{pd.Timestamp(daily.idxmax()):%d/%m/%Y}", help=f'Sai số nMAE {pct(daily.max(), 1)}')
ui.chart(fig, m.reset_index(), name=f"ban_do_nhiet_{uid.replace('/', '_')}",
         note='Dự báo của mô hình đề xuất; mỗi cột là một ngày được dự báo lúc 00:00 cùng ngày. Thang sai số cắt ở phân vị 99% để vài ngày '
              'cực trị không làm nhạt phần còn lại.')
