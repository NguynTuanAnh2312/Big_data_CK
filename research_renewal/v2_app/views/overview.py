import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import lib
import ui
from ui import pct, vn

L = lib.lineage()
FINAL = L['variants']['final']
ui.header('Dự báo ngày mai',
          lead='Dự báo 48 nửa giờ của một ngày cho một nhóm trong phân cấp, kèm khoảng dự báo 80% và 95%. Chế độ **Vận hành** chỉ hiện '
               'những gì đã biết lúc phát hành; chế độ **Đánh giá** hiện thêm số thực của ngày được dự báo.',
          tags=[ui.tag('Mô hình đề xuất: GBM + điều hòa MinT, khoảng dự báo cập nhật mỗi ngày', 'blue', ':material/bolt:')])

ps = lib.public_series()
c1, c2, c3, c4 = st.columns([2, 3, 2, 3], vertical_alignment='bottom')
origin = ui.origin_picker(c1)
options = ps['unique_id'].tolist()
uid = c2.selectbox('Nhóm trong phân cấp', options, index=options.index(st.session_state.get('node_shared', 'Total')),
                   format_func=ui.node_option(ps))
st.session_state['node_shared'] = uid
mode = c3.segmented_control('Chế độ', ['Vận hành', 'Đánh giá'], default='Đánh giá', help='Vận hành: không hiện số thực sau thời điểm phát hành.')
extras = c4.pills('Hiện thêm', ['Lặp lại hôm qua', 'Tuần trước'], selection_mode='multi',
                  help='Lặp lại hôm qua: cách dự báo đơn giản nhất, dùng làm mốc so sánh. Tuần trước: tải thực cùng ngày tuần trước.')
evaluation = mode != 'Vận hành'
o = pd.Timestamp(origin)
row = lib.node(uid)

fc = lib.forecast(uid, o, ['final', 'sn48'])
f = fc[fc['variant'] == 'final'].sort_values('ds')
sn = fc[fc['variant'] == 'sn48'].sort_values('ds')
act_day = lib.actuals(uid, o, o + pd.Timedelta(days=1))
hist = lib.actuals(uid, o - pd.Timedelta(days=2), o)
week = lib.actuals(uid, o - pd.Timedelta(days=7), o - pd.Timedelta(days=6))


def trailing(days=7):
    d = lib.q('SELECT sum(sae) / nullif(sum(say), 0) AS nmae FROM eval_daily_series WHERE variant = ? AND unique_id = ? '
              'AND origin < ? AND origin >= ?', ['final', uid, o, o - pd.Timedelta(days=days)])
    v = d['nmae'].iloc[0] if len(d) else None
    return float(v) if v is not None and pd.notna(v) else None


# ---------------------------------------------------------------- KPI row
pk = f.loc[f['yhat'].idxmax()]
k = st.columns(4)
ui.kpi(k[0], 'Đỉnh dự báo', f"{vn(pk['yhat'], 1)} kWh", delta=f"lúc {ui.slot_label(pk['ds'])}", delta_color='off',
       help=f"Dự báo của nửa giờ cao nhất, khung {ui.slot_label(pk['ds'])}; khoảng 80%: {vn(pk['lo80'], 1)} – {vn(pk['hi80'], 1)} kWh.")
ui.kpi(k[1], 'Điện năng cả ngày', f"{vn(f['yhat'].sum() / 1000, 2)} MWh" if f['yhat'].sum() >= 1000 else f"{vn(f['yhat'].sum(), 0)} kWh",
       help='Tổng 48 giá trị dự báo. Khoảng của tổng ngày không bằng tổng các khoảng nửa giờ nên không hiển thị.')
tr = trailing()
ui.kpi(k[2], 'Sai số 7 ngày trước', pct(tr, 1) if tr is not None else '—',
       help='Sai số nMAE (tổng |sai số| / tổng tải) của 7 lần phát hành trước ngày này, đã biết số thực lúc phát hành.')
if evaluation and act_day['y'].notna().any():
    j = f.merge(act_day, on='ds')
    nmae = float((j['y'] - j['yhat']).abs().sum() / j['y'].abs().sum())
    inside = float(((j['y'] >= j['lo80']) & (j['y'] <= j['hi80'])).mean())
    ui.kpi(k[3], 'Sai số ngày này', pct(nmae, 1), delta=f'{pct(inside, 0)} trong khoảng 80%', delta_color='off',
           help='Chỉ có ở chế độ Đánh giá: so dự báo với số thực của chính ngày được dự báo.')
else:
    ui.kpi(k[3], 'Sai số ngày này', '—', help='Chuyển sang chế độ Đánh giá để so với số thực.')

# ---------------------------------------------------------------- main chart
t = ui.T()
col = ui.variant_color('final')
fig = go.Figure()
ui.add_band(fig, f['ds'], f['lo95'], f['hi95'], ui.rgba(col, 0.12), 'Khoảng 95%', 'b95')
ui.add_band(fig, f['ds'], f['lo80'], f['hi80'], ui.rgba(col, 0.26), 'Khoảng 80%', 'b80')
if 'Tuần trước' in (extras or []) and len(week):
    fig.add_trace(go.Scatter(x=week['ds'] + pd.Timedelta(days=7), y=week['y'], mode='lines', name='Thực tế cùng ngày tuần trước',
                             line=dict(color=t['muted'], width=1.5, dash='dot'), hovertemplate='%{y:.1f} kWh'))
if 'Lặp lại hôm qua' in (extras or []):
    fig.add_trace(go.Scatter(x=sn['ds'], y=sn['yhat'], mode='lines', name='Lặp lại hôm qua', line=dict(color=t['muted'], width=2, dash='dash'),
                             hovertemplate='%{y:.1f} kWh'))
fig.add_trace(go.Scatter(x=f['ds'], y=f['yhat'], mode='lines', name='Dự báo', line=dict(color=col, width=2.5), hovertemplate='%{y:.1f} kWh'))
fig.add_trace(go.Scatter(x=hist['ds'], y=hist['y'], mode='lines', name='Thực tế (đã biết)', line=dict(color=t['ink'], width=1.6),
                         hovertemplate='%{y:.1f} kWh'))
if evaluation:
    fig.add_trace(go.Scatter(x=act_day['ds'], y=act_day['y'], mode='lines+markers', name='Thực tế ngày được dự báo',
                             line=dict(color=t['ink'], width=1.6), marker=dict(size=5, color=t['ink']), hovertemplate='%{y:.1f} kWh'))
fig.add_vline(x=o, line=dict(color=t['axis'], width=1.5))
fig.add_annotation(x=o, y=0, yref='paper', yanchor='bottom', text='phát hành 00:00', showarrow=False, xanchor='left', xshift=4, yshift=4,
                   font=dict(size=11, color=t['muted']))
fig.add_annotation(x=pk['ds'], y=pk['hi80'], text=f"Đỉnh {vn(pk['yhat'], 1)} kWh", showarrow=True, arrowhead=0, ay=-28, ax=0,
                   arrowcolor=t['axis'], font=dict(size=12, color=t['ink2']))
ui.style(fig, height=440, ytitle='kWh mỗi nửa giờ')
fig.update_xaxes(tickformat='%H:%M\n%d/%m')
# replay: the actual load of the forecast day arrives half-hour by half-hour against the bands issued at 00:00
jj = f[['ds', 'yhat', 'lo80', 'hi80']].merge(act_day, on='ds').dropna(subset=['y']).sort_values('ds').reset_index(drop=True)
if evaluation and len(jj):
    frames, labels = [], []
    for k in range(len(jj) + 1):
        part = jj.iloc[:k]
        frames.append(go.Frame(name=str(k), data=[go.Scatter(x=part['ds'], y=part['y'])], traces=[len(fig.data) - 1]))
        if k == 0:
            labels.append('00:00 · chưa có số thực của ngày này')
            continue
        end = part['ds'].iloc[-1] + pd.Timedelta(minutes=30)
        err = float((part['y'] - part['yhat']).abs().sum() / part['y'].abs().sum())
        hit = int(((part['y'] >= part['lo80']) & (part['y'] <= part['hi80'])).sum())
        labels.append(f"Đến {'24:00' if end.normalize() > o else f'{end:%H:%M}'} · sai số lũy kế {pct(err, 1)} · "
                      f"{hit}/{k} trong khoảng 80%")
    ui.player(fig, frames, labels, frame_ms=80, pad_top=46)
    fig.update_layout(height=570)
tab = f[['ds', 'yhat', 'lo80', 'hi80', 'lo95', 'hi95']].merge(act_day, on='ds', how='left') if evaluation else f[['ds', 'yhat', 'lo80', 'hi80', 'lo95', 'hi95']]
tab = tab.assign(khung=tab['ds'].map(ui.slot_label)).rename(columns={'yhat': 'dự báo', 'y': 'thực tế'})
st.markdown(f"**{ui.LEVEL_NAMES[int(row['level'])]} · {ui.node_label(uid)}** · {vn(row['n_households'], 0)} hộ")
ui.chart(fig, tab, name=f"du_bao_{uid.replace('/', '_')}_{o:%Y%m%d}", note=lib.origin_caption(o))

# ---------------------------------------------------------------- the node's children
kids = lib.children(uid)
if len(kids):
    st.subheader('Các nhóm con trong ngày này')
    kf = lib.q("SELECT unique_id, sum(yhat) AS p50, max(yhat) AS peak FROM agg_forecasts WHERE variant = 'final' AND origin = ? "
               "AND list_contains(?, unique_id) GROUP BY unique_id", [o, kids['unique_id'].tolist()])
    kf = kf.merge(kids[['unique_id', 'n_households']], on='unique_id').sort_values('p50', ascending=True)
    kf['tên'] = kf['unique_id'].map(ui.short_label)
    cf = go.Figure(go.Bar(y=kf['tên'], x=kf['p50'], orientation='h', marker=dict(color=col, cornerradius=4), width=0.55,
                          text=[vn(v, 0) + ' kWh' for v in kf['p50']], textposition='outside', cliponaxis=False,
                          customdata=np.stack([kf['n_households'], kf['peak']], axis=1),
                          hovertemplate='%{y}: %{x:,.0f} kWh/ngày · %{customdata[0]} hộ · đỉnh %{customdata[1]:.1f} kWh<extra></extra>'))
    total = float(f['yhat'].sum())
    ui.style(cf, height=max(180, 34 * len(kf) + 70), legend=False, xtitle='Điện năng dự báo cả ngày (kWh)', hover='closest')
    cf.update_xaxes(showgrid=True, tickformat=',.0f', range=[0, float(kf['p50'].max()) * 1.3])
    cf.update_yaxes(showgrid=False)
    ui.chart(cf, kf[['unique_id', 'n_households', 'p50', 'peak']].rename(columns={'p50': 'điện năng cả ngày (kWh)', 'peak': 'đỉnh (kWh)'}),
             name=f"nut_con_{uid.replace('/', '_')}",
             note=f"Tổng các nhóm con = {vn(kf['p50'].sum(), 0)} kWh; nhóm cha = {vn(total, 0)} kWh (cộng khớp). "
                  'Chọn một nhóm con ở ô "Nhóm trong phân cấp" phía trên để xem dự báo chi tiết.')
elif int(row['level']) == 3:
    st.info('Bên dưới một lộ là từng hộ; số liệu từng hộ không được công bố (chỉ công bố nhóm từ 5 hộ trở lên).', icon=':material/lock:')
