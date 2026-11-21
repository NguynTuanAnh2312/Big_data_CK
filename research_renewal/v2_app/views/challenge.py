"""A small game on real data: the viewer sees what the model saw at 00:00 (three days of actual load), guesses the next day's
peak, then the actual evaluation day is revealed and the guess is scored against the final system. Nothing is stored beyond
the browser session."""
import random

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import lib
import ui
from ui import pct, vn

WEEKDAY = ['Thứ Hai', 'Thứ Ba', 'Thứ Tư', 'Thứ Năm', 'Thứ Sáu', 'Thứ Bảy', 'Chủ nhật']
LEVELS = {'Dễ': (0, 1), 'Vừa': (2,), 'Khó': (3,)}
LEVEL_HELP = 'Dễ: toàn hệ thống hoặc một biểu giá (hàng nghìn hộ, tải đều). Vừa: một nhóm dân cư (vài trăm hộ). ' \
             'Khó: một lộ khoảng 50 hộ (tải dao động mạnh).'
SLOTS = [f'{h:02d}:{m:02d}' for h in range(24) for m in (0, 30)]
TIE = 0.005   # within half a percentage point of peak error: a draw

ui.header('Thử thách: đoán đỉnh tải cùng mô hình',
          lead='Bạn thấy đúng những gì mô hình thấy lúc phát hành 00:00: **tải thực của ba ngày trước**. Hãy đoán **đỉnh tải** của ngày '
               'hôm sau (độ lớn và giờ). Khi bạn chốt, trang mở số thực của một ngày thật trong giai đoạn đánh giá và chấm bạn cùng mô hình đề xuất.',
          tags=[ui.tag('Dữ liệu thật · mùa đông 2013–2014', 'blue', ':material/bolt:'), ui.tag('Không lưu gì ngoài phiên trình duyệt', 'gray', ':material/lock:')])

S = st.session_state
S.setdefault('ch_score', [])
ps = lib.public_series()
origins = lib.eval_origins()


def new_round(level=None):
    level = level or S.get('ch_level', 'Dễ')
    rng = random.Random()
    pool = ps.loc[ps['level'].isin(LEVELS[level]), 'unique_id'].tolist()
    S['ch_level'] = level
    S['ch_round'] = {'uid': rng.choice(pool), 'origin': rng.choice(list(origins)), 'guess': None, 'level': level}


c1, c2 = st.columns([3, 1], vertical_alignment='bottom')
level = c1.segmented_control('Độ khó', list(LEVELS), default=S.get('ch_level', 'Dễ'), help=LEVEL_HELP) or 'Dễ'
if 'ch_round' not in S or S['ch_round']['level'] != level:
    new_round(level)
c2.button('Ván mới', icon=':material/casino:', on_click=new_round, args=(level,), width='stretch')

R = S['ch_round']
uid, o = R['uid'], pd.Timestamp(R['origin'])
row = lib.node(uid)
hist = lib.actuals(uid, o - pd.Timedelta(days=3), o).dropna(subset=['y']).sort_values('ds')
day = lib.actuals(uid, o, o + pd.Timedelta(days=1)).dropna(subset=['y']).sort_values('ds').reset_index(drop=True)
fc = lib.forecast(uid, o, ['final']).sort_values('ds').reset_index(drop=True)
if hist.empty or day.empty or fc.empty:   # a gap in the extract: draw another day
    new_round(level)
    st.rerun()

st.markdown(f"**{ui.LEVEL_NAMES[int(row['level'])]} · {ui.node_label(uid)}** · {vn(row['n_households'], 0)} hộ · ngày cần đoán: "
            f"**{WEEKDAY[o.weekday()]} {o:%d/%m/%Y}**")

t = ui.T()
yday = hist[hist['ds'] >= o - pd.Timedelta(days=1)]
y_peak = yday.loc[yday['y'].idxmax()]
top = float(hist['y'].max())
step = max(round(top / 400, 1), 0.1) if top < 200 else float(max(1, round(top / 400)))
fmt = '%.1f' if step < 1 else '%.0f'

fig = go.Figure()
fig.add_trace(go.Scatter(x=hist['ds'], y=hist['y'], mode='lines', name='Thực tế (đã biết lúc 00:00)', line=dict(color=t['ink'], width=1.7),
                         hovertemplate='%{y:.1f} kWh'))
fig.add_vline(x=o, line=dict(color=t['axis'], width=1.5))
if R['guess'] is None:
    fig.add_vrect(x0=o, x1=o + pd.Timedelta(days=1), fillcolor=t['neutral'], opacity=0.7, line_width=0)
    fig.add_annotation(x=o + pd.Timedelta(hours=12), y=0.5, yref='paper', text='?', showarrow=False, font=dict(size=64, color=t['muted']))
    fig.add_annotation(x=o + pd.Timedelta(hours=12), y=0.12, yref='paper', text='ngày cần đoán', showarrow=False, font=dict(size=13, color=t['muted']))
    fig.update_xaxes(range=[hist['ds'].min(), o + pd.Timedelta(days=1)])
    ui.style(fig, height=380, ytitle='kWh mỗi nửa giờ')
    fig.update_xaxes(tickformat='%H:%M\n%d/%m')
    ui.chart(fig, None, name='thu_thach', note='Đường đen: tải thực của 3 ngày trước, đúng phần mô hình được thấy. Vạch dọc: thời điểm phát hành 00:00.')

    with st.form('ch_form'):
        g1, g2 = st.columns(2)
        lo_v = float(max(0.0, round(0.5 * top / step) * step))
        hi_v = float(round(1.5 * top / step) * step)
        default = float(min(hi_v, max(lo_v, round(float(y_peak['y']) / step) * step)))
        gv = g1.slider('Đỉnh của ngày (kWh mỗi nửa giờ)', min_value=lo_v, max_value=hi_v, value=default, step=step, format=fmt,
                       help=f"Gợi ý: đỉnh hôm qua là {vn(y_peak['y'], 1)} kWh lúc {y_peak['ds']:%H:%M}.")
        gs = g2.select_slider('Đỉnh rơi vào nửa giờ bắt đầu lúc', options=SLOTS, value=f"{y_peak['ds']:%H:%M}")
        if st.form_submit_button('Chốt dự đoán', type='primary', icon=':material/how_to_vote:'):
            R['guess'] = (float(gv), gs)
            a = day.loc[day['y'].idxmax()]
            m = fc.loc[fc['yhat'].idxmax()]
            ue, me = abs(gv - a['y']) / a['y'], abs(m['yhat'] - a['y']) / a['y']
            winner = 'Hòa' if abs(ue - me) < TIE else ('Bạn' if ue < me else 'Mô hình')
            S['ch_score'].append({'ván': len(S['ch_score']) + 1, 'độ khó': level, 'nhóm': ui.node_label(uid), 'ngày': f'{o:%d/%m/%Y}',
                                  'đỉnh thực tế': round(float(a['y']), 1), 'bạn đoán': round(float(gv), 1),
                                  'mô hình': round(float(m['yhat']), 1), 'sai số bạn': ue, 'sai số mô hình': me, 'thắng': winner})
            R['celebrate'] = winner == 'Bạn'
            st.rerun()
else:
    gv, gs = R['guess']
    a_i, m_i = day['y'].idxmax(), fc['yhat'].idxmax()
    a, m = day.loc[a_i], fc.loc[m_i]
    g_ds = o + pd.Timedelta(hours=int(gs[:2]), minutes=int(gs[3:]))
    ue, me = abs(gv - a['y']) / a['y'], abs(m['yhat'] - a['y']) / a['y']
    winner = 'Hòa' if abs(ue - me) < TIE else ('Bạn' if ue < me else 'Mô hình')
    col = ui.variant_color('final')
    ui.add_band(fig, fc['ds'], fc['lo80'], fc['hi80'], ui.rgba(col, 0.22), 'Khoảng 80% của mô hình', 'b80')
    fig.add_trace(go.Scatter(x=fc['ds'], y=fc['yhat'], mode='lines', name='Mô hình (phát hành 00:00)', line=dict(color=col, width=2.4),
                             hovertemplate='%{y:.1f} kWh'))
    fig.add_trace(go.Scatter(x=day['ds'], y=day['y'], mode='lines+markers', name='Thực tế ngày được đoán', line=dict(color=t['ink'], width=1.7),
                             marker=dict(size=4, color=t['ink']), hovertemplate='%{y:.1f} kWh'))
    marks = [('Thực tế', a['ds'], a['y'], 'circle', 13, t['ink']), ('Mô hình', m['ds'], m['yhat'], 'diamond', 14, col),
             ('Bạn', g_ds, gv, 'star', 20, t['series'][3])]
    for label, x, y, sym, size, c in marks:
        fig.add_trace(go.Scatter(x=[x], y=[y], mode='markers', name=f'Đỉnh: {label.lower()}', showlegend=label == 'Bạn',
                                 marker=dict(symbol=sym, size=size, color=c, line=dict(color=t['surface'], width=1.5)),
                                 hovertemplate=f'{label}: %{{y:.1f}} kWh lúc %{{x|%H:%M}}<extra></extra>'))
    ui.style(fig, height=440, ytitle='kWh mỗi nửa giờ')
    # zoom to yesterday + the guessed day so the three peaks are apart; labels leave in three directions
    fig.update_xaxes(tickformat='%H:%M\n%d/%m', range=[o - pd.Timedelta(days=1), o + pd.Timedelta(days=1)])
    offsets = {'Thực tế': (0, 34), 'Mô hình': (-58, -30), 'Bạn': (58, -30)}
    for label, x, y, *_ in marks:
        ax, ay = offsets[label]
        fig.add_annotation(x=x, y=y, text=f'<b>{label}</b>', showarrow=True, arrowhead=0, ax=ax, ay=ay, arrowcolor=t['axis'],
                           bgcolor=t['surface'], bordercolor=t['grid'], borderpad=3, font=dict(size=12, color=t['ink']))

    verdict = {'Bạn': ('Bạn thắng ván này!', ':material/emoji_events:'), 'Mô hình': ('Mô hình thắng ván này.', ':material/smart_toy:'),
               'Hòa': ('Hòa: hai bên sai gần như nhau.', ':material/handshake:')}[winner]
    st.html(f"<div class='v2-verdict'><b>{verdict[0]}</b><br>Đỉnh thực tế <b>{vn(a['y'], 1)}</b> kWh lúc {a['ds']:%H:%M}. "
            f"Bạn đoán {vn(gv, 1)} kWh (sai <b>{pct(ue, 1)}</b>) lúc {gs}; mô hình {vn(m['yhat'], 1)} kWh (sai <b>{pct(me, 1)}</b>) "
            f"lúc {m['ds']:%H:%M}.</div>")
    if R.pop('celebrate', False):
        st.balloons()
    tab = fc[['ds', 'yhat', 'lo80', 'hi80']].merge(day, on='ds', how='left').rename(columns={'ds': 'cuối nửa giờ', 'yhat': 'mô hình', 'lo80': 'cận dưới 80%', 'hi80': 'cận trên 80%', 'y': 'thực tế'})
    ui.chart(fig, tab, name=f"thu_thach_{o:%Y%m%d}",
             note='Ngôi sao: đỉnh bạn đoán; hình thoi: đỉnh của dự báo (giá trị lớn nhất trong 48 nửa giờ); hình tròn: đỉnh thực tế. '
                  'Thắng thua chấm theo sai số độ lớn của đỉnh; lệch dưới 0,5 điểm phần trăm là hòa. Giờ đỉnh chỉ để tham khảo.')
    st.button('Chơi ván mới', icon=':material/casino:', on_click=new_round, args=(level,), type='primary', key='again')

# ---------------------------------------------------------------- scoreboard (this browser session only)
log = pd.DataFrame(S['ch_score'])
st.subheader('Bảng tỉ số')
k = st.columns(4)
n = len(log)
ui.kpi(k[0], 'Ván đã chơi', vn(n, 0))
ui.kpi(k[1], 'Bạn thắng', vn(int((log['thắng'] == 'Bạn').sum()) if n else 0, 0), help='Thắng khi sai số độ lớn đỉnh nhỏ hơn mô hình quá 0,5 điểm %.')
ui.kpi(k[2], 'Mô hình thắng', vn(int((log['thắng'] == 'Mô hình').sum()) if n else 0, 0))
ui.kpi(k[3], 'Sai số TB: bạn · mô hình', f"{pct(log['sai số bạn'].mean(), 1)} · {pct(log['sai số mô hình'].mean(), 1)}" if n else '—',
       help='Trung bình sai số tương đối của đỉnh qua các ván.')
if n:
    ui.table_view(log.assign(**{'sai số bạn': log['sai số bạn'].map(lambda x: pct(x, 1)),
                                'sai số mô hình': log['sai số mô hình'].map(lambda x: pct(x, 1))}),
                  'thu_thach_ty_so', label='Các ván đã chơi')
with st.expander('Mô hình đoán thế nào? Có công bằng không?', icon=':material/help:'):
    st.markdown('- Đối thủ của bạn là **mô hình đề xuất**: một GBM chung cho mọi chuỗi rồi điều hòa MinT, phát hành lúc 00:00 với dữ liệu '
                'đến hết ngày hôm trước, giống hệt phần bạn được xem.\n'
                '- Mô hình còn biết lịch (thứ, ngày lễ) và lịch sử dài hơn ba ngày; bạn có thể dùng hiểu biết của mình (Giáng sinh, cuối tuần).\n'
                '- "Đỉnh của mô hình" là giá trị lớn nhất trong 48 dự báo của ngày; mô hình không được tối ưu riêng cho bài toán đoán đỉnh.\n'
                f'- Ngày và nhóm được bốc ngẫu nhiên trong {len(origins)} ngày đánh giá và {len(ps)} nhóm công khai (không có số liệu từng hộ).')
ui.source('số thực và dự báo của mô hình đề xuất trong giai đoạn đánh giá. Kết quả các ván chỉ nằm trong phiên trình duyệt này.')
