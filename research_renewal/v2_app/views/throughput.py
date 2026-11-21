import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import lib
import ui
from ui import vn

STAGES = {'median_S1_features': 'Dựng đặc trưng', 'median_S2_gbm_score': 'Chấm GBM', 'median_S3_baselines': 'Mô hình đối chứng',
          'median_S4_bu_assemble': 'Cộng từ hộ lên', 'median_S5_reconcile': 'Điều hòa MinT', 'median_S_local_fit': 'Huấn luyện mô hình riêng'}
L = lib.lineage()
ui.header('Tốc độ và khả năng mở rộng',
          lead='**Job dự báo hằng ngày** chạy toàn bộ chu kỳ một ngày cho mọi chuỗi: dựng đặc trưng → chấm GBM → mô hình đối chứng → cộng từ hộ '
               'lên → điều hòa MinT. Cách đo theo Hoefler & Belli: bỏ lượt khởi động, lặp nhiều lần, báo trung vị và khoảng tin cậy theo hạng.')
if not lib.has('scaling_summary'):
    st.info('Dữ liệu công khai chưa có kết quả đo tốc độ.')
    st.stop()
env = L.get('scaling_env', {})
phys = env.get('cores_physical')
t = ui.T()
s = lib.q('SELECT * FROM scaling_summary ORDER BY job, k, partitions, n')
j6 = s[s['job'] == 'J6']
p_strong = int(j6.loc[j6['k'] == j6['k'].min(), 'partitions'].iloc[0]) if len(j6) else None
j6_strong = j6[j6['partitions'] == p_strong].sort_values('k')
if len(j6_strong):
    best = j6_strong.iloc[-1]
    k = st.columns(4)
    ui.kpi(k[0], 'Dự báo trọn một ngày', f"{vn(best['median_s'], 1)} giây", help=f"Trung vị. {int(best['n_series'])} chuỗi; {int(best['k'])} lõi, {p_strong} phân vùng shuffle.")
    ui.kpi(k[1], 'Số dự báo mỗi ngày', vn(best['n_forecasts'], 0), help='4.467 chuỗi × 48 nửa giờ.')
    ui.kpi(k[2], 'Thông lượng (dự báo/giây)', vn(best['forecasts_per_s'], 0))
    ui.kpi(k[3], 'Core-giây/1.000 dự báo', vn(best['core_s_per_1000_forecasts'], 2), help='Chi phí tính toán: số lõi × thời gian, chia cho số nghìn dự báo.')
st.caption(f"Máy đo: {env.get('cpu_model', '?')} · {env.get('cores_logical', '?')} lõi logic, {phys or '?'} lõi vật lý · {vn(env.get('ram_kb', 0) / 1024 ** 2, 0)} GB RAM · "
           f"Spark {env.get('pyspark', '?')} · XGBoost {env.get('xgboost', '?')}")

stage_cols = [c for c in STAGES if c in j6_strong and j6_strong[c].notna().any()]
c1, c2 = st.columns(2)
with c1:
    st.subheader('Thời gian theo bước')
    fig = go.Figure()
    for i, c in enumerate(stage_cols):
        fig.add_trace(go.Bar(y=[f'{int(x)} lõi' for x in j6_strong['k']], x=j6_strong[c], orientation='h', name=STAGES[c],
                             marker=dict(color=t['series'][i], line=dict(color=t['plane'], width=2)),
                             hovertemplate='%{y}: %{x:.1f} s<extra>' + STAGES[c] + '</extra>'))
    fig.update_layout(barmode='stack', bargap=0.35)
    ui.style(fig, height=300, xtitle='giây (trung vị theo bước)', hover='closest')
    fig.update_xaxes(showgrid=True)
    fig.update_yaxes(showgrid=False, autorange='reversed')
    share = {STAGES[c]: float(best[c]) / float(best['median_s']) for c in stage_cols} if len(j6_strong) else {}
    top = max(share, key=share.get) if share else None
    ui.chart(fig, j6_strong[['k', 'median_s'] + stage_cols].rename(columns={'k': 'số lõi', **{c: f'{STAGES[c]} (giây)' for c in stage_cols}}),
             name='thoi_gian_theo_buoc',
             note=(f'Ở {int(best["k"])} lõi, bước tốn nhất là {top[0].lower() + top[1:]} ({vn(100 * share[top], 0)}% thời gian). ' if top else '')
             + 'Điều hòa MinT giải một hệ nhỏ cho từng ngày nên khó song song hóa.')
with c2:
    if lib.has('scaling_strong'):
        st.subheader('Thêm lõi, cùng khối lượng (strong scaling)')
        st_ = lib.q('SELECT * FROM scaling_strong ORDER BY job, k')
        fig = go.Figure()
        kk = np.array(sorted(st_['k'].unique()), float)
        fig.add_trace(go.Scatter(x=kk, y=kk, mode='lines', line=dict(color=t['muted'], dash='dash', width=1.2), name='Tuyến tính'))
        j6s = st_[st_['job'] == 'J6']
        col = 'karp_flatt_physical' if phys and 'karp_flatt_physical' in st_ else 'karp_flatt_logical'
        if len(j6s) and np.isfinite(j6s[col].iloc[-1]):
            fser = float(np.clip(j6s[col].iloc[-1], 0, 1))
            kg = np.linspace(1, kk.max(), 61)
            pe = np.minimum(kg, phys) if phys else kg
            fig.add_trace(go.Scatter(x=kg, y=1 / (fser + (1 - fser) / pe), mode='lines', line=dict(color=t['muted'], dash='dot', width=1.2),
                                     name=f'Amdahl trên min(k, {phys or "k"}) lõi, phần tuần tự {vn(fser, 2)}'))
        for job, c, name in (('J6', t['series'][0], 'Dự báo hằng ngày (đo)'), ('J2', t['series'][1], 'Huấn luyện 100 mô hình riêng (đo)')):
            d = st_[st_['job'] == job]
            if len(d):
                fig.add_trace(go.Scatter(x=d['k'], y=d['speedup'], mode='lines+markers', line=dict(color=c, width=2), marker=dict(size=8), name=name,
                                         hovertemplate='%{x} lõi: %{y:.2f} lần<extra>' + name + '</extra>'))
        if phys:
            fig.add_hline(y=phys, line=dict(color=t['axis'], width=1))
            fig.add_annotation(x=0, xref='paper', xanchor='left', xshift=6, y=phys, yanchor='bottom', showarrow=False, text='trần lõi vật lý',
                               font=dict(size=11, color=t['muted']))
        ui.style(fig, height=300, xtitle='Số lõi logic', ytitle='Tăng tốc so với 1 lõi', hover='x unified')
        fig.update_xaxes(tickvals=list(kk))
        ui.chart(fig, st_.assign(job=st_['job'].map({'J6': 'Dự báo hằng ngày', 'J2': 'Huấn luyện 100 mô hình riêng'}).fillna(st_['job']))
                 .rename(columns={'job': 'công việc', 'k': 'số lõi', 'speedup': 'tăng tốc'}), name='strong_scaling',
                 note='Đường chấm: định luật Amdahl, với phần tuần tự ước từ chỉ số Karp–Flatt e = (1/S − 1/p)/(1 − 1/p). Job dự báo hằng ngày có '
                      'phần tuần tự khoảng 0,36 (nhiều bước ngắn, MinT tuần tự theo ngày); huấn luyện 100 mô hình riêng gần như song song hoàn toàn '
                      'tới trần lõi vật lý.')

c3, c4 = st.columns(2)
with c3:
    if lib.has('sizeup'):
        st.subheader('Thêm hộ, cùng máy (size-up)')
        su = lib.q('SELECT * FROM sizeup').iloc[0]
        a, b = float(su['a_fixed_s']), float(su['b_s_per_household'])
        pts = s[s['job'] == 'J6_L4']
        pts = pts[pts['k'] == pts['k'].max()].sort_values('n')
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=pts['n'], y=pts['median_s'], mode='markers', marker=dict(color=t['series'][0], size=10), name='Trung vị (min–max)',
                                 error_y=dict(type='data', symmetric=False, array=pts['max_s'] - pts['median_s'], arrayminus=pts['median_s'] - pts['min_s'],
                                              color=t['axis'], thickness=1.5, width=5)))
        ng = np.linspace(0, float(pts['n'].max()) * 1.05, 50)
        fig.add_trace(go.Scatter(x=ng, y=a + b * ng, mode='lines', line=dict(color=t['ink'], width=1.5),
                                 name=f'T = {vn(a, 1)} s + {vn(1000 * b, 2)} s/1.000 hộ (R² = {vn(su["r2"], 3)})'))
        ui.style(fig, height=300, xtitle='Số hộ n', ytitle='giây', hover='closest')
        fig.update_xaxes(tickformat=',.0f')
        ui.chart(fig, pts[['n', 'median_s', 'min_s', 'max_s']].rename(columns={'n': 'số hộ'}), name='them_ho')
        n_target = st.select_slider('Ngoại suy tuyến tính cho', options=[10_000, 100_000, 1_000_000, 10_000_000], value=1_000_000,
                                    format_func=lambda n: f'{vn(n, 0)} hộ')
        st.metric('Thời gian dự kiến trên cùng máy', f'{vn((a + b * n_target) / 60, 1)} phút', border=True,
                  help='Ngoại suy từ 4 điểm đo ≤ 4.367 hộ; chỉ phần pipeline hộ (đặc trưng + chấm GBM), giả định chi phí tuyến tính.')
with c4:
    if lib.has('partition_sweep'):
        st.subheader('Số phân vùng shuffle (4 lõi)')
        ps = lib.q('SELECT partitions, median_s, min_s, max_s FROM partition_sweep ORDER BY partitions')
        fig = go.Figure(go.Scatter(x=ps['partitions'], y=ps['median_s'], mode='lines+markers', marker=dict(size=10, color=t['series'][0]),
                                   line=dict(color=t['series'][0], width=2),
                                   error_y=dict(type='data', symmetric=False, array=ps['max_s'] - ps['median_s'], arrayminus=ps['median_s'] - ps['min_s'],
                                                color=t['axis'], thickness=1.5, width=5), hovertemplate='%{x} phân vùng: %{y:.1f} s<extra></extra>'))
        ui.style(fig, height=300, legend=False, xtitle='spark.sql.shuffle.partitions', ytitle='giây (trung vị)', hover='closest')
        fig.update_xaxes(type='log', tickvals=list(ps['partitions']))
        fast = ps.loc[ps['median_s'].idxmin()]
        ui.chart(fig, ps.rename(columns={'partitions': 'số phân vùng'}), name='so_phan_vung', note=f"Nhanh nhất ở {int(fast['partitions'])} phân vùng ({vn(fast['median_s'], 1)} giây); 32 phân vùng chậm nhất. "
                 'Với dữ liệu một ngày, nhiều phân vùng chỉ thêm chi phí lập lịch; các khoảng min–max chồng nhau nên 4, 8 và 16 gần như ngang nhau.')
    if lib.has('scaling_weak'):
        st.subheader('Thêm lõi và thêm hộ cùng tỷ lệ (weak scaling)')
        wk = lib.q('SELECT k, n, median_s, weak_efficiency FROM scaling_weak ORDER BY k')
        wk = pd.DataFrame({'số lõi': wk['k'].map(lambda x: f'{int(x)} lõi'), 'số hộ': wk['n'].map(lambda x: vn(x, 0)),
                           'giây (trung vị)': wk['median_s'].map(lambda x: vn(x, 1)), 'hiệu suất weak scaling': wk['weak_efficiency'].map(lambda x: vn(x, 2))})
        st.dataframe(wk, hide_index=True, width='stretch')
        st.caption('Hiệu suất > 1: phần cố định (đọc dữ liệu, dựng đặc trưng) chiếm phần lớn ở cỡ này.')

ui.table_view(s, 'moi_diem_do', label='Mọi điểm đo (trung vị, khoảng tin cậy 95% theo hạng)')
