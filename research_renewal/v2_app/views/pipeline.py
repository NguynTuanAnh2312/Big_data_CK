import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import lib
import ui
from ui import big, gb, pct, vn

F = lib.facts()
ui.header('Pipeline dữ liệu lớn trên Spark',
          lead='Từ 8,5 GB CSV công tơ đến bảng đặc trưng 130 triệu dòng: mọi bước chạy trên Apache Spark 4.0 (`local[k]` trên máy Kaggle 4 lõi '
               'logic, 2 lõi vật lý), bảo toàn từng dòng và có kiểm tra tự động ở mỗi bước.')
if not F:
    st.warning('Chưa có serve/facts.json.', icon=':material/warning:')
    st.stop()
E = F['etl']
t = ui.T()
sizes = pd.DataFrame(E['sizes'])

k = st.columns(4)
ui.kpi(k[0], 'ETL đầu-cuối, local[4]', f"{vn(lib.fact('etl.total_s.k4') / 60, 1)} phút", help='Trung vị: CSV → Silver → lưới L4 → ROLLUP L0–L3. NB25b.')
ui.kpi(k[1], 'Tăng tốc so với local[1]', f"{vn(lib.fact('etl.speedup.k4'), 2)} lần", help=f"local[1]: {vn(lib.fact('etl.total_s.k1') / 60, 1)} phút.")
ui.kpi(k[2], 'Thông lượng (dòng/giây)', vn(lib.fact('etl.k4.raw_rows_per_s_total'), 0), help=f"E1 đọc CSV {vn(lib.fact('etl.k4.csv_MB_per_s_E1'), 1)} MB/giây.")
ui.kpi(k[3], 'Dòng bị mất', '0', delta='bảo toàn từng dòng', delta_color='off',
       help=f"{vn(lib.fact('etl.ledger.raw_rows'), 0)} dòng CSV = {vn(lib.fact('etl.ledger.silver_rows'), 0)} dòng Silver + "
            f"{vn(lib.fact('etl.ledger.rejected_rows'), 0)} dòng lỗi (cách ly) + {vn(lib.fact('etl.ledger.collapsed_duplicate_rows'), 0)} dòng trùng (gộp). NB25b khớp NB01.")

st.subheader('Dòng chảy dữ liệu')
stage = {r['stage']: r['median_s'] for r in E['stages'] if r['k'] == 4}
ui.steps([('CSV nguồn LCL', f"{big(lib.fact('etl.ledger.raw_rows'))} dòng · {gb(sizes['bytes'].iloc[0])}", '168 tệp CSV, 5.561 công tơ'),
          ('E1a · Chuẩn hóa khóa', f"{vn(stage['E1a_csv_to_keys'], 0)} giây", f"trung gian {gb(sizes['bytes'].iloc[1])}"),
          ('E1b · Ghi Silver Parquet', f"{big(lib.fact('etl.ledger.silver_rows'))} dòng · {gb(sizes['bytes'].iloc[2])}", f"{vn(stage['E1b_keys_to_silver'], 0)} giây"),
          ('E1c · Cách ly dòng lỗi', f"{vn(lib.fact('etl.ledger.rejected_rows'), 0)} dòng", f"{vn(stage['E1c_quarantine'], 0)} giây"),
          ('E2 · Lưới hộ × nửa giờ', f"{big(lib.fact('hier.rows.L4'))} dòng · {gb(sizes['bytes'].iloc[3])}", f"{vn(stage['E2_l4_grid_fill'], 0)} giây; điền đủ mọi nửa giờ"),
          ('E3 · ROLLUP + GROUPING_ID', 'L0–L3: 2,9 triệu dòng', f"{vn(stage['E3_rollup_write'], 0)} giây; một phép tổng hợp"),
          ('J7 · Bảng đặc trưng', f"{big(lib.fact('feat.rows'))} dòng · 23 cột", f"{vn(lib.fact('feat.wall_s'), 0)} giây"),
          ('Huấn luyện GBM toàn cục', f"{big(lib.fact('gbm.frac1.0.rows'))} dòng", f"{vn(lib.fact('gbm.frac1.0.train_s') / 60, 0)} phút, XGBoost trên Spark")])
ui.source('NB01, NB18, NB21, NB25b (thời gian là trung vị các lượt đo trên local[4]); results/01_source_20261104/protocol.json (dung lượng CSV).')

c1, c2 = st.columns(2)
with c1:
    st.subheader('Dung lượng từng tầng')
    s = sizes.iloc[::-1]
    fig = go.Figure(go.Bar(y=s['layer'], x=s['bytes'] / 1e9, orientation='h', marker=dict(color=t['series'][0], cornerradius=4),
                           text=[gb(b) for b in s['bytes']], textposition='outside', cliponaxis=False, hovertemplate='%{y}: %{x:.2f} GB<extra></extra>'))
    ui.style(fig, height=300, legend=False, xtitle='GB', hover='closest')
    fig.update_xaxes(showgrid=True, range=[0, float(sizes['bytes'].max()) / 1e9 * 1.2])
    fig.update_yaxes(showgrid=False)
    ui.chart(fig, sizes, name='dung_luong_tang', note='Parquet nén cột: Silver chỉ bằng khoảng 6% CSV. Lưới L4 lớn hơn Silver vì điền đủ mọi nửa giờ của 4.367 hộ.')
with c2:
    st.subheader('Thời gian từng bước theo số lõi')
    st_ = pd.DataFrame(E['stages'])
    names = {'E1a_csv_to_keys': 'E1a chuẩn hóa khóa', 'E1b_keys_to_silver': 'E1b ghi Silver', 'E1c_quarantine': 'E1c cách ly',
             'E2_l4_grid_fill': 'E2 lưới L4', 'E3_rollup_write': 'E3 ROLLUP'}
    fig = go.Figure()
    for i, (sname, label) in enumerate(names.items()):
        g = st_[st_['stage'] == sname].sort_values('k')
        fig.add_trace(go.Bar(y=[f'local[{int(x)}]' for x in g['k']], x=g['median_s'] / 60, name=label, orientation='h',
                             marker=dict(color=t['series'][i], line=dict(color=t['plane'], width=2)), hovertemplate='%{y}: %{x:.1f} phút<extra>' + label + '</extra>'))
    fig.update_layout(barmode='stack', bargap=0.35)
    ui.style(fig, height=300, xtitle='phút (trung vị)', hover='closest')
    fig.update_xaxes(showgrid=True)
    fig.update_yaxes(showgrid=False, autorange='reversed')
    ui.chart(fig, st_, name='thoi_gian_buoc_etl')

st.subheader('Tăng tốc khi thêm lõi')
sc = pd.DataFrame(E['scaling'])
lab = {'E1_total': 'E1 CSV → Silver', 'E2_l4_grid_fill': 'E2 lưới L4', 'E3_rollup_write': 'E3 ROLLUP', 'etl_s': 'ETL toàn bộ'}
fig = go.Figure()
kk = np.array(sorted(sc['k'].unique()), float)
fig.add_trace(go.Scatter(x=kk, y=kk, mode='lines', line=dict(color=t['muted'], width=1.2, dash='dash'), name='Tuyến tính (lý tưởng)'))
fig.add_hline(y=2, line=dict(color=t['axis'], width=1))
fig.add_annotation(x=0, xref='paper', xanchor='left', y=2, yanchor='bottom', xshift=6, showarrow=False, text='trần 2 lõi vật lý',
                   font=dict(size=11, color=t['muted']))
for i, (s_, label) in enumerate(lab.items()):
    g = sc[sc['stage'] == s_].sort_values('k')
    color = t['ink'] if s_ == 'etl_s' else t['series'][i]
    fig.add_trace(go.Scatter(x=g['k'], y=g['speedup'], mode='lines+markers', name=label, line=dict(color=color, width=2.5 if s_ == 'etl_s' else 1.8),
                             marker=dict(size=8), hovertemplate='local[%{x}]: %{y:.2f} lần<extra>' + label + '</extra>'))
ui.style(fig, height=340, xtitle='Số lõi logic k (local[k])', ytitle='Tăng tốc T(1)/T(k)', hover='x unified')
fig.update_xaxes(tickvals=[1, 2, 4])
ui.chart(fig, sc, name='tang_toc_etl',
         note=f"ETL toàn bộ đạt {vn(lib.fact('etl.speedup.k4'), 2)} lần trên local[4], vượt nhẹ trần 2 lõi vật lý. NB33 (ghim CPU) cho thấy siêu phân luồng chỉ "
              'thêm khoảng 8%, nên phần vượt trần chưa được giải thích; khi ghim, ETL chỉ đạt khoảng 2,02 lần.')

c3, c4 = st.columns(2)
with c3:
    st.subheader('Sổ cái dòng')
    led = pd.DataFrame(E['ledger'])
    names = {'raw_rows': 'Dòng CSV nguồn', 'rejected_rows': 'Dòng lỗi (cách ly)', 'conflict_rows': 'Dòng xung đột khóa',
             'collapsed_duplicate_rows': 'Dòng trùng (gộp)', 'silver_rows': 'Dòng Silver'}
    led['khớp NB01'] = np.where(led['nb25b'] == led['nb01'], '✓', '✗')
    led['đại lượng'] = led['quantity'].map(names).fillna(led['quantity'])
    for c in ('nb25b', 'nb01'):
        led[c] = led[c].map(lambda x: vn(x, 0))
    st.dataframe(led[['đại lượng', 'nb25b', 'nb01', 'khớp NB01']], hide_index=True, width='stretch', column_config={'nb25b': 'NB25b', 'nb01': 'NB01'})
    lv = pd.DataFrame(E['levels'])
    lv['cấp'] = lv['level'].map(ui.LEVEL_NAMES)
    lv['số dòng lưới'] = lv['rows'].map(lambda x: vn(x, 0))
    lv['dòng có số đo'] = lv['n_y'].map(lambda x: vn(x, 0))
    st.dataframe(lv[['cấp', 'số dòng lưới', 'dòng có số đo']], hide_index=True, width='stretch')
    st.caption(f"Cộng khớp sau ROLLUP: sai lệch lớn nhất cha − tổng con {ui.sci(lib.fact('hier.coherence_max_abs'))} kWh (NB18).")
with c4:
    st.subheader('Kỹ thuật Spark đã dùng')
    st.markdown("""
| Kỹ thuật | Dùng ở đâu |
|---|---|
| Đọc CSV song song, Parquet nén cột | NB01: 8,5 GB CSV → Silver 0,54 GB |
| `ROLLUP` + `GROUPING_ID` | NB18: dựng L0–L3 từ lưới hộ trong **một** phép tổng hợp |
| Broadcast join | Gắn thuộc tính 4.367 hộ vào lưới 127 triệu dòng |
| Window function (lag, cửa sổ trượt) | NB19/NB21: đặc trưng lag 1–7 ngày, trung bình cùng khe |
| `groupBy().applyInPandas` | NB20: fit AutoETS riêng cho 100 chuỗi; NB23: MinT theo ngày |
| `mapInPandas` | Chấm GBM theo lô trên từng phân vùng |
| XGBoost trên Spark (barrier mode) | NB21: huấn luyện GBM toàn cục |
| Structured Streaming | NB27: chấm số thực theo ngày, có checkpoint |
""")

with st.container(border=True):
    st.markdown(f"{ui.tag('Câu hỏi thường gặp', 'gray', ':material/help:')} **Dữ liệu này vừa một máy, sao phải dùng Spark?**")
    per_hh = lib.fact('hier.rows.L4') / 4367
    st.markdown(f"""
- Thừa nhận: Silver chỉ {gb(sizes['bytes'].iloc[2])} và máy có 32 GB RAM, nên một công cụ một máy như DuckDB **có thể** làm được phần ETL.
  Đồ án **chưa đo** so sánh trực tiếp với DuckDB hay pandas cho ETL.
- Overhead của Spark nhỏ: ở J2 (fit 100 mô hình local), `local[1]` chỉ chậm hơn vòng lặp pandas thuần {vn(lib.fact('j2.overhead_pct'), 1)}%.
- Quy mô tăng tuyến tính theo số hộ: mỗi hộ có khoảng {vn(per_hh, 0)} dòng lưới. 1 triệu hộ là khoảng {vn(per_hh * 1e6 / 1e9, 1)} tỷ dòng, vượt xa
  một máy (suy luận từ số đo, chưa chạy thực tế).
- Cùng một mã chạy được trên cụm: notebook NB30 (Dataproc) đã viết sẵn nhưng chưa chạy.
""")
