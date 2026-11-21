import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import lib
import ui
from ui import big, gb, pct, vn

F = lib.facts()
ui.header('Pipeline dữ liệu lớn trên Spark',
          lead='Từ 8,5 GB CSV công tơ đến bảng đặc trưng 130 triệu dòng: mọi bước chạy trên Apache Spark 4.0 (một máy Kaggle 4 lõi logic, '
               '2 lõi vật lý), không mất dòng nào và có kiểm tra tự động ở mỗi bước.')
if not F:
    st.warning('Thiếu tệp số liệu tổng hợp facts.json; hãy dựng lại theo hướng dẫn trong README.', icon=':material/warning:')
    st.stop()
E = F['etl']
t = ui.T()
sizes = pd.DataFrame(E['sizes'])
LAYER = {'CSV nguồn (LCL)': 'CSV gốc', 'Silver Parquet': 'Parquet sạch', 'Lưới L4 (hộ × nửa giờ)': 'Lưới hộ × nửa giờ',
         'Chuỗi L0–L3 (ROLLUP)': 'Bốn cấp tổng hợp'}

k = st.columns(4)
ui.kpi(k[0], 'ETL trọn gói, 4 lõi', f"{vn(lib.fact('etl.total_s.k4') / 60, 1)} phút",
       help='Trung vị: đọc CSV → làm sạch → lưới hộ × nửa giờ → tổng hợp bốn cấp.')
ui.kpi(k[1], 'Tăng tốc so với 1 lõi', f"{vn(lib.fact('etl.speedup.k4'), 2)} lần", help=f"1 lõi: {vn(lib.fact('etl.total_s.k1') / 60, 1)} phút.")
ui.kpi(k[2], 'Dòng mỗi giây', vn(lib.fact('etl.k4.raw_rows_per_s_total'), 0), help=f"Bước đọc CSV đạt {vn(lib.fact('etl.k4.csv_MB_per_s_E1'), 1)} MB/giây.")
ui.kpi(k[3], 'Dòng bị mất', '0', delta='bảo toàn từng dòng', delta_color='off',
       help=f"{vn(lib.fact('etl.ledger.raw_rows'), 0)} dòng CSV = {vn(lib.fact('etl.ledger.silver_rows'), 0)} dòng sạch + "
            f"{vn(lib.fact('etl.ledger.rejected_rows'), 0)} dòng lỗi (cách ly) + {vn(lib.fact('etl.ledger.collapsed_duplicate_rows'), 0)} dòng trùng (gộp). "
            'Lần đo hiệu năng khớp từng con số với lần chạy gốc.')

st.subheader('Dòng chảy dữ liệu')
stage = {r['stage']: r['median_s'] for r in E['stages'] if r['k'] == 4}
ui.steps([('Dữ liệu gốc', f"{big(lib.fact('etl.ledger.raw_rows'))} dòng · {gb(sizes['bytes'].iloc[0])}", '168 tệp CSV, 5.561 công tơ'),
          ('Chuẩn hóa khóa', f"{vn(stage['E1a_csv_to_keys'], 0)} giây", f"dữ liệu trung gian {gb(sizes['bytes'].iloc[1])}"),
          ('Ghi Parquet sạch', f"{big(lib.fact('etl.ledger.silver_rows'))} dòng · {gb(sizes['bytes'].iloc[2])}", f"{vn(stage['E1b_keys_to_silver'], 0)} giây"),
          ('Cách ly dòng lỗi', f"{vn(lib.fact('etl.ledger.rejected_rows'), 0)} dòng", f"{vn(stage['E1c_quarantine'], 0)} giây"),
          ('Lưới hộ × nửa giờ', f"{big(lib.fact('hier.rows.L4'))} dòng · {gb(sizes['bytes'].iloc[3])}", f"{vn(stage['E2_l4_grid_fill'], 0)} giây; điền đủ mọi nửa giờ"),
          ('Tổng hợp bốn cấp', '2,9 triệu dòng', f"{vn(stage['E3_rollup_write'], 0)} giây; ROLLUP trong một phép tổng hợp"),
          ('Bảng đặc trưng', f"{big(lib.fact('feat.rows'))} dòng · 23 cột", f"{vn(lib.fact('feat.wall_s'), 0)} giây"),
          ('Huấn luyện GBM chung', f"{big(lib.fact('gbm.frac1.0.rows'))} dòng", f"{vn(lib.fact('gbm.frac1.0.train_s') / 60, 0)} phút, XGBoost trên Spark")])
ui.source('số đo pipeline Spark; thời gian là trung vị các lượt đo trên 4 lõi.')

c1, c2 = st.columns(2)
with c1:
    st.subheader('Dung lượng từng tầng')
    s = sizes.iloc[::-1]
    s = s.assign(layer=s['layer'].map(LAYER).fillna(s['layer']))
    fig = go.Figure(go.Bar(y=s['layer'], x=s['bytes'] / 1e9, orientation='h', marker=dict(color=t['series'][0], cornerradius=4),
                           text=[gb(b) for b in s['bytes']], textposition='outside', cliponaxis=False, hovertemplate='%{y}: %{x:.2f} GB<extra></extra>'))
    ui.style(fig, height=300, legend=False, xtitle='GB', hover='closest')
    fig.update_xaxes(showgrid=True, range=[0, float(sizes['bytes'].max()) / 1e9 * 1.2])
    fig.update_yaxes(showgrid=False)
    ui.chart(fig, sizes.assign(layer=sizes['layer'].map(LAYER).fillna(sizes['layer'])).drop(columns=['source'], errors='ignore')
             .rename(columns={'layer': 'tầng dữ liệu', 'bytes': 'byte'}),
             name='dung_luong_tang', note='Parquet nén cột: dữ liệu sạch chỉ bằng khoảng 6% CSV. Lưới hộ × nửa giờ lớn hơn vì điền đủ mọi nửa giờ của 4.367 hộ.')
with c2:
    st.subheader('Thời gian từng bước theo số lõi')
    st_ = pd.DataFrame(E['stages'])
    names = {'E1a_csv_to_keys': 'Chuẩn hóa khóa', 'E1b_keys_to_silver': 'Ghi Parquet sạch', 'E1c_quarantine': 'Cách ly dòng lỗi',
             'E2_l4_grid_fill': 'Lưới hộ × nửa giờ', 'E3_rollup_write': 'Tổng hợp bốn cấp'}
    fig = go.Figure()
    for i, (sname, label) in enumerate(names.items()):
        g = st_[st_['stage'] == sname].sort_values('k')
        fig.add_trace(go.Bar(y=[f'{int(x)} lõi' for x in g['k']], x=g['median_s'] / 60, name=label, orientation='h',
                             marker=dict(color=t['series'][i], line=dict(color=t['plane'], width=2)), hovertemplate='%{y}: %{x:.1f} phút<extra>' + label + '</extra>'))
    fig.update_layout(barmode='stack', bargap=0.35)
    ui.style(fig, height=300, xtitle='phút (trung vị)', hover='closest')
    fig.update_xaxes(showgrid=True)
    fig.update_yaxes(showgrid=False, autorange='reversed')
    ui.chart(fig, st_.assign(stage=st_['stage'].map(names).fillna(st_['stage'])).rename(columns={'stage': 'bước', 'k': 'số lõi'}), name='thoi_gian_buoc_etl')

st.subheader('Tăng tốc khi thêm lõi')
sc = pd.DataFrame(E['scaling'])
lab = {'E1_total': 'CSV → Parquet sạch', 'E2_l4_grid_fill': 'Lưới hộ × nửa giờ', 'E3_rollup_write': 'Tổng hợp bốn cấp', 'etl_s': 'ETL toàn bộ'}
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
                             marker=dict(size=8), hovertemplate='%{x} lõi: %{y:.2f} lần<extra>' + label + '</extra>'))
ui.style(fig, height=340, xtitle='Số lõi logic Spark dùng', ytitle='Tăng tốc so với 1 lõi', hover='x unified')
fig.update_xaxes(tickvals=[1, 2, 4])
ui.chart(fig, sc.assign(stage=sc['stage'].map(lab).fillna(sc['stage'])).rename(columns={'stage': 'bước', 'k': 'số lõi', 'speedup': 'tăng tốc'}),
         name='tang_toc_etl',
         note=f"ETL toàn bộ đạt {vn(lib.fact('etl.speedup.k4'), 2)} lần trên 4 lõi logic, vượt nhẹ trần 2 lõi vật lý. Kiểm tra ghim CPU cho thấy siêu phân "
              'luồng chỉ thêm khoảng 8%, nên phần vượt trần chưa được giải thích; khi ghim, ETL chỉ đạt khoảng 2,02 lần (trang "Kiểm tra độ vững").')

c3, c4 = st.columns(2)
with c3:
    st.subheader('Đối soát số dòng')
    led = pd.DataFrame(E['ledger'])
    names = {'raw_rows': 'Dòng CSV nguồn', 'rejected_rows': 'Dòng lỗi (cách ly)', 'conflict_rows': 'Dòng xung đột khóa',
             'collapsed_duplicate_rows': 'Dòng trùng (gộp)', 'silver_rows': 'Dòng sạch'}
    led['khớp'] = np.where(led['nb25b'] == led['nb01'], '✓', '✗')
    led['đại lượng'] = led['quantity'].map(names).fillna(led['quantity'])
    led['lần đo hiệu năng'] = led['nb25b'].map(lambda x: vn(x, 0))
    led['lần chạy gốc'] = led['nb01'].map(lambda x: vn(x, 0))
    st.dataframe(led[['đại lượng', 'lần đo hiệu năng', 'lần chạy gốc', 'khớp']], hide_index=True, width='stretch')
    lv = pd.DataFrame(E['levels'])
    lv['cấp'] = lv['level'].map(ui.LEVEL_NAMES)
    lv['số dòng lưới'] = lv['rows'].map(lambda x: vn(x, 0))
    lv['dòng có số đo'] = lv['n_y'].map(lambda x: vn(x, 0))
    st.dataframe(lv[['cấp', 'số dòng lưới', 'dòng có số đo']], hide_index=True, width='stretch')
    st.caption(f"Cộng khớp sau khi tổng hợp: sai lệch lớn nhất giữa nhóm cha và tổng nhóm con là {ui.sci(lib.fact('hier.coherence_max_abs'))} kWh.")
with c4:
    st.subheader('Kỹ thuật Spark đã dùng')
    st.markdown("""
| Kỹ thuật | Dùng ở đâu |
|---|---|
| Đọc CSV song song, Parquet nén cột | 8,5 GB CSV → 0,54 GB Parquet sạch |
| `ROLLUP` + `GROUPING_ID` | Dựng bốn cấp tổng hợp từ lưới hộ trong **một** phép tổng hợp |
| Broadcast join | Gắn thuộc tính 4.367 hộ vào lưới 127 triệu dòng |
| Window function (lag, cửa sổ trượt) | Đặc trưng trễ 1–7 ngày, trung bình cùng nửa giờ |
| `groupBy().applyInPandas` | Huấn luyện AutoETS riêng cho 100 chuỗi; điều hòa MinT theo ngày |
| `mapInPandas` | Chấm GBM theo lô trên từng phân vùng |
| XGBoost trên Spark (barrier mode) | Huấn luyện GBM chung |
| Structured Streaming | Chấm số thực theo ngày, có checkpoint |
""")

with ui.card(st):
    st.markdown(f"{ui.tag('Câu hỏi thường gặp', 'gray', ':material/help:')} **Dữ liệu này vừa một máy, sao phải dùng Spark?**")
    per_hh = lib.fact('hier.rows.L4') / 4367
    st.markdown(f"""
- Thừa nhận: dữ liệu sạch chỉ {gb(sizes['bytes'].iloc[2])} và máy có 32 GB RAM, nên một công cụ một máy như DuckDB **có thể** làm được phần ETL.
  Đồ án **chưa đo** so sánh trực tiếp với DuckDB hay pandas cho ETL.
- Chi phí phụ của Spark nhỏ: khi huấn luyện 100 mô hình riêng từng chuỗi, Spark 1 lõi chỉ chậm hơn vòng lặp pandas thuần {vn(lib.fact('j2.overhead_pct'), 1)}%.
- Quy mô tăng tuyến tính theo số hộ: mỗi hộ có khoảng {vn(per_hh, 0)} dòng lưới. 1 triệu hộ là khoảng {vn(per_hh * 1e6 / 1e9, 1)} tỷ dòng, vượt xa
  một máy (suy luận từ số đo, chưa chạy thực tế).
- Cùng một mã chạy được trên cụm nhiều máy: bản chạy trên Google Dataproc đã viết sẵn nhưng chưa chạy.
""")
