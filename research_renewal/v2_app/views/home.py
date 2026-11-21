import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import lib
import ui
from ui import big, gb, pct, vn

L = lib.lineage()
F = lib.facts()
ui.header('Nhà máy dự báo điện năng phân cấp',
          lead='Mỗi ngày lúc 00:00, hệ thống dự báo điện năng của **48 nửa giờ** tiếp theo cho **4.467 chuỗi** ở **năm cấp**, từ toàn hệ thống '
               'tới từng hộ, sao cho các cấp **cộng khớp** với nhau. Toàn bộ pipeline chạy trên Apache Spark; dashboard này đọc trực tiếp '
               'dự báo thật trên cửa sổ đánh giá **EVAL** (01/11/2013 – 27/02/2014).',
          tags=[ui.tag('Spark 4.0 · XGBoost · MinT', 'blue', ':material/memory:'), ui.tag('London LCL 2011–2014', 'gray', ':material/location_city:'),
                ui.tag('Tiêu chí đăng ký trước bằng thẻ Git', 'green', ':material/lock:')])

# ---------------------------------------------------------------- scale of the data and the system
st.subheader('Quy mô dữ liệu và hệ thống')
sizes = {r['layer']: r['bytes'] for r in F['etl']['sizes']} if F else {}
c = st.columns(4)
ui.kpi(c[0], 'Dòng dữ liệu nguồn', big(lib.fact('etl.ledger.raw_rows')),
       help=f"CSV công tơ nửa giờ, {gb(sizes.get('CSV nguồn (LCL)', 0))}, 5.561 công tơ. Nguồn: {lib.fact_source('etl.ledger.raw_rows')}")
ui.kpi(c[1], 'Tầng Silver (Parquet)', gb(sizes.get('Silver Parquet', 0)),
       help=f"{vn(lib.fact('etl.ledger.silver_rows'), 0)} dòng sau khi bỏ {vn(lib.fact('etl.ledger.rejected_rows'), 0)} dòng lỗi và gộp "
            f"{vn(lib.fact('etl.ledger.collapsed_duplicate_rows'), 0)} dòng trùng; bảo toàn từng dòng.")
ui.kpi(c[2], 'Chuỗi được dự báo', vn(L['n_series_total'], 0),
       help='1 tổng + 2 biểu giá + 8 biểu giá × ACORN + 89 lộ giả lập + 4.367 hộ. Mỗi ngày 214.416 dự báo.')
ui.kpi(c[3], 'Dự báo cả hệ thống', f"{vn(lib.fact('j.J6_k4_p8.median_s'), 0)} giây",
       help=f"Trung vị thời gian job J6 (đặc trưng → GBM → baseline → MinT) trên local[4]; "
            f"{vn(lib.fact('j.J6_k4_p8.forecasts_per_s'), 0)} dự báo/giây.")

ui.steps([('CSV nguồn', f"{big(lib.fact('etl.ledger.raw_rows'))} dòng · {gb(sizes.get('CSV nguồn (LCL)', 0))}", 'London LCL, 5.561 công tơ'),
          ('Silver Parquet', f"{big(lib.fact('etl.ledger.silver_rows'))} dòng · {gb(sizes.get('Silver Parquet', 0))}", 'làm sạch, bảo toàn từng dòng'),
          ('Lưới hộ × nửa giờ', f"{big(lib.fact('hier.rows.L4'))} dòng", '4.367 hộ đủ dữ liệu (L4)'),
          ('ROLLUP L0–L3', '100 chuỗi tổng hợp', 'cộng khớp tới 10⁻¹² kWh'),
          ('Bảng đặc trưng', f"{big(lib.fact('feat.rows'))} dòng", '23 đặc trưng, chỉ dùng dữ liệu quá khứ'),
          ('GBM toàn cục + baseline', 'XGBoost trên Spark', 'một mô hình cho mọi chuỗi'),
          ('Điều hòa MinT-shrink', 'hệ 100 × 100 mỗi ngày', 'mọi cấp cộng khớp'),
          ('Phục vụ', 'Dashboard · API · Streaming', 'bản trích 100 chuỗi công khai')])
ui.source('NB01, NB18, NB25b (ETL), NB21/NB23 (mô hình), NB25 (J6), NB26 (bản trích). Chi tiết ở trang "Pipeline Spark".')

# ---------------------------------------------------------------- the hierarchy
st.subheader('Phân cấp năm tầng')
left, right = st.columns([3, 2], vertical_alignment='center')
with left:
    ps = lib.public_series()
    l1, l2, l3 = ps[ps['level'] == 1], ps[ps['level'] == 2], ps[ps['level'] == 3]
    nodes = [('Total', f"Toàn hệ thống (L0)\\n{vn(int(ps.loc[ps['level'] == 0, 'n_households'].iloc[0]), 0)} hộ", True)]
    edges = []
    for _, r in l1.iterrows():
        nodes.append((r['unique_id'], f"{r['tariff']} (L1)\\n{vn(r['n_households'], 0)} hộ"))
        edges.append(('Total', r['unique_id']))
    for _, r in l2.iterrows():
        nodes.append((r['unique_id'], f"{r['acorn_grp']}\\n{vn(r['n_households'], 0)} hộ"))
        edges.append((r['parent_id'], r['unique_id']))
    nodes.append(('L3', f"{len(l3)} lộ giả lập (L3)\\n{int(l3['n_households'].min())}–{int(l3['n_households'].max())} hộ mỗi lộ"))
    for _, r in l2.iterrows():
        edges.append((r['unique_id'], 'L3'))
    nodes.append(('L4', '4.367 hộ (L4)\\nchỉ công bố số liệu gộp'))
    edges.append(('L3', 'L4'))
    ui.flow(nodes, edges, rankdir='TB', fontsize=15)
with right:
    st.markdown('**Vì sao phải dự báo nhiều cấp?** Đơn vị vận hành cần biết tải của toàn hệ thống (mua điện), của từng nhóm biểu giá '
                '(kinh doanh) và của từng lộ (vận hành lưới). Dự báo riêng từng cấp thì các số không cộng khớp; hệ thống này dự báo '
                'mọi cấp rồi **điều hòa** để tổng của cấp con luôn bằng cấp cha.')
    st.markdown('**L3 là lộ giả lập:** dữ liệu LCL không có sơ đồ lưới, nên hộ được chia ngẫu nhiên có phân tầng thành các nhóm '
                'khoảng 50 hộ trong mỗi ô biểu giá × ACORN.')
    st.markdown('**Riêng tư:** app chỉ hiển thị chuỗi có ít nhất 5 hộ; không có chuỗi hộ nào được công bố.')

# ---------------------------------------------------------------- headline results
st.subheader('Kết quả chính trên EVAL')
ev = lib.q("SELECT model, reconciler, level, MASE48 FROM eval_level WHERE horizon_type = 'dayahead' AND \"window\" = 'EVAL' "
           "AND h_bucket = 'all' AND ((model = 'SN48' AND reconciler = 'base') OR (model = 'RB_GBM' AND reconciler = 'base') "
           "OR (model = 'RB_SEL' AND reconciler = 'base') OR (model = 'FINAL' AND reconciler = 'two_product'))")
names = {('SN48', 'base'): ('sn48', 'SN48 (cùng giờ hôm qua)'), ('RB_GBM', 'base'): ('rbgbm', 'GBM gốc'),
         ('RB_SEL', 'base'): ('d14g', 'D14g (xác nhận)'), ('FINAL', 'two_product'): ('final', 'Hệ thống cuối D18 (khám phá)')}
ev['key'] = [names[(m, r)][0] for m, r in zip(ev['model'], ev['reconciler'])]
ev['Hệ thống'] = [names[(m, r)][1] for m, r in zip(ev['model'], ev['reconciler'])]
ev['Cấp'] = ev['level'].map(ui.LEVEL_SHORT)
fig = go.Figure()
for key in ('sn48', 'rbgbm', 'd14g', 'final'):
    d = ev[ev['key'] == key].sort_values('level')
    fig.add_trace(go.Bar(x=d['Cấp'], y=d['MASE48'], name=d['Hệ thống'].iloc[0], marker=dict(color=ui.variant_color(key), cornerradius=4,
                         line=dict(width=0)), hovertemplate='%{x}: MASE48 %{y:.3f}<extra>%{fullData.name}</extra>'))
fig.add_hline(y=1, line=dict(color=ui.T()['ink2'], width=1))
fig.update_layout(barmode='group', bargap=0.25, bargroupgap=0.08)
ui.style(fig, height=360, ytitle='MASE48 (thấp hơn là tốt hơn)', hover='closest')
left, right = st.columns([3, 2])
with left:
    tab = ev.pivot_table(index='Cấp', columns='Hệ thống', values='MASE48').reset_index()
    ui.chart(fig, tab, name='ket_qua_chinh_mase48', note='MASE48 = MAE chia cho MAE của SN48 trên cửa sổ thang đo 03–08/2013 của chính chuỗi đó; '
                                                       'trung bình đều các chuỗi trong cấp. Đường ngang = 1 (ngang sai số SN48 trên mùa hè). '
                                                       'Ngày tới, 119 ngày EVAL.')
with right:
    sn = ev[(ev['key'] == 'sn48') & (ev['level'] == 0)]['MASE48'].iloc[0]
    fi = ev[(ev['key'] == 'final') & (ev['level'] == 0)]['MASE48'].iloc[0]
    c1, c2 = st.columns(2)
    ui.kpi(c1, 'MASE48 cấp L0', vn(fi, 3), delta=f'{pct(fi / sn - 1, 1)} so với SN48', delta_color='inverse',
           help='Hệ thống cuối D18 (MinT-shrink) so với SN48, L0, EVAL.')
    ui.kpi(c2, 'Hộ GBM thắng SN48', vn(lib.fact('test.H2.a_better'), 0), delta=f"trên {vn(lib.fact('test.H2.series'), 0)} hộ", delta_color='off',
           help='Giả thuyết H2 (xác nhận): sign test và bootstrap theo hộ và theo tuần đều ủng hộ.')
    c3, c4 = st.columns(2)
    ui.kpi(c3, 'Lộ MinT cải thiện', vn(lib.fact('test.H3.a_better'), 0), delta=f"trên {vn(lib.fact('test.H3.series'), 0)} lộ", delta_color='off',
           help='Giả thuyết H3 (xác nhận): MinT-wls tốt hơn dự báo gốc ở cấp lộ.')
    ui.kpi(c4, 'Sàn sai số', pct(lib.fact('h1.sqrt_a1'), 2), delta='khi gộp rất nhiều hộ', delta_color='off',
           help=f"Giả thuyết H1: CV(RMSE) giảm theo luật lũy thừa (p = {vn(lib.fact('h1.p'), 3)}) tới sàn √α₁; "
                f"điểm cân bằng W* ≈ {vn(lib.fact('h1.W_star_households'), 0)} hộ.")
    st.caption('D14g là hệ thống được chọn theo quy tắc đăng ký trước (kết quả **xác nhận**). D18 được thiết kế sau khi xem EVAL, nên là '
               'kết quả **khám phá**; kiểm tra lại trên fold mùa đông 2012–2013 (NB29) chưa xác nhận được lợi thế của nó.')

# ---------------------------------------------------------------- three messages
st.subheader('Ba thông điệp')
m = st.columns(3)
msgs = [(':material/stacked_bar_chart:', 'Cấp tổng hợp quyết định độ chính xác',
         f"Dự báo một hộ sai khoảng {pct(lib.fact('curve.gbm.cv.N1'), 0)} (CV(RMSE)); gộp 4.000 hộ còn {pct(lib.fact('curve.gbm.cv.N4000'), 1)}. "
         f"Sai số giảm theo luật lũy thừa tới sàn khoảng {pct(lib.fact('h1.sqrt_a1'), 1)}: mô hình tốt giúp ở mọi cấp nhưng không vượt được sàn này.",
         'views/scale.py'),
        (':material/tune:', 'Thiết kế đúng quan trọng hơn mô hình phức tạp',
         'Một GBM toàn cục, chuẩn hóa theo tải từng chuỗi và có trọng số trùng độ đo, kết hợp MinT, thắng mọi baseline. Muốn cộng lên '
         f"được thì phải dự báo kỳ vọng: cộng dự báo trung vị lệch {vn(lib.fact('bias.GBM_L4_BU_med.EVAL'), 1)}%, kỳ vọng chỉ "
         f"{vn(lib.fact('bias.GBM_L4_kwh_BU.EVAL'), 2)}%.", 'views/reconcile.py'),
        (':material/verified_user:', 'Kết quả đáng tin vì được đăng ký trước',
         'Mọi tiêu chí có trước kết quả (thẻ Git v2-protocol, v2-ext-protocol). Kết quả xác nhận tách khỏi kết quả khám phá, và 4/7 '
         'kiểm tra độ vững không như kỳ vọng vẫn được báo đúng như vậy.', 'views/robustness.py')]
for col, (icon, title, body, page) in zip(m, msgs):
    with col.container(border=True, height='stretch'):
        st.markdown(f'#### {icon} {title}')
        st.markdown(body)
        st.page_link(page, label='Xem chi tiết', icon=':material/arrow_forward:')

# ---------------------------------------------------------------- how to read the dashboard
with st.expander('Cách đọc dashboard: các thuật ngữ cần biết', icon=':material/menu_book:'):
    st.markdown("""
| Thuật ngữ | Nghĩa |
|---|---|
| **Ngày phát hành (origin)** | Dự báo phát hành lúc 00:00 ngày D cho 48 nửa giờ của ngày D, chỉ dùng dữ liệu đến hết ngày D−1. |
| **SEL / EVAL** | SEL (01/09–31/10/2013) dùng để **chọn** mô hình; EVAL (01/11/2013–27/02/2014) chỉ để **báo cáo**, không được dùng để chọn. |
| **MASE48** | MAE chia cho MAE của dự báo "cùng giờ hôm qua" trên cửa sổ thang đo 03–08/2013 của chính chuỗi đó. So được giữa các cấp có tải chênh nhau hàng nghìn lần. |
| **nMAE** | Tổng sai số tuyệt đối chia tổng tải thực, theo phần trăm. |
| **SN48** | Baseline "cùng nửa giờ của hôm qua". |
| **MinT** | Phương pháp điều hòa: sửa mọi dự báo cùng lúc để cấp con cộng đúng bằng cấp cha, với tổng phương sai sai số nhỏ nhất. |
| **Xác nhận / khám phá** | Xác nhận: tiêu chí và quy tắc chọn được gắn thẻ Git trước khi chấm. Khám phá: nghĩ ra sau khi đã xem kết quả, cần kiểm lại. |
| **D14g / D18** | D14g: hệ thống chọn theo quy tắc đăng ký trước (xác nhận). D18: hệ thống hai sản phẩm (L0–L3 cộng khớp + L4 theo hộ), là hệ thống cuối đang phục vụ (khám phá). |
""")

st.subheader('Đi tới')
g = st.columns(4)
links = [('views/overview.py', 'Dự báo ngày mai', ':material/query_stats:'), ('views/drilldown.py', 'Theo phân cấp', ':material/account_tree:'),
         ('views/accuracy.py', 'Độ chính xác theo cấp', ':material/leaderboard:'), ('views/robustness.py', 'Kiểm tra độ vững', ':material/verified:'),
         ('views/pipeline.py', 'Pipeline Spark', ':material/conversion_path:'), ('views/throughput.py', 'Hiệu năng dự báo', ':material/speed:'),
         ('views/v1v2.py', 'Từ V1 đến V2', ':material/history:'), ('views/lineage.py', 'Nguồn gốc dữ liệu', ':material/fingerprint:')]
for i, (page, label, icon) in enumerate(links):
    g[i % 4].page_link(page, label=label, icon=icon)
