import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import lib
import ui
from ui import pct, vn

F = lib.facts()
ui.header('Từ V1 đến V2',
          lead='**V1** dự báo **30 phút tới cho từng hộ** và xây một bộ phối hợp LSTM–LightGBM. Kết quả tốt nhất, nhưng hơn các mô hình thành phần '
               'chỉ vài phần trăm. Câu hỏi vì thế chuyển sang **V2**: dự báo **ngày tới cho mọi cấp**, và cấp nào thì dự báo được tốt đến đâu.')
if not F:
    st.warning('Chưa có serve/facts.json.', icon=':material/warning:')
    st.stop()
V = F['v1']
t = ui.T()

# ---------------------------------------------------------------- side by side
c1, c2 = st.columns(2)
with c1.container(border=True, height='stretch'):
    st.markdown('#### V1 · Dự báo ngắn hạn cấp hộ')
    st.markdown(f"""
- **Bài toán:** 30 phút tới (1 bước), từng hộ.
- **Dữ liệu chấm:** TEST 11/2013 – 02/2014, {vn(V['test'][0]['rows'], 0)} cửa sổ.
- **Mô hình:** 14 phương pháp, từ Persistence đến LSTM có attention và bộ phối hợp thích nghi 276 tham số.
- **Huấn luyện:** đến hết {pd.Timestamp(V['train_scope']['actual_base_train']['exclusive_end']) - pd.Timedelta(days=1):%d/%m/%Y},
  {vn(V['train_scope']['actual_base_train']['sampled_windows_per_fitted_model'], 0)} cửa sổ mẫu mỗi mô hình; dừng sớm trên tháng 9, chọn trên tháng 10/2013.
  Không huấn luyện lại trước TEST.
- **Đầu ra:** dự báo kiểu trung vị (tối ưu sai số tuyệt đối), nên **không cộng lên** được.
""")
with c2.container(border=True, height='stretch'):
    st.markdown('#### V2 · Nhà máy dự báo phân cấp')
    st.markdown(f"""
- **Bài toán:** ngày tới (48 bước) **và** trong ngày, cho **4.467 chuỗi ở 5 cấp**.
- **Dữ liệu chấm:** SEL để chọn, EVAL 119 ngày để báo cáo; thêm fold mùa đông 2012–2013.
- **Mô hình:** baseline, mô hình local (AutoETS, AutoTheta), GBM toàn cục trên Spark, điều hòa MinT.
- **Huấn luyện:** {vn(lib.fact('gbm.frac1.0.rows'), 0)} dòng cho GBM cấp hộ; 10% dữ liệu đã đủ (NB31).
- **Đầu ra:** dự báo kỳ vọng + khoảng 80%/95%, **cộng khớp** giữa các cấp; dashboard, API, streaming.
""")

# ---------------------------------------------------------------- V1 TEST ranking
st.subheader('V1: 14 phương pháp trên TEST')
d = pd.DataFrame(V['test']).sort_values('MAE_kwh', ascending=False)
gate = 'Phối hợp thích nghi LSTM–LightGBM'
colors = [t['series'][0] if m == gate else (t['series'][2] if m in ('LightGBM', 'LSTM gốc', 'LSTM attention', 'Trung bình đều') else t['muted']) for m in d['model']]
fig = go.Figure(go.Bar(y=d['model'], x=d['MAE_kwh'], orientation='h', marker=dict(color=colors, cornerradius=4),
                       text=[vn(x, 4) for x in d['MAE_kwh']], textposition='outside', cliponaxis=False,
                       customdata=d[['RMSE_kwh', 'WAPE_pct']].to_numpy(),
                       hovertemplate='%{y}<br>MAE %{x:.5f} kWh · RMSE %{customdata[0]:.5f} · WAPE %{customdata[1]:.1f}%<extra></extra>'))
ui.style(fig, height=470, legend=False, xtitle='MAE (kWh mỗi nửa giờ), thấp hơn là tốt hơn', hover='closest')
fig.update_xaxes(showgrid=True, range=[0, float(d['MAE_kwh'].max()) * 1.15])
fig.update_yaxes(showgrid=False)
ui.chart(fig, d[['model', 'rows', 'MAE_kwh', 'RMSE_kwh', 'WAPE_pct', 'bias_kwh']], name='v1_test',
         note='Xanh đậm: bộ phối hợp; xanh lục: ba mô hình thành phần và trung bình đều của chúng; xám: các baseline. Nguồn: results/10_final_test_20261107/test_metrics.csv.')
gd = V['gate_decision']
per = {r['model']: r['MAE_kwh'] for r in V['test']}
k = st.columns(4)
ui.kpi(k[0], 'MAE bộ phối hợp (kWh)', vn(per[gate], 5), help=f'{vn(per[gate], 6)} kWh mỗi nửa giờ, TEST.')
ui.kpi(k[1], 'So với Persistence', pct(per[gate] / per['Persistence'] - 1, 1), help='Persistence: giá trị nửa giờ vừa qua.')
ui.kpi(k[2], 'So với trung bình đều', pct(per[gate] / per['Trung bình đều'] - 1, 2), help='Trung bình đều của LSTM, LSTM attention và LightGBM.')
ui.kpi(k[3], 'Mức giảm trên validation', f"{vn(gd['relative_MAE_reduction_pct'], 2)}%", delta=f"ngưỡng chốt: {vn(gd['min_required_reduction_pct'], 0)}%",
       delta_color='off', help='Trên tháng 10/2013, tầng phối hợp giảm MAE 0,75% so với trung bình đều, dưới ngưỡng 1% đặt trước, nên không đủ điều kiện '
                               'chốt làm ứng viên; vẫn được chấm trên TEST như một trong 14 phương pháp.')
st.caption('Tháng 9/2013 vừa dùng để dừng sớm mô hình thành phần, vừa dùng để hiệu chỉnh tầng phối hợp; kiểm tra loại bỏ ảnh hưởng này (NB16b) chưa chạy.')

# ---------------------------------------------------------------- by observed load
st.subheader('V1: lợi thế đổi theo mức tải')
bl = pd.DataFrame(V['by_load'])
sel = ['LightGBM', 'LSTM attention', 'Trung bình đều', gate]
bl = bl[bl['model'].isin(sel)]
groups = bl['group'].drop_duplicates().tolist()
ref = bl[bl['model'] == 'Trung bình đều'].set_index('group')['MAE_kwh']
bl['so với trung bình đều'] = bl.apply(lambda r: r['MAE_kwh'] / ref[r['group']] - 1, axis=1)
fig = go.Figure()
for i, m in enumerate(['LightGBM', 'LSTM attention', gate]):
    g = bl[bl['model'] == m].set_index('group').reindex(groups)
    fig.add_trace(go.Bar(x=groups, y=g['so với trung bình đều'], name=m, marker=dict(color=[t['series'][2], t['series'][1], t['series'][0]][i], cornerradius=4),
                         hovertemplate='%{x}: %{y:+.1%}<extra>' + m + '</extra>'))
fig.add_hline(y=0, line=dict(color=t['ink2'], width=1))
fig.update_layout(barmode='group', bargap=0.3, bargroupgap=0.08)
ui.style(fig, height=340, xtitle='Tải thực tế của nửa giờ được dự báo', ytitle='MAE so với trung bình đều', hover='closest')
fig.update_yaxes(tickformat='+.0%')
ui.chart(fig, bl, name='v1_theo_tai', note='Âm = tốt hơn trung bình đều. LightGBM kém hẳn ở nửa giờ tải bằng 0 nhưng tốt hơn LSTM attention ở tải cao '
                                          '(> 0,5 kWh); bộ phối hợp dồn trọng số cho LightGBM khi tải cao (0,18 → 0,55 khi nhóm theo tải thực tế, '
                                          'Hình 1.20b của báo cáo giai đoạn 1).')

# ---------------------------------------------------------------- what V1 taught V2
st.subheader('V1 dạy gì cho V2')
c = st.columns(3)
lessons = [('Dự báo trung vị không cộng lên được', f"Bộ phối hợp V1 dự báo thấp hơn thực tế {vn(lib.fact('v1.bias.gate.L4'), 1)}% ở cấp hộ; cộng dự báo trung vị "
                                                     f"của GBM cho tổng lệch {vn(lib.fact('bias.GBM_L4_BU_med.EVAL'), 1)}%. V2 dùng mục tiêu kỳ vọng (lệch "
                                                     f"{vn(lib.fact('bias.GBM_L4_kwh_BU.EVAL'), 2)}%) và MinT."),
           ('Lợi thế nhỏ cần kiểm định đúng', 'Khác biệt vài phần trăm giữa mô hình tốt nhất và nhì dễ là nhiễu. V2 đăng ký trước tiêu chí, dùng DM–HLN, '
                                              'sign test, bootstrap theo hộ và theo tuần, hiệu chỉnh Holm.'),
           ('Cấp quyết định độ khó', f"Ở cấp hộ, dù mô hình tốt nhất vẫn sai lớn; V2 đo được sai số giảm theo luật lũy thừa khi gộp, tới sàn khoảng "
                                     f"{pct(lib.fact('h1.sqrt_a1'), 1)}.")]
for col, (title, body) in zip(c, lessons):
    with col.container(border=True, height='stretch'):
        st.markdown(f'**{title}**')
        st.markdown(body)
st.markdown(f"Trong V2, bộ phối hợp V1 vẫn được chấm lại ở cấp hộ, bài toán trong ngày bước 1: MASE48 {vn(lib.fact('v1.l4h1.gate.mase48'), 3)}, so với "
            f"{vn(lib.fact('v1.l4h1.persistence.mase48'), 3)} của Persistence; tốt hơn LightGBM V1 ở {vn(lib.fact('v1.sign.vs_lightgbm'), 0)} hộ (NB22).")
