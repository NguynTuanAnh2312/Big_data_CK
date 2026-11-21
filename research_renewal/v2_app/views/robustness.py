import numpy as np
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

import lib
import ui
from ui import pct, vn

F = lib.facts()
ui.header('Kiểm tra độ vững',
          lead='Sau kết quả chính, nhóm đặt thêm các câu hỏi: kết luận có còn đúng khi đổi mùa, đổi lượng dữ liệu, tính phụ thuộc theo thời gian, '
               'đổi cỡ lộ, thêm thời tiết, hay xét cả các hộ bị loại không? Mỗi kiểm tra có câu hỏi, tiêu chí và **câu kết luận viết sẵn cho cả '
               'hai khả năng**, được khóa trên Git **trước khi chạy**. Kết quả không như kỳ vọng vẫn được báo đúng như vậy.',
          tags=[ui.tag('Tiêu chí khóa trước khi chạy', 'green', ':material/lock:')])
if not F:
    st.warning('Thiếu tệp số liệu tổng hợp facts.json; hãy dựng lại theo hướng dẫn trong README.', icon=':material/warning:')
    st.stop()
R = F['robustness']
C = R['conclusions']
chk = {r['nb']: r for r in R['checks']}
t = ui.T()
SYSTEM = {'SN48': 'Lặp lại hôm qua', 'GBM_agg/GBM_L4': 'GBM chưa điều hòa', 'D14g': 'Chọn mô hình theo chuỗi', 'D18': 'Mô hình đề xuất'}

# (check id in the evidence, short name, question, verdict branch); the ids stay in code only
PLAN = [('NB29', 'Mùa đông khác', 'Trên mùa đông 2012–2013, mô hình đề xuất có còn thắng phương án chọn mô hình theo chuỗi?', C['NB29']['branch']),
        ('NB30', 'Chạy trên cụm', 'Chạy trên cụm nhiều máy (Google Dataproc): tăng tốc thế nào khi thêm máy?', 'notrun'),
        ('NB31', 'Lượng dữ liệu', 'Huấn luyện trên 10% dữ liệu có đủ không, qua 3 lần khởi tạo ngẫu nhiên?', C['NB31']['branch']),
        ('NB32', 'Phụ thuộc thời gian', 'Giả thuyết 1 còn đúng khi tính phụ thuộc theo thời gian và bỏ chồng lấn giữa các nhóm?', C['NB32']['branch']),
        ('NB33', 'Siêu phân luồng', 'Tăng tốc vượt số lõi vật lý có phải nhờ siêu phân luồng?', C['NB33']['branch']),
        ('NB34', 'Cỡ lộ', 'Giả thuyết 3 có phụ thuộc vào cỡ lộ và cách chia lộ?', C['NB34']['branch']),
        ('NB35', 'Thời tiết', 'Thêm dữ liệu thời tiết có hạ được sàn sai số?', C['NB35_EW2']['branch']),
        ('NB36', 'Hộ bị loại', 'Giả thuyết 2 có đúng cả với các hộ bị loại khỏi tập nghiên cứu?', C['NB36']['branch'])]
yes = sum(b == 'yes' for *_, b in PLAN)
no = sum(b == 'no' for *_, b in PLAN)
k = st.columns(4)
ui.kpi(k[0], 'Kiểm tra đã chạy', f'{len(PLAN) - 1} / {len(PLAN)}', help='Kiểm tra trên cụm nhiều máy đã có mã nhưng chưa chạy vì không có tài khoản cụm.')
ui.kpi(k[1], 'Ủng hộ kết luận chính', f'{yes}')
ui.kpi(k[2], 'Không như kỳ vọng', f'{no}', help='Được báo đúng câu kết luận "không đạt" đã viết sẵn.')
ui.kpi(k[3], 'Phép kiểm tự động đạt', f"{sum(r.get('PASS', 0) for r in R['checks'])}",
       help=f"Mỗi kiểm tra tự chạy các phép kiểm dữ liệu. Không đạt nhưng không chặn kết luận: {sum(r.get('FAIL', 0) for r in R['checks'])}; "
            f"bỏ qua: {sum(r.get('SKIP', 0) for r in R['checks'])}.")

grid = st.columns(2)
for i, (nb, short, question, branch) in enumerate(PLAN):
    with ui.card(grid[i % 2]):
        st.markdown(f'**{short}** · {question}')
        st.markdown(ui.verdict(branch))
        if nb == 'NB30':
            st.caption('Mã dàn dữ liệu và script chạy trên cụm đã có; chưa chạy.')
        else:
            st.caption(ui.plain(C['NB35_EW2' if nb == 'NB35' else nb]['sentence']))
            c = chk.get(nb, {})
            st.caption(f"Phép kiểm tự động: {c.get('PASS', 0)} đạt · {c.get('FAIL', 0)} không đạt (không chặn) · {c.get('SKIP', 0)} bỏ qua")

st.subheader('Chi tiết từng kiểm tra')
tabs = st.tabs([short for nb, short, *_ in PLAN if nb != 'NB30'])

# ---------------------------------------------------------------- another winter
with tabs[0]:
    fo = pd.DataFrame(R['nb29_fold'])
    m = fo[fo['item'] == 'MASE48_EVAL'].copy()
    m = m[m['level'].astype(str) != 'mean_L0_L4']
    m['level'] = m['level'].astype(int)
    style = {'SN48': (t['muted'], 'dash'), 'GBM_agg/GBM_L4': (t['series'][2], 'solid'), 'D14g': (t['series'][1], 'solid'), 'D18': (t['series'][0], 'solid')}
    fig = make_subplots(rows=1, cols=2, shared_yaxes=True, subplot_titles=['Mùa đông 2013–2014 (kết quả chính)', 'Mùa đông 2012–2013 (kiểm tra lại)'],
                        horizontal_spacing=0.05)
    for i, col in enumerate(['fold1_EVAL_2013_14', 'fold2_EVAL2_2012_13'], start=1):
        for s, (color, dash) in style.items():
            g = m[m['system'] == s].sort_values('level')
            name = SYSTEM[s]
            fig.add_trace(go.Scatter(x=g['level'].map(ui.LEVEL_NAMES), y=g[col].astype(float), mode='lines+markers', name=name, legendgroup=name,
                                     showlegend=i == 1, line=dict(color=color, width=2, dash=dash), marker=dict(size=8),
                                     hovertemplate='%{x}: %{y:.3f}<extra>' + name + '</extra>'), row=1, col=i)
    ui.style(fig, height=380, hover='x unified', ytitle='MASE (thấp hơn là tốt hơn)', top=78)
    fig.update_layout(legend=dict(y=1.16))
    fig.update_yaxes(matches='y')
    fig.update_yaxes(title_text='', col=2)
    tab = m[m['system'].isin(SYSTEM)].assign(**{'hệ thống': lambda x: x['system'].map(SYSTEM), 'cấp': lambda x: x['level'].map(ui.LEVEL_NAMES)})
    ui.chart(fig, tab.rename(columns={'fold1_EVAL_2013_14': 'MASE mùa đông 2013–2014', 'fold2_EVAL2_2012_13': 'MASE mùa đông 2012–2013'})
             [['hệ thống', 'cấp', 'MASE mùa đông 2013–2014', 'MASE mùa đông 2012–2013']], name='mua_dong_khac',
             note='Mùa đông 2012–2013 khó hơn hẳn: mọi hệ thống đều có MASE > 1. Áp dụng lại trên năm đó, quy tắc đặt trước chọn "chọn mô hình theo '
                  'chuỗi + MinT-shrink"; phương án này vẫn thấp hơn lặp lại hôm qua ở cả 5 cấp, nhưng GBM chưa điều hòa kém lặp lại hôm qua ở toàn '
                  'hệ thống và biểu giá.')
    h = R['nb29_hf2'][0]
    c1, c2 = st.columns([2, 3])
    ui.kpi(c1, 'Đề xuất − chọn theo chuỗi', vn(h['diff'], 4), delta=f"KTC 95% [{vn(h['ci95_lo'], 4)}; {vn(h['ci95_hi'], 4)}]", delta_color='off',
           help=f"Chênh lệch MASE trung bình 5 cấp. Bootstrap khối: {h['blocks']} khối {h['block_days']} ngày, B = {h['B']}. Tiêu chí: cận trên < 0.")
    c2.markdown(f"{ui.verdict('no')} Khoảng tin cậy **chứa 0**, nên lợi thế của mô hình đề xuất không được xác nhận trên mùa đông 2012–2013. "
                'Kết luận chính của đồ án dựa trên phương án chọn mô hình theo chuỗi; mô hình đề xuất giữ vai trò kết quả khám phá.')

# ---------------------------------------------------------------- how much training data
with tabs[1]:
    d = pd.DataFrame(R['nb31_curve'])
    c1, c2 = st.columns(2)
    f1 = go.Figure(go.Scatter(x=d['fraction'], y=d['mase48_L4_sel_mean'], mode='lines+markers', marker=dict(size=10, color=t['series'][0]),
                              line=dict(color=t['series'][0], width=2),
                              error_y=dict(type='data', symmetric=False, array=d['mase48_L4_sel_max'] - d['mase48_L4_sel_mean'],
                                           arrayminus=d['mase48_L4_sel_mean'] - d['mase48_L4_sel_min'], color=t['axis'], thickness=1.5, width=6),
                              hovertemplate='%{x:.0%} dữ liệu: %{y:.5f}<extra></extra>'))
    ui.style(f1, height=300, legend=False, xtitle='Tỷ lệ dữ liệu huấn luyện', ytitle='MASE cấp hộ, giai đoạn chọn mô hình', hover='closest')
    f1.update_xaxes(tickformat='.0%', type='log', tickvals=[0.1, 0.3, 1.0])
    f1.update_yaxes(range=[0.755, 0.76])
    f2 = go.Figure(go.Bar(x=[pct(x, 0) for x in d['fraction']], y=d['train_seconds_mean'] / 60, marker=dict(color=t['series'][0], cornerradius=4),
                          text=[vn(v / 60, 0) + ' phút' for v in d['train_seconds_mean']], textposition='outside', cliponaxis=False,
                          hovertemplate='%{x}: %{y:.1f} phút<extra></extra>'))
    ui.style(f2, height=300, legend=False, xtitle='Tỷ lệ dữ liệu huấn luyện', ytitle='Thời gian huấn luyện (phút)', hover='closest')
    with c1:
        st.plotly_chart(f1, theme=None, config={'displaylogo': False})
    with c2:
        st.plotly_chart(f2, theme=None, config={'displaylogo': False})
    ratio = float(d['train_seconds_mean'].max() / d['train_seconds_mean'].min())
    st.caption('Ba lần khởi tạo ngẫu nhiên. Trục tung trái rất hẹp (0,755–0,760): chênh lệch giữa 10% và 100% dữ liệu nhỏ hơn 0,001, trong khi '
               f'thời gian huấn luyện giảm khoảng {vn(ratio, 1)} lần. Hai chỉ số khác đơn vị nên vẽ hai biểu đồ riêng.')
    ui.table_view(d.rename(columns={'fraction': 'tỷ lệ dữ liệu', 'n_seeds': 'số lần khởi tạo', 'mase48_L4_sel_mean': 'MASE cấp hộ (TB)',
                                    'mase48_L4_sel_min': 'MASE (nhỏ nhất)', 'mase48_L4_sel_max': 'MASE (lớn nhất)',
                                    'train_seconds_mean': 'giây huấn luyện (TB)', 'n_rows_mean': 'số dòng huấn luyện (TB)'})
                  [['tỷ lệ dữ liệu', 'số lần khởi tạo', 'MASE cấp hộ (TB)', 'MASE (nhỏ nhất)', 'MASE (lớn nhất)', 'giây huấn luyện (TB)',
                    'số dòng huấn luyện (TB)']], 'luong_du_lieu')

# ---------------------------------------------------------------- time dependence and overlap
with tabs[2]:
    d = pd.DataFrame(R['nb32_fits'])
    lab = {'NB24': 'Thiết kế gốc (nhóm chồng lấn, bootstrap theo nhóm)', 'B1': 'Bootstrap theo khối tuần', 'B2': 'Nhóm không chồng lấn',
           'B2_N≤500': 'Nhóm không chồng lấn, chỉ nhóm ≤ 500 hộ (ngoài tiêu chí)'}
    d['thiết kế'] = d['design'].map(lab)
    fig = make_subplots(rows=1, cols=2, shared_yaxes=True, subplot_titles=['Số mũ p (tiêu chí: cận trên < 1)', 'Sàn sai số (tiêu chí: cận dưới > 0)'],
                        horizontal_spacing=0.05)
    for i, (v, lo, hi, line) in enumerate([('p', 'p_lo', 'p_hi', 1.0), ('sqrt_alpha1', 'sqrt_alpha1_lo', 'sqrt_alpha1_hi', 0.0)], start=1):
        colors = [t['series'][0] if c else t['muted'] for c in d['in_criterion']]
        fig.add_trace(go.Scatter(x=d[v], y=d['thiết kế'], mode='markers', marker=dict(size=11, color=colors), showlegend=False,
                                 error_x=dict(type='data', symmetric=False, array=d[hi] - d[v], arrayminus=d[v] - d[lo], color=t['axis'], thickness=1.5, width=6),
                                 hovertemplate='%{y}: %{x:.4f}<extra></extra>'), row=1, col=i)
        fig.add_vline(x=line, line=dict(color=t['ink2'], width=1), row=1, col=i)
    ui.style(fig, height=310, legend=False, hover='closest', top=40)
    fig.update_xaxes(showgrid=True)
    fig.update_xaxes(tickformat='.1%', row=1, col=2)
    fig.update_yaxes(showgrid=False, autorange='reversed')
    ui.chart(fig, d.rename(columns={'groups': 'số nhóm', 'p': 'số mũ p', 'p_lo': 'p cận dưới', 'p_hi': 'p cận trên', 'sqrt_alpha1': 'sàn',
                                    'sqrt_alpha1_lo': 'sàn cận dưới', 'sqrt_alpha1_hi': 'sàn cận trên', 'in_criterion': 'thuộc tiêu chí'})
             [['thiết kế', 'số nhóm', 'số mũ p', 'p cận dưới', 'p cận trên', 'sàn', 'sàn cận dưới', 'sàn cận trên', 'thuộc tiêu chí']],
             name='phu_thuoc_thoi_gian',
             note='Màu xanh: hai thiết kế thuộc tiêu chí (bootstrap theo khối tuần; nhóm không chồng lấn). Cả hai đều cho p < 1 và sàn > 0, nên giả thuyết 1 vững.')

# ---------------------------------------------------------------- hyper-threading
with tabs[3]:
    d = pd.DataFrame(R['nb33_speedups'])
    cfg = {'A': '1 lõi', 'B': '2 lõi vật lý', 'C': '2 luồng trên 1 lõi (siêu phân luồng)', 'D': '2 lõi × 2 luồng'}
    work = {'W1': 'ETL (CSV → Parquet)', 'W2': 'Dự báo hằng ngày'}
    d['cấu hình'] = d['config'].map(cfg)
    d['công việc'] = d['workload'].map(work)
    fig = go.Figure()
    for i, w in enumerate(['W1', 'W2']):
        g = d[d['workload'] == w]
        fig.add_trace(go.Bar(x=g['cấu hình'], y=g['speedup_vs_A'], name=work[w], marker=dict(color=t['series'][i], cornerradius=4),
                             error_y=dict(type='data', symmetric=False, array=g['speedup_hi'] - g['speedup_vs_A'], arrayminus=g['speedup_vs_A'] - g['speedup_lo'],
                                          color=t['ink2'], thickness=1.2, width=5), hovertemplate='%{x}: %{y:.2f} lần<extra>%{fullData.name}</extra>'))
    fig.add_hline(y=1.15, line=dict(color=t['ink2'], width=1))
    fig.add_annotation(x=1, xref='paper', xanchor='right', y=1.15, yanchor='bottom', showarrow=False, text='ngưỡng 1,15: siêu phân luồng giúp đáng kể',
                       font=dict(size=11, color=t['muted']))
    fig.update_layout(barmode='group', bargap=0.3, bargroupgap=0.08)
    ui.style(fig, height=360, ytitle='Tăng tốc so với 1 lõi', hover='closest')
    sp = d.set_index(['workload', 'config'])['speedup_vs_A']
    ui.chart(fig, d.rename(columns={'T_median_s': 'giây (trung vị)', 'speedup_vs_A': 'tăng tốc so với 1 lõi', 'speedup_lo': 'cận dưới', 'speedup_hi': 'cận trên'})
             [['công việc', 'cấu hình', 'giây (trung vị)', 'tăng tốc so với 1 lõi', 'cận dưới', 'cận trên']], name='sieu_phan_luong',
             note=f"Chạy hai luồng trên cùng một lõi vật lý chỉ nhanh hơn {vn(sp[('W1', 'C')], 2)} lần với ETL, dưới ngưỡng 1,15: siêu phân luồng "
                  f"không giải thích được mức tăng tốc {vn(lib.fact('etl.speedup.k4'), 2)} lần đo trước đó. Khi ghim CPU, 2 lõi × 2 luồng chỉ đạt "
                  f"{vn(sp[('W1', 'D')], 2)} lần, sát trần 2 lõi vật lý.")

# ---------------------------------------------------------------- feeder size
with tabs[4]:
    d = pd.DataFrame(R['nb34_h3'])

    def size_label(v):
        size, _, rep = v[1:].partition('-r')
        return f'Lộ ~{size} hộ' + (f', cách chia khác {rep}' if rep else '')

    d['biến thể'] = d['variant'].map(size_label) + ' (' + d['series'].astype(int).astype(str) + ' lộ)'
    fig = go.Figure()
    for i, mth in enumerate(['MinT-wls', 'MinT-shrink']):
        g = d[d['method'] == mth]
        fig.add_trace(go.Scatter(x=g['delta_pct'], y=g['biến thể'], mode='markers', name=mth,
                                 marker=dict(size=11, color=t['series'][i], symbol=['circle', 'diamond'][i]),
                                 error_x=dict(type='data', symmetric=False, array=g['delta_pct_hi'] - g['delta_pct'], arrayminus=g['delta_pct'] - g['delta_pct_lo'],
                                              color=t['series'][i], thickness=1.5, width=5), hovertemplate='%{y}: %{x:.2f}%<extra>' + mth + '</extra>'))
    fig.add_vline(x=0, line=dict(color=t['ink2'], width=1))
    ui.style(fig, height=330, xtitle='Thay đổi MASE ở cấp lộ so với chưa điều hòa (%)', hover='closest')
    fig.update_xaxes(showgrid=True, ticksuffix='%')
    fig.update_yaxes(showgrid=False, autorange='reversed')
    ui.chart(fig, d.rename(columns={'method': 'cách điều hòa', 'delta_pct': 'thay đổi MASE (%)', 'delta_pct_lo': 'cận dưới (%)', 'delta_pct_hi': 'cận trên (%)'})
             [['biến thể', 'cách điều hòa', 'thay đổi MASE (%)', 'cận dưới (%)', 'cận trên (%)']], name='co_lo',
             note='Mọi khoảng đều nằm bên trái 0. Lộ nhỏ được lợi nhiều hơn vì dự báo trước điều hòa của chúng kém hơn (ngược với dự đoán phụ ghi trong tiêu chí).')

# ---------------------------------------------------------------- weather
with tabs[5]:
    names = {'A1': 'Thời tiết đã biết lúc phát hành', 'A2': 'Thời tiết đo thực của ngày dự báo (cận trên, không khả thi khi vận hành)'}
    family = {'GBM_agg': 'GBM cấp tổng hợp', 'GBM_L4_kwh': 'GBM cấp hộ'}
    d = pd.DataFrame(R['nb35_mase'])
    d = d[(d['window'] == 'EVAL') & (d['variant'] != 'base')]
    d = d[((d['family'] == 'GBM_agg') & (d['level'] <= 3)) | (d['family'] == 'GBM_L4_kwh')]
    fig = go.Figure()
    for i, v in enumerate(['A1', 'A2']):
        g = d[d['variant'] == v].sort_values('level')
        fig.add_trace(go.Bar(x=g['level'].map(ui.LEVEL_NAMES), y=g['delta_mase48_pct'], name=names[v], marker=dict(color=t['series'][i], cornerradius=4),
                             hovertemplate='%{x}: %{y:+.2f}%<extra>' + names[v] + '</extra>'))
    fig.add_hline(y=0, line=dict(color=t['ink2'], width=1))
    fig.add_hline(y=-2, line=dict(color=t['axis'], width=1))
    fig.add_annotation(x=1, xref='paper', xanchor='right', y=-2, yanchor='top', showarrow=False, text='tiêu chí "có giúp": ≤ −2% và có ý nghĩa thống kê',
                       font=dict(size=11, color=t['muted']))
    fig.update_layout(barmode='group', bargap=0.3, bargroupgap=0.08)
    ui.style(fig, height=340, ytitle='Thay đổi MASE so với không có thời tiết (%)', hover='closest')
    fig.update_yaxes(ticksuffix='%')
    ui.chart(fig, d.assign(**{'mô hình': d['family'].map(family), 'dữ liệu thời tiết': d['variant'].map(names), 'cấp': d['level'].map(ui.LEVEL_NAMES)})
             .rename(columns={'delta_mase48_pct': 'thay đổi MASE (%)'})[['mô hình', 'dữ liệu thời tiết', 'cấp', 'thay đổi MASE (%)']], name='thoi_tiet',
             note='Bốn cấp tổng hợp dùng GBM cấp tổng hợp; cấp hộ dùng GBM cấp hộ. Âm = tốt hơn. Sau hiệu chỉnh Holm, không cải thiện nào ở cấp toàn hệ '
                  'thống có ý nghĩa thống kê.')
    c1, c2 = st.columns(2)
    with c1:
        fl = pd.DataFrame(R['nb35_floor'])
        fl = fl[fl['variant'] != 'NB24']
        fl['biến thể'] = fl['variant'].map({'base': 'Không thời tiết (chạy lại)', 'A1': 'Thời tiết đã biết lúc phát hành', 'A2': 'Thời tiết đo thực (cận trên)'})
        ff = go.Figure(go.Scatter(x=fl['sqrt_alpha1'], y=fl['biến thể'], mode='markers', marker=dict(size=11, color=t['series'][0]),
                                  error_x=dict(type='data', symmetric=False, array=fl['sqrt_alpha1_hi'] - fl['sqrt_alpha1'],
                                               arrayminus=fl['sqrt_alpha1'] - fl['sqrt_alpha1_lo'], color=t['axis'], thickness=1.5, width=6),
                                  hovertemplate='%{y}: %{x:.2%}<extra></extra>'))
        ui.style(ff, height=240, legend=False, xtitle='Sàn sai số (khoảng tin cậy 95%)', hover='closest')
        ff.update_xaxes(tickformat='.1%', showgrid=True)
        ff.update_yaxes(showgrid=False, autorange='reversed')
        st.plotly_chart(ff, theme=None, config={'displaylogo': False})
        st.caption('Thời tiết không hạ được sàn; với thời tiết đã biết lúc phát hành, sàn còn cao hơn.')
    with c2:
        cd = pd.DataFrame(R['nb35_cold'])
        cd = cd[(cd['family'] == 'GBM_L4_kwh_BU') & (cd['variant'] != 'base')]
        piv = cd.pivot_table(index=['level', 'variant'], columns='stratum', values='delta_mase48_pct').reset_index()
        piv['cấp'] = piv['level'].map(ui.LEVEL_NAMES)
        piv['thời tiết'] = piv['variant'].map({'A1': 'đã biết lúc phát hành', 'A2': 'đo thực (cận trên)'})
        piv = piv.rename(columns={'cold': '12 ngày lạnh nhất (%)', 'other': '107 ngày còn lại (%)'})
        st.dataframe(piv[['cấp', 'thời tiết', '12 ngày lạnh nhất (%)', '107 ngày còn lại (%)']], hide_index=True, width='stretch',
                     column_config={'12 ngày lạnh nhất (%)': st.column_config.NumberColumn(format='%+.1f'),
                                    '107 ngày còn lại (%)': st.column_config.NumberColumn(format='%+.1f')})
        st.caption('Thay đổi MASE khi cộng dự báo hộ lên các cấp tổng hợp. Ở từng hộ thời tiết gần như không đổi sai số, nhưng khi cộng lên thì sai số '
                   'tăng rõ. **Giả thuyết, chưa kiểm chứng:** thời tiết là giá trị chung cho mọi hộ, nên khi mô hình học sai phản ứng với nó thì mọi hộ '
                   'cùng sai một chiều và sai số không triệt tiêu khi cộng.')

# ---------------------------------------------------------------- excluded households
with tabs[6]:
    h = R['nb36_test'][0]
    gr = pd.DataFrame(R['nb36_groups'])
    n_ex = int(gr.loc[gr['group'] == 'ho_bi_loai', 'n_households'].iloc[0]) if (gr['group'] == 'ho_bi_loai').any() else None
    k = st.columns(4)
    ui.kpi(k[0], 'Hộ bị loại đủ điều kiện', vn(h['series'], 0),
           help=(f'{vn(n_ex, 0)} hộ bị loại; ' if n_ex else '') + f"{vn(h['series'], 0)} hộ có đủ dữ liệu mùa hè để tính MASE.")
    ui.kpi(k[1], 'GBM tốt hơn lặp lại hôm qua', f"{vn(h['a_better'], 0)}/{vn(h['series'], 0)}", delta=pct(h['share_a_better'], 1), delta_color='off')
    ui.kpi(k[2], 'Chênh lệch MASE TB', vn(h['mean_diff'], 3), delta=f"KTC 95% [{vn(h['boot_lo'], 3)}; {vn(h['boot_hi'], 3)}]", delta_color='off')
    ui.kpi(k[3], 'Trung vị MASE của GBM', vn(h['median_a'], 3), delta=f"tập nghiên cứu: {vn(R['nb36_groups'][0]['gbm_mase48_median'], 3)}", delta_color='off')
    st.markdown(f"{ui.verdict('no')} Theo tiêu chí đặt trước (cận trên khoảng tin cậy < 0), giả thuyết 2 **không** mở rộng được cho các hộ bị loại: "
                'khoảng tin cậy chứa 0. Kết luận của giả thuyết 2 chỉ áp dụng cho các hộ có dữ liệu gần đầy đủ.')
    gname = {'tap_co_dinh_4367 (STORE23)': 'Tập nghiên cứu (4.367 hộ)', 'ho_bi_loai': 'Mọi hộ bị loại', 'COVERAGE_BELOW_MIN': '· thiếu nhiều dữ liệu',
             'ENDS_BEFORE_WINDOW_END': '· dừng đo sớm', 'GAP_LONGER_THAN_FILL': '· có đoạn trống dài', 'khác': '· bắt đầu đo muộn'}
    gr['nhóm'] = gr['group'].map(gname)
    gr = gr.rename(columns={'n_households': 'số hộ', 'gbm_mase48_median': 'MASE của GBM (trung vị)',
                            'sn48_mase48_median': 'MASE lặp lại hôm qua (trung vị)', 'share_gbm_better': 'tỷ lệ hộ GBM tốt hơn'})
    st.dataframe(gr[['nhóm', 'số hộ', 'MASE của GBM (trung vị)', 'MASE lặp lại hôm qua (trung vị)', 'tỷ lệ hộ GBM tốt hơn']], hide_index=True,
                 width='stretch', column_config={'MASE của GBM (trung vị)': st.column_config.NumberColumn(format='%.3f'),
                                                 'MASE lặp lại hôm qua (trung vị)': st.column_config.NumberColumn(format='%.3f'),
                                                 'tỷ lệ hộ GBM tốt hơn': st.column_config.ProgressColumn(format='percent', min_value=0, max_value=1)})
    ph = R['nb36_post_hoc']
    with ui.card(st):
        st.markdown(f"{ui.tag('Phân tích khám phá', 'violet', ':material/explore:')} **Vì sao khoảng tin cậy chứa 0?**")
        st.caption(f"Làm sau khi đã thấy kết quả, nên kết luận kiểm định vẫn là \"không đạt\". Tính từ bảng từng hộ (mã hóa), {ph['n']} hộ, "
                   'bootstrap B = 2.000.')
        rows = pd.DataFrame([{'thống kê': r['statistic'].replace('theo giao thức', 'theo tiêu chí đặt trước'), 'giá trị': r['value'],
                              'cận dưới': r['ci'][0], 'cận trên': r['ci'][1]} for r in ph['rows']])
        colors = [t['series'][0] if hi < 0 else t['muted'] for hi in rows['cận trên']]
        fp = go.Figure(go.Scatter(x=rows['giá trị'], y=rows['thống kê'], mode='markers', marker=dict(size=11, color=colors),
                                  error_x=dict(type='data', symmetric=False, array=rows['cận trên'] - rows['giá trị'], arrayminus=rows['giá trị'] - rows['cận dưới'],
                                               color=t['axis'], thickness=1.5, width=6), hovertemplate='%{y}: %{x:.3f}<extra></extra>'))
        fp.add_vline(x=0, line=dict(color=t['ink2'], width=1))
        ui.style(fp, height=260, legend=False, xtitle='Chênh lệch MASE (GBM − lặp lại hôm qua), khoảng tin cậy 95%', hover='closest')
        fp.update_xaxes(showgrid=True)
        fp.update_yaxes(showgrid=False, autorange='reversed')
        ui.chart(fp, rows, name='ho_bi_loai_kham_pha',
                 note=f"Chỉ hai hộ có chênh lệch rất lớn (+{vn(ph['top2_diff'][0], 1)} và +{vn(ph['top2_diff'][1], 1)}) kéo trung bình lên. "
                      'Bỏ hai hộ này, hoặc dùng trung vị, thì khoảng tin cậy nằm hẳn dưới 0. MASE lớn như vậy thường do tải mùa hè dùng làm thang đo '
                      'của hộ đó gần bằng 0 (suy luận, chưa kiểm chứng). Kết luận kiểm định không đổi.')
