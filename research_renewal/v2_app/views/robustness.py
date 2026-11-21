import numpy as np
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

import lib
import ui
from ui import pct, vn

F = lib.facts()
ui.header('Kiểm tra độ vững (NB29–NB36)',
          lead='Sau kết quả chính, nhóm đặt câu hỏi: kết luận có còn đúng khi đổi mùa, đổi seed, tính phụ thuộc, đổi cỡ lộ, thêm thời tiết, '
               'hay xét các hộ bị loại không? Mỗi giao thức gồm câu hỏi, tiêu chí và **câu kết luận cho cả hai nhánh**, được gắn thẻ Git '
               '`v2-ext-protocol` **trước khi chạy**. Kết quả không như kỳ vọng vẫn được báo đúng như vậy.',
          tags=[ui.tag('v2-ext-protocol', 'green', ':material/lock:')])
if not F:
    st.warning('Chưa có serve/facts.json. Chạy `python v2_app/build_facts.py` từ thư mục research_renewal.', icon=':material/warning:')
    st.stop()
R = F['robustness']
C = R['conclusions']
chk = {r['nb']: r for r in R['checks']}
t = ui.T()

PLAN = [('NB29', 'Fold mùa đông 2012–2013: D18 có còn thắng D14g?', C['NB29']['branch']),
        ('NB30', 'Chạy trên cụm Dataproc: tăng tốc khi thêm máy?', 'notrun'),
        ('NB31', 'Huấn luyện trên 10% dữ liệu có đủ, qua 3 seed?', C['NB31']['branch']),
        ('NB32', 'H1 còn đúng khi tính phụ thuộc theo thời gian và bỏ chồng lấn?', C['NB32']['branch']),
        ('NB33', 'Tăng tốc vượt 2 lõi vật lý có do siêu phân luồng?', C['NB33']['branch']),
        ('NB34', 'H3 có phụ thuộc cỡ và cách chia lộ giả lập?', C['NB34']['branch']),
        ('NB35', 'Thêm thời tiết có hạ được sàn sai số?', C['NB35_EW2']['branch']),
        ('NB36', 'H2 có mở rộng cho các hộ bị loại khỏi tập cố định?', C['NB36']['branch'])]
yes = sum(b == 'yes' for _, _, b in PLAN)
no = sum(b == 'no' for _, _, b in PLAN)
k = st.columns(4)
ui.kpi(k[0], 'Giao thức đã chạy', f'{len(PLAN) - 1} / {len(PLAN)}', help='NB30 (cụm Dataproc) đã viết sẵn nhưng không chạy vì không có tài khoản cụm.')
ui.kpi(k[1], 'Ủng hộ kết luận chính', f'{yes}')
ui.kpi(k[2], 'Không như kỳ vọng', f'{no}', help='Được báo đúng nhánh "không" đã viết sẵn trong giao thức.')
ui.kpi(k[3], 'Kiểm tra tự động PASS', f"{sum(r.get('PASS', 0) for r in R['checks'])}",
       help=f"FAIL không chặn: {sum(r.get('FAIL', 0) for r in R['checks'])}; SKIP: {sum(r.get('SKIP', 0) for r in R['checks'])}. Nguồn: REPORT_PACK_EXT/05_CHECKS.csv.")

grid = st.columns(2)
for i, (nb, question, branch) in enumerate(PLAN):
    with grid[i % 2].container(border=True):
        st.markdown(f'**{nb}** · {question}')
        st.markdown(ui.verdict(branch))
        if nb == 'NB30':
            st.caption('Notebook 30a (dàn dữ liệu) và script Dataproc đã có; chưa chạy.')
        else:
            key = 'NB35_EW2' if nb == 'NB35' else nb
            st.caption(C[key]['sentence'])
            c = chk.get(nb, {})
            st.caption(f"Kiểm tra: {c.get('PASS', 0)} PASS · {c.get('FAIL', 0)} FAIL không chặn · {c.get('SKIP', 0)} SKIP")

st.subheader('Chi tiết từng kiểm tra')
tabs = st.tabs(['NB29 Fold 2', 'NB31 Lượng dữ liệu', 'NB32 Phụ thuộc', 'NB33 Ghim CPU', 'NB34 Cỡ lộ', 'NB35 Thời tiết', 'NB36 Hộ bị loại'])

# ---------------------------------------------------------------- NB29
with tabs[0]:
    fo = pd.DataFrame(R['nb29_fold'])
    m = fo[fo['item'] == 'MASE48_EVAL'].copy()
    m = m[m['level'].astype(str) != 'mean_L0_L4']
    m['level'] = m['level'].astype(int)
    style = {'SN48': (t['muted'], 'dash', 'SN48'), 'GBM_agg/GBM_L4': (t['series'][2], 'solid', 'GBM gốc'),
             'D14g': (t['series'][1], 'solid', 'D14g (xác nhận)'), 'D18': (t['series'][0], 'solid', 'D18 (khám phá)')}
    fig = make_subplots(rows=1, cols=2, shared_yaxes=True, subplot_titles=['Fold 1: EVAL 2013–2014 (kết quả chính)', 'Fold 2: EVAL 2012–2013'],
                        horizontal_spacing=0.05)
    for i, col in enumerate(['fold1_EVAL_2013_14', 'fold2_EVAL2_2012_13'], start=1):
        for s, (color, dash, name) in style.items():
            g = m[m['system'] == s].sort_values('level')
            fig.add_trace(go.Scatter(x=g['level'].map(ui.LEVEL_SHORT), y=g[col].astype(float), mode='lines+markers', name=name, legendgroup=name,
                                     showlegend=i == 1, line=dict(color=color, width=2, dash=dash), marker=dict(size=8),
                                     hovertemplate='%{x}: %{y:.3f}<extra>' + name + '</extra>'), row=1, col=i)
    ui.style(fig, height=380, hover='x unified', ytitle='MASE48 (thấp hơn là tốt hơn)', top=78)
    fig.update_layout(legend=dict(y=1.16))
    fig.update_yaxes(matches='y')
    fig.update_yaxes(title_text='', col=2)
    ui.chart(fig, m[['system', 'level', 'fold1_EVAL_2013_14', 'fold2_EVAL2_2012_13']], name='nb29_fold',
             note='Fold 2 khó hơn hẳn: mọi hệ thống đều có MASE48 > 1. D14g₂ (= RB_SEL/MinT-shrink, chọn lại trên SEL của fold 2) vẫn thấp hơn '
                  'SN48 ở cả 5 cấp, nhưng GBM gốc kém SN48 ở L0 và L1.')
    h = R['nb29_hf2'][0]
    c1, c2 = st.columns([2, 3])
    ui.kpi(c1, 'H-F2: D18 − D14g₂ (TB 5 cấp)', vn(h['diff'], 4), delta=f"CI95 [{vn(h['ci95_lo'], 4)}; {vn(h['ci95_hi'], 4)}]", delta_color='off',
           help=f"Block bootstrap {h['blocks']} khối {h['block_days']} ngày, B = {h['B']}. Tiêu chí: cận trên < 0.")
    c2.markdown(f"{ui.verdict('no')} Khoảng tin cậy **chứa 0**, nên lợi thế của D18 không được xác nhận trên fold 2. Kết luận chính của đồ án "
                'dựa trên D14g; D18 giữ vai trò kết quả khám phá.')

# ---------------------------------------------------------------- NB31
with tabs[1]:
    d = pd.DataFrame(R['nb31_curve'])
    c1, c2 = st.columns(2)
    f1 = go.Figure(go.Scatter(x=d['fraction'], y=d['mase48_L4_sel_mean'], mode='lines+markers', marker=dict(size=10, color=t['series'][0]),
                              line=dict(color=t['series'][0], width=2),
                              error_y=dict(type='data', symmetric=False, array=d['mase48_L4_sel_max'] - d['mase48_L4_sel_mean'],
                                           arrayminus=d['mase48_L4_sel_mean'] - d['mase48_L4_sel_min'], color=t['axis'], thickness=1.5, width=6),
                              hovertemplate='%{x:.0%} dữ liệu: %{y:.5f}<extra></extra>'))
    ui.style(f1, height=300, legend=False, xtitle='Tỷ lệ dữ liệu huấn luyện', ytitle='MASE48 cấp hộ trên SEL', hover='closest')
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
    st.caption('Ba seed. Trục tung trái rất hẹp (0,755–0,760): chênh lệch giữa 10% và 100% dữ liệu nhỏ hơn 0,001, trong khi thời gian huấn luyện '
               'giảm khoảng 9,4 lần. Hai chỉ số khác đơn vị nên vẽ hai biểu đồ riêng.')
    ui.table_view(d, 'nb31_curve')

# ---------------------------------------------------------------- NB32
with tabs[2]:
    d = pd.DataFrame(R['nb32_fits'])
    lab = {'NB24': 'NB24 gốc (chồng lấn, bootstrap nhóm)', 'B1': 'B1: bootstrap khối tuần', 'B2': 'B2: nhóm không chồng lấn',
           'B2_N≤500': 'B2, chỉ N ≤ 500 (ngoài tiêu chí)'}
    d['thiết kế'] = d['design'].map(lab)
    fig = make_subplots(rows=1, cols=2, shared_yaxes=True, subplot_titles=['Số mũ p (tiêu chí: cận trên < 1)', 'Sàn √α₁ (tiêu chí: cận dưới > 0)'],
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
    ui.chart(fig, d.drop(columns=['thiết kế']), name='nb32_fits', note='Màu xanh: thiết kế nằm trong tiêu chí (B1, B2). Cả hai đều cho p < 1 và sàn > 0, nên H1 vững.')

# ---------------------------------------------------------------- NB33
with tabs[3]:
    d = pd.DataFrame(R['nb33_speedups'])
    cfg = {'A': 'A · local[1], 1 lõi', 'B': 'B · local[2], 2 lõi vật lý', 'C': 'C · local[2], 1 lõi vật lý (siêu phân luồng)', 'D': 'D · local[4], 2 lõi + SMT'}
    d['cấu hình'] = d['config'].map(cfg)
    fig = go.Figure()
    for i, w in enumerate(['W1', 'W2']):
        g = d[d['workload'] == w]
        fig.add_trace(go.Bar(x=g['cấu hình'], y=g['speedup_vs_A'], name={'W1': 'W1: ETL (CSV → Silver)', 'W2': 'W2: dự báo J6'}[w],
                             marker=dict(color=t['series'][i], cornerradius=4),
                             error_y=dict(type='data', symmetric=False, array=g['speedup_hi'] - g['speedup_vs_A'], arrayminus=g['speedup_vs_A'] - g['speedup_lo'],
                                          color=t['ink2'], thickness=1.2, width=5), hovertemplate='%{x}: %{y:.2f} lần<extra>%{fullData.name}</extra>'))
    fig.add_hline(y=1.15, line=dict(color=t['ink2'], width=1))
    fig.add_annotation(x=1, xref='paper', xanchor='right', y=1.15, yanchor='bottom', showarrow=False, text='ngưỡng 1,15: siêu phân luồng giúp đáng kể',
                       font=dict(size=11, color=t['muted']))
    fig.update_layout(barmode='group', bargap=0.3, bargroupgap=0.08)
    ui.style(fig, height=360, ytitle='Tăng tốc so với A', hover='closest')
    ui.chart(fig, d.drop(columns=['cấu hình']), name='nb33_speedups',
             note='Cấu hình C (hai luồng trên cùng một lõi vật lý) chỉ nhanh hơn 1,08 lần với ETL, dưới ngưỡng 1,15: siêu phân luồng không giải thích '
                  'được con số 2,20 lần của NB25b. Khi ghim, D chỉ đạt khoảng 2 lần, sát trần 2 lõi vật lý.')

# ---------------------------------------------------------------- NB34
with tabs[4]:
    d = pd.DataFrame(R['nb34_h3'])
    fig = go.Figure()
    for i, mth in enumerate(['MinT-wls', 'MinT-shrink']):
        g = d[d['method'] == mth]
        fig.add_trace(go.Scatter(x=g['delta_pct'], y=g['variant'] + ' (' + g['series'].astype(int).astype(str) + ' lộ)', mode='markers', name=mth,
                                 marker=dict(size=11, color=t['series'][i], symbol=['circle', 'diamond'][i]),
                                 error_x=dict(type='data', symmetric=False, array=g['delta_pct_hi'] - g['delta_pct'], arrayminus=g['delta_pct'] - g['delta_pct_lo'],
                                              color=t['series'][i], thickness=1.5, width=5), hovertemplate='%{y}: %{x:.2f}%<extra>' + mth + '</extra>'))
    fig.add_vline(x=0, line=dict(color=t['ink2'], width=1))
    ui.style(fig, height=330, xtitle='Thay đổi MASE48 ở L3 so với dự báo gốc (%)', hover='closest')
    fig.update_xaxes(showgrid=True, ticksuffix='%')
    fig.update_yaxes(showgrid=False, autorange='reversed')
    ui.chart(fig, d, name='nb34_h3', note='S25/S50/S100: lộ khoảng 25, 50, 100 hộ; -r1, -r2: hai cách chia ngẫu nhiên khác. Mọi khoảng đều nằm bên trái 0. '
                                          'Lộ nhỏ được lợi nhiều hơn vì dự báo gốc của chúng kém hơn (ngược với dự đoán phụ trong giao thức).')

# ---------------------------------------------------------------- NB35
with tabs[5]:
    d = pd.DataFrame(R['nb35_mase'])
    d = d[(d['window'] == 'EVAL') & (d['variant'] != 'base')]
    d = d[((d['family'] == 'GBM_agg') & (d['level'] <= 3)) | (d['family'] == 'GBM_L4_kwh')]
    names = {'A1': 'A1: thời tiết biết lúc phát hành', 'A2': 'A2: thời tiết quan trắc (oracle, không khả thi)'}
    fig = go.Figure()
    for i, v in enumerate(['A1', 'A2']):
        g = d[d['variant'] == v].sort_values('level')
        fig.add_trace(go.Bar(x=g['level'].map(ui.LEVEL_SHORT), y=g['delta_mase48_pct'], name=names[v], marker=dict(color=t['series'][i], cornerradius=4),
                             hovertemplate='%{x}: %{y:+.2f}%<extra>' + names[v] + '</extra>'))
    fig.add_hline(y=0, line=dict(color=t['ink2'], width=1))
    fig.add_hline(y=-2, line=dict(color=t['axis'], width=1))
    fig.add_annotation(x=1, xref='paper', xanchor='right', y=-2, yanchor='top', showarrow=False, text='tiêu chí "giúp": ≤ −2% và DM có ý nghĩa',
                       font=dict(size=11, color=t['muted']))
    fig.update_layout(barmode='group', bargap=0.3, bargroupgap=0.08)
    ui.style(fig, height=340, ytitle='Thay đổi MASE48 so với không có thời tiết (%)', hover='closest')
    fig.update_yaxes(ticksuffix='%')
    ui.chart(fig, d, name='nb35_mase', note='L0–L3: GBM cấp tổng hợp (GBM_agg); L4: GBM cấp hộ (GBM_L4_kwh). Âm = tốt hơn. Sau hiệu chỉnh Holm, không cải thiện nào ở L0 có ý nghĩa.')
    c1, c2 = st.columns(2)
    with c1:
        fl = pd.DataFrame(R['nb35_floor'])
        fl = fl[fl['variant'] != 'NB24']
        fl['biến thể'] = fl['variant'].map({'base': 'Không thời tiết (chạy lại)', 'A1': 'A1', 'A2': 'A2 (oracle)'})
        ff = go.Figure(go.Scatter(x=fl['sqrt_alpha1'], y=fl['biến thể'], mode='markers', marker=dict(size=11, color=t['series'][0]),
                                  error_x=dict(type='data', symmetric=False, array=fl['sqrt_alpha1_hi'] - fl['sqrt_alpha1'],
                                               arrayminus=fl['sqrt_alpha1'] - fl['sqrt_alpha1_lo'], color=t['axis'], thickness=1.5, width=6),
                                  hovertemplate='%{y}: %{x:.2%}<extra></extra>'))
        ui.style(ff, height=240, legend=False, xtitle='Sàn sai số √α₁ (CI95)', hover='closest')
        ff.update_xaxes(tickformat='.1%', showgrid=True)
        ff.update_yaxes(showgrid=False, autorange='reversed')
        st.plotly_chart(ff, theme=None, config={'displaylogo': False})
        st.caption('Thời tiết không hạ được sàn; với A1 sàn còn cao hơn.')
    with c2:
        cd = pd.DataFrame(R['nb35_cold'])
        cd = cd[(cd['family'] == 'GBM_L4_kwh_BU') & (cd['variant'] != 'base')]
        piv = cd.pivot_table(index=['level', 'variant'], columns='stratum', values='delta_mase48_pct').reset_index()
        piv['cấp'] = piv['level'].map(ui.LEVEL_SHORT)
        st.dataframe(piv[['cấp', 'variant', 'cold', 'other']], hide_index=True, width='stretch',
                     column_config={'variant': 'biến thể', 'cold': st.column_config.NumberColumn('12 ngày lạnh nhất (%)', format='%+.1f'),
                                    'other': st.column_config.NumberColumn('107 ngày còn lại (%)', format='%+.1f')})
        st.caption('Thay đổi MASE48 khi cộng dự báo hộ lên các cấp tổng hợp. Ở từng hộ thời tiết gần như không đổi sai số, nhưng khi cộng lên thì sai số '
                   'tăng rõ. **Giả thuyết, chưa kiểm chứng:** thời tiết là giá trị chung cho mọi hộ, nên khi mô hình học sai phản ứng với nó thì mọi hộ '
                   'cùng sai một chiều và sai số không triệt tiêu khi cộng.')

# ---------------------------------------------------------------- NB36
with tabs[6]:
    h = R['nb36_test'][0]
    k = st.columns(4)
    ui.kpi(k[0], 'Hộ bị loại đủ điều kiện', vn(h['series'], 0), help='828 hộ bị loại; 824 có thang đo s48 để tính MASE48.')
    ui.kpi(k[1], 'GBM tốt hơn SN48', f"{vn(h['a_better'], 0)}/{vn(h['series'], 0)}", delta=pct(h['share_a_better'], 1), delta_color='off')
    ui.kpi(k[2], 'Chênh lệch MASE48 TB', vn(h['mean_diff'], 3), delta=f"CI95 [{vn(h['boot_lo'], 3)}; {vn(h['boot_hi'], 3)}]", delta_color='off')
    ui.kpi(k[3], 'Trung vị MASE48 GBM', vn(h['median_a'], 3), delta=f"tập cố định: {vn(R['nb36_groups'][0]['gbm_mase48_median'], 3)}", delta_color='off')
    st.markdown(f"{ui.verdict('no')} Theo tiêu chí đăng ký trước (cận trên CI < 0), H2 **không** mở rộng được cho các hộ bị loại: khoảng tin cậy chứa 0. "
                'Kết luận H2 chỉ áp dụng cho các hộ có dữ liệu gần đầy đủ.')
    gr = pd.DataFrame(R['nb36_groups'])
    gname = {'tap_co_dinh_4367 (STORE23)': 'Tập cố định (4.367 hộ)', 'ho_bi_loai': 'Mọi hộ bị loại', 'COVERAGE_BELOW_MIN': '· độ phủ thấp',
             'ENDS_BEFORE_WINDOW_END': '· kết thúc sớm', 'GAP_LONGER_THAN_FILL': '· đoạn thiếu dài', 'khác': '· bắt đầu muộn'}
    gr['nhóm'] = gr['group'].map(gname)
    st.dataframe(gr[['nhóm', 'n_households', 'gbm_mase48_median', 'sn48_mase48_median', 'share_gbm_better']], hide_index=True, width='stretch',
                 column_config={'n_households': 'số hộ', 'gbm_mase48_median': st.column_config.NumberColumn('MASE48 GBM (trung vị)', format='%.3f'),
                                'sn48_mase48_median': st.column_config.NumberColumn('MASE48 SN48 (trung vị)', format='%.3f'),
                                'share_gbm_better': st.column_config.ProgressColumn('tỷ lệ hộ GBM tốt hơn', format='percent', min_value=0, max_value=1)})
    ph = R['nb36_post_hoc']
    with st.container(border=True):
        st.markdown(f"{ui.tag('Phân tích khám phá', 'violet', ':material/explore:')} **Vì sao khoảng tin cậy chứa 0?**")
        st.caption(ph['label'] + f" Tính từ bảng từng hộ (mã băm) của NB36, {ph['n']} hộ, bootstrap B = 2.000.")
        rows = pd.DataFrame([{'thống kê': r['statistic'], 'giá trị': r['value'], 'cận dưới': r['ci'][0], 'cận trên': r['ci'][1]} for r in ph['rows']])
        colors = [t['series'][0] if hi < 0 else t['muted'] for hi in rows['cận trên']]
        fp = go.Figure(go.Scatter(x=rows['giá trị'], y=rows['thống kê'], mode='markers', marker=dict(size=11, color=colors),
                                  error_x=dict(type='data', symmetric=False, array=rows['cận trên'] - rows['giá trị'], arrayminus=rows['giá trị'] - rows['cận dưới'],
                                               color=t['axis'], thickness=1.5, width=6), hovertemplate='%{y}: %{x:.3f}<extra></extra>'))
        fp.add_vline(x=0, line=dict(color=t['ink2'], width=1))
        ui.style(fp, height=260, legend=False, xtitle='Chênh lệch MASE48 (GBM − SN48), CI95', hover='closest')
        fp.update_xaxes(showgrid=True)
        fp.update_yaxes(showgrid=False, autorange='reversed')
        ui.chart(fp, rows, name='nb36_post_hoc',
                 note=f"Chỉ hai hộ có chênh lệch rất lớn (+{vn(ph['top2_diff'][0], 1)} và +{vn(ph['top2_diff'][1], 1)}) kéo trung bình lên. "
                      'Bỏ hai hộ này, hoặc dùng trung vị, thì khoảng tin cậy nằm hẳn dưới 0. MASE48 lớn như vậy thường do thang đo mùa hè của hộ gần bằng 0 '
                      '(suy luận, chưa kiểm chứng). Kết luận xác nhận không đổi.')
