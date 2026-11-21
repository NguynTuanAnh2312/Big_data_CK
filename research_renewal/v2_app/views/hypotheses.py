import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

import lib
import ui
from ui import pct, vn

F = lib.facts()
ui.header('Ba giả thuyết kiểm định',
          lead='Ba giả thuyết và tiêu chí chấm được khóa trên Git **trước khi** chạy giai đoạn đánh giá. Mỗi thẻ dưới đây ghi câu hỏi, tiêu chí '
               'và kết quả. Đây là các kết quả **kiểm định** của đồ án: không thể chỉnh tiêu chí sau khi đã thấy số.',
          tags=[ui.tag('Tiêu chí khóa trước khi chạy', 'green', ':material/lock:'),
                ui.tag('Không chọn mô hình theo giai đoạn đánh giá', 'gray', ':material/block:')])
tests = lib.q('SELECT * FROM tests')
t = ui.T()
excluded = F['robustness']['nb36_test'][0]['series'] if F else None

c = st.columns(3)
with ui.card(c[0], height='stretch'):
    st.markdown('#### Giả thuyết 1 · Gộp hộ giảm sai số tới một sàn')
    st.markdown(ui.verdict('yes' if lib.fact('h1.supported') else 'no'))
    st.markdown('**Câu hỏi:** sai số tương đối giảm thế nào khi gộp nhiều hộ?  \n'
                '**Tiêu chí:** cận trên khoảng tin cậy 95% của số mũ p < 1 **và** cận dưới của sàn sai số > 0.')
    st.markdown(f"**Kết quả:** p = {vn(lib.fact('h1.p'), 3)} [{vn(lib.fact('h1.p_lo'), 3)}; {vn(lib.fact('h1.p_hi'), 3)}]; "
                f"sàn = {pct(lib.fact('h1.sqrt_a1'), 2)} [{pct(lib.fact('h1.sqrt_a1_lo'), 2)}; {pct(lib.fact('h1.sqrt_a1_hi'), 2)}].")
    st.caption('GBM cấp hộ cộng lên, sai số CV(RMSE), 950 nhóm hộ ngẫu nhiên, giai đoạn đánh giá.')
    st.page_link('views/scale.py', label='Xem đường cong', icon=':material/arrow_forward:')
with ui.card(c[1], height='stretch'):
    st.markdown('#### Giả thuyết 2 · Một GBM chung thắng ở cấp hộ')
    st.markdown(ui.verdict('yes'))
    st.markdown('**Câu hỏi:** một mô hình GBM chung có tốt hơn cách lặp lại hôm qua cho từng hộ?  \n'
                '**Tiêu chí:** kiểm định dấu có ý nghĩa **và** khoảng tin cậy 95% (theo hộ và theo tuần) của chênh lệch MASE < 0.')
    st.markdown(f"**Kết quả:** tốt hơn ở {vn(lib.fact('test.H2.a_better'), 0)}/{vn(lib.fact('test.H2.series'), 0)} hộ; chênh lệch "
                f"{vn(lib.fact('test.H2.mean_diff'), 3)}, theo hộ [{vn(lib.fact('test.H2.boot_lo'), 3)}; {vn(lib.fact('test.H2.boot_hi'), 3)}], "
                f"theo tuần [{vn(lib.fact('test.H2.week_lo'), 3)}; {vn(lib.fact('test.H2.week_hi'), 3)}].")
    st.caption(f"GBM cấp hộ so với lặp lại hôm qua, {vn(lib.fact('test.H2.series'), 0)} hộ, giai đoạn đánh giá."
               + (f' Với {vn(excluded, 0)} hộ bị loại khỏi tập nghiên cứu vì dữ liệu thiếu nhiều thì không đạt tiêu chí.' if excluded else ''))
with ui.card(c[2], height='stretch'):
    st.markdown('#### Giả thuyết 3 · Điều hòa MinT cải thiện cấp lộ')
    st.markdown(ui.verdict('yes'))
    st.markdown('**Câu hỏi:** điều hòa có làm dự báo cấp lộ tốt hơn?  \n'
                '**Tiêu chí:** kiểm định dấu có ý nghĩa **và** khoảng tin cậy 95% của chênh lệch MASE (sau − trước điều hòa) < 0.')
    st.markdown(f"**Kết quả:** tốt hơn ở {vn(lib.fact('test.H3.a_better'), 0)}/{vn(lib.fact('test.H3.series'), 0)} lộ; chênh lệch "
                f"{vn(lib.fact('test.H3.mean_diff'), 4)} [{vn(lib.fact('test.H3.boot_lo'), 4)}; {vn(lib.fact('test.H3.boot_hi'), 4)}].")
    st.caption('GBM điều hòa MinT-wls so với chưa điều hòa, giai đoạn đánh giá. Vẫn đúng với lộ 25, 50, 100 hộ và ba cách chia khác.')
    st.page_link('views/reconcile.py', label='Xem điều hòa', icon=':material/arrow_forward:')

# ---------------------------------------------------------------- forest plot: H2 / H3 confidence intervals
st.subheader('Khoảng tin cậy 95% của chênh lệch MASE')
rows = [('Giả thuyết 2 · theo hộ', lib.fact('test.H2.mean_diff'), lib.fact('test.H2.boot_lo'), lib.fact('test.H2.boot_hi')),
        ('Giả thuyết 2 · theo tuần', lib.fact('test.H2.mean_diff'), lib.fact('test.H2.week_lo'), lib.fact('test.H2.week_hi')),
        ('Giả thuyết 3 · theo lộ', lib.fact('test.H3.mean_diff'), lib.fact('test.H3.boot_lo'), lib.fact('test.H3.boot_hi'))]
fd = pd.DataFrame(rows, columns=['phép thử', 'chênh lệch', 'cận dưới', 'cận trên'])
fp = make_subplots(rows=1, cols=2, subplot_titles=['Giả thuyết 2: GBM − lặp lại hôm qua (cấp hộ)', 'Giả thuyết 3: sau − trước điều hòa (cấp lộ)'],
                   horizontal_spacing=0.12)
for i, sub in enumerate([fd.iloc[:2], fd.iloc[2:]], start=1):
    fp.add_trace(go.Scatter(x=sub['chênh lệch'], y=sub['phép thử'], mode='markers', marker=dict(size=11, color=t['series'][0]),
                            error_x=dict(type='data', symmetric=False, array=sub['cận trên'] - sub['chênh lệch'],
                                         arrayminus=sub['chênh lệch'] - sub['cận dưới'], color=t['series'][0], thickness=2, width=6),
                            showlegend=False, hovertemplate='%{y}: %{x:.4f}<extra></extra>'), row=1, col=i)
    fp.add_vline(x=0, line=dict(color=t['ink2'], width=1), row=1, col=i)
ui.style(fp, height=250, legend=False, hover='closest', top=40)
fp.update_xaxes(showgrid=True, title_text='chênh lệch MASE (âm = tốt hơn)')
fp.update_yaxes(showgrid=False)
ui.chart(fp, fd, name='khoang_tin_cay_gt2_gt3', note='Bootstrap theo hộ, theo tuần và theo lộ. Cả ba khoảng nằm hoàn toàn bên trái 0 (đường dọc): cải thiện có ý nghĩa thống kê.')

# ---------------------------------------------------------------- the pre-registered choice and the final system
st.subheader('Hệ thống được chọn: kiểm định và khám phá')
sysdf = pd.DataFrame([
    {'hệ thống': 'Chọn mô hình theo chuỗi (quy tắc đặt trước)', 'cộng khớp': f"Không (lệch {pct(lib.fact('recon.d14g.incoherence'), 1)})",
     'sel': lib.fact('sys.d14g.sel_nb23'), 'eval': lib.fact('sys.d14g.EVAL')},
    {'hệ thống': 'GBM + MinT-shrink cho cả 5 cấp', 'cộng khớp': 'Có', 'sel': lib.fact('sys.mint.sel_nb23'), 'eval': lib.fact('sys.mint.EVAL')},
    {'hệ thống': 'Mô hình đề xuất (đang phục vụ)', 'cộng khớp': 'Có, ở 4 cấp tổng hợp', 'sel': lib.fact('sys.d18.SEL'), 'eval': lib.fact('sys.d18.EVAL')}])
sysdf['MASE TB 5 cấp, giai đoạn chọn'] = sysdf['sel'].map(lambda x: vn(x, 5))
sysdf['MASE TB 5 cấp, giai đoạn đánh giá'] = sysdf['eval'].map(lambda x: vn(x, 5))
st.dataframe(sysdf.drop(columns=['sel', 'eval']), hide_index=True, width='stretch')
st.caption('Thấp hơn là tốt hơn.')
gap = lib.fact('sys.mint.sel_nb23') - lib.fact('sys.d14g.sel_nb23')
st.markdown(f"Quy tắc đặt trước chọn cấu hình có MASE trung bình 5 cấp thấp nhất trong giai đoạn chọn mô hình. Phương án chọn mô hình theo chuỗi "
            f"thắng cấu hình cộng khớp chỉ **{ui.sci(gap)}** (khoảng {pct(gap / lib.fact('sys.d14g.sel_nb23'), 3)}), nhỏ hơn nhiều so với mức "
            f"dao động giữa hai lần huấn luyện cùng cấu hình (0,6–1,6%). Trong giai đoạn đánh giá, cấu hình cộng khớp lại tốt hơn "
            f"({vn(lib.fact('sys.mint.EVAL'), 5)} so với {vn(lib.fact('sys.d14g.EVAL'), 5)}).")
st.markdown('Vì vậy hệ thống đang phục vụ là **mô hình đề xuất**, thiết kế **sau** khi xem giai đoạn đánh giá nên chỉ là kết quả khám phá. '
            'Kiểm lại trên mùa đông 2012–2013, lợi thế của nó **không được xác nhận**.')
st.page_link('views/robustness.py', label='Xem kiểm tra trên mùa đông 2012–2013', icon=':material/arrow_forward:')

# ---------------------------------------------------------------- all reconciler tests
st.subheader('So sánh mọi cách điều hòa (hiệu chỉnh Holm cho nhiều phép thử)')
f1 = tests[tests['test'].str.startswith('F1')].copy()
f1['gốc'] = f1['test'].str.replace('F1_', '', regex=False)
base = st.segmented_control('Dự báo trước điều hòa', ['RB_GBM', 'RB_SEL'], default='RB_GBM',
                            format_func={'RB_GBM': 'GBM chung', 'RB_SEL': 'Chọn mô hình theo chuỗi'}.get) or 'RB_GBM'
g = f1[f1['gốc'] == base].copy()
METHOD = {'BU': 'Cộng từ hộ lên', 'TD': 'Chia từ tổng xuống'}
g['phương pháp'] = g['A'].str.split('/').str[-1].map(lambda m: METHOD.get(m, m))
fx = make_subplots(rows=1, cols=2, subplot_titles=['Cấp lộ (89 lộ)', 'Cấp hộ (4.365 hộ)'], horizontal_spacing=0.14)
for i, lvl in enumerate((3, 4), start=1):
    s = g[g['level'] == lvl]
    colors = [t['series'][0] if hi < 0 else (t['red'] if lo > 0 else t['muted']) for lo, hi in zip(s['boot_lo'], s['boot_hi'])]
    fx.add_trace(go.Scatter(x=s['mean_diff'], y=s['phương pháp'], mode='markers', marker=dict(size=10, color=colors),
                            error_x=dict(type='data', symmetric=False, array=s['boot_hi'] - s['mean_diff'], arrayminus=s['mean_diff'] - s['boot_lo'],
                                         color=t['axis'], thickness=1.5, width=5),
                            customdata=s[['share_a_better', 'p_holm']].to_numpy(), showlegend=False,
                            hovertemplate='%{y}: %{x:.4f}<br>tốt hơn ở %{customdata[0]:.1%} chuỗi · p (Holm) %{customdata[1]:.1e}<extra></extra>'),
                 row=1, col=i)
    fx.add_vline(x=0, line=dict(color=t['ink2'], width=1), row=1, col=i)
ui.style(fx, height=340, legend=False, hover='closest', top=40)
fx.update_xaxes(showgrid=True, title_text='chênh lệch MASE so với chưa điều hòa')
fx.update_yaxes(showgrid=False)
ui.chart(fx, g[['A', 'B', 'level', 'series', 'share_a_better', 'mean_diff', 'boot_lo', 'boot_hi', 'p_holm']], name=f'moi_cach_dieu_hoa_{base}',
         note='Xanh: khoảng tin cậy nằm hẳn dưới 0 (tốt hơn có ý nghĩa); đỏ: hẳn trên 0 (tệ hơn); xám: chứa 0. Trục mỗi ô riêng vì ở cấp hộ '
              'OLS/wls tệ đi rất nhiều.')
ui.source('kiểm định thống kê trên giai đoạn đánh giá. Kiểm định Diebold–Mariano ở ba cấp trên cùng: hệ thống được chọn tốt hơn cách lặp lại '
          f"hôm qua có ý nghĩa ở {vn(lib.fact('test.dm.final_vs_sn48'), 0)}/11 chuỗi.")
