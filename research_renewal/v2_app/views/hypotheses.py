import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

import lib
import ui
from ui import pct, vn

ui.header('Kiểm định giả thuyết đăng ký trước',
          lead='Ba giả thuyết và tiêu chí chấm được gắn thẻ Git `v2-protocol` **trước khi** chạy EVAL. Mỗi thẻ dưới đây ghi tiêu chí, '
               'kết quả và nguồn. Đây là các kết quả **xác nhận** của đồ án.',
          tags=[ui.tag('v2-protocol', 'green', ':material/lock:'), ui.tag('Không chọn theo EVAL', 'gray', ':material/block:')])
tests = lib.q('SELECT * FROM tests')
H = {r['test']: r for _, r in tests.iterrows()}
t = ui.T()

c = st.columns(3)
with c[0].container(border=True, height='stretch'):
    st.markdown('#### H1 · Luật lũy thừa có sàn')
    st.markdown(ui.verdict('yes' if lib.fact('h1.supported') else 'no'))
    st.markdown('**Câu hỏi:** sai số tương đối giảm thế nào khi gộp hộ?  \n**Tiêu chí:** cận trên CI95 của p < 1 **và** cận dưới của sàn √α₁ > 0.')
    st.markdown(f"**Kết quả:** p = {vn(lib.fact('h1.p'), 3)} [{vn(lib.fact('h1.p_lo'), 3)}; {vn(lib.fact('h1.p_hi'), 3)}]; "
                f"√α₁ = {pct(lib.fact('h1.sqrt_a1'), 2)} [{pct(lib.fact('h1.sqrt_a1_lo'), 2)}; {pct(lib.fact('h1.sqrt_a1_hi'), 2)}].")
    st.caption('NB24, GBM cấp hộ cộng lên, CV(RMSE), EVAL, 950 nhóm.')
    st.page_link('views/scale.py', label='Xem đường cong', icon=':material/arrow_forward:')
with c[1].container(border=True, height='stretch'):
    st.markdown('#### H2 · GBM toàn cục thắng ở cấp hộ')
    st.markdown(ui.verdict('yes'))
    st.markdown('**Câu hỏi:** một GBM chung có tốt hơn SN48 cho từng hộ?  \n**Tiêu chí:** sign test có ý nghĩa **và** CI95 (theo hộ và theo tuần) của chênh lệch MASE48 < 0.')
    st.markdown(f"**Kết quả:** tốt hơn ở {vn(lib.fact('test.H2.a_better'), 0)}/{vn(lib.fact('test.H2.series'), 0)} hộ; chênh lệch "
                f"{vn(lib.fact('test.H2.mean_diff'), 3)}, theo hộ [{vn(lib.fact('test.H2.boot_lo'), 3)}; {vn(lib.fact('test.H2.boot_hi'), 3)}], "
                f"theo tuần [{vn(lib.fact('test.H2.week_lo'), 3)}; {vn(lib.fact('test.H2.week_hi'), 3)}].")
    st.caption('NB23, GBM_L4 so với SN48, L4, EVAL. Trên 824 hộ bị loại khỏi tập cố định thì không đạt tiêu chí (NB36).')
with c[2].container(border=True, height='stretch'):
    st.markdown('#### H3 · MinT cải thiện cấp lộ')
    st.markdown(ui.verdict('yes'))
    st.markdown('**Câu hỏi:** điều hòa có làm dự báo lộ tốt hơn?  \n**Tiêu chí:** sign test có ý nghĩa **và** CI95 của chênh lệch MASE48 (MinT-wls − gốc) < 0.')
    st.markdown(f"**Kết quả:** tốt hơn ở {vn(lib.fact('test.H3.a_better'), 0)}/{vn(lib.fact('test.H3.series'), 0)} lộ; chênh lệch "
                f"{vn(lib.fact('test.H3.mean_diff'), 4)} [{vn(lib.fact('test.H3.boot_lo'), 4)}; {vn(lib.fact('test.H3.boot_hi'), 4)}].")
    st.caption('NB23, RB_GBM/MinT-wls so với RB_GBM gốc, L3, EVAL. Vững với lộ 25, 50, 100 hộ và ba cách chia (NB34).')
    st.page_link('views/reconcile.py', label='Xem điều hòa', icon=':material/arrow_forward:')

# ---------------------------------------------------------------- forest plot: H2 / H3 confidence intervals
st.subheader('Khoảng tin cậy 95% của chênh lệch MASE48')
rows = [('H2 · bootstrap theo hộ', lib.fact('test.H2.mean_diff'), lib.fact('test.H2.boot_lo'), lib.fact('test.H2.boot_hi')),
        ('H2 · bootstrap theo tuần', lib.fact('test.H2.mean_diff'), lib.fact('test.H2.week_lo'), lib.fact('test.H2.week_hi')),
        ('H3 · bootstrap theo lộ', lib.fact('test.H3.mean_diff'), lib.fact('test.H3.boot_lo'), lib.fact('test.H3.boot_hi'))]
fd = pd.DataFrame(rows, columns=['phép thử', 'chênh lệch', 'cận dưới', 'cận trên'])
fp = make_subplots(rows=1, cols=2, subplot_titles=['H2: GBM_L4 − SN48 (cấp hộ)', 'H3: MinT-wls − gốc (cấp lộ)'], horizontal_spacing=0.12)
for i, sub in enumerate([fd.iloc[:2], fd.iloc[2:]], start=1):
    fp.add_trace(go.Scatter(x=sub['chênh lệch'], y=sub['phép thử'], mode='markers', marker=dict(size=11, color=t['series'][0]),
                            error_x=dict(type='data', symmetric=False, array=sub['cận trên'] - sub['chênh lệch'],
                                         arrayminus=sub['chênh lệch'] - sub['cận dưới'], color=t['series'][0], thickness=2, width=6),
                            showlegend=False, hovertemplate='%{y}: %{x:.4f}<extra></extra>'), row=1, col=i)
    fp.add_vline(x=0, line=dict(color=t['ink2'], width=1), row=1, col=i)
ui.style(fp, height=250, legend=False, hover='closest', top=40)
fp.update_xaxes(showgrid=True, title_text='chênh lệch (âm = mô hình A tốt hơn)')
fp.update_yaxes(showgrid=False)
ui.chart(fp, fd, name='h2_h3_ci', note='Cả ba khoảng nằm hoàn toàn bên trái 0 (đường dọc): A tốt hơn B có ý nghĩa.')

# ---------------------------------------------------------------- D14g vs D18
st.subheader('Hệ thống được chọn: D14g (xác nhận) và D18 (khám phá)')
c1, c2 = st.container(), st.container()
with c1:
    sysdf = pd.DataFrame([
        {'hệ thống': 'D14g = RB_SEL/base (quy tắc đăng ký trước)', 'cộng khớp': 'Không (lệch 15,1%)', 'SEL': lib.fact('sys.d14g.sel_nb23'), 'EVAL': lib.fact('sys.d14g.EVAL')},
        {'hệ thống': 'RB_GBM/MinT-shrink cả 5 cấp', 'cộng khớp': 'Có', 'SEL': lib.fact('sys.mint.sel_nb23'), 'EVAL': lib.fact('sys.mint.EVAL')},
        {'hệ thống': 'D18 hai sản phẩm (hệ thống cuối)', 'cộng khớp': 'Có ở L0–L3', 'SEL': lib.fact('sys.d18.SEL'), 'EVAL': lib.fact('sys.d18.EVAL')}])
    sysdf['SEL'] = sysdf['SEL'].map(lambda x: vn(x, 5))
    sysdf['EVAL'] = sysdf['EVAL'].map(lambda x: vn(x, 5))
    st.dataframe(sysdf, hide_index=True, width='stretch', column_config={'SEL': 'MASE48 TB 5 cấp, SEL', 'EVAL': 'MASE48 TB 5 cấp, EVAL'})
    st.caption('Thấp hơn là tốt hơn. Nguồn: RP1/03_NUMBERS.json → sys.*.')
with c2:
    gap = lib.fact('sys.mint.sel_nb23') - lib.fact('sys.d14g.sel_nb23')
    st.markdown(f"Quy tắc D14g chọn cấu hình có MASE48 trung bình 5 cấp trên SEL thấp nhất. D14g thắng cấu hình cộng khớp chỉ "
                f"**{ui.sci(gap)}** (khoảng {pct(gap / lib.fact('sys.d14g.sel_nb23'), 3)}), nhỏ hơn nhiều so với mức dao động giữa hai lần "
                f"huấn luyện cùng cấu hình (0,6–1,6%, NB35). Trên EVAL, cấu hình cộng khớp "
                f"lại tốt hơn ({vn(lib.fact('sys.mint.EVAL'), 5)} so với {vn(lib.fact('sys.d14g.EVAL'), 5)}).")
    st.markdown('Vì vậy hệ thống phục vụ là **D18**, thiết kế **sau** khi xem EVAL nên chỉ là kết quả khám phá. Kiểm lại trên fold mùa đông '
                '2012–2013 (NB29), lợi thế của D18 **không được xác nhận**.')
    st.page_link('views/robustness.py', label='Xem NB29', icon=':material/arrow_forward:')

# ---------------------------------------------------------------- all reconciler tests (F1)
st.subheader('Mọi phép thử điều hòa (F1, có hiệu chỉnh Holm)')
f1 = tests[tests['test'].str.startswith('F1')].copy()
f1['gốc'] = f1['test'].str.replace('F1_', '', regex=False)
base = st.segmented_control('Dự báo gốc', ['RB_GBM', 'RB_SEL'], default='RB_GBM') or 'RB_GBM'
g = f1[f1['gốc'] == base].copy()
g['phương pháp'] = g['A'].str.split('/').str[-1]
fx = make_subplots(rows=1, cols=2, subplot_titles=['L3 Lộ giả lập (89 lộ)', 'L4 Hộ (4.365 hộ)'], horizontal_spacing=0.14)
for i, lvl in enumerate((3, 4), start=1):
    s = g[g['level'] == lvl]
    colors = [t['series'][0] if hi < 0 else (t['red'] if lo > 0 else t['muted']) for lo, hi in zip(s['boot_lo'], s['boot_hi'])]
    fx.add_trace(go.Scatter(x=s['mean_diff'], y=s['phương pháp'], mode='markers', marker=dict(size=10, color=colors),
                            error_x=dict(type='data', symmetric=False, array=s['boot_hi'] - s['mean_diff'], arrayminus=s['mean_diff'] - s['boot_lo'],
                                         color=t['axis'], thickness=1.5, width=5),
                            customdata=s[['share_a_better', 'p_holm']].to_numpy(), showlegend=False,
                            hovertemplate='%{y}: %{x:.4f}<br>tốt hơn ở %{customdata[0]:.1%} chuỗi · p Holm %{customdata[1]:.1e}<extra></extra>'), row=1, col=i)
    fx.add_vline(x=0, line=dict(color=t['ink2'], width=1), row=1, col=i)
ui.style(fx, height=340, legend=False, hover='closest', top=40)
fx.update_xaxes(showgrid=True, title_text='chênh lệch MASE48 so với gốc')
fx.update_yaxes(showgrid=False)
ui.chart(fx, g[['test', 'A', 'B', 'level', 'series', 'share_a_better', 'mean_diff', 'boot_lo', 'boot_hi', 'p_holm']], name=f'f1_{base}',
         note='Xanh: CI nằm hẳn dưới 0 (tốt hơn có ý nghĩa); đỏ: hẳn trên 0 (tệ hơn); xám: chứa 0. Trục mỗi ô riêng vì ở cấp hộ OLS/wls tệ đi rất nhiều.')
ui.source('NB23 (bảng tests của bản trích), NB24; RP1/03_NUMBERS.json → h1.*, test.*, sys.*. DM–HLN L0–L2: hệ thống chọn tốt hơn SN48 có ý nghĩa ở '
          f"{vn(lib.fact('test.dm.final_vs_sn48'), 0)}/11 chuỗi.")
