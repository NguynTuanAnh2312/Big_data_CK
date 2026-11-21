import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import lib
import ui
from ui import pct, vn

ui.header('Cộng khớp giữa các cấp: điều hòa MinT',
          lead='Dự báo riêng từng chuỗi thì tổng của cấp con không bằng cấp cha. **MinT** sửa mọi dự báo cùng lúc sao cho chúng cộng khớp '
               'tuyệt đối, và chuỗi nào có dự báo đáng tin hơn thì bị sửa ít hơn. Mỗi ngày hệ thống giải một hệ **100 × 100** '
               f"(trung vị {vn(lib.fact('j.J6_k4_p8.median_S5_reconcile'), 0)} giây trong job dự báo hằng ngày).")

k = st.columns(4)
ui.kpi(k[0], 'Lệch nếu không điều hòa', pct(lib.fact('recon.d14g.incoherence'), 1),
       help='Phương án chọn mô hình theo chuỗi dùng mô hình riêng cho từng chuỗi, nên tổng cấp con lệch cấp cha chừng này.')
ui.kpi(k[1], 'Hệ số co λ (MinT-shrink)', vn(lib.fact('recon.shrink.lambda'), 3),
       help='Trung vị hệ số co Schäfer–Strimmer: ma trận hiệp phương sai sai số được co về đường chéo theo tỷ lệ này để ước lượng ổn định.')
ui.kpi(k[2], 'Dự báo âm sau điều hòa', pct(lib.fact('recon.shrink.neg_share'), 2),
       help='Điều hòa không chặn tại 0 để giữ cộng khớp tuyệt đối; cận dưới của khoảng dự báo được chặn tại 0.')
ui.kpi(k[3], 'MinT tốt hơn có ý nghĩa', f"{vn(lib.fact('test.dm.shrink_vs_base'), 0)}/11 chuỗi",
       help='Số chuỗi ở ba cấp trên cùng (toàn hệ thống, biểu giá, nhóm dân cư) mà MinT-shrink tốt hơn GBM chưa điều hòa một cách có ý nghĩa '
            'thống kê (kiểm định Diebold–Mariano, hiệu chỉnh Holm).')

# ---------------------------------------------------------------- effect of each reconciler by level
st.subheader('Điều hòa thay đổi sai số bao nhiêu ở từng cấp?')
c1, c2 = st.columns(2, vertical_alignment='bottom')
base = c1.segmented_control('Dự báo trước điều hòa', ['RB_GBM', 'RB_SEL'], default='RB_GBM',
                            format_func={'RB_GBM': 'GBM chung', 'RB_SEL': 'Chọn mô hình theo chuỗi'}.get) or 'RB_GBM'
window = c2.segmented_control('Giai đoạn', ['EVAL', 'SEL'], default='EVAL', key='rw', format_func={'EVAL': 'Đánh giá', 'SEL': 'Chọn mô hình'}.get) or 'EVAL'
ROWS = {'BU': 'Cộng từ hộ lên', 'TD': 'Chia từ tổng xuống', 'MinT-ols': 'MinT-ols', 'MinT-wls': 'MinT-wls', 'MinT-wlsvar': 'MinT-wlsvar',
        'MinT-shrink': 'MinT-shrink'}
rd = lib.q('SELECT level, reconciler, delta_mase48_pct FROM recon_delta WHERE base_model = ? AND "window" = ?', [base, window])
order = ['BU', 'TD', 'MinT-ols', 'MinT-wls', 'MinT-wlsvar', 'MinT-shrink']
rd = rd[rd['reconciler'].isin(order)]
m = rd.pivot_table(index='reconciler', columns='level', values='delta_mase48_pct').reindex(order)
t = ui.T()
lim = 10.0
z = m.to_numpy()
text = [[('+' if v > 0 else '') + vn(v, 1) + '%' if np.isfinite(v) and abs(v) >= 0.05 else '≈ 0' for v in row] for row in z]
hm = go.Figure(go.Heatmap(z=np.clip(z, -lim, lim), x=[ui.LEVEL_NAMES[int(c)] for c in m.columns], y=[ROWS[r] for r in m.index], text=text,
                          texttemplate='%{text}',
                          textfont=dict(size=13), colorscale=[[0, t['seq'][-3]], [0.5, t['neutral']], [1, t['red']]], zmid=0, zmin=-lim, zmax=lim,
                          xgap=3, ygap=3, customdata=z, hovertemplate='%{y} ở %{x}: %{customdata:+.2f}% MASE<extra></extra>',
                          colorbar=dict(title='Δ MASE', ticksuffix='%', len=0.85)))
ui.style(hm, height=330, legend=False, hover='closest', top=10)
hm.update_yaxes(autorange='reversed', showgrid=False)
hm.update_xaxes(side='top')
# the reading of the grid is generated from the cells shown, so it stays true for every base and window
agg = [c for c in m.columns if int(c) < 4]
hurt_hh = [ROWS[r] for r in m.index if 4 in m.columns and m.loc[r, 4] > 5]
better_all = [ROWS[r] for r in m.index if (m.loc[r, agg] < 0).all()]
reading = []
if hurt_hh:
    reading.append(f"{', '.join(hurt_hh)} làm cấp hộ tệ đi hơn 5%, vì sai số của cấp tổng bị chia ngược xuống 4.367 hộ")
if better_all:
    reading.append(f"{', '.join(better_all)} cải thiện cả bốn cấp tổng hợp")
if 'MinT-shrink' in m.index and 4 in m.columns:
    reading.append(f"ở cấp hộ, MinT-shrink thay đổi {vn(m.loc['MinT-shrink', 4], 2, signed=True)}%")
ui.chart(hm, m.rename(columns=ui.LEVEL_NAMES, index=ROWS).reset_index(), name=f'dieu_hoa_{base}_{window}',
         note='Phần trăm thay đổi MASE so với dự báo chưa điều hòa. Xanh = tốt hơn, đỏ = tệ hơn (thang màu cắt ở ±10%, số trong ô là giá trị thật). '
              'Các dòng MinT khác nhau ở cách ước lượng độ tin cậy của từng chuỗi (xem mục cuối trang). '
              + ('; '.join(reading)[:1].upper() + '; '.join(reading)[1:] + '.' if reading else ''))

# ---------------------------------------------------------------- coherence measured live on the extract
st.subheader('Đo trực tiếp: cấp con có cộng bằng cấp cha không?')
origin = ui.origin_picker(st.columns(3)[0])
o = pd.Timestamp(origin)
co = lib.q("""
    WITH f AS (SELECT variant, unique_id, ds, yhat FROM agg_forecasts WHERE origin = ? AND level <= 3),
         d AS (SELECT unique_id, parent_id, level FROM dim_public),
         c AS (SELECT f.variant, d.parent_id AS unique_id, f.ds, sum(f.yhat) AS ysum FROM f JOIN d USING (unique_id) WHERE d.level >= 1 GROUP BY ALL),
         j AS (SELECT f.variant, d.level, abs(f.yhat - c.ysum) / nullif(abs(f.yhat), 0) AS rel
               FROM f JOIN c USING (variant, unique_id, ds) JOIN d USING (unique_id))
    SELECT variant, level, max(rel) AS max_rel, avg(rel) AS mean_rel FROM j GROUP BY ALL ORDER BY variant, level""", [o])
co['Phương án'] = co['variant'].map(lambda v: ui.VARIANT_SHORT.get(v, v))
co['Cặp cấp'] = co['level'].map({0: 'Toàn hệ thống = Σ biểu giá', 1: 'Biểu giá = Σ nhóm dân cư', 2: 'Nhóm dân cư = Σ lộ'})
cf = go.Figure()
for v in ['final', 'bu', 'd14g', 'rbgbm', 'sn48']:
    g = co[co['variant'] == v]
    if g.empty:
        continue
    cf.add_trace(go.Bar(x=g['Cặp cấp'], y=g['max_rel'].clip(lower=1e-9), name=ui.VARIANT_SHORT[v],
                        marker=dict(color=ui.variant_color(v), cornerradius=4), hovertemplate='%{x}: lệch tối đa %{y:.2%}<extra>%{fullData.name}</extra>'))
cf.add_hline(y=1e-4, line=dict(color=t['ink2'], width=1))
cf.update_layout(barmode='group', bargap=0.25, bargroupgap=0.08)
ui.style(cf, height=360, ytitle='Lệch lớn nhất |cha − Σ con| / cha', hover='closest')
ticks = [1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8]
cf.update_yaxes(type='log', tickvals=ticks, ticktext=['10%', '1%', '0,1%', '0,01%', '0,001%', '10⁻⁶', '10⁻⁷', '10⁻⁸'])
bad = co[co['max_rel'] >= 1e-4]
bad_txt = '; '.join(f"{ui.VARIANT_SHORT[v]} ở {', '.join(g['Cặp cấp'])}" for v, g in bad.groupby('variant')) or 'không có'
ui.chart(cf, co[['Phương án', 'Cặp cấp', 'max_rel', 'mean_rel']], name=f'cong_khop_{o:%Y%m%d}',
         note=f'Ngày {o:%d/%m/%Y}, mọi nửa giờ, trục log. Đường ngang = 0,01%, giới hạn làm tròn của số thực 32 bit trong dữ liệu công khai: dưới '
              f'đường này là cộng khớp. Không cộng khớp: {bad_txt}. Mô hình đề xuất và cộng từ hộ lên luôn cộng khớp. Phương án chọn mô hình theo '
              'chuỗi cộng khớp ở cặp toàn hệ thống – biểu giá vì cả hai cấp cùng chọn "GBM cấp hộ, cộng lên"; lặp lại hôm qua lặp lại số thực '
              'của hôm qua (vốn đã cộng khớp).')

with st.expander('MinT hoạt động thế nào (trực quan)', icon=':material/school:'):
    st.markdown(r"""
1. Dự báo gốc của 100 chuỗi công khai (cùng 4.367 hộ) được xếp thành một vector $\hat y$.
2. Ma trận tổng hợp $S$ mô tả chuỗi nào là tổng của chuỗi nào.
3. MinT tìm dự báo cộng khớp $\tilde y = S\,(S^\top W^{-1} S)^{-1} S^\top W^{-1}\hat y$, với $W$ là hiệp phương sai sai số dự báo gốc.
   Chuỗi có sai số nhỏ (đáng tin) có trọng số lớn, nên bị sửa ít.
4. Các biến thể khác nhau ở cách ước lượng $W$: **ols** ($W = I$), **wls** (theo số hộ), **wlsvar** (phương sai sai số),
   **shrink** (hiệp phương sai co về đường chéo, λ ≈ 0,47) tính từ 28 lần phát hành trước.
5. Nhờ dạng rút gọn, hệ phải giải chỉ có cỡ 100 × 100 thay vì 4.467 × 4.467.
""")
ui.source('đánh giá các cách điều hòa và kiểm định thống kê trên giai đoạn đánh giá; dự báo của 100 nhóm công khai.')
