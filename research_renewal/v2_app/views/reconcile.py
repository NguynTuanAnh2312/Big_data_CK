import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import lib
import ui
from ui import pct, vn

ui.header('Điều hòa MinT: làm cho các cấp cộng khớp',
          lead='Dự báo riêng từng chuỗi thì tổng của cấp con không bằng cấp cha. **MinT** sửa mọi dự báo cùng lúc sao cho chúng cộng khớp '
               'tuyệt đối, và chuỗi nào có dự báo đáng tin hơn thì bị sửa ít hơn. Hệ thống giải một hệ **100 × 100** mỗi ngày '
               f"(trung vị {vn(lib.fact('j.J6_k4_p8.median_S5_reconcile'), 0)} giây trong job J6).")

k = st.columns(4)
ui.kpi(k[0], 'Lệch cộng khớp của D14g', pct(lib.fact('recon.d14g.incoherence'), 1),
       help='D14g chọn mô hình riêng cho từng chuỗi nên tổng cấp con lệch cấp cha. Nguồn: ' + lib.fact_source('recon.d14g.incoherence'))
ui.kpi(k[1], 'Hệ số co λ (MinT-shrink)', vn(lib.fact('recon.shrink.lambda'), 3),
       help='Trung vị λ Schäfer–Strimmer: ma trận hiệp phương sai sai số được co về đường chéo theo tỷ lệ này.')
ui.kpi(k[2], 'Dự báo âm sau điều hòa', pct(lib.fact('recon.shrink.neg_share'), 2),
       help='Điều hòa không chặn tại 0 để giữ cộng khớp tuyệt đối; cận dưới của khoảng dự báo được chặn tại 0.')
ui.kpi(k[3], 'MinT tốt hơn có ý nghĩa', f"{vn(lib.fact('test.dm.shrink_vs_base'), 0)}/11 chuỗi",
       help='Số chuỗi L0–L2 mà MinT-shrink tốt hơn GBM gốc có ý nghĩa (DM–HLN, HAC độ trễ 7, hiệu chỉnh Holm).')

# ---------------------------------------------------------------- effect of each reconciler by level
st.subheader('Điều hòa thay đổi sai số bao nhiêu ở từng cấp?')
c1, c2 = st.columns(2, vertical_alignment='bottom')
base = c1.segmented_control('Dự báo gốc', ['RB_GBM', 'RB_SEL'], default='RB_GBM',
                            format_func={'RB_GBM': 'GBM toàn cục (RB_GBM)', 'RB_SEL': 'Lựa chọn theo chuỗi (RB_SEL)'}.get) or 'RB_GBM'
window = c2.segmented_control('Cửa sổ', ['EVAL', 'SEL'], default='EVAL', key='rw') or 'EVAL'
rd = lib.q('SELECT level, reconciler, delta_mase48_pct FROM recon_delta WHERE base_model = ? AND "window" = ?', [base, window])
order = ['BU', 'TD', 'MinT-ols', 'MinT-wls', 'MinT-wlsvar', 'MinT-shrink']
rd = rd[rd['reconciler'].isin(order)]
m = rd.pivot_table(index='reconciler', columns='level', values='delta_mase48_pct').reindex(order)
t = ui.T()
lim = 10.0
z = m.to_numpy()
text = [[('+' if v > 0 else '') + vn(v, 1) + '%' if np.isfinite(v) and abs(v) >= 0.05 else '≈ 0' for v in row] for row in z]
hm = go.Figure(go.Heatmap(z=np.clip(z, -lim, lim), x=[ui.LEVEL_SHORT[int(c)] for c in m.columns], y=m.index, text=text, texttemplate='%{text}',
                          textfont=dict(size=13), colorscale=[[0, t['seq'][-3]], [0.5, t['neutral']], [1, t['red']]], zmid=0, zmin=-lim, zmax=lim,
                          xgap=3, ygap=3, customdata=z, hovertemplate='%{y} ở %{x}: %{customdata:+.2f}% MASE48<extra></extra>',
                          colorbar=dict(title='Δ MASE48', ticksuffix='%', len=0.85)))
ui.style(hm, height=330, legend=False, hover='closest', top=10)
hm.update_yaxes(autorange='reversed', showgrid=False)
hm.update_xaxes(side='top')
ui.chart(hm, m.reset_index(), name=f'recon_delta_{base}_{window}',
         note='Phần trăm thay đổi MASE48 so với dự báo gốc chưa điều hòa. Xanh = tốt hơn, đỏ = tệ hơn (thang màu cắt ở ±10%, số trong ô là giá trị thật). '
              'BU: cộng từ hộ lên; TD: chia từ tổng xuống. OLS và wls làm hỏng cấp hộ vì sai số của cấp tổng bị chia ngược xuống 4.367 hộ; '
              'MinT-shrink cải thiện mọi cấp tổng hợp mà gần như không đổi cấp hộ.')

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
co['Cặp cấp'] = co['level'].map({0: 'L0 = Σ L1', 1: 'L1 = Σ L2', 2: 'L2 = Σ L3'})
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
         note=f'Ngày {o:%d/%m/%Y}, mọi nửa giờ, trục log. Đường ngang = 0,01%, giới hạn làm tròn của số thực 32 bit trong bản trích: dưới đường này '
              f'là cộng khớp. Không cộng khớp: {bad_txt}. Hệ thống cuối và BU luôn cộng khớp. D14g cộng khớp ở L0 = Σ L1 vì cả hai cấp '
              'cùng chọn "GBM hộ cộng lên"; SN48 lặp lại số thực của hôm qua (vốn đã cộng khớp).')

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
ui.source('NB23 (recon_delta, tests), NB23b; RP1/03_NUMBERS.json → recon.*, test.dm.*; bảng agg_forecasts của bản trích NB26.')
