import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import lib
import ui
from ui import big, gb, pct, vn

L = lib.lineage()
F = lib.facts()
t = ui.T()
sizes = {r['layer']: r['bytes'] for r in F['etl']['sizes']} if F else {}

# ---------------------------------------------------------------- hero: the real system load curve behind the headline numbers
origins = lib.eval_origins()
prof = lib.q('SELECT hour(ds) * 2 + minute(ds) // 30 AS slot, avg(y) AS y, quantile_cont(y, 0.1) AS lo, quantile_cont(y, 0.9) AS hi '
             "FROM agg_actuals WHERE unique_id = 'Total' AND ds >= ? AND ds < ? GROUP BY 1 ORDER BY 1",
             [origins[0], origins[-1] + pd.Timedelta(days=1)])
img, k = ui.curve_svg(prof['y'].tolist(), prof['lo'].tolist(), prof['hi'].tolist(), animate=st.session_state.get('motion_on', True))
peak_at = f'{k // 2:02d}:{30 * (k % 2):02d}'
mase = lib.q("SELECT model, MASE48 FROM eval_level WHERE horizon_type = 'dayahead' AND \"window\" = 'EVAL' AND h_bucket = 'all' AND level = 0 "
             "AND ((model = 'SN48' AND reconciler = 'base') OR (model = 'FINAL' AND reconciler = 'two_product'))").set_index('model')['MASE48']
stats = [(big(lib.fact('etl.ledger.raw_rows')), 'dòng dữ liệu công tơ nửa giờ được Spark xử lý'),
         (vn(L['n_series_total'], 0), 'chuỗi được dự báo mỗi ngày, ở năm cấp'),
         (f"{vn(lib.fact('j.J6_k4_p8.median_s'), 0)} giây", 'để dự báo cả hệ thống cho một ngày'),
         (pct(mase['FINAL'] / mase['SN48'] - 1, 1), 'sai số ở cấp toàn hệ thống, so với cách "lặp lại hôm qua"')]
stat_html = ''.join(f'<div class="stat"><b data-v2-count>{v}</b><span>{label}</span></div>' for v, label in stats)
st.html(f"""<section class="v2-hero">
  <div class="eyebrow">Đồ án dữ liệu lớn · Công tơ điện thông minh ở London, 2011–2014</div>
  <h1>Dự báo điện cho cả lưới, <span class="hl">từ từng hộ tới toàn hệ thống</span></h1>
  <p class="lead">Mỗi ngày lúc 00:00, hệ thống dự báo 48 nửa giờ tiếp theo cho {vn(L['n_series_total'], 0)} chuỗi ở năm cấp, rồi điều chỉnh
  để các cấp cộng khớp với nhau. Mọi con số dưới đây là dự báo thật trên {len(origins)} ngày đánh giá ({ui.EVAL_SPAN}).</p>
  <div class="curve"><img src="{img}" alt="Tải trung bình của toàn hệ thống theo 48 nửa giờ trong giai đoạn đánh giá; đỉnh lúc {peak_at}"></div>
  <div class="ticks"><span>00:00</span><span>06:00</span><span>12:00</span><span>18:00</span><span>23:30</span></div>
  <div class="note">Đường sáng: tải trung bình mỗi nửa giờ của toàn hệ thống ({vn(int(prof['y'].sum()), 0)} kWh mỗi ngày) trong giai đoạn đánh giá;
  dải mờ: 10–90% các ngày; chấm cam: đỉnh tối lúc {peak_at} (≈ {vn(prof['y'].max(), 0)} kWh mỗi nửa giờ).</div>
  <div class="stats">{stat_html}</div>
</section>""")
ui.cta([('views/overview.py', 'Xem dự báo ngày mai', ':material/play_arrow:'),
        ('views/challenge.py', 'Thử đoán cùng mô hình', ':material/sports_esports:'),
        ('views/hypotheses.py', 'Kết quả kiểm định', ':material/rule:')])
ui.source(f"số đo pipeline Spark (máy 4 lõi) và đánh giá trên {len(origins)} ngày. Dữ liệu gốc {gb(sizes.get('CSV nguồn (LCL)', 0))} CSV, "
          f"sau làm sạch còn {gb(sizes.get('Silver Parquet', 0))} Parquet.")

# ---------------------------------------------------------------- from raw data to forecasts
st.subheader('Từ dữ liệu thô tới dự báo')
ui.steps([('Dữ liệu gốc', f"{big(lib.fact('etl.ledger.raw_rows'))} dòng · {gb(sizes.get('CSV nguồn (LCL)', 0))}", '5.561 công tơ, đo mỗi nửa giờ'),
          ('Làm sạch', f"{big(lib.fact('etl.ledger.silver_rows'))} dòng · {gb(sizes.get('Silver Parquet', 0))}", 'Parquet nén cột, không mất dòng nào'),
          ('Lưới hộ × nửa giờ', f"{big(lib.fact('hier.rows.L4'))} dòng", '4.367 hộ có dữ liệu đủ dài'),
          ('Tổng hợp bốn cấp', '100 chuỗi tổng hợp', 'cấp trên đúng bằng tổng cấp dưới'),
          ('Bảng đặc trưng', f"{big(lib.fact('feat.rows'))} dòng", '23 đặc trưng, chỉ dùng dữ liệu quá khứ'),
          ('Mô hình GBM chung', 'XGBoost trên Spark', 'một mô hình cho mọi chuỗi, kèm các mô hình đối chứng'),
          ('Điều hòa MinT', 'hệ 100 × 100 mỗi ngày', 'mọi cấp cộng khớp'),
          ('Phục vụ', 'Dashboard · API · Streaming', '100 chuỗi công khai')])
st.caption('Chi tiết từng bước ở trang "Pipeline Spark".')

# ---------------------------------------------------------------- the hierarchy
st.subheader('Phân cấp năm tầng: bấm vào một vòng để đi sâu')
left, right = st.columns([3, 2], vertical_alignment='center')
with left:
    ps = lib.public_series()
    err = lib.q("SELECT unique_id, sum(sae) / nullif(sum(say), 0) AS nmae FROM eval_daily_series WHERE variant = 'final' GROUP BY unique_id")
    hd = ps.merge(err, on='unique_id', how='left')
    hd['nhãn'] = hd['unique_id'].map(ui.short_label)
    hd['cấp'] = hd['level'].map(ui.LEVEL_NAMES)
    # households add up exactly level by level (4.367 at every level), so each ring is the total of the ring outside it
    exact = all(hd.loc[hd['level'] == lv, 'n_households'].sum() == hd.loc[hd['level'] == 0, 'n_households'].iloc[0] for lv in (1, 2, 3))
    sb = go.Figure(go.Sunburst(
        ids=hd['unique_id'], labels=hd['nhãn'], parents=hd['parent_id'].fillna(''), values=hd['n_households'],
        branchvalues='total' if exact else 'remainder', sort=False, rotation=90, insidetextorientation='horizontal',
        marker=dict(colors=100 * hd['nmae'], colorscale=[[i / (len(t['seq']) - 1), c] for i, c in enumerate(t['seq'])],
                    line=dict(color=t['surface'], width=1.5),
                    colorbar=dict(title=dict(text='Sai số', font=dict(color=t['ink2'])), thickness=12, len=0.75, outlinewidth=0,
                                  tickfont=dict(color=t['muted']), ticksuffix='%')),
        customdata=hd[['cấp', 'n_households']].assign(e=100 * hd['nmae']).to_numpy(),
        hovertemplate='<b>%{label}</b> · %{customdata[0]}<br>%{customdata[1]:,.0f} hộ · sai số %{customdata[2]:.1f}%<extra></extra>'))
    ui.style(sb, height=520, legend=False, hover='closest')
    sb.update_layout(margin=dict(l=4, r=4, t=4, b=4))
    ui.chart(sb, hd[['unique_id', 'level', 'n_households', 'nmae']], name='phan_cap',
             note='Vòng trong cùng là toàn hệ thống; ra ngoài lần lượt: 2 biểu giá, 8 nhóm dân cư (biểu giá × ACORN), 89 lộ. Diện tích = số hộ; '
                  'màu = sai số nMAE của mô hình đề xuất trong giai đoạn đánh giá (đậm hơn = sai nhiều hơn). Bấm một vòng để phóng to nhánh đó, '
                  'bấm tâm để quay lại. Cấp hộ không hiển thị để bảo vệ riêng tư.')
with right:
    st.markdown('**Vì sao phải dự báo nhiều cấp?** Đơn vị điện lực cần biết tải của toàn hệ thống (để mua điện), của từng nhóm biểu giá '
                '(để kinh doanh) và của từng lộ (để vận hành lưới). Dự báo riêng từng cấp thì các số không cộng khớp; hệ thống này dự báo '
                'mọi cấp rồi **điều hòa** để tổng của cấp con luôn bằng cấp cha.')
    st.markdown('**Nhóm dân cư** theo phân loại ACORN: khá giả, ổn định, khó khăn và chưa phân loại.')
    st.markdown('**Lộ giả lập:** dữ liệu không có sơ đồ lưới điện, nên hộ được chia ngẫu nhiên (có phân tầng) thành các nhóm '
                'khoảng 50 hộ trong mỗi nhóm dân cư.')
    st.markdown('**Riêng tư:** trang chỉ hiển thị nhóm có từ 5 hộ trở lên; không công bố số liệu của từng hộ.')

# ---------------------------------------------------------------- headline results
st.subheader('Kết quả chính')
ev = lib.q("SELECT model, reconciler, level, MASE48 FROM eval_level WHERE horizon_type = 'dayahead' AND \"window\" = 'EVAL' "
           "AND h_bucket = 'all' AND ((model = 'SN48' AND reconciler = 'base') OR (model = 'RB_GBM' AND reconciler = 'base') "
           "OR (model = 'RB_SEL' AND reconciler = 'base') OR (model = 'FINAL' AND reconciler = 'two_product'))")
keys = {('SN48', 'base'): 'sn48', ('RB_GBM', 'base'): 'rbgbm', ('RB_SEL', 'base'): 'd14g', ('FINAL', 'two_product'): 'final'}
ev['key'] = [keys[(m, r)] for m, r in zip(ev['model'], ev['reconciler'])]
ev['Phương án'] = ev['key'].map(ui.VARIANT_SHORT)
ev['Cấp'] = ev['level'].map(ui.LEVEL_NAMES)
fig = go.Figure()
for key in ('sn48', 'rbgbm', 'd14g', 'final'):
    d = ev[ev['key'] == key].sort_values('level')
    fig.add_trace(go.Bar(x=d['Cấp'], y=d['MASE48'], name=ui.VARIANT_SHORT[key], marker=dict(color=ui.variant_color(key), cornerradius=4,
                         line=dict(width=0)), hovertemplate='%{x}: MASE %{y:.3f}<extra>%{fullData.name}</extra>'))
fig.add_hline(y=1, line=dict(color=ui.T()['ink2'], width=1))
fig.update_layout(barmode='group', bargap=0.25, bargroupgap=0.08)
ui.style(fig, height=360, ytitle='MASE (thấp hơn là tốt hơn)', hover='closest')
sn = ev[(ev['key'] == 'sn48') & (ev['level'] == 0)]['MASE48'].iloc[0]
fi = ev[(ev['key'] == 'final') & (ev['level'] == 0)]['MASE48'].iloc[0]
k = st.columns(4)
ui.kpi(k[0], 'Sai số toàn hệ thống', pct(fi / sn - 1, 1), delta='so với lặp lại hôm qua', delta_color='off',
       help=f'MASE của mô hình đề xuất {vn(fi, 3)}, của cách lặp lại hôm qua {vn(sn, 3)}; cấp toàn hệ thống, giai đoạn đánh giá.')
ui.kpi(k[1], 'Số hộ GBM thắng', vn(lib.fact('test.H2.a_better'), 0), delta=f"trên {vn(lib.fact('test.H2.series'), 0)} hộ", delta_color='off',
       help='Giả thuyết 2: một mô hình GBM chung tốt hơn cách lặp lại hôm qua ở cấp hộ; kiểm định dấu và bootstrap theo hộ, theo tuần đều ủng hộ.')
ui.kpi(k[2], 'Số lộ được cải thiện', vn(lib.fact('test.H3.a_better'), 0), delta=f"trên {vn(lib.fact('test.H3.series'), 0)} lộ", delta_color='off',
       help='Giả thuyết 3: điều hòa MinT làm dự báo cấp lộ tốt hơn dự báo chưa điều hòa.')
ui.kpi(k[3], 'Sàn sai số', pct(lib.fact('h1.sqrt_a1'), 2), delta='khi gộp rất nhiều hộ', delta_color='off',
       help=f"Giả thuyết 1: sai số tương đối CV(RMSE) giảm theo luật lũy thừa (số mũ {vn(lib.fact('h1.p'), 3)}) tới một mức sàn; "
            f"gộp quá khoảng {vn(lib.fact('h1.W_star_households'), 0)} hộ thì gộp thêm ít tác dụng.")
tab = ev.pivot_table(index='Cấp', columns='Phương án', values='MASE48', sort=False).reset_index()
ui.chart(fig, tab, name='ket_qua_chinh_mase',
         note='MASE = sai số trung bình chia cho sai số của cách "lặp lại hôm qua" trong mùa hè 2013 (thang đo cố định của từng chuỗi), '
              'rồi lấy trung bình các chuỗi trong cấp; nhờ vậy so được các cấp có tải chênh nhau hàng nghìn lần. Đường ngang = 1. '
              f'Dự báo ngày tới, {len(origins)} ngày đánh giá.')
st.info('Phương án **chọn mô hình theo chuỗi** được chọn theo quy tắc đặt trước khi xem kết quả, nên là kết quả **kiểm định**. '
        '**Mô hình đề xuất** được thiết kế sau khi xem giai đoạn đánh giá, nên là kết quả **khám phá**: kiểm tra lại trên mùa đông '
        '2012–2013 chưa xác nhận được lợi thế của nó.', icon=':material/info:')

# ---------------------------------------------------------------- three messages
st.subheader('Ba thông điệp')
C = F['robustness']['conclusions'] if F else {}
branches = [C[c]['branch'] for c in ('NB29', 'NB31', 'NB32', 'NB33', 'NB34', 'NB35_EW2', 'NB36') if c in C]
n_no = sum(b == 'no' for b in branches)
m = st.columns(3)
msgs = [(':material/stacked_bar_chart:', 'Cấp tổng hợp quyết định độ chính xác',
         f"Dự báo một hộ sai khoảng {pct(lib.fact('curve.gbm.cv.N1'), 0)} (CV(RMSE)); gộp 4.000 hộ còn {pct(lib.fact('curve.gbm.cv.N4000'), 1)}. "
         f"Sai số giảm theo luật lũy thừa tới sàn khoảng {pct(lib.fact('h1.sqrt_a1'), 1)}: mô hình tốt giúp ở mọi cấp nhưng không vượt được sàn này.",
         'views/scale.py'),
        (':material/tune:', 'Thiết kế đúng quan trọng hơn mô hình phức tạp',
         'Một GBM chung cho mọi chuỗi, chuẩn hóa theo mức tải của từng chuỗi, kết hợp điều hòa MinT, thắng mọi mô hình đối chứng. Muốn cộng '
         f"dự báo lên được thì phải dự báo giá trị kỳ vọng: cộng dự báo trung vị của các hộ lệch {vn(lib.fact('bias.GBM_L4_BU_med.EVAL'), 1)}%, "
         f"cộng kỳ vọng chỉ lệch {vn(lib.fact('bias.GBM_L4_kwh_BU.EVAL'), 2)}%.", 'views/reconcile.py'),
        (':material/verified_user:', 'Kết quả đáng tin vì tiêu chí đặt trước',
         'Mọi tiêu chí chấm được khóa trên Git trước khi có kết quả. Kết quả kiểm định được tách khỏi kết quả khám phá, và '
         f'{n_no}/{len(branches)} kiểm tra độ vững không như kỳ vọng vẫn được báo đúng như vậy.', 'views/robustness.py')]
for col, (icon, title, body, page) in zip(m, msgs):
    with ui.card(col, height='stretch'):
        st.markdown(f'#### {icon} {title}')
        st.markdown(body)
        st.page_link(page, label='Xem chi tiết', icon=':material/arrow_forward:')

# ---------------------------------------------------------------- how to read the dashboard
with st.expander('Cách đọc trang: các khái niệm cần biết', icon=':material/menu_book:'):
    st.markdown(f"""
| Khái niệm | Nghĩa |
|---|---|
| **Ngày phát hành** | Dự báo phát hành lúc 00:00 ngày D cho 48 nửa giờ của ngày D, chỉ dùng dữ liệu đến hết ngày D−1. |
| **Giai đoạn chọn mô hình / đánh giá** | {ui.SEL_SPAN} dùng để **chọn** mô hình; {ui.EVAL_SPAN} (119 ngày) chỉ để **báo cáo**, không được dùng để chọn. |
| **Lặp lại hôm qua** | Cách dự báo đơn giản nhất: lấy tải của cùng nửa giờ hôm qua. Mọi mô hình phải thắng được mốc này. |
| **MASE** | Sai số trung bình chia cho sai số của "lặp lại hôm qua" trong mùa hè 2013 của chính chuỗi đó. Nhỏ hơn 1 là tốt hơn mốc này; so được giữa các cấp. |
| **nMAE** | Tổng sai số tuyệt đối chia cho tổng tải thực, tính theo phần trăm. |
| **GBM** | Mô hình cây tăng cường (XGBoost), học chung một mô hình cho mọi chuỗi trên Spark. |
| **Điều hòa MinT** | Sửa mọi dự báo cùng lúc để cấp con cộng đúng bằng cấp cha; chuỗi nào dự báo đáng tin hơn thì bị sửa ít hơn. |
| **Khoảng 80% / 95%** | Vùng mà số thực được kỳ vọng rơi vào 80% / 95% số lần. |
| **Kiểm định / khám phá** | Kiểm định: tiêu chí khóa trên Git trước khi chấm. Khám phá: nghĩ ra sau khi đã thấy kết quả, cần kiểm lại. |
""")

st.subheader('Đi tới')
g = st.columns(4)
links = [('views/overview.py', 'Dự báo ngày mai', ':material/query_stats:'), ('views/drilldown.py', 'Khám phá theo cấp', ':material/account_tree:'),
         ('views/accuracy.py', 'Độ chính xác theo cấp', ':material/leaderboard:'), ('views/robustness.py', 'Kiểm tra độ vững', ':material/verified:'),
         ('views/pipeline.py', 'Pipeline Spark', ':material/conversion_path:'), ('views/throughput.py', 'Tốc độ và mở rộng', ':material/speed:'),
         ('views/conclusion.py', 'Kết luận', ':material/flag:'), ('views/lineage.py', 'Minh bạch và tái lập', ':material/fingerprint:')]
for i, (page, label, icon) in enumerate(links):
    g[i % 4].page_link(page, label=label, icon=icon)
