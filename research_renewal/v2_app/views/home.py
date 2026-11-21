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
stats = [(big(lib.fact('etl.ledger.raw_rows')), 'dòng công tơ nửa giờ đi qua pipeline Spark'),
         (vn(L['n_series_total'], 0), 'chuỗi được dự báo mỗi ngày, ở năm cấp'),
         (f"{vn(lib.fact('j.J6_k4_p8.median_s'), 0)} giây", 'cho cả hệ thống mỗi ngày (job J6, trung vị)'),
         (pct(mase['FINAL'] / mase['SN48'] - 1, 1), 'sai số MASE48 toàn hệ thống so với baseline SN48')]
stat_html = ''.join(f'<div class="stat"><b data-v2-count>{v}</b><span>{label}</span></div>' for v, label in stats)
st.html(f"""<section class="v2-hero">
  <div class="eyebrow">Đồ án dữ liệu lớn · London smart meters (LCL) 2011–2014</div>
  <h1>Dự báo điện cho cả lưới, <span class="hl">từ từng hộ tới toàn hệ thống</span></h1>
  <p class="lead">Mỗi ngày lúc 00:00, một job Spark dự báo 48 nửa giờ tiếp theo cho {vn(L['n_series_total'], 0)} chuỗi ở năm cấp, rồi điều hòa
  MinT để mọi cấp cộng khớp với nhau. Mọi con số trong dashboard là dự báo thật trên {len(origins)} ngày đánh giá (EVAL, 01/11/2013 – 27/02/2014).</p>
  <div class="curve"><img src="{img}" alt="Tải trung bình của toàn hệ thống theo 48 nửa giờ trên EVAL; đỉnh lúc {peak_at}"></div>
  <div class="ticks"><span>00:00</span><span>06:00</span><span>12:00</span><span>18:00</span><span>23:30</span></div>
  <div class="note">Đường sáng: tải trung bình mỗi nửa giờ của toàn hệ thống ({vn(int(prof['y'].sum()), 0)} kWh mỗi ngày) trên EVAL;
  dải mờ: 10–90% các ngày; chấm cam: đỉnh tối lúc {peak_at} (≈ {vn(prof['y'].max(), 0)} kWh mỗi nửa giờ).</div>
  <div class="stats">{stat_html}</div>
</section>""")
ui.cta([('views/overview.py', 'Xem dự báo ngày mai', ':material/play_arrow:'),
        ('views/challenge.py', 'Thử đấu với mô hình', ':material/sports_esports:'),
        ('views/hypotheses.py', 'Kết quả kiểm định', ':material/rule:')])
ui.source(f"{lib.fact_source('etl.ledger.raw_rows')}; NB25 (J6, local[4]); NB23 (MASE48 L0, EVAL); bản trích NB26 (đường tải). "
          f"CSV nguồn {gb(sizes.get('CSV nguồn (LCL)', 0))}, Silver Parquet {gb(sizes.get('Silver Parquet', 0))}.")

# ---------------------------------------------------------------- from raw data to forecasts
st.subheader('Từ dữ liệu thô tới dự báo')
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
st.subheader('Phân cấp năm tầng: bấm vào một vòng để đi sâu')
left, right = st.columns([3, 2], vertical_alignment='center')
with left:
    ps = lib.public_series()
    err = lib.q("SELECT unique_id, sum(sae) / nullif(sum(say), 0) AS nmae FROM eval_daily_series WHERE variant = 'final' GROUP BY unique_id")
    hd = ps.merge(err, on='unique_id', how='left')
    hd['nhãn'] = [('Toàn hệ thống' if lv == 0 else tf if lv == 1 else ag if lv == 2 else u.split('/')[-1])
                  for lv, tf, ag, u in zip(hd['level'], hd['tariff'], hd['acorn_grp'], hd['unique_id'])]
    hd['cấp'] = hd['level'].map(ui.LEVEL_NAMES)
    # households add up exactly level by level (4.367 at every level), so each ring is the total of the ring outside it
    exact = all(hd.loc[hd['level'] == lv, 'n_households'].sum() == hd.loc[hd['level'] == 0, 'n_households'].iloc[0] for lv in (1, 2, 3))
    sb = go.Figure(go.Sunburst(
        ids=hd['unique_id'], labels=hd['nhãn'], parents=hd['parent_id'].fillna(''), values=hd['n_households'],
        branchvalues='total' if exact else 'remainder', sort=False, rotation=90, insidetextorientation='horizontal',
        marker=dict(colors=100 * hd['nmae'], colorscale=[[i / (len(t['seq']) - 1), c] for i, c in enumerate(t['seq'])],
                    line=dict(color=t['surface'], width=1.5),
                    colorbar=dict(title=dict(text='nMAE %', font=dict(color=t['ink2'])), thickness=12, len=0.75, outlinewidth=0,
                                  tickfont=dict(color=t['muted']), ticksuffix='%')),
        customdata=hd[['cấp', 'n_households']].assign(e=100 * hd['nmae']).to_numpy(),
        hovertemplate='<b>%{label}</b> · %{customdata[0]}<br>%{customdata[1]:,.0f} hộ · nMAE %{customdata[2]:.1f}%<extra></extra>'))
    ui.style(sb, height=520, legend=False, hover='closest')
    sb.update_layout(margin=dict(l=4, r=4, t=4, b=4))
    ui.chart(sb, hd[['unique_id', 'cấp', 'n_households', 'nmae']].rename(columns={'nmae': 'nMAE hệ thống cuối, EVAL'}), name='phan_cap_sunburst',
             note='Vòng trong cùng là toàn hệ thống; ra ngoài lần lượt: biểu giá (L1), biểu giá × ACORN (L2), 89 lộ giả lập (L3). Diện tích = số hộ; '
                  'màu = nMAE của hệ thống cuối trên EVAL (đậm hơn = sai số tương đối lớn hơn). Bấm một vòng để phóng to nhánh đó, bấm tâm để quay lại. '
                  'Cấp L4 (4.367 hộ) không hiển thị theo quy tắc riêng tư.')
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
    ui.kpi(c2, 'GBM thắng SN48', vn(lib.fact('test.H2.a_better'), 0), delta=f"trên {vn(lib.fact('test.H2.series'), 0)} hộ", delta_color='off',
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
    with ui.card(col, height='stretch'):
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
