import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

import lib
import ui
from ui import pct, vn

L = lib.lineage()
ui.header('Độ chính xác theo cấp',
          lead='So mọi mô hình trên cùng một thước đo ở từng cấp. **MASE48 < 1** nghĩa là sai số nhỏ hơn sai số của baseline "cùng giờ hôm qua" '
               'trên mùa hè dùng làm thang đo. Chọn mô hình chỉ dựa trên **SEL**; **EVAL** chỉ để báo cáo.')
c1, c2, c3, c4 = st.columns(4, vertical_alignment='bottom')
horizon = c1.segmented_control('Bài toán', ['dayahead', 'intraday'], default='dayahead',
                               format_func={'dayahead': 'Ngày tới', 'intraday': 'Trong ngày'}.get) or 'dayahead'
window = c2.segmented_control('Cửa sổ', ['EVAL', 'SEL'], default='EVAL', help='SEL 01/09–31/10/2013 (chọn); EVAL 01/11/2013–27/02/2014 (báo cáo).') or 'EVAL'
metric = c3.selectbox('Chỉ số', ['MASE48', 'nMAE', 'RMSSE48', 'MASE48_median'],
                      format_func={'MASE48': 'MASE48 (trung bình)', 'nMAE': 'nMAE', 'RMSSE48': 'RMSSE48', 'MASE48_median': 'MASE48 (trung vị)'}.get)
buckets = lib.q('SELECT DISTINCT h_bucket FROM eval_level WHERE horizon_type = ? ORDER BY h_bucket', [horizon])['h_bucket'].tolist()
bucket = c4.selectbox('Nhóm bước dự báo', buckets, index=buckets.index('all') if 'all' in buckets else 0,
                      format_func=lambda b: 'tất cả' if b == 'all' else b)
lv = lib.q('SELECT * FROM eval_level WHERE horizon_type = ? AND "window" = ? AND h_bucket = ?', [horizon, window, bucket])
lv['mô hình'] = lv['model'].where(lv['reconciler'] == 'base', lv['model'] + '/' + lv['reconciler'])
t = ui.T()

# entity -> (label, colour, dash, symbol); baselines are context (muted), the systems carry the categorical slots
KEY = {'dayahead': [('FINAL/two_product', 'Hệ thống cuối D18 (khám phá)', t['series'][0], 'solid', 'circle'),
                    ('RB_SEL', 'D14g = RB_SEL (xác nhận)', t['series'][1], 'solid', 'diamond'),
                    ('RB_GBM', 'GBM gốc (RB_GBM)', t['series'][2], 'solid', 'square'),
                    ('SN48', 'SN48', t['muted'], 'dash', 'circle-open'),
                    ('SWA7', 'Trung bình cùng giờ 7 ngày', t['muted'], 'dot', 'square-open'),
                    ('AutoETS_ZZA', 'AutoETS (mô hình local)', t['muted'], 'dashdot', 'diamond-open')],
       'intraday': [('SEL_ID', 'Lựa chọn trong ngày (SEL_ID)', t['series'][0], 'solid', 'circle'),
                    ('GBM_ID_agg', 'GBM trong ngày (cấp tổng hợp)', t['series'][2], 'solid', 'square'),
                    ('V1_gate', 'Bộ phối hợp V1 (chỉ L4)', t['series'][1], 'solid', 'diamond'),
                    ('Persistence', 'Persistence (giá trị gần nhất)', t['muted'], 'dash', 'circle-open'),
                    ('SN48', 'SN48', t['muted'], 'dot', 'square-open')]}
st.subheader('Các hệ thống chính')
fig = go.Figure()
rows = []
for m, name, color, dash, sym in KEY[horizon]:
    d = lv[lv['mô hình'] == m].sort_values('level')
    if d.empty or metric not in d:
        continue
    fig.add_trace(go.Scatter(x=d['level'].map(ui.LEVEL_SHORT), y=d[metric], mode='lines+markers', name=name,
                             line=dict(color=color, width=2.5 if color != t['muted'] else 1.6, dash=dash),
                             marker=dict(size=10, symbol=sym, color=color, line=dict(color=t['surface'], width=2)),
                             hovertemplate='%{x}: %{y:.3f}<extra>' + name + '</extra>'))
    rows.append(d[['level', metric]].assign(hệ_thống=name))
if metric.startswith('MASE') or metric.startswith('RMSSE'):
    fig.add_hline(y=1, line=dict(color=t['axis'], width=1))
ui.style(fig, height=400, xtitle='Cấp', ytitle=f'{metric} (thấp hơn là tốt hơn)', hover='x unified')
if metric == 'nMAE':
    fig.update_yaxes(tickformat='.0%', type='log')
ui.chart(fig, pd.concat(rows).pivot_table(index='level', columns='hệ_thống', values=metric).reset_index() if rows else None, name=f'he_thong_chinh_{horizon}_{window}',
         note='Ở L4 hệ thống cuối dùng lựa chọn theo từng hộ (sản phẩm B), giống D14g, nên hai đường trùng nhau tại L4. Baseline vẽ màu xám để làm nền.')

# ---------------------------------------------------------------- full leaderboard
st.subheader('Bảng xếp hạng đầy đủ')
tb = lv.pivot_table(index='mô hình', columns='level', values=metric).rename(columns=ui.LEVEL_SHORT).dropna(how='all')
tb['Trung bình các cấp'] = tb.mean(axis=1, skipna=False)
tb = tb.sort_values('Trung bình các cấp', na_position='last')
tb.index = [ui.config_label(m) for m in tb.index]
tb.index.name = 'cấu hình'
fmt = (lambda x: pct(x, 1)) if metric == 'nMAE' else (lambda x: vn(x, 4))
st.dataframe(tb.style.format(fmt, na_rep='—').highlight_min(axis=0, props=f'font-weight:700; background-color:{ui.rgba(t["series"][0], 0.18)}'),
             width='stretch', height=min(36 * (len(tb) + 1) + 4, 620))
st.caption('Ô tô đậm: tốt nhất của cột. "—": mô hình không chạy ở cấp đó (ví dụ mô hình local không chạy cho 4.367 hộ vì chi phí). '
           f'Hàng xếp theo trung bình các cấp có đủ số liệu. {len(tb)} cấu hình.')
ui.table_view(lv, name=f'eval_level_{horizon}_{window}_{bucket}', label='Toàn bộ chỉ số (mọi cột của eval_level)')

# ---------------------------------------------------------------- rolling error by level (small multiples)
if horizon == 'dayahead':
    st.subheader('Sai số trượt 7 ngày theo cấp')
    fam = {'Hệ thống cuối D18': ('FINAL', 'two_product', 'final'), 'D14g (xác nhận)': ('RB_SEL', 'base', 'd14g'), 'SN48': ('SN48', 'base', 'sn48')}
    parts = []
    for name, (m, r, key) in fam.items():
        d = lib.q("SELECT level, origin, sum(sae) AS sae, sum(say) AS say FROM eval_daily_level WHERE horizon_type = 'dayahead' "
                  "AND model = ? AND reconciler = ? GROUP BY level, origin ORDER BY origin", [m, r]).sort_values(['level', 'origin'])
        d['nMAE 7 ngày'] = (d.groupby('level')['sae'].transform(lambda s: s.rolling(7, min_periods=1).sum())
                            / d.groupby('level')['say'].transform(lambda s: s.rolling(7, min_periods=1).sum()))
        parts.append(d.assign(phương_án=name, key=key))
    d = pd.concat(parts)
    levels = sorted(d['level'].unique())
    sf = make_subplots(rows=1, cols=len(levels), shared_xaxes=True, subplot_titles=[ui.LEVEL_SHORT[int(x)] for x in levels], horizontal_spacing=0.035)
    for i, lvl in enumerate(levels, start=1):
        for name, (_, _, key) in fam.items():
            g = d[(d['level'] == lvl) & (d['phương_án'] == name)]
            sf.add_trace(go.Scatter(x=g['origin'], y=g['nMAE 7 ngày'], mode='lines', name=name, legendgroup=name, showlegend=i == 1,
                                    line=dict(color=ui.variant_color(key), width=1.8, dash='dash' if key == 'sn48' else 'solid'),
                                    hovertemplate='%{x|%d/%m}: %{y:.1%}<extra>' + name + '</extra>'), row=1, col=i)
        sf.add_vline(x=pd.Timestamp(L['eval_start']), line=dict(color=t['axis'], width=1), row=1, col=i)
    ui.style(sf, height=360, hover='closest', top=78)
    sf.update_layout(legend=dict(y=1.16))
    sf.update_yaxes(tickformat='.0%', matches=None)
    sf.update_xaxes(tickformat='%m/%y', nticks=4)
    ui.chart(sf, d[['level', 'origin', 'phương_án', 'nMAE 7 ngày']], name='sai_so_truot_theo_cap',
             note='Mỗi ô một cấp, trục tung riêng (tải các cấp chênh nhau hàng nghìn lần). Vạch dọc = đầu EVAL; bên trái là SEL. '
                  'Sai số tăng quanh Giáng sinh ở mọi cấp.')

# ---------------------------------------------------------------- what was selected, and flags
c5, c6 = st.columns([3, 2])
with c5:
    st.subheader('Mô hình được chọn ở mỗi cấp')
    sh = lib.q('SELECT * FROM selection_share WHERE horizon_type = ?', [horizon])
    if len(sh):
        models = sh.groupby('chosen_model')['share'].sum().sort_values(ascending=False).index.tolist()
        main = models[:4]
        sh['mô hình'] = sh['chosen_model'].where(sh['chosen_model'].isin(main), 'Khác')
        sh = sh.groupby(['level', 'mô hình'], as_index=False)['share'].sum()
        bf = go.Figure()
        for i, mname in enumerate(main + (['Khác'] if (sh['mô hình'] == 'Khác').any() else [])):
            g = sh[sh['mô hình'] == mname]
            bf.add_trace(go.Bar(y=g['level'].map(ui.LEVEL_SHORT), x=g['share'], name=ui.MODEL_NAMES.get(mname, mname), orientation='h',
                                marker=dict(color=t['muted'] if mname == 'Khác' else t['series'][i], line=dict(color=t['plane'], width=2)),
                                hovertemplate='%{y}: %{x:.1%}<extra>' + ui.MODEL_NAMES.get(mname, mname) + '</extra>'))
        bf.update_layout(barmode='stack', bargap=0.35)
        ui.style(bf, height=300, hover='closest')
        bf.update_xaxes(tickformat='.0%', range=[0, 1], showgrid=True)
        bf.update_yaxes(autorange='reversed', showgrid=False)
        ui.chart(bf, sh, name=f'ty_le_chon_{horizon}', note='Quy tắc chọn theo từng chuỗi trên SEL (D14). Ở cấp hộ, 97% chọn GBM toàn cục.')
with c6:
    st.subheader('Chuỗi bị gắn cờ xem lại')
    fl = lib.q("SELECT unique_id, level, chosen_model, flag_share FROM selection_public WHERE flag_review AND horizon_type = ? ORDER BY flag_share DESC", [horizon])
    if len(fl):
        fl['nút'] = fl['unique_id'].map(ui.node_label)
        st.dataframe(fl[['nút', 'level', 'chosen_model', 'flag_share']], hide_index=True, width='stretch',
                     column_config={'flag_share': st.column_config.ProgressColumn('tỷ lệ ngày bị cờ', format='percent', min_value=0, max_value=1),
                                    'level': st.column_config.NumberColumn('cấp'), 'chosen_model': 'mô hình được chọn'})
    else:
        st.success('Không có chuỗi công khai nào bị gắn cờ.', icon=':material/check_circle:')
    st.caption('Cờ R4 bật khi mô hình được chọn kém SN48 trong nhiều ngày gần đây. Cờ chỉ để báo, không tự đổi mô hình (D14d).')
