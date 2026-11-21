import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

import lib
import ui
from ui import pct, vn

L = lib.lineage()
METRIC = {'MASE48': 'MASE', 'nMAE': 'nMAE', 'RMSSE48': 'RMSSE', 'MASE48_median': 'MASE (trung vị)'}
ui.header('Độ chính xác theo cấp',
          lead='So mọi mô hình trên cùng một thước đo ở từng cấp. **MASE < 1** nghĩa là sai số nhỏ hơn sai số của cách "lặp lại hôm qua" '
               'trong mùa hè 2013 (thang đo cố định của từng chuỗi). Mô hình chỉ được chọn dựa trên **giai đoạn chọn mô hình**; '
               '**giai đoạn đánh giá** chỉ để báo cáo.')
c1, c2, c3, c4 = st.columns(4, vertical_alignment='bottom')
horizon = c1.segmented_control('Bài toán', ['dayahead', 'intraday'], default='dayahead', format_func=ui.HORIZON.get,
                               help='Ngày tới: dự báo lúc 00:00 cho 48 nửa giờ. Trong ngày: dự báo vài nửa giờ tới, cập nhật liên tục.') or 'dayahead'
window = c2.segmented_control('Giai đoạn', ['EVAL', 'SEL'], default='EVAL', format_func={'EVAL': 'Đánh giá', 'SEL': 'Chọn mô hình'}.get,
                              help=f'Chọn mô hình: {ui.SEL_SPAN}. Đánh giá: {ui.EVAL_SPAN}.') or 'EVAL'
metric = c3.selectbox('Chỉ số', list(METRIC), format_func=METRIC.get,
                      help='MASE: sai số chia cho sai số của "lặp lại hôm qua" mùa hè 2013. nMAE: tổng |sai số| / tổng tải. '
                           'RMSSE: như MASE nhưng phạt nặng sai số lớn.')
buckets = lib.q('SELECT DISTINCT h_bucket FROM eval_level WHERE horizon_type = ? ORDER BY h_bucket', [horizon])['h_bucket'].tolist()
bucket = c4.selectbox('Bước dự báo', buckets, index=buckets.index('all') if 'all' in buckets else 0,
                      format_func=lambda b: 'tất cả' if b == 'all' else (f"nửa giờ {b.replace('-', '–')}" if '-' in b else f'{b} bước tới'))
lv = lib.q('SELECT * FROM eval_level WHERE horizon_type = ? AND "window" = ? AND h_bucket = ?', [horizon, window, bucket])
lv['code'] = lv['model'].where(lv['reconciler'] == 'base', lv['model'] + '/' + lv['reconciler'])
t = ui.T()
mname = METRIC[metric]

# entity -> (label, colour, dash, symbol); baselines are context (muted), the systems carry the categorical slots
KEY = {'dayahead': [('FINAL/two_product', 'Mô hình đề xuất (khám phá)', t['series'][0], 'solid', 'circle'),
                    ('RB_SEL', 'Chọn mô hình theo chuỗi (kiểm định)', t['series'][1], 'solid', 'diamond'),
                    ('RB_GBM', 'GBM chưa điều hòa', t['series'][2], 'solid', 'square'),
                    ('SN48', 'Lặp lại hôm qua', t['muted'], 'dash', 'circle-open'),
                    ('SWA7', 'Trung bình cùng giờ 7 ngày', t['muted'], 'dot', 'square-open'),
                    ('AutoETS_ZZA', 'AutoETS (riêng từng chuỗi)', t['muted'], 'dashdot', 'diamond-open')],
       'intraday': [('SEL_ID', 'Chọn mô hình theo chuỗi', t['series'][0], 'solid', 'circle'),
                    ('GBM_ID_agg', 'GBM trong ngày (cấp tổng hợp)', t['series'][2], 'solid', 'square'),
                    ('V1_gate', 'Bộ phối hợp giai đoạn 1 (chỉ cấp hộ)', t['series'][1], 'solid', 'diamond'),
                    ('Persistence', 'Giữ giá trị vừa đo', t['muted'], 'dash', 'circle-open'),
                    ('SN48', 'Lặp lại hôm qua', t['muted'], 'dot', 'square-open')]}
st.subheader('Các hệ thống chính')
fig = go.Figure()
rows = []
for m, name, color, dash, sym in KEY[horizon]:
    d = lv[lv['code'] == m].sort_values('level')
    if d.empty or metric not in d:
        continue
    fig.add_trace(go.Scatter(x=d['level'].map(ui.LEVEL_NAMES), y=d[metric], mode='lines+markers', name=name,
                             line=dict(color=color, width=2.5 if color != t['muted'] else 1.6, dash=dash),
                             marker=dict(size=10, symbol=sym, color=color, line=dict(color=t['surface'], width=2)),
                             hovertemplate='%{x}: %{y:.3f}<extra>' + name + '</extra>'))
    rows.append(d[['level', metric]].assign(phương_án=name))
if metric.startswith('MASE') or metric.startswith('RMSSE'):
    fig.add_hline(y=1, line=dict(color=t['axis'], width=1))
ui.style(fig, height=400, xtitle='Cấp', ytitle=f'{mname} (thấp hơn là tốt hơn)', hover='x unified')
if metric == 'nMAE':
    fig.update_yaxes(tickformat='.0%', type='log')
tab = (pd.concat(rows).assign(level=lambda x: x['level'].map(ui.LEVEL_NAMES))
       .pivot_table(index='level', columns='phương_án', values=metric, sort=False).reset_index().rename(columns={'level': 'cấp'}) if rows else None)
ui.chart(fig, tab, name=f'he_thong_chinh_{horizon}_{window}',
         note='Ở cấp hộ, mô hình đề xuất dùng mô hình được chọn cho từng hộ, giống phương án chọn theo chuỗi, nên hai đường trùng nhau ở cấp hộ. '
              'Các mô hình đối chứng vẽ màu xám để làm nền.' if horizon == 'dayahead' else 'Các mô hình đối chứng vẽ màu xám để làm nền.')

# ---------------------------------------------------------------- full leaderboard
st.subheader('Bảng xếp hạng đầy đủ')
tb = lv.pivot_table(index='code', columns='level', values=metric).rename(columns=ui.LEVEL_NAMES).dropna(how='all')
# the per-series selection appears twice in the evaluation (as a model and as the reconciliation input): show it once
for dup, keep in (('SEL_DA', 'RB_SEL'),):
    if dup in tb.index and keep in tb.index and tb.loc[dup].round(10).equals(tb.loc[keep].round(10)):
        tb = tb.drop(index=dup)
tb['Trung bình các cấp'] = tb.mean(axis=1, skipna=False)
tb = tb.sort_values('Trung bình các cấp', na_position='last')
tb.index = [ui.config_label(m) for m in tb.index]
tb.index.name = 'cấu hình'
fmt = (lambda x: pct(x, 1)) if metric == 'nMAE' else (lambda x: vn(x, 4))
st.dataframe(tb.style.format(fmt, na_rep='—').highlight_min(axis=0, props=f'font-weight:700; background-color:{ui.rgba(t["series"][0], 0.18)}'),
             width='stretch', height=min(36 * (len(tb) + 1) + 4, 620))
st.caption('Ô tô đậm: tốt nhất của cột. "—": mô hình không chạy ở cấp đó (ví dụ mô hình riêng từng chuỗi không chạy cho 4.367 hộ vì chi phí). '
           f'Hàng xếp theo trung bình các cấp có đủ số liệu. {len(tb)} cấu hình. "+ MinT-…": dự báo GBM sau khi điều hòa bằng một biến thể MinT.')
ui.table_view(lv.drop(columns=['code']), name=f'chi_so_{horizon}_{window}_{bucket}', label='Toàn bộ chỉ số')

# ---------------------------------------------------------------- rolling error by level (small multiples)
if horizon == 'dayahead':
    st.subheader('Sai số trung bình 7 ngày theo cấp')
    fam = {'Mô hình đề xuất': ('FINAL', 'two_product', 'final'), 'Chọn mô hình theo chuỗi': ('RB_SEL', 'base', 'd14g'),
           'Lặp lại hôm qua': ('SN48', 'base', 'sn48')}
    parts = []
    for name, (m, r, key) in fam.items():
        d = lib.q("SELECT level, origin, sum(sae) AS sae, sum(say) AS say FROM eval_daily_level WHERE horizon_type = 'dayahead' "
                  "AND model = ? AND reconciler = ? GROUP BY level, origin ORDER BY origin", [m, r]).sort_values(['level', 'origin'])
        d['nMAE 7 ngày'] = (d.groupby('level')['sae'].transform(lambda s: s.rolling(7, min_periods=1).sum())
                            / d.groupby('level')['say'].transform(lambda s: s.rolling(7, min_periods=1).sum()))
        parts.append(d.assign(**{'phương án': name}, key=key))
    d = pd.concat(parts)
    levels = sorted(d['level'].unique())
    sf = make_subplots(rows=1, cols=len(levels), shared_xaxes=True, subplot_titles=[ui.LEVEL_NAMES[int(x)] for x in levels], horizontal_spacing=0.035)
    for i, lvl in enumerate(levels, start=1):
        for name, (_, _, key) in fam.items():
            g = d[(d['level'] == lvl) & (d['phương án'] == name)]
            sf.add_trace(go.Scatter(x=g['origin'], y=g['nMAE 7 ngày'], mode='lines', name=name, legendgroup=name, showlegend=i == 1,
                                    line=dict(color=ui.variant_color(key), width=1.8, dash='dash' if key == 'sn48' else 'solid'),
                                    hovertemplate='%{x|%d/%m}: %{y:.1%}<extra>' + name + '</extra>'), row=1, col=i)
        sf.add_vline(x=pd.Timestamp(L['eval_start']), line=dict(color=t['axis'], width=1), row=1, col=i)
    ui.style(sf, height=360, hover='closest', top=78)
    sf.update_layout(legend=dict(y=1.16))
    sf.update_yaxes(tickformat='.0%', matches=None)
    sf.update_xaxes(tickformat='%m/%y', nticks=4)
    ui.chart(sf, d[['level', 'origin', 'phương án', 'nMAE 7 ngày']], name='sai_so_7_ngay_theo_cap',
             note='Sai số nMAE trung bình 7 ngày. Mỗi ô một cấp, trục tung riêng (tải các cấp chênh nhau hàng nghìn lần). Vạch dọc = đầu giai đoạn '
                  'đánh giá; bên trái là giai đoạn chọn mô hình. Sai số tăng quanh Giáng sinh ở mọi cấp.')

# ---------------------------------------------------------------- what was selected, and flags
c5, c6 = st.columns([3, 2])
with c5:
    st.subheader('Mô hình được chọn ở mỗi cấp')
    sh = lib.q('SELECT * FROM selection_share WHERE horizon_type = ?', [horizon])
    if len(sh):
        top4 = sh[sh['level'] == sh['level'].max()].sort_values('share').iloc[-1]
        models = sh.groupby('chosen_model')['share'].sum().sort_values(ascending=False).index.tolist()
        main = models[:4]
        sh['mô hình'] = sh['chosen_model'].where(sh['chosen_model'].isin(main), 'Khác')
        sh = sh.groupby(['level', 'mô hình'], as_index=False)['share'].sum()
        bf = go.Figure()
        for i, mname_ in enumerate(main + (['Khác'] if (sh['mô hình'] == 'Khác').any() else [])):
            g = sh[sh['mô hình'] == mname_]
            label = ui.MODEL_NAMES.get(mname_, mname_)
            bf.add_trace(go.Bar(y=g['level'].map(ui.LEVEL_NAMES), x=g['share'], name=label, orientation='h',
                                marker=dict(color=t['muted'] if mname_ == 'Khác' else t['series'][i], line=dict(color=t['plane'], width=2)),
                                hovertemplate='%{y}: %{x:.1%}<extra>' + label + '</extra>'))
        bf.update_layout(barmode='stack', bargap=0.35)
        ui.style(bf, height=300, hover='closest')
        bf.update_xaxes(tickformat='.0%', range=[0, 1], showgrid=True)
        bf.update_yaxes(autorange='reversed', showgrid=False)
        ui.chart(bf, sh.assign(**{'mô hình': sh['mô hình'].map(lambda m: ui.MODEL_NAMES.get(m, m))}), name=f'ty_le_chon_{horizon}',
                 note=f"Mỗi chuỗi tự chọn mô hình tốt nhất trong giai đoạn chọn mô hình. Ở cấp {ui.LEVEL_NAMES[int(top4['level'])].lower()}, "
                      f"{pct(top4['share'], 0)} chọn {ui.MODEL_NAMES.get(top4['chosen_model'], top4['chosen_model'])}.")
with c6:
    st.subheader('Chuỗi bị gắn cờ xem lại')
    fl = lib.q("SELECT unique_id, level, chosen_model, flag_share FROM selection_public WHERE flag_review AND horizon_type = ? ORDER BY flag_share DESC", [horizon])
    if len(fl):
        fl['nhóm'] = fl['unique_id'].map(ui.node_label)
        fl['cấp'] = fl['level'].map(ui.LEVEL_NAMES)
        fl['mô hình được chọn'] = fl['chosen_model'].map(lambda m: ui.MODEL_NAMES.get(m, m))
        fl = fl.rename(columns={'flag_share': 'tỷ lệ ngày bị cờ'})
        st.dataframe(fl[['nhóm', 'cấp', 'mô hình được chọn', 'tỷ lệ ngày bị cờ']], hide_index=True, width='stretch',
                     column_config={'tỷ lệ ngày bị cờ': st.column_config.ProgressColumn(format='percent', min_value=0, max_value=1)})
    else:
        st.success('Không có nhóm công khai nào bị gắn cờ.', icon=':material/check_circle:')
    st.caption('Cờ bật khi mô hình được chọn kém cách lặp lại hôm qua trong nhiều ngày gần đây. Cờ chỉ để báo cho người vận hành, '
               'không tự đổi mô hình.')
