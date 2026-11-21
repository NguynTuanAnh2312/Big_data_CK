import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

import lib
import ui
from ui import pct, vn

L = lib.lineage()
ui.header('Theo phân cấp',
          lead='Đi từ toàn hệ thống xuống biểu giá, nhóm ACORN và lộ giả lập; so các phương án dự báo trên cùng một nút và kiểm tra '
               'các cấp con có cộng đúng bằng cấp cha hay không.')
ps = lib.public_series()
ALL = '(tất cả)'
c1, c2, c3, c4 = st.columns(4, vertical_alignment='bottom')
# start from the node chosen on another page (overview, heatmap, intervals), then write the choice back
start = st.session_state.get('node_shared', 'Total').split('/')[1:] + [None, None, None]


def idx(options, value):
    return options.index(value) if value in options else 0


tariffs = [ALL] + sorted(ps.loc[ps['level'] == 1, 'tariff'].dropna().unique())
tariff = c1.selectbox('Biểu giá (L1)', tariffs, index=idx(tariffs, start[0]), help='Std: giá cố định; ToU: giá theo thời điểm (dToU 2013).')
acorns = [ALL] + (sorted(ps.loc[(ps['level'] == 2) & (ps['tariff'] == tariff), 'acorn_grp'].dropna().unique()) if tariff != ALL else [])
acorn = c2.selectbox('Nhóm ACORN (L2)', acorns, index=idx(acorns, start[1]), disabled=tariff == ALL, help='Phân loại kinh tế – xã hội của khu dân cư.')
feeders = [ALL] + (ps.loc[(ps['level'] == 3) & (ps['tariff'] == tariff) & (ps['acorn_grp'] == acorn), 'unique_id'].tolist() if acorn != ALL else [])
feeder = c3.selectbox('Lộ giả lập (L3)', feeders, index=idx(feeders, f'Total/{tariff}/{acorn}/{start[2]}'), disabled=acorn == ALL,
                      format_func=lambda u: u if u == ALL else u.split('/')[-1])
origin = ui.origin_picker(c4)
uid = feeder if feeder != ALL else f'Total/{tariff}/{acorn}' if acorn != ALL else f'Total/{tariff}' if tariff != ALL else 'Total'
st.session_state['node_shared'] = uid
row = lib.node(uid)
o = pd.Timestamp(origin)

crumbs = ['Toàn hệ thống'] + uid.split('/')[1:]
st.markdown(' › '.join(f'**{c}**' if i == len(crumbs) - 1 else c for i, c in enumerate(crumbs))
            + f" · {ui.LEVEL_NAMES[int(row['level'])]} · {vn(row['n_households'], 0)} hộ · tải trung bình {vn(row['mean_load_scale'], 1)} kWh/nửa giờ")
if int(row['level']) == 3:
    st.caption('Lộ giả lập là nhóm hộ chia ngẫu nhiên có phân tầng trong ô biểu giá × ACORN, không phải lộ hạ áp thật.')

# ---------------------------------------------------------------- variants on this node
opts = list(L['variants'])
chosen = st.pills('Phương án so sánh', opts, default=[v for v in ('final', 'd14g', 'sn48') if v in opts], selection_mode='multi',
                  format_func=lambda v: ui.VARIANT_SHORT.get(v, v)) or ['final']
show_actual = st.toggle('Hiện số thực của ngày được dự báo', value=True)
t = ui.T()
fc = lib.forecast(uid, o, chosen)
act = lib.actuals(uid, o - pd.Timedelta(days=1), o + pd.Timedelta(days=1) if show_actual else o)
fig = go.Figure()
first = next((v for v in chosen if v != 'sn48'), None)
if first:
    b = fc[fc['variant'] == first]
    ui.add_band(fig, b['ds'], b['lo80'], b['hi80'], ui.rgba(ui.variant_color(first), 0.22), f'Khoảng 80% ({ui.VARIANT_SHORT[first]})')
for v in chosen:
    d = fc[fc['variant'] == v]
    fig.add_trace(go.Scatter(x=d['ds'], y=d['yhat'], mode='lines', name=ui.VARIANT_SHORT.get(v, v),
                             line=dict(color=ui.variant_color(v), width=2, dash='dash' if v == 'sn48' else 'solid'), hovertemplate='%{y:.2f} kWh'))
fig.add_trace(go.Scatter(x=act['ds'], y=act['y'], mode='lines', name='Thực tế', line=dict(color=t['ink'], width=1.6), hovertemplate='%{y:.2f} kWh'))
fig.add_vline(x=o, line=dict(color=t['axis'], width=1.5))
ui.style(fig, height=400, ytitle='kWh mỗi nửa giờ')
fig.update_xaxes(tickformat='%H:%M\n%d/%m')
wide = fc.pivot_table(index='ds', columns='variant', values='yhat').reset_index().merge(act, on='ds', how='left')
ui.chart(fig, wide, name=f"phuong_an_{uid.replace('/', '_')}_{o:%Y%m%d}", note=lib.origin_caption(o))

# ---------------------------------------------------------------- accuracy of this node over EVAL
st.subheader('Độ chính xác của nút này trên toàn EVAL (119 ngày)')
ev = lib.q('SELECT variant, sum(sae) AS sae, sum(say) AS say, sum(n) AS n FROM eval_daily_series WHERE unique_id = ? GROUP BY variant', [uid])
if len(ev):
    ev['nMAE'] = ev['sae'] / ev['say']
    ev['MASE48'] = ev['sae'] / ev['n'] / float(row['s48_mae'])
    ev['Phương án'] = ev['variant'].map(lambda v: ui.VARIANT_SHORT.get(v, v))
    ev = ev.sort_values('MASE48', ascending=False)
    af = go.Figure(go.Bar(y=ev['Phương án'], x=ev['MASE48'], orientation='h', marker=dict(color=[ui.variant_color(v) for v in ev['variant']], cornerradius=4),
                          text=[vn(x, 3) for x in ev['MASE48']], textposition='outside', cliponaxis=False,
                          customdata=ev['nMAE'], hovertemplate='%{y}: MASE48 %{x:.3f} · nMAE %{customdata:.1%}<extra></extra>'))
    af.add_vline(x=1, line=dict(color=t['axis'], width=1))
    ui.style(af, height=60 + 44 * len(ev), legend=False, xtitle='MASE48 (thấp hơn là tốt hơn)', hover='closest')
    af.update_xaxes(showgrid=True, range=[0, float(ev['MASE48'].max()) * 1.18])
    af.update_yaxes(showgrid=False)
    ui.chart(af, ev[['Phương án', 'MASE48', 'nMAE']], name=f"do_chinh_xac_{uid.replace('/', '_')}")

# ---------------------------------------------------------------- coherence of the children with this node
kids = lib.children(uid)
st.subheader('Kiểm tra cộng khớp với các nút con')
if len(kids):
    co = lib.q("""
        WITH p AS (SELECT variant, ds, yhat FROM agg_forecasts WHERE unique_id = ? AND origin = ?),
             c AS (SELECT variant, ds, sum(yhat) AS ysum FROM agg_forecasts WHERE origin = ? AND list_contains(?, unique_id) GROUP BY ALL)
        SELECT p.variant, max(abs(p.yhat - c.ysum)) AS max_abs, max(abs(p.yhat - c.ysum) / nullif(abs(p.yhat), 0)) AS max_rel,
               sum(p.yhat) AS parent, sum(c.ysum) AS child_sum
        FROM p JOIN c USING (variant, ds) GROUP BY p.variant ORDER BY p.variant""", [uid, o, o, kids['unique_id'].tolist()])
    co['Phương án'] = co['variant'].map(lambda v: ui.VARIANT_SHORT.get(v, v))
    co['ok'] = co['max_rel'] < 1e-4
    co['Lệch lớn nhất'] = [ui.pct(x, 2) if x >= 1e-4 else f'< 0,01% ({ui.sci(x)})' for x in co['max_rel']]
    co['Kết luận'] = np.where(co['ok'], '✓ khớp', '✗ lệch')
    cc = st.columns([5, 6])
    with cc[0]:
        st.dataframe(co[['Phương án', 'Lệch lớn nhất', 'Kết luận']], hide_index=True, width='stretch',
                     column_config={'Phương án': st.column_config.TextColumn(width='medium'), 'Kết luận': st.column_config.TextColumn(width='small')})
        good = ', '.join(co.loc[co['ok'], 'Phương án'])
        bad = ', '.join(co.loc[~co['ok'], 'Phương án'])
        st.caption(f'So nút cha với tổng {len(kids)} nút con tại từng nửa giờ của ngày {o:%d/%m/%Y}; sai lệch dưới 0,01% là do bản trích lưu số thực '
                   f'32 bit. Ở nút này cộng khớp: {good or "không có"}' + (f'; không cộng khớp: {bad}.' if bad else '.')
                   + ' Hệ thống cuối luôn cộng khớp nhờ MinT. D14g chọn mô hình riêng cho từng chuỗi, nên chỉ cộng khớp ở những nút mà cha và con '
                     'cùng được chọn "cộng từ hộ lên" (L0 và L1); ở L2–L3 thì không.')
    with cc[1]:
        v = 'final'
        kf = lib.q("SELECT unique_id, ds, yhat FROM agg_forecasts WHERE variant = ? AND origin = ? AND list_contains(?, unique_id) ORDER BY ds",
                   [v, o, kids['unique_id'].tolist()])
        pf = fc[fc['variant'] == 'final'] if 'final' in chosen else lib.forecast(uid, o, ['final'])
        sf = go.Figure()
        order = kids.sort_values('n_households', ascending=False)['unique_id'].tolist()
        top = order[:5]
        kf['nhóm'] = np.where(kf['unique_id'].isin(top), kf['unique_id'].str.split('/').str[-1], 'Các nút con khác')
        agg = kf.groupby(['nhóm', 'ds'], as_index=False)['yhat'].sum()
        names = [n.split('/')[-1] for n in top] + (['Các nút con khác'] if len(order) > 5 else [])
        for i, name in enumerate(names):
            d = agg[agg['nhóm'] == name]
            colr = t['muted'] if name == 'Các nút con khác' else t['series'][i]
            sf.add_trace(go.Scatter(x=d['ds'], y=d['yhat'], mode='lines', stackgroup='one', name=name, line=dict(width=0.5, color=t['surface']),
                                    fillcolor=ui.rgba(colr, 0.85), hovertemplate='%{y:.2f} kWh'))
        sf.add_trace(go.Scatter(x=pf['ds'], y=pf['yhat'], mode='lines', name='Nút cha (P50)', line=dict(color=t['ink'], width=2, dash='dot')))
        ui.style(sf, height=320, ytitle='kWh mỗi nửa giờ')
        sf.update_xaxes(tickformat='%H:%M')
        st.plotly_chart(sf, theme=None, config={'displaylogo': False})
        st.caption('Vùng xếp chồng = dự báo của từng nút con (hệ thống cuối); đường chấm = nút cha. Hai đường trùng nhau là cộng khớp.')
    ui.table_view(co[['Phương án', 'max_abs', 'max_rel', 'parent', 'child_sum']], name=f"cong_khop_{uid.replace('/', '_')}_{o:%Y%m%d}")
else:
    st.info('Nút con của một lộ là từng hộ (L4), không được công bố. Tính cộng khớp L3 → L4 được NB23 kiểm trên toàn bộ dữ liệu '
            f"(sai lệch lớn nhất {ui.sci(lib.fact('hier.coherence_max_abs'))} kWh ở dữ liệu thực).", icon=':material/lock:')

# ---------------------------------------------------------------- map of the feeders
tab1, tab2 = st.tabs(['Bản đồ sai số các lộ', 'ToU so với Std theo thời gian'])
with tab1:
    tm = lib.q("SELECT d.unique_id, d.tariff, d.acorn_grp, d.mean_load_scale, d.n_households, sum(e.sae) / sum(e.say) AS nmae "
               "FROM dim_public d JOIN eval_daily_series e USING (unique_id) WHERE d.level = 3 AND e.variant = 'final' GROUP BY ALL")
    if tariff != ALL:
        tm = tm[tm['tariff'] == tariff]
    if acorn != ALL:
        tm = tm[tm['acorn_grp'] == acorn]
    if len(tm):
        tm['lộ'] = tm['unique_id'].str.split('/').str[-1]
        # t['seq'] runs from the surface-like step to the high-contrast step in both modes: more error = more contrast
        fig = px.treemap(tm, path=[px.Constant('Toàn hệ thống'), 'tariff', 'acorn_grp', 'lộ'], values='mean_load_scale', color='nmae',
                         color_continuous_scale=t['seq'][2:], labels={'nmae': 'nMAE'}, custom_data=['n_households'])
        fig.update_traces(hovertemplate='%{label}<br>nMAE %{color:.1%}<br>tải TB %{value:.1f} kWh/nửa giờ<extra></extra>',
                          marker=dict(line=dict(color=t['plane'], width=2)), root_color=t['neutral'])
        ui.style(fig, height=460, legend=False, top=10)
        fig.update_coloraxes(colorbar=dict(tickformat='.0%', title='nMAE', len=0.8))
        ui.chart(fig, tm[['unique_id', 'n_households', 'mean_load_scale', 'nmae']], name='ban_do_loi_lo',
                 note='Diện tích = tải trung bình; màu = nMAE của hệ thống cuối trên EVAL (đậm hơn là sai nhiều hơn). Lộ nhỏ, tải thấp thường sai nhiều hơn.')
with tab2:
    tt = lib.q("SELECT unique_id, origin, sae, say FROM eval_daily_series WHERE variant = 'final' AND unique_id IN ('Total/Std', 'Total/ToU') ORDER BY origin")
    if len(tt):
        tt['Biểu giá'] = tt['unique_id'].str.split('/').str[-1]
        tt = tt.sort_values(['Biểu giá', 'origin'])
        tt['nMAE 7 ngày'] = (tt.groupby('Biểu giá')['sae'].transform(lambda s: s.rolling(7, min_periods=1).sum())
                             / tt.groupby('Biểu giá')['say'].transform(lambda s: s.rolling(7, min_periods=1).sum()))
        fig = go.Figure()
        for i, g in enumerate(['Std', 'ToU']):
            d = tt[tt['Biểu giá'] == g]
            fig.add_trace(go.Scatter(x=d['origin'], y=d['nMAE 7 ngày'], mode='lines', name=g, line=dict(color=t['series'][i], width=2)))
            ui.end_label(fig, d['origin'].iloc[-1], d['nMAE 7 ngày'].iloc[-1], g, t['series'][i])
        ui.style(fig, height=340, ytitle='nMAE trượt 7 ngày')
        fig.update_yaxes(tickformat='.0%')
        fig.update_xaxes(tickformat='%d/%m/%y')
        ui.chart(fig, tt[['origin', 'Biểu giá', 'nMAE 7 ngày']], name='tou_std',
                 note='Ngày sự kiện giá dToU 2013 chưa được đánh dấu: dữ liệu không có bảng sự kiện sạch (D11e).')
