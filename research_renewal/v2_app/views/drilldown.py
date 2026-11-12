import pandas as pd
import plotly.express as px
import streamlit as st

from lib import (default_origin, eval_origins, forecast_figure, lineage, origin_caption, public_series, q, variant_label)

L = lineage()
st.title('Drill-down theo phân cấp')
ps = public_series()
ALL = '(tất cả)'
c1, c2, c3 = st.columns(3)
tariffs = sorted(ps.loc[ps['level'] == 1, 'tariff'].dropna().unique())
tariff = c1.selectbox('Tariff', [ALL] + tariffs)
acorns = sorted(ps.loc[(ps['level'] == 2) & (ps['tariff'] == tariff), 'acorn_grp'].dropna().unique()) if tariff != ALL else []
acorn = c2.selectbox('Nhóm ACORN', [ALL] + acorns, disabled=tariff == ALL)
feeders = (ps.loc[(ps['level'] == 3) & (ps['tariff'] == tariff) & (ps['acorn_grp'] == acorn), 'unique_id'].tolist()
           if acorn != ALL else [])
feeder = c3.selectbox('Pseudo-feeder (proxy)', [ALL] + feeders, disabled=acorn == ALL,
                      format_func=lambda u: u if u == ALL else u.split('/')[-1])
node = (feeder if feeder != ALL else f'Total/{tariff}/{acorn}' if acorn != ALL else f'Total/{tariff}' if tariff != ALL else 'Total')
row = ps[ps['unique_id'] == node].iloc[0]
st.markdown(f"**Nút:** `{node}` · cấp L{int(row['level'])} · {int(row['n_households'])} hộ"
            + (' · *pseudo-feeder là nhóm phân tầng ngẫu nhiên, không phải feeder LV thật*' if row['level'] == 3 else ''))

origins = eval_origins()
d0 = default_origin()
c4, c5, c6 = st.columns([2, 3, 1])
origin = c4.selectbox('Ngày origin', origins, index=origins.index(d0) if d0 in origins else 0, format_func=lambda o: f'{o:%d/%m/%Y}')
opts = list(L['variants'])
chosen = c5.multiselect('Phương án', opts, default=[v for v in ('final', 'd14g') if v in opts], format_func=variant_label)
evaluation = c6.toggle('Hiện số thực', value=True)
st.plotly_chart(forecast_figure(node, origin, chosen or ['final'], evaluation), width='stretch')
st.caption(origin_caption(origin))

ev = q('SELECT variant, sum(sae) AS sae, sum(say) AS say, sum(n) AS n FROM eval_daily_series WHERE unique_id = ? GROUP BY variant', [node])
if len(ev):
    ev['nMAE'] = ev['sae'] / ev['say']
    ev['MASE48'] = ev['sae'] / ev['n'] / float(row['s48_mae'])
    ev['Phương án'] = ev['variant'].map(variant_label)
    st.subheader('Độ chính xác của nút trên EVAL (119 origin)')
    st.dataframe(ev[['Phương án', 'nMAE', 'MASE48']].sort_values('MASE48'), hide_index=True,
                 column_config={'nMAE': st.column_config.NumberColumn(format='percent'), 'MASE48': st.column_config.NumberColumn(format='%.3f')})

tab1, tab2 = st.tabs(['Treemap pseudo-feeder', 'ToU so với Std'])
with tab1:
    tm = q("SELECT d.unique_id, d.tariff, d.acorn_grp, d.feeder_id, d.mean_load_scale, sum(e.sae) / sum(e.say) AS nmae "
           "FROM dim_public d JOIN eval_daily_series e USING (unique_id) WHERE d.level = 3 AND e.variant = 'final' "
           "GROUP BY ALL")
    if tariff != ALL:
        tm = tm[tm['tariff'] == tariff]
    if acorn != ALL:
        tm = tm[tm['acorn_grp'] == acorn]
    if len(tm):
        tm['feeder'] = tm['unique_id'].str.split('/').str[-1]
        fig = px.treemap(tm, path=['tariff', 'acorn_grp', 'feeder'], values='mean_load_scale', color='nmae',
                         color_continuous_scale='Blues', labels={'nmae': 'nMAE'})
        fig.update_layout(height=430, margin=dict(l=0, r=0, t=10, b=0))
        st.plotly_chart(fig, width='stretch')
        st.caption('Diện tích = tải trung bình; màu = nMAE của hệ thống cuối trên EVAL.')
with tab2:
    tt = q("SELECT unique_id, origin, sae / nullif(say, 0) AS nmae FROM eval_daily_series WHERE variant = 'final' "
           "AND unique_id IN ('Total/Std', 'Total/ToU') ORDER BY origin")
    if len(tt):
        tt['Tariff'] = tt['unique_id'].str.split('/').str[-1]
        tt['nMAE 7 ngày'] = tt.groupby('Tariff')['nmae'].transform(lambda s: s.rolling(7, min_periods=1).mean())
        fig = px.line(tt, x='origin', y='nMAE 7 ngày', color='Tariff', color_discrete_sequence=['#2a78d6', '#d4a017'])
        fig.update_layout(height=360, margin=dict(l=10, r=10, t=10, b=10), yaxis_tickformat='.0%')
        st.plotly_chart(fig, width='stretch')
        st.caption('Ngày sự kiện giá dToU 2013 chưa được đánh dấu: dữ liệu không có bảng sự kiện sạch (D11e).')
