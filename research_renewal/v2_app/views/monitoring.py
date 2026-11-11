import pandas as pd
import plotly.express as px
import streamlit as st

from lib import LEVEL_NAMES, lineage, q

L = lineage()
st.title('Giám sát mô hình')
c1, c2, c3 = st.columns(3)
horizon = c1.radio('Horizon', ['dayahead', 'intraday'], horizontal=True, format_func={'dayahead': 'Day-ahead', 'intraday': 'Intraday'}.get)
window = c2.radio('Cửa sổ', ['EVAL', 'SEL'], horizontal=True)
buckets = q('SELECT DISTINCT h_bucket FROM eval_level WHERE horizon_type = ? ORDER BY h_bucket', [horizon])['h_bucket'].tolist()
bucket = c3.selectbox('h-bucket', buckets, index=buckets.index('all') if 'all' in buckets else 0)

st.subheader('Bảng xếp hạng cấp × mô hình')
lv = q('SELECT * FROM eval_level WHERE horizon_type = ? AND "window" = ? AND h_bucket = ?', [horizon, window, bucket])
metric = st.radio('Chỉ số', ['MASE48', 'nMAE', 'RMSSE48', 'Coverage80', 'Coverage95'], horizontal=True)
if len(lv) and metric in lv:
    lv['mô hình'] = lv['model'].where(lv['reconciler'] == 'base', lv['model'] + '/' + lv['reconciler'])
    t = lv.pivot_table(index='mô hình', columns='level', values=metric).rename(columns=LEVEL_NAMES)
    t = t.dropna(how='all')
    if metric.startswith('Coverage'):
        target = 0.80 if metric == 'Coverage80' else 0.95
        styled = t.style.format('{:.3f}', na_rep='—').highlight_min(axis=0, color='#dbe9fb',
                                                                    subset=t.columns).set_caption(f'danh định {target:.2f}')
    else:
        styled = t.style.format('{:.4f}', na_rep='—').highlight_min(axis=0, color='#dbe9fb')
    st.dataframe(styled, width='stretch', height=min(38 * (len(t) + 1), 640))
    st.caption('Ô tô đậm = thấp nhất của cấp (với coverage: chỉ để tham khảo, cần so với danh định). '
               'L4 là chỉ số gộp trên mọi hộ; không có chuỗi hộ nào được công bố.')

st.subheader('nMAE trượt 7 ngày theo cấp (day-ahead)')
fam = {'Hệ thống cuối': (L['variants']['final']['model'], L['variants']['final']['reconciler']),
       'MinT-shrink (RB_GBM)': (L['variants']['mint']['model'], L['variants']['mint']['reconciler']), 'SN48': ('SN48', 'base')}
pick = st.multiselect('Phương án', list(fam), default=['Hệ thống cuối', 'SN48'])
parts = []
for name in pick:
    m, r = fam[name]
    d = q("SELECT level, origin, sum(sae) AS sae, sum(say) AS say FROM eval_daily_level WHERE horizon_type = 'dayahead' "
          "AND model = ? AND reconciler = ? GROUP BY level, origin ORDER BY origin", [m, r])
    d = d.sort_values(['level', 'origin'])
    d['nMAE 7 ngày'] = (d.groupby('level')['sae'].transform(lambda s: s.rolling(7, min_periods=1).sum())
                        / d.groupby('level')['say'].transform(lambda s: s.rolling(7, min_periods=1).sum()))
    parts.append(d.assign(phương_án=name))
if parts:
    d = pd.concat(parts)
    d['cấp'] = d['level'].map(LEVEL_NAMES)
    fig = px.line(d, x='origin', y='nMAE 7 ngày', color='cấp', line_dash='phương_án', log_y=True)
    fig.add_vline(x=pd.Timestamp(L['eval_start']), line=dict(color='#59636e', dash='dash'))
    fig.update_layout(height=420, margin=dict(l=10, r=10, t=10, b=10), yaxis_tickformat='.0%')
    st.plotly_chart(fig, width='stretch')
    st.caption('Vạch đứt = đầu EVAL. Bên trái là SEL (dùng để chọn mô hình).')

c4, c5 = st.columns(2)
with c4:
    st.subheader('Tỷ lệ mô hình được chọn')
    sh = q('SELECT * FROM selection_share WHERE horizon_type = ?', [horizon])
    if len(sh):
        sh['cấp'] = sh['level'].map(LEVEL_NAMES)
        fig = px.bar(sh, y='cấp', x='share', color='chosen_model', orientation='h')
        fig.update_layout(height=320, margin=dict(l=10, r=10, t=10, b=10), xaxis_tickformat='.0%', legend_title_text='')
        st.plotly_chart(fig, width='stretch')
with c5:
    st.subheader('Chuỗi công khai bị gắn cờ review (R4)')
    fl = q("SELECT unique_id, level, chosen_model, flag_share FROM selection_public WHERE flag_review AND horizon_type = ? "
           "ORDER BY flag_share DESC", [horizon])
    st.dataframe(fl, hide_index=True, width='stretch', column_config={'flag_share': st.column_config.NumberColumn('tỷ lệ ngày bị cờ', format='percent')})
    st.caption('Cờ chỉ để báo, không đổi mô hình (D14d).')

st.subheader('Kiểm định đăng ký trước')
st.dataframe(q('SELECT * FROM tests'), hide_index=True, width='stretch')
