import pandas as pd
import streamlit as st

from lib import default_origin, eval_origins, origin_caption, q

st.title('Cảnh báo đỉnh theo pseudo-feeder')
st.write('Một feeder bị cảnh báo khi **P90** của hệ thống cuối ở bất kỳ nửa giờ nào của ngày được dự báo vượt **ngưỡng lịch sử** '
         '(quantile của tải 28 ngày trước origin) của chính feeder đó.')
origins = eval_origins()
d0 = default_origin()
c1, c2, c3 = st.columns(3)
origin = c1.selectbox('Ngày origin', origins, index=origins.index(d0) if d0 in origins else 0, format_func=lambda o: f'{o:%d/%m/%Y}')
qt = c2.slider('Quantile ngưỡng', 0.80, 0.99, 0.95, 0.01)
evaluation = c3.toggle('Đối chiếu số thực', value=False, help='Cột "Đỉnh thực tế vượt ngưỡng" chỉ có ý nghĩa sau khi ngày đã qua.')
o = pd.Timestamp(origin)
al = q("""
WITH thr AS (SELECT unique_id, quantile_cont(y, ?) AS thr FROM agg_actuals
             WHERE level = 3 AND ds > ? AND ds <= ? GROUP BY unique_id),
     f AS (SELECT unique_id, ds, yhat, hi80 FROM agg_forecasts WHERE variant = 'final' AND level = 3 AND origin = ?),
     a AS (SELECT unique_id, max(y) AS y_peak FROM agg_actuals WHERE level = 3 AND ds > ? AND ds <= ? GROUP BY unique_id)
SELECT f.unique_id, arg_max(f.ds, f.hi80) AS peak_ds, max(f.hi80) AS p90, arg_max(f.yhat, f.hi80) AS p50, thr.thr,
       max(f.hi80) - thr.thr AS margin, a.y_peak
FROM f JOIN thr USING (unique_id) LEFT JOIN a USING (unique_id)
GROUP BY f.unique_id, thr.thr, a.y_peak HAVING max(f.hi80) > thr.thr ORDER BY margin DESC
""", [qt, o - pd.Timedelta(days=28), o, o, o, o + pd.Timedelta(days=1)])
n_l3 = int(q('SELECT count(*) AS n FROM dim_public WHERE level = 3')['n'].iloc[0])
st.metric('Feeder bị cảnh báo', f'{len(al)} / {n_l3}')
if len(al):
    al['feeder'] = al['unique_id'].str.split('/', n=1).str[1]
    al['giờ đỉnh (UTC)'] = pd.to_datetime(al['peak_ds']).dt.strftime('%H:%M')
    al['biên vượt (%)'] = al['margin'] / al['thr']
    cols = ['feeder', 'giờ đỉnh (UTC)', 'p50', 'p90', 'thr', 'biên vượt (%)']
    if evaluation:
        al['Đỉnh thực tế vượt ngưỡng'] = al['y_peak'] > al['thr']
        cols.append('Đỉnh thực tế vượt ngưỡng')
    st.dataframe(al[cols], hide_index=True, width='stretch', column_config={
        'p50': st.column_config.NumberColumn('P50 tại đỉnh (kWh)', format='%.1f'),
        'p90': st.column_config.NumberColumn('P90 đỉnh (kWh)', format='%.1f'),
        'thr': st.column_config.NumberColumn('Ngưỡng (kWh)', format='%.1f'),
        'biên vượt (%)': st.column_config.ProgressColumn(format='percent', min_value=0.0, max_value=max(0.01, float(al['biên vượt (%)'].max())))})
    st.page_link('views/drilldown.py', label='Mở Drill-down để xem chi tiết một feeder', icon='🔎')
st.caption(origin_caption(origin) + ' P90 = cận trên khoảng 80% (khoảng thực nghiệm từ SEL, D14h).')
