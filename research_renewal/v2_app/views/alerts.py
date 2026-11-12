import pandas as pd
import streamlit as st

from lib import default_origin, eval_origins, origin_caption, q

# D17d (amended): a feeder is flagged when the forecast P90 of tomorrow's peak half hour exceeds the q-quantile of its
# DAILY PEAKS over the 28 days before the origin. The first rule compared against the quantile of all half hours and
# flagged ~98% of feeder-days (the evening peak is above that quantile almost every day), so it carried no information.
PEAKS = """
WITH dp AS (SELECT unique_id, CAST(ds - INTERVAL 30 MINUTE AS DATE) AS d, max(y) AS peak FROM agg_actuals WHERE level = 3 GROUP BY ALL)
"""

st.title('Cảnh báo đỉnh theo pseudo-feeder')
st.write('Một feeder bị cảnh báo khi **P90 của nửa giờ cao nhất** trong ngày được dự báo vượt **ngưỡng lịch sử**: quantile của '
         '**28 đỉnh ngày** gần nhất của chính feeder đó. Nói cách khác, ngày mai có khả năng là một trong những ngày đỉnh cao nhất '
         'của bốn tuần qua.')
origins = eval_origins()
d0 = default_origin()
c1, c2, c3 = st.columns(3)
origin = c1.selectbox('Ngày origin', origins, index=origins.index(d0) if d0 in origins else 0, format_func=lambda o: f'{o:%d/%m/%Y}')
qt = c2.slider('Quantile ngưỡng', 0.80, 0.99, 0.95, 0.01)
evaluation = c3.toggle('Đối chiếu số thực', value=False, help='Cột "Đỉnh thực tế vượt ngưỡng" chỉ có ý nghĩa sau khi ngày đã qua.')
o = pd.Timestamp(origin)
al = q(PEAKS + """,
     thr AS (SELECT unique_id, quantile_cont(peak, ?) AS thr FROM dp WHERE d >= CAST(? AS DATE) AND d < CAST(? AS DATE) GROUP BY unique_id),
     f AS (SELECT unique_id, ds, yhat, hi80 FROM agg_forecasts WHERE variant = 'final' AND level = 3 AND origin = ?),
     a AS (SELECT unique_id, peak AS y_peak FROM dp WHERE d = CAST(? AS DATE))
SELECT f.unique_id, arg_max(f.ds, f.hi80) AS peak_ds, max(f.hi80) AS p90, arg_max(f.yhat, f.hi80) AS p50, thr.thr,
       max(f.hi80) - thr.thr AS margin, a.y_peak
FROM f JOIN thr USING (unique_id) LEFT JOIN a USING (unique_id)
GROUP BY f.unique_id, thr.thr, a.y_peak HAVING max(f.hi80) > thr.thr ORDER BY margin DESC
""", [qt, o - pd.Timedelta(days=28), o, o, o])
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
st.caption(origin_caption(origin) + ' P90 = cận trên khoảng 80% của hệ thống cuối (quantile sai số trượt 28 ngày, D18).')

with st.expander('Quy tắc này đáng tin đến đâu? (toàn bộ EVAL, ngưỡng đang chọn)'):
    ev = q(PEAKS + """,
         o AS (SELECT DISTINCT origin FROM agg_forecasts WHERE variant = 'final'),
         thr AS (SELECT o.origin, dp.unique_id, quantile_cont(dp.peak, ?) AS thr FROM o JOIN dp
                 ON dp.d >= CAST(o.origin - INTERVAL 28 DAY AS DATE) AND dp.d < CAST(o.origin AS DATE) GROUP BY ALL),
         fp AS (SELECT unique_id, origin, max(hi80) AS p90 FROM agg_forecasts WHERE variant = 'final' AND level = 3 GROUP BY ALL),
         j AS (SELECT fp.p90 > thr.thr AS flag, dp.peak > thr.thr AS event FROM fp JOIN thr USING (origin, unique_id)
               JOIN dp ON dp.unique_id = fp.unique_id AND dp.d = CAST(fp.origin AS DATE))
    SELECT count(*) AS n, avg(flag::INT) AS flag_rate, avg(event::INT) AS event_rate,
           sum((flag AND event)::INT) / nullif(sum(flag::INT), 0) AS precision,
           sum((flag AND event)::INT) / nullif(sum(event::INT), 0) AS recall FROM j
    """, [qt])
    if len(ev) and ev['n'].iloc[0]:
        r = ev.iloc[0]
        k1, k2, k3, k4 = st.columns(4)
        k1.metric('Tỷ lệ feeder-ngày bị cảnh báo', f"{r['flag_rate']:.1%}")
        k2.metric('Tỷ lệ ngày đỉnh thật vượt ngưỡng', f"{r['event_rate']:.1%}")
        k3.metric('Precision', f"{r['precision']:.2f}", help='Trong các cảnh báo, bao nhiêu phần ngày đó đỉnh thật vượt ngưỡng.')
        k4.metric('Recall', f"{r['recall']:.2f}", help='Trong các ngày đỉnh thật vượt ngưỡng, bao nhiêu phần đã được cảnh báo.')
        st.caption(f"{int(r['n']):,} cặp feeder × ngày trên EVAL. Precision cao hơn tỷ lệ nền (cột 2) nghĩa là cảnh báo mang thông tin; "
                   "quy tắc chỉ dùng dữ liệu đã biết lúc phát hành.".replace(',', '.'))
