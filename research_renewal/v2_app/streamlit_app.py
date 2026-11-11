"""V2 forecast factory dashboard (Streamlit). Reads only serve/*.parquet: L0-L3 series with at least 5 households."""
import streamlit as st

st.set_page_config(page_title='Nhà máy dự báo điện V2', page_icon='⚡', layout='wide')

from lib import PrivacyError, db  # noqa: E402

try:
    db()
except PrivacyError as error:
    st.error(f'Bản trích vi phạm quy tắc riêng tư, app dừng: {error}')
    st.stop()

pages = {
    'Vận hành': [st.Page('views/overview.py', title='Tổng quan', icon='🏠', default=True),
                 st.Page('views/drilldown.py', title='Drill-down', icon='🔎'),
                 st.Page('views/alerts.py', title='Cảnh báo đỉnh', icon='⚠️'),
                 st.Page('views/heatmap.py', title='Heatmap', icon='🟦')],
    'Đánh giá': [st.Page('views/monitoring.py', title='Giám sát mô hình', icon='📈'),
                 st.Page('views/scale.py', title='Vì sao quy mô lớn', icon='📉')],
    'Hệ thống': [st.Page('views/throughput.py', title='Throughput hệ thống', icon='⚙️'),
                 st.Page('views/lineage.py', title='Lineage', icon='🧾')],
}
st.navigation(pages).run()
