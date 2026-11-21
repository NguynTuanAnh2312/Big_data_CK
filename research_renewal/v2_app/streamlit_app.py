"""V2 forecast factory dashboard (Streamlit). Reads serve/*.parquet (L0-L3 series with at least 5 households) and serve/facts.json
(project numbers copied from committed evidence). Run: streamlit run streamlit_app.py (from v2_app/)."""
import streamlit as st

st.set_page_config(page_title='Dự báo điện phân cấp · V2', page_icon=':material/bolt:', layout='wide',
                   menu_items={'About': 'Nhà máy dự báo điện năng phân cấp trên Spark (London LCL 2011–2014). '
                                        'Mọi số trên app truy về một run có mã hash; xem trang "Nguồn gốc dữ liệu".'})

import ui  # noqa: E402
from lib import PrivacyError, db, facts, lineage  # noqa: E402

try:
    db()
    facts()
except PrivacyError as error:
    st.error(f'Bản trích vi phạm quy tắc riêng tư, app dừng: {error}', icon=':material/gpp_bad:')
    st.stop()

P = st.Page
pages = {
    'Giới thiệu': [P('views/home.py', title='Tổng quan dự án', icon=':material/home:', default=True)],
    'Vận hành': [P('views/overview.py', title='Dự báo ngày mai', icon=':material/query_stats:'),
                 P('views/drilldown.py', title='Theo phân cấp', icon=':material/account_tree:'),
                 P('views/alerts.py', title='Cảnh báo đỉnh', icon=':material/warning:'),
                 P('views/heatmap.py', title='Bản đồ nhiệt', icon=':material/grid_on:')],
    'Đánh giá mô hình': [P('views/accuracy.py', title='Độ chính xác theo cấp', icon=':material/leaderboard:'),
                         P('views/reconcile.py', title='Điều hòa MinT', icon=':material/join_inner:'),
                         P('views/intervals.py', title='Khoảng dự báo', icon=':material/stacked_line_chart:'),
                         P('views/scale.py', title='Quy mô và sàn sai số', icon=':material/trending_down:'),
                         P('views/hypotheses.py', title='Kiểm định giả thuyết', icon=':material/rule:'),
                         P('views/robustness.py', title='Kiểm tra độ vững', icon=':material/verified:'),
                         P('views/v1v2.py', title='Từ V1 đến V2', icon=':material/history:')],
    'Hệ thống dữ liệu lớn': [P('views/pipeline.py', title='Pipeline Spark', icon=':material/conversion_path:'),
                             P('views/throughput.py', title='Hiệu năng dự báo', icon=':material/speed:'),
                             P('views/serving.py', title='API và streaming', icon=':material/api:'),
                             P('views/lineage.py', title='Nguồn gốc dữ liệu', icon=':material/fingerprint:')],
}
nav = st.navigation(pages, expanded=True)
ui.motion()

with st.sidebar:
    lin = lineage()
    st.markdown('**Nhà máy dự báo điện V2**  \nLondon LCL · 4.367 hộ · 5 cấp')
    st.caption(f"Bản trích `{lin['run_id']}` · giao thức `{lin['protocol_tag']}` (`{lin['protocol_commit'][:7]}`). "
               'Chỉ công bố chuỗi L0–L3 có ít nhất 5 hộ.')
    with st.expander('Cách dùng nhanh', icon=':material/help:'):
        st.markdown("""
- **Ngày phát hành** và **nút** đã chọn được giữ khi chuyển trang.
- Rê chuột lên biểu đồ để xem số; kéo để phóng to, nhấp đúp để về như cũ.
- Mỗi biểu đồ có **Bảng số liệu** và nút **Tải CSV**; biểu tượng máy ảnh trên biểu đồ lưu ảnh PNG.
- Đổi sáng/tối: menu ⋮ → Settings.
- Dấu ⓘ cạnh mỗi chỉ số cho biết định nghĩa và nguồn.
- Nút **▶ Phát lại** (trang Dự báo ngày mai, Quy mô và sàn sai số) chạy lại diễn biến theo thời gian.
""")
    st.toggle('Hiệu ứng chuyển động', value=True, key='motion_on',
              help='Biểu đồ vẽ dần khi cuộn tới, số liệu đếm lên, thẻ nổi khi rê chuột. Tắt nếu máy chậm hoặc khi chụp màn hình. '
                   'Nếu hệ điều hành đặt chế độ giảm chuyển động thì hiệu ứng luôn tắt.')
    ui.motion_script()
nav.run()
