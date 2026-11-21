"""Hierarchical electricity forecasting dashboard (Streamlit). Reads serve/*.parquet (public series with at least 5 households)
and serve/facts.json (project numbers copied from committed evidence). Run: streamlit run streamlit_app.py (from v2_app/).

The pages speak plain Vietnamese to a reader who has not seen the notebooks; internal codes appear only on the transparency
page ("Minh bạch và tái lập"), which maps each plain name back to the report."""
import importlib
import os
import sys

import streamlit as st

st.set_page_config(page_title='Dự báo điện năng phân cấp', page_icon=':material/bolt:', layout='wide',
                   menu_items={'About': 'Dự báo điện năng phân cấp cho 4.367 hộ ở London, xử lý trên Apache Spark. '
                                        'Mọi con số trên trang là kết quả chạy thật; nguồn của từng số ở trang "Minh bạch và tái lập".'})


def _fresh(*names):
    """Streamlit reruns this script when a file is saved but can keep an edited helper module in memory: a server started
    before an update then fails with "module 'ui' has no attribute ..." (seen 2026-11-21). Reload lib/ui when their file is
    newer than the copy in memory; lib first, because ui imports it."""
    for name in names:
        mod = sys.modules.get(name)
        if mod is not None and getattr(mod, '_LOADED_MTIME', None) != os.path.getmtime(mod.__file__):
            importlib.reload(mod)


_fresh('lib', 'ui')
import ui  # noqa: E402
from lib import PrivacyError, db, facts  # noqa: E402

try:
    db()
    facts()
except PrivacyError as error:
    st.error(f'Dữ liệu công khai vi phạm quy tắc riêng tư, app dừng: {error}', icon=':material/gpp_bad:')
    st.stop()

P = st.Page
pages = {
    'Giới thiệu': [P('views/home.py', title='Trang chủ', icon=':material/home:', default=True),
                   P('views/challenge.py', title='Thử thách: đoán đỉnh tải', icon=':material/sports_esports:')],
    'Dự báo vận hành': [P('views/overview.py', title='Dự báo ngày mai', icon=':material/query_stats:'),
                        P('views/drilldown.py', title='Khám phá theo cấp', icon=':material/account_tree:'),
                        P('views/alerts.py', title='Cảnh báo đỉnh tải', icon=':material/warning:'),
                        P('views/heatmap.py', title='Bản đồ nhiệt', icon=':material/grid_on:')],
    'Đánh giá mô hình': [P('views/accuracy.py', title='Độ chính xác theo cấp', icon=':material/leaderboard:'),
                         P('views/reconcile.py', title='Cộng khớp giữa các cấp', icon=':material/join_inner:'),
                         P('views/intervals.py', title='Khoảng dự báo', icon=':material/stacked_line_chart:'),
                         P('views/scale.py', title='Gộp hộ và sàn sai số', icon=':material/trending_down:'),
                         P('views/hypotheses.py', title='Ba giả thuyết', icon=':material/rule:'),
                         P('views/robustness.py', title='Kiểm tra độ vững', icon=':material/verified:'),
                         P('views/v1v2.py', title='Từ giai đoạn 1 đến 2', icon=':material/history:')],
    'Hệ thống dữ liệu lớn': [P('views/pipeline.py', title='Pipeline Spark', icon=':material/conversion_path:'),
                             P('views/throughput.py', title='Tốc độ và mở rộng', icon=':material/speed:'),
                             P('views/serving.py', title='API và streaming', icon=':material/api:')],
    'Tổng kết': [P('views/conclusion.py', title='Kết luận và hướng phát triển', icon=':material/flag:'),
                 P('views/lineage.py', title='Minh bạch và tái lập', icon=':material/fingerprint:')],
}
st.logo('assets/logo.svg', size='large', icon_image='assets/logo_icon.svg')
nav = st.navigation(pages, expanded=True)
# where the page sits (section, position, section size): ui.header shows it above the title
st.session_state['_v2_where'] = next(((sec, i + 1, len(lst)) for sec, lst in pages.items() for i, p in enumerate(lst)
                                      if p.title == nav.title), None)
ui.motion()

with st.sidebar:
    st.markdown('**Dự báo điện năng phân cấp**  \nCông tơ thông minh London · 4.367 hộ · 5 cấp')
    st.caption(f'Dự báo thật cho 119 ngày, {ui.EVAL_SPAN}. Chỉ công bố các nhóm có từ 5 hộ trở lên.')
    with st.expander('Cách dùng nhanh', icon=':material/help:'):
        st.markdown("""
- **Ngày phát hành** và **nhóm** đã chọn được giữ khi chuyển trang.
- Rê chuột lên biểu đồ để xem số; kéo để phóng to, nhấp đúp để về như cũ.
- Mỗi biểu đồ có **Bảng số liệu** và nút **Tải CSV**; biểu tượng máy ảnh trên biểu đồ lưu ảnh PNG.
- Đổi sáng/tối: menu ⋮ → Settings.
- Dấu ⓘ cạnh mỗi chỉ số cho biết định nghĩa.
- Nút **▶ Phát lại** (trang Dự báo ngày mai, Gộp hộ và sàn sai số) chạy lại diễn biến theo thời gian.
- Trang **Thử thách**: tự đoán đỉnh tải của một ngày thật rồi so với mô hình.
""")
    st.toggle('Hiệu ứng chuyển động', value=True, key='motion_on',
              help='Biểu đồ vẽ dần khi cuộn tới, số liệu đếm lên, thẻ nổi khi rê chuột. Tắt nếu máy chậm hoặc khi chụp màn hình. '
                   'Nếu hệ điều hành đặt chế độ giảm chuyển động thì hiệu ứng luôn tắt.')
    ui.motion_script()
nav.run()
