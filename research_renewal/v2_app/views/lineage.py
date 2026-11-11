import pandas as pd
import streamlit as st

from lib import has, lineage, q

L = lineage()
st.title('Lineage và quy tắc dữ liệu')
st.markdown(f"""
**Nguồn:** {L['source']['name']} — {L['source']['note']}

**Panel:** {L['panel']}

**Quy tắc riêng tư (k = {L['k_min']}):** chỉ các chuỗi cấp L0–L3 có ít nhất {L['k_min']} hộ được đưa vào bản trích; không có chuỗi hộ (L4)
nào được công bố; các nhóm hộ ngẫu nhiên của đường cong chỉ xuất hiện dưới dạng thống kê sai số. App kiểm lại điều kiện này lúc nạp dữ liệu
và dừng nếu sai.

**Giao thức:** tag `{L['protocol_tag']}` = commit `{L['protocol_commit'][:12]}`; bản trích dựng bởi run `{L['run_id']}` (build `{L['build_commit'][:12]}`).
""")
st.subheader('Các run nguồn')
runs = pd.DataFrame([{'notebook': k, 'run_id': v, 'store_manifest_sha256': L['manifests'].get(k, '')} for k, v in L['runs'].items()])
st.dataframe(runs, hide_index=True, width='stretch')
st.subheader('Bảng trong bản trích')
st.dataframe(pd.DataFrame(L['tables']), hide_index=True, width='stretch')
rid = st.text_input('Tra một run_id', placeholder='V2_23_SELREC_...')
if rid:
    hits = [k for k, v in L['runs'].items() if v == rid]
    st.write(f'Notebook: {hits[0]}' if hits else 'Không có trong lineage.')
    if has('runs'):
        st.dataframe(q('SELECT * FROM runs WHERE run_id = ?', [rid]), hide_index=True, width='stretch')
