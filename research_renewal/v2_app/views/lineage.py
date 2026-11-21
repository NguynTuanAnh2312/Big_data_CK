import hashlib

import pandas as pd
import streamlit as st

import lib
import ui
from ui import vn

L = lib.lineage()
F = lib.facts()
ui.header('Nguồn gốc dữ liệu',
          lead='Mọi số trên app truy về một run có mã hash. Phần này liệt kê nguồn dữ liệu, giao thức, các run đã dựng bản trích, các tệp bằng chứng '
               'của số liệu tổng hợp và quy tắc riêng tư mà app tự kiểm lúc khởi động.')
c1, c2 = st.columns(2)
with c1.container(border=True, height='stretch'):
    st.markdown('**Nguồn dữ liệu**')
    st.markdown(f"{L['source']['name']}  \n{L['source']['note']}")
    st.markdown(f"**Tập hộ và phân cấp:** {L['panel']}")
with c2.container(border=True, height='stretch'):
    st.markdown('**Giao thức và bản dựng**')
    st.markdown(f"- Thẻ giao thức `{L['protocol_tag']}` = commit `{L['protocol_commit'][:12]}`\n"
                f"- Bản trích dựng bởi run `{L['run_id']}` (build `{L['build_commit'][:12]}`)\n"
                f"- Hash mã app lúc dựng bản trích: `{L['app_sha256'][:12]}`")
    here = lib.HERE
    files = sorted([p for p in here.rglob('*.py') if '__pycache__' not in p.parts and '.venv' not in p.parts])
    h = hashlib.sha256(b''.join(p.read_bytes() for p in files)).hexdigest()
    st.caption(f'Mã app hiện tại: `{h[:12]}` ({len(files)} tệp .py). App đã được thiết kế lại sau NB26 nên hash khác bản lúc dựng; dữ liệu `serve/` thì giữ nguyên.')

st.subheader('Quy tắc riêng tư (app tự kiểm, sai là dừng)')
st.markdown(f"""
- Chỉ chuỗi cấp **L0–L3** có **ít nhất {L['k_min']} hộ** được đưa vào bản trích; không có chuỗi hộ (L4) nào được công bố.
- Mọi bảng chuỗi chỉ được chứa chuỗi có trong `dim_public`; các nhóm hộ ngẫu nhiên của đường cong quy mô chỉ xuất hiện dưới dạng thống kê sai số.
- `facts.json` không được chứa mã công tơ thô; bảng từng hộ của NB36 chỉ dùng mã băm và chỉ thống kê gộp được xuất ra.
""")

st.subheader('Các run nguồn của bản trích')
runs = pd.DataFrame([{'notebook': k, 'run_id': v, 'store_manifest_sha256': L['manifests'].get(k, '')} for k, v in L['runs'].items()])
st.dataframe(runs, hide_index=True, width='stretch')
st.subheader('Bảng trong bản trích')
tb = pd.DataFrame(L['tables'])
tb = pd.DataFrame({'bảng': tb['table'], 'số dòng': tb['rows'].map(lambda x: vn(x, 0)), 'dung lượng': tb['bytes'].map(ui.gb)})
st.dataframe(tb, hide_index=True, width='stretch')
if F:
    st.subheader('Tệp bằng chứng của số liệu tổng hợp (facts.json)')
    st.caption(f"Dựng bởi `{F['builder']}` lúc {F['built_at_utc']}; {len(F['numbers'])} con số có nguồn từ NB28 và các bảng NB25b, NB28b, NB10.")
    st.dataframe(pd.DataFrame(F['inputs']), hide_index=True, width='stretch')
    def show(v):
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            return str(v)
        if float(v).is_integer() and abs(v) >= 1:
            return vn(v, 0)
        return vn(v, 6).rstrip('0').rstrip(',') if abs(v) >= 1e-4 else ui.sci(v, 2)

    nums = pd.DataFrame([{'khóa': k, 'giá trị': show(v['value']), 'đơn vị': v['unit'], 'mô tả': v['description'], 'nguồn': v['source']}
                         for k, v in F['numbers'].items()])
    q = st.text_input('Tra một con số', placeholder='ví dụ: h1.p, test.H2, etl.total_s')
    view = nums[nums['khóa'].str.contains(q, case=False, regex=False) | nums['mô tả'].str.contains(q, case=False, regex=False)] if q else nums
    st.dataframe(view, hide_index=True, width='stretch', height=360)
rid = st.text_input('Tra một run_id', placeholder='V2_23_SELREC_...')
if rid:
    hits = [k for k, v in L['runs'].items() if v == rid]
    st.write(f'Notebook: {hits[0]}' if hits else 'Không có trong lineage.')
    if lib.has('runs'):
        st.dataframe(lib.q('SELECT * FROM runs WHERE run_id = ?', [rid]), hide_index=True, width='stretch')
