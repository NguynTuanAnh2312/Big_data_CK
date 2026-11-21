"""Transparency appendix: the only page that shows internal codes. It maps every plain name used on the other pages back to
the code used in the report and notebooks, and lists the runs, hashes and sources behind the numbers."""
import hashlib

import pandas as pd
import streamlit as st

import lib
import ui
from ui import vn

L = lib.lineage()
F = lib.facts()
ui.header('Minh bạch và tái lập',
          lead='Trang dành cho người muốn kiểm tra lại: nguồn dữ liệu, quy tắc riêng tư, bảng đối chiếu giữa tên gọi trên trang web và tên trong '
               'báo cáo, notebook, các lần chạy đã tạo ra dữ liệu, và nguồn của từng con số. Đây là trang duy nhất dùng mã nội bộ.')
c1, c2 = st.columns(2)
with ui.card(c1, height='stretch'):
    st.markdown('**Nguồn dữ liệu**')
    st.markdown(f"{L['source']['name']}  \n{L['source']['note']}")
    st.markdown(f"**Tập hộ và phân cấp:** 4.367 hộ có dữ liệu đủ dài từ 01/09/2013 đến 28/02/2014. Phân cấp 5 tầng: toàn hệ thống, biểu giá, "
                f"nhóm dân cư (biểu giá × ACORN), lộ giả lập khoảng 50 hộ (chia ngẫu nhiên có phân tầng), hộ. Giai đoạn chọn mô hình {ui.SEL_SPAN}; "
                f"giai đoạn đánh giá {ui.EVAL_SPAN}.")
with ui.card(c2, height='stretch'):
    st.markdown('**Tiêu chí khóa trước và bản dựng**')
    st.markdown(f"- Tiêu chí của ba giả thuyết: thẻ Git `{L['protocol_tag']}` = commit `{L['protocol_commit'][:12]}`; tiêu chí các kiểm tra độ vững: "
                "thẻ `v2-ext-protocol`\n"
                f"- Dữ liệu công khai dựng bởi lần chạy `{L['run_id']}` (commit `{L['build_commit'][:12]}`)\n"
                f"- Hash mã app lúc dựng dữ liệu: `{L['app_sha256'][:12]}`")
    here = lib.HERE
    files = sorted([p for p in here.rglob('*.py') if '__pycache__' not in p.parts and '.venv' not in p.parts])
    h = hashlib.sha256(b''.join(p.read_bytes() for p in files)).hexdigest()
    st.caption(f'Mã app hiện tại: `{h[:12]}` ({len(files)} tệp .py). Giao diện đã được làm lại sau khi dựng dữ liệu nên hash khác; '
               'dữ liệu thì giữ nguyên.')

st.subheader('Đối chiếu tên gọi: trang web ↔ báo cáo')
st.caption('Các trang khác dùng tên dễ hiểu; cột giữa là mã tương ứng trong báo cáo và notebook.')
glossary = pd.DataFrame([
    ('Mô hình đề xuất', 'D18 · FINAL/two_product · variant final', 'GBM + MinT-shrink ở bốn cấp tổng hợp; cấp hộ chọn mô hình theo hộ; khoảng trượt 28 ngày (D18b). Kết quả khám phá.'),
    ('Chọn mô hình theo chuỗi', 'D14g · RB_SEL/base · variant d14g', 'Hệ thống chọn theo quy tắc đăng ký trước D14; khoảng tĩnh. Kết quả kiểm định.'),
    ('GBM chưa điều hòa', 'RB_GBM/base · variant rbgbm', 'GBM toàn cục, chưa điều hòa.'),
    ('Cộng từ hộ lên', 'BU · RB_GBM/BU · variant bu', 'Bottom-up từ dự báo hộ.'),
    ('Chia từ tổng xuống', 'TD', 'Top-down.'),
    ('Lặp lại hôm qua / tuần trước', 'SN48 / SN336', 'Seasonal naïve 48 / 336 nửa giờ.'),
    ('Giữ giá trị vừa đo', 'Persistence', 'Bài toán trong ngày.'),
    ('MASE', 'MASE48', 'Thang đo: MAE của SN48 trên 03–08/2013 của chính chuỗi.'),
    ('Giai đoạn chọn mô hình', 'SEL', ui.SEL_SPAN),
    ('Giai đoạn đánh giá', 'EVAL', ui.EVAL_SPAN),
    ('Mùa đông 2012–2013 (kiểm tra lại)', 'fold 2 · EVAL2', 'NB29.'),
    ('Toàn hệ thống / Biểu giá / Nhóm dân cư / Lộ / Hộ', 'L0 / L1 / L2 / L3 / L4', 'L3 = pseudo-feeder; L4 không công bố.'),
    ('Giá cố định / Giá theo giờ', 'Std / ToU', 'ToU = nhóm dToU 2013.'),
    ('Khá giả / Ổn định / Khó khăn / Chưa phân loại', 'Affluent / Comfortable / Adversity / Other-U', 'Nhóm ACORN.'),
    ('Lộ 01, Lộ 02, …', 'F000, F001, …', 'Đánh số từ 1 trên trang web.'),
    ('Giả thuyết 1 / 2 / 3', 'H1 / H2 / H3', 'NB24 (H1), NB23 (H2, H3).'),
    ('Kiểm tra: mùa đông khác, chạy trên cụm, lượng dữ liệu, phụ thuộc thời gian, siêu phân luồng, cỡ lộ, thời tiết, hộ bị loại',
     'NB29, NB30, NB31, NB32, NB33, NB34, NB35, NB36', 'Giao thức v2-ext-protocol.'),
    ('Thời tiết đã biết lúc phát hành / đo thực', 'A1 / A2', 'NB35.'),
    ('Job dự báo hằng ngày / huấn luyện 100 mô hình riêng / bảng đặc trưng', 'J6 / J2 / J7', 'NB25, NB21.'),
    ('Chuẩn hóa khóa / Parquet sạch / cách ly / lưới hộ × nửa giờ / tổng hợp bốn cấp', 'E1a / E1b (Silver) / E1c / E2 / E3', 'NB01, NB18, NB25b.'),
    ('Dữ liệu công khai', 'bản trích serve/ (NB26)', 'Chỉ chuỗi L0–L3 có ít nhất 5 hộ.'),
    ('Giai đoạn 1 / Giai đoạn 2', 'V1 / V2', 'Báo cáo giai đoạn 1; nhà máy dự báo V2.'),
], columns=['trên trang web', 'trong báo cáo, notebook', 'ghi chú'])
st.dataframe(glossary, hide_index=True, width='stretch', height=min(36 * (len(glossary) + 1) + 4, 560),
             column_config={'ghi chú': st.column_config.TextColumn(width='large')})

st.subheader('Quy tắc riêng tư (app tự kiểm, sai là dừng)')
st.markdown(f"""
- Chỉ các nhóm ở bốn cấp tổng hợp có **ít nhất {L['k_min']} hộ** được đưa vào dữ liệu công khai; không có chuỗi của từng hộ nào được công bố.
- Mọi bảng chuỗi chỉ được chứa nhóm có trong danh sách công khai (`dim_public`); các nhóm hộ ngẫu nhiên của đường cong quy mô chỉ xuất hiện
  dưới dạng thống kê sai số.
- Tệp số liệu tổng hợp (`facts.json`) không được chứa mã công tơ thô; bảng từng hộ của kiểm tra "hộ bị loại" chỉ dùng mã băm và chỉ xuất thống kê gộp.
""")

st.subheader('Các lần chạy tạo ra dữ liệu công khai')
runs = pd.DataFrame([{'notebook': k, 'run_id': v, 'store_manifest_sha256': L['manifests'].get(k, '')} for k, v in L['runs'].items()])
st.dataframe(runs, hide_index=True, width='stretch')
st.subheader('Bảng trong dữ liệu công khai')
tb = pd.DataFrame(L['tables'])
tb = pd.DataFrame({'bảng': tb['table'], 'số dòng': tb['rows'].map(lambda x: vn(x, 0)), 'dung lượng': tb['bytes'].map(ui.gb)})
st.dataframe(tb, hide_index=True, width='stretch')
if lib.has('runs'):
    r = lib.q('SELECT * FROM runs')
    with st.expander(f'Nhật ký chạy: {len(r)} lượt chạy được ghi lại', icon=':material/table_view:'):
        st.dataframe(r, hide_index=True, width='stretch')
if F:
    st.subheader('Nguồn của từng con số (facts.json)')
    st.caption(f"Dựng bởi `{F['builder']}` lúc {F['built_at_utc']}; {len(F['numbers'])} con số, mỗi số kèm tệp bằng chứng.")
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
rid = st.text_input('Tra một lần chạy (run_id)', placeholder='V2_23_SELREC_...')
if rid:
    hits = [k for k, v in L['runs'].items() if v == rid]
    st.write(f'Notebook: {hits[0]}' if hits else 'Không có trong danh sách các lần chạy.')
    if lib.has('runs'):
        st.dataframe(lib.q('SELECT * FROM runs WHERE run_id = ?', [rid]), hide_index=True, width='stretch')
