"""Closing page: what the project achieved, its limitations stated plainly, and next steps. Every number comes from the
extract or facts.json, the same sources as the pages it summarises."""
import streamlit as st

import lib
import ui
from ui import big, pct, vn

F = lib.facts()
ui.header('Kết luận và hướng phát triển',
          lead='Tóm tắt những gì đồ án làm được, những gì còn chưa chắc chắn, và các bước tiếp theo. Mỗi ý dẫn tới trang có số liệu chi tiết.')

mase = lib.q("SELECT model, MASE48 FROM eval_level WHERE horizon_type = 'dayahead' AND \"window\" = 'EVAL' AND h_bucket = 'all' AND level = 0 "
             "AND ((model = 'SN48' AND reconciler = 'base') OR (model = 'FINAL' AND reconciler = 'two_product'))").set_index('model')['MASE48']
gain = 1 - mase['FINAL'] / mase['SN48']
R = F['robustness'] if F else None

# ---------------------------------------------------------------- achievements
st.subheader('Đồ án làm được gì')
done = [(':material/database:', 'Pipeline dữ liệu lớn chạy trọn vẹn',
         f"{big(lib.fact('etl.ledger.raw_rows'))} dòng công tơ đi qua pipeline Spark trong {vn(lib.fact('etl.total_s.k4') / 60, 1)} phút trên một máy "
         f"4 lõi, không mất dòng nào. Dự báo cả hệ thống cho một ngày mất {vn(lib.fact('j.J6_k4_p8.median_s'), 0)} giây.", 'views/pipeline.py'),
        (':material/trending_down:', 'Dự báo tốt hơn rõ rệt',
         f"Ở cấp toàn hệ thống, sai số thấp hơn cách lặp lại hôm qua {pct(gain, 1)}. Ở cấp hộ, một GBM chung tốt hơn cách này ở "
         f"{vn(lib.fact('test.H2.a_better'), 0)}/{vn(lib.fact('test.H2.series'), 0)} hộ.", 'views/accuracy.py'),
        (':material/join_inner:', 'Các cấp luôn cộng khớp',
         f"Điều hòa MinT làm tổng cấp con luôn bằng cấp cha, đồng thời cải thiện {vn(lib.fact('test.H3.a_better'), 0)}/"
         f"{vn(lib.fact('test.H3.series'), 0)} lộ.", 'views/reconcile.py'),
        (':material/insights:', 'Đo được giới hạn của bài toán',
         f"Sai số giảm theo luật lũy thừa khi gộp hộ, tới sàn khoảng {pct(lib.fact('h1.sqrt_a1'), 1)}. Gộp quá khoảng "
         f"{vn(lib.fact('h1.W_star_households'), 0)} hộ thì cần thêm thông tin mới chứ không cần thêm hộ.", 'views/scale.py'),
        (':material/api:', 'Phục vụ được ngay',
         f"Trang web, API (trung vị {vn(lib.fact('api.p50_ms'), 1)} ms mỗi yêu cầu) và giám sát streaming chạy lại từ checkpoint không trùng dòng nào.",
         'views/serving.py'),
        (':material/verified_user:', 'Kết quả đáng tin',
         'Ba giả thuyết đều đạt tiêu chí đã khóa trên Git trước khi chạy; các kiểm tra độ vững được báo đúng như kết quả, kể cả khi không như kỳ vọng.',
         'views/hypotheses.py')]
cols = st.columns(3)
for i, (icon, title, body, page) in enumerate(done):
    with ui.card(cols[i % 3], height='stretch'):
        st.markdown(f'#### {icon} {title}')
        st.markdown(body)
        st.page_link(page, label='Xem chi tiết', icon=':material/arrow_forward:')

# ---------------------------------------------------------------- limitations
st.subheader('Hạn chế')
limits = []
if R:
    h = R['nb29_hf2'][0]
    limits.append('**Mô hình đề xuất là kết quả khám phá.** Nó được thiết kế sau khi xem giai đoạn đánh giá; kiểm tra lại trên mùa đông 2012–2013 '
                  f"chưa xác nhận lợi thế của nó (chênh lệch {vn(h['diff'], 4)}, khoảng tin cậy 95% [{vn(h['ci95_lo'], 4)}; {vn(h['ci95_hi'], 4)}] chứa 0). "
                  'Kết luận chính dựa trên phương án chọn mô hình theo chuỗi.')
limits += [f"**Mới đo trên một máy.** Máy 4 lõi logic, 2 lõi vật lý; bản chạy trên cụm nhiều máy đã viết sẵn nhưng chưa chạy. Mức tăng tốc "
           f"{vn(lib.fact('etl.speedup.k4'), 2)} lần, vượt trần 2 lõi vật lý, vẫn chưa được giải thích.",
           '**Chưa so với công cụ một máy.** Chưa đo trực tiếp DuckDB hay pandas cho phần ETL, nên chưa nói được ở cỡ dữ liệu này Spark nhanh hơn bao nhiêu.',
           '**Lộ là lộ giả lập.** Dữ liệu không có sơ đồ lưới điện, nên các lộ là nhóm khoảng 50 hộ chia ngẫu nhiên có phân tầng.']
if R:
    limits.append(f"**Giả thuyết 2 có phạm vi hẹp.** Kết luận chỉ áp dụng cho hộ có dữ liệu gần đầy đủ; với {vn(R['nb36_test'][0]['series'], 0)} hộ "
                  'bị loại thì không đạt tiêu chí.')
limits += ['**Thời tiết chưa giúp được.** Thêm dữ liệu thời tiết không hạ được sàn sai số một cách có ý nghĩa.',
           '**Chưa dùng lịch giá điện động.** Năm 2013 nhóm giá theo giờ nhận giá thay đổi theo thời điểm, báo trước một ngày. Tệp lịch giá có sẵn '
           'nhưng ghi theo giờ London nên phải đổi giờ trước khi dùng, và chưa được đưa vào mô hình. Phép kiểm định đặc trưng này đã khóa tiêu chí '
           'trên Git và đang chờ chạy.']
with ui.card(st):
    st.markdown('\n'.join(f'- {x}' for x in limits))

# ---------------------------------------------------------------- next steps
st.subheader('Hướng phát triển')
nxt = [(':material/hub:', 'Chạy trên cụm nhiều máy', 'Mã đã sẵn sàng; đo tăng tốc thật khi thêm máy và tìm nguyên nhân của mức tăng tốc vượt số lõi vật lý.'),
       (':material/add_chart:', 'Thêm thông tin để vượt sàn', 'Lịch sự kiện và giá điện động, dự báo thời tiết ở mức nhóm: những thứ gộp hộ không thay được.'),
       (':material/event_repeat:', 'Kiểm định lại mô hình đề xuất', 'Khóa tiêu chí trước rồi chấm trên một mùa đông mới, để biến kết quả khám phá thành kết quả kiểm định.'),
       (':material/electrical_services:', 'Dữ liệu lưới thật', 'Dùng sơ đồ lộ, trạm thật thay cho lộ giả lập khi có dữ liệu.')]
cols = st.columns(4)
for col, (icon, title, body) in zip(cols, nxt):
    with ui.card(col, height='stretch'):
        st.markdown(f'**{icon} {title}**')
        st.markdown(body)

ui.cta([('views/home.py', 'Về trang chủ', ':material/home:'), ('views/challenge.py', 'Thử đoán cùng mô hình', ':material/sports_esports:'),
        ('views/lineage.py', 'Minh bạch và tái lập', ':material/fingerprint:')])
