# 06 — Mô hình / hệ thống đề xuất

## 1. Định nghĩa ngắn

> Hệ thống đề xuất là một **nhà máy dự báo phân cấp chạy trên Apache Spark**. Mỗi ngày, hệ thống lấy số đo công tơ đã làm sạch và sinh dự báo 48 nửa giờ của ngày hôm sau cho 4.467 chuỗi ở 5 cấp, từ toàn bộ tập hộ xuống từng hộ.
>
> Dự báo cơ sở đến từ mô hình gradient boosting toàn cục, dùng chung cho mọi chuỗi. Các cấp tổng hợp được điều hòa bằng MinT để cộng khớp tuyệt đối, và mỗi dự báo đi kèm khoảng 80%/95% trượt 28 ngày.
>
> Cấu hình hệ thống được chọn bằng quy tắc đăng ký trước. Kết quả được phục vụ qua dashboard, API và luồng dữ liệu, chỉ công khai các nhóm từ 5 hộ trở lên.

## 2. Các chức năng

1. **Dự báo ngày hôm sau cho 4.467 chuỗi**, 48 bước mỗi chuỗi, tức 214.416 dự báo mỗi ngày.
2. **Điều hòa** MinT-shrink để L0–L3 cộng khớp. Cấu hình xác nhận D14g không điều hòa; sản phẩm A của D18 có điều hòa.
3. **Khoảng dự báo** 80% và 95% theo quantile trượt 28 ngày của từng chuỗi.
4. **Dự báo ngắn hạn cấp hộ (30 phút):** bộ phối hợp thích nghi LSTM–LightGBM của V1. Đây là thành phần riêng, không cộng lên cấp trên (NB22).
5. **Giám sát và dự phòng:**
   - R4 gắn cờ khi mô hình được chọn kém SN48 trong 7 ngày gần nhất, nhưng không tự đổi mô hình.
   - R3 dự phòng SN48 → SN336 → SWA7 khi lỗi hoặc thiếu dữ liệu.
6. **Phục vụ:**
   - Dashboard Streamlit 8 trang, đọc qua DuckDB.
   - API FastAPI: `/health`, `/series`, `/forecast`.
   - Structured Streaming cập nhật sai số theo ngày.
7. **Bảo vệ riêng tư:**
   - Bản trích công khai chỉ chứa L0–L3 có ≥ 5 hộ.
   - App tự dừng nếu phát hiện dữ liệu cấp hộ.
   - API từ chối yêu cầu L4.

## 3. Luồng chạy một ngày vận hành

Đo trên tác vụ J6 của NB25, `local[4]`, origin 27/02/2014. Tổng trung vị **56,07 s** [RP1/03_NUMBERS.json → j.J6_k4_p8.median_s; RP1/tables/NB25_bench_summary.csv].

| Bước | Việc | Thời gian |
|---|---|---|
| 0 | Dữ liệu ngày D−1 về; ETL cập nhật Silver và lưới | Không đo riêng cho một ngày. ETL toàn bộ lịch sử mất 1.716,5 s |
| S1 | Tính 23 đặc trưng cho mọi chuỗi (hàm cửa sổ Spark) | 15,64 s |
| S2 | Chấm GBM bằng booster đã lưu (`mapInPandas`) | 6,88 s |
| S3 | Baseline SN48, SN336, SWA7 | 8,22 s |
| S4 | Cộng BU, lắp hệ thống theo lựa chọn từng chuỗi | 4,56 s |
| S5 | Điều hòa MinT (cả sáu phương pháp) | **19,07 s** |
| 6 | Gắn khoảng dự báo, ghi kho, cập nhật bản trích, dashboard đọc | Bản trích 79,86 MB; API p50 29,9 ms |

- S1–S5 là trung vị từng bước [RP1/tables/NB25_bench_summary.csv → median_S1_features … median_S5_reconcile].
- S5 (điều hòa) là bước dài nhất.
- Tăng tốc ở `local[4]` so với `local[1]`: S4 (lắp ráp trên driver) tăng kém nhất, 1,17 lần; S5 tăng 1,56 lần; S1–S3 tăng 1,44–1,54 lần [RP1/tables/NB25_scaling_strong_karp_flatt.csv].
- Điều này phù hợp với hệ số Karp–Flatt khoảng 0,36 của cả J6: có một phần khó song song hóa.
- Mục tiêu thiết kế là < 60 phút; thực tế khoảng 1 phút.

## 4. Điểm mới và khác biệt so với cách làm thông thường

| Điểm | Bằng chứng |
|---|---|
| Coi "quy mô" là thuộc tính hệ thống: đo được thời gian, tăng tốc, chi phí | ETL 1.716,5 s; J6 56,07 s; khoảng 1,05 core-giây cho 1.000 dự báo (NB25, NB25b) |
| Một mô hình toàn cục thay cho hàng nghìn mô hình riêng | Chi phí 15,96 (AutoETS) so với 0,021 (baseline) core-giây cho 1.000 dự báo; GBM giảm MAE 40,1% so với SN48 ở L0 và 25,1% ở L4 [RP1/03_NUMBERS.json → da.skill.eval.*] |
| MinT ở dạng rút gọn (100 × 100), chạy được mọi ngày | MinT-shrink chạy trên mọi origin, thay cho pilot 20 origin trong thiết kế (D14(f)); 19 s mỗi ngày |
| Định lượng sai số theo mức tổng hợp trên LCL, bài toán ngày hôm sau | p = 0,884, √α₁ = 4,14%, W\* ≈ 655 hộ (NB24); vững khi tính phụ thuộc (NB32) |
| Phát hiện trung vị và kỳ vọng khi cộng gộp, có số đo | Lệch 15,6% so với 0,21% |
| Đăng ký trước; báo cả kết quả không như kỳ vọng | Hai thẻ Git; 4/7 kiểm tra độ vững không như kỳ vọng vẫn được báo |

## 5. Giới hạn của dự án (nói thẳng)

1. **Lộ giả lập.** Cấp L3 là nhóm ngẫu nhiên khoảng 50 hộ, không phải lộ hạ áp thật, nên chưa phản ánh tương quan không gian giữa các hộ cùng lộ. NB34 cho thấy H3 vững theo cỡ và cách chia, nhưng vẫn là lộ ghép ngẫu nhiên.
2. **Thiên lệch sống sót.** Tập hộ chọn theo độ phủ trên cả cửa sổ đánh giá; 568 hộ bị loại chỉ vì EVAL. Trên 824 hộ bị loại, H2 không được xác nhận theo tiêu chí (NB36).
3. **Chỉ một máy.** Spark `local` trên máy ảo 2 lõi vật lý; NB30 (cụm) không chạy. Nguyên nhân tăng tốc ETL vượt 2 lõi chưa xác định (NB33).
4. **V1 học trên mẫu.** Mỗi mô hình V1 học 5 triệu cửa sổ (trên tổng 116 triệu của TRAIN autumn) và **không fit lại** theo lượt cuối. Tháng 9/2013 vừa dùng để dừng sớm vừa dùng để hiệu chỉnh bộ phối hợp; kết quả sửa rò rỉ (NB16b) không có trong repo.
5. **D18 chưa được xác nhận.** NB29 cho chênh lệch +0,0335, khoảng tin cậy chứa 0.
6. **Coverage 95% ở cấp hộ còn thấp:** 0,9375 so với danh định 0,95. Khoảng dự báo cũng không cộng khớp giữa các cấp.
7. **Thời tiết chưa giúp.** A1 +3,7% ở L0 (tệ hơn); sàn √α₁ tăng lên 4,96% (NB35).
8. **Các giới hạn khác tìm thấy trong repo:**
   - Ưu thế GBM ở cấp tổng hợp phụ thuộc lịch sử huấn luyện: kém SN48 ở L0–L1 trên fold 2012–13 (NB29).
   - Hai lần huấn luyện cùng cấu hình lệch tới khoảng 1,6% ở L0 (NB35 `BASE_REPRO`) và 1,8·10⁻⁴ ở L4 (NB31 `REPRO`), nên chênh lệch nhỏ phải đọc cùng kiểm định.
   - Panel 4.367 hộ dưới mục tiêu 4.500 (D1); ngày 19/01/2014 bị che.
   - Cảnh báo đỉnh có precision 0,32, recall 0,25, chỉ dùng được làm danh sách ưu tiên.
   - Giá điện động (dToU) chưa dùng làm đặc trưng.
   - Dữ liệu chỉ thuộc một thành phố, giai đoạn 2011–2014, trước khi xe điện và bơm nhiệt phổ biến.
   - Một số quyết định đưa ra sau khi thấy kết quả: D3, D10, D12, D17 bổ sung, D18 [RP1/01_PROTOCOL.md, mục B].

## 6. Hướng phát triển (theo báo cáo, mục 1.6, và các khoảng trống ở trên)

1. Chạy ETL và dự báo trên cụm nhiều nút. Giao thức NB30 và mã Dataproc đã có sẵn. Phân tán thêm bước điều hòa.
2. Đưa thời tiết vào hiệu quả hơn: mô hình hóa riêng phản ứng nhiệt độ, dùng **dự báo** thời tiết thật; bổ sung giá động.
3. Dự báo xác suất cộng khớp giữa các cấp, ví dụ điều hòa các mẫu bootstrap.
4. Tìm nguyên nhân mô hình toàn cục kém ổn định khi lịch sử ngắn; áp dụng cho dữ liệu có cấu trúc lộ thật.
5. Hoàn tất các kiểm tra V1 còn thiếu bằng chứng: NB09a (nhiều seed), NB16b (sửa rò rỉ của bộ phối hợp).
