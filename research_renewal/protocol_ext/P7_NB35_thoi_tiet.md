# P7 — NB35: Ablation thời tiết và sàn sai số (quyết định D26)

## 1. Mục tiêu
Giao thức V2 đã dự kiến hai ablation thời tiết A1, A2 nhưng hoãn lại (D11e). Sàn sai số H1 khoảng 4,1% được diễn giải là mức nền của mô hình chỉ dùng lịch sử tải. NB35 đo xem thêm thời tiết làm giảm sai số và sàn này bao nhiêu.

## 2. Dữ liệu thời tiết và luật tập thông tin (theo mục 4 của giao thức V2)
- Nguồn: tệp DarkSky theo giờ đi kèm bộ dữ liệu LCL (21.165 dòng, 01/11/2011–31/03/2014, giờ UTC; NB17 đã kiểm). Biến dùng: `temperature`, `apparentTemperature`, `humidity`, `windSpeed`, `cloudCover` (nếu cột có mặt; cột nào không có thì bỏ và ghi lại).
- Nối **as-of lùi** (giá trị gần nhất có thời điểm ≤ thời điểm cần), **không nội suy, không điền tiến** quá giá trị gần nhất trước đó; khoảng trống > 3 giờ để NaN (XGBoost tự xử lý).
- Đặc trưng dẫn xuất: `hdd = max(0, 15,5 − temperature)`, trung bình nhiệt độ 24 giờ.
- **A1 (thực tế, không rò rỉ):** chỉ dùng thời tiết đã biết tại origin D 00:00: nhiệt độ, độ ẩm, gió, mây lúc D 00:00; trung bình và min/max nhiệt độ của 24 giờ trước D; thời tiết cùng giờ của ngày D−1 cho mỗi khe mục tiêu (as-of lùi tại t − 24 giờ).
- **A2 ("oracle weather", cận trên):** thêm thời tiết quan trắc tại thời điểm mục tiêu t (as-of lùi tại t) và trung bình nhiệt độ của ngày D. Kết quả A2 luôn được gắn nhãn "thời tiết quan trắc thay cho dự báo thời tiết hoàn hảo; không khả thi khi vận hành".

## 3. Mô hình
- GBM_agg+A1, GBM_agg+A2 (L0–L3) và GBM_L4_kwh+A1, GBM_L4_kwh+A2 (L4, 30% dòng), cùng siêu tham số D11b, cùng chuẩn hóa và trọng số như NB21/NB21b; chỉ thêm cột thời tiết vào danh sách đặc trưng.
- Lịch huấn luyện như NB21/NB21b: lượt SEL và lượt huấn luyện lại cho EVAL.
- BU: GBM_L4_kwh+A1_BU, GBM_L4_kwh+A2_BU.

## 4. Đánh giá và tiêu chí
- **E-W1 (độ chính xác):** MASE48 và nMAE theo cấp trên SEL và EVAL, so với mô hình gốc tương ứng (GBM_agg, GBM_L4_kwh). DM-HLN ở 11 chuỗi L0–L2 (A1 vs gốc, A2 vs gốc; Holm trong mỗi họ).
  - **Tiêu chí "A1 giúp":** ΔMASE48 ở L0 trên EVAL ≤ −2% và DM-HLN có ý nghĩa ở L0 sau Holm.
- **E-W2 (sàn sai số):** chạy lại đường cong H1 của NB24 (cùng 950 nhóm, cùng phép fit, bootstrap B = 1.000 seed 2024) với BU của A1 và của A2.
  - **Tiêu chí "sàn giảm":** cận trên 97,5% của √α₁ (A1 hoặc A2) nhỏ hơn cận dưới 2,5% của √α₁ gốc (4,04%).
- Báo thêm theo phân tầng: ngày lạnh nhất (10% ngày có nhiệt độ trung bình thấp nhất EVAL) và các ngày còn lại.
- Ước tính chi phí: thời gian huấn luyện tăng thêm so với mô hình gốc.

## 5. Check
- `WEATHER_UTC_ASOF`: với 100 cặp (khe, biến) ngẫu nhiên, giá trị nối được có thời điểm ≤ thời điểm yêu cầu và cách không quá 3 giờ (hoặc NaN).
- `A1_NO_FUTURE`: với A1, max(thời điểm thời tiết được dùng) ≤ origin cho 50 bộ (chuỗi, origin) ngẫu nhiên.
- `A2_LABELLED_ORACLE`: mọi bảng và hình có A2 đều ghi nhãn oracle.
- `BASE_REPRO`: mô hình gốc chạy lại trong cùng notebook tái lập MASE48 L0 của GBM_agg trên SEL theo NB21 trong sai số 1e-3 (nếu không tái lập được, so sánh A1/A2 với bản gốc chạy lại trong notebook, không với số của NB21).

## 6. Đầu ra
`tables/NB35_weather_coverage.csv`, `NB35_mase48_by_level.csv`, `NB35_dm_tests.csv`, `NB35_h1_floor.csv` (gốc, A1, A2: p, √α₁, W* kèm khoảng), `NB35_cold_days.csv`, `NB35_cost.csv`; `figures/NB35_floor_comparison.png` (đường cong H1 của gốc, A1, A2 trên cùng trục), `NB35_gain_by_level.png`.

## 7. Câu kết luận đã chốt
- E-W1: "Thêm thời tiết đã biết tại thời điểm phát hành (A1) thay đổi MASE48 ở cấp tổng …%; với thời tiết quan trắc làm cận trên (A2), mức thay đổi là …%."
- E-W2 nếu sàn giảm: "Sàn sai số giảm từ 4,1% xuống …% (A1) và …% (A2), xác nhận một phần sàn của mô hình chỉ dùng lịch sử tải đến từ các tác động chung của thời tiết." Nếu không: "Thời tiết không làm giảm sàn sai số một cách có ý nghĩa; phần sàn còn lại đến từ các yếu tố khác hoặc từ giới hạn của cấu hình mô hình."
