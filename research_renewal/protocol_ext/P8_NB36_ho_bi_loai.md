# P8 — NB36: Dự báo cho các hộ bị loại khỏi tập hộ cố định (quyết định D27)

## 1. Mục tiêu
Tập hộ cố định chỉ gồm 4.367 hộ có dữ liệu gần đầy đủ trên cửa sổ 09/2013–02/2014 (thiên lệch sống sót). NB36 chấm mô hình GBM_L4 đã huấn luyện và SN48 trên các hộ **bị loại**, ở những khe họ còn dữ liệu, để biết kết luận H2 và mức sai số cấp hộ có mở rộng được cho toàn bộ hộ không.

## 2. Tập hộ đánh giá
- Từ Silver: mọi công tơ không thuộc tập 4.367 hộ và có ít nhất 1 khe trong EVAL (01/11/2013 00:30 – 28/02/2014 00:00). Gắn lý do loại từ bảng của NB17 (`GAP_LONGER_THAN_FILL`, `COVERAGE_BELOW_MIN`, `ENDS_BEFORE_WINDOW_END`, `STARTS_AFTER_WINDOW_START`; hộ `NO_DATA_IN_WINDOW` tự rơi ra).
- s48 tính trên cửa sổ thang đo (01/03–01/09/2013) theo quy tắc của hộ ở NB18. Hộ **đủ điều kiện MASE48** khi có ≥ 50% số khe của cửa sổ thang đo và s48 > 0; hộ không đủ điều kiện vẫn được tính nMAE.
- Không dùng các hộ này để huấn luyện hay chọn bất cứ thứ gì.

## 3. Quy trình
1. Tính đặc trưng day-ahead bằng `dayahead_features` cho các hộ này trên mọi origin EVAL; lag thiếu để NaN (không điền), đúng như GBM gốc.
2. Chấm **GBM_L4** bằng booster EVAL-refit đã lưu (mapInPandas), với ν của hộ tính trên cửa sổ thang đo; dự báo = max(0, ŷ)·ν.
3. SN48 theo `dayahead_baselines` với dự phòng R3 (SN48 → SN336 → SWA7); ghi `status`.
4. Chấm chỉ ở các khe có y. Dự báo thiếu ở khe có y được đếm, không bỏ (D8d).
5. Chỉ số theo hộ: MAE, nMAE, MASE48 (hộ đủ điều kiện), số khe được chấm.

## 4. Giả thuyết và tiêu chí
- **H2-ext:** Trên các hộ bị loại đủ điều kiện MASE48, GBM_L4 có MASE48 thấp hơn SN48.
  - **Tiêu chí:** sign test p < 0,05 với đa số hộ GBM tốt hơn, **và** cận trên khoảng tin cậy 95% (paired bootstrap trên hộ, B = 2.000, seed 20131101) của chênh lệch MASE48 trung bình < 0.
- **So sánh mô tả (không kiểm định):** trung vị MASE48 và nMAE gộp của GBM_L4 ở (a) tập 4.367 hộ (đọc từ STORE23, cùng origin), (b) các hộ bị loại, (c) từng nhóm lý do loại. Chênh lệch (b) − (a) là ước lượng của tác động thiên lệch sống sót.
- Chỉ báo các nhóm lý do có ≥ 30 hộ đủ điều kiện; nhóm nhỏ hơn gộp thành "khác".

## 5. Check
- `DISJOINT_FROM_PANEL`: không hộ nào thuộc tập 4.367 hộ.
- `BOOSTER_IS_EVAL_REFIT`: sha256 booster khớp booster mà NB25 dùng.
- `PANEL_REPRO_SUBSET`: chấm 100 hộ ngẫu nhiên **của tập cố định** bằng cùng đường mã, tái lập tổng sai số của NB21 cho các hộ đó (sai số tương đối 1e-6).
- `PRIVACY`: không ghi chuỗi theo khe của hộ ra bảng công khai; chỉ ghi chỉ số theo hộ với mã hộ băm.

## 6. Đầu ra
`tables/NB36_excluded_households.csv` (mã băm, lý do, số khe được chấm, eligible), `NB36_metrics_by_group.csv`, `NB36_h2ext_test.csv`; `figures/NB36_mase_ecdf.png` (ECDF của MASE48 GBM_L4 cho tập cố định và tập bị loại, hai đường).

## 7. Câu kết luận đã chốt
- **Nếu H2-ext được ủng hộ:** "Trên … hộ bị loại khỏi tập hộ cố định, GBM toàn cục vẫn tốt hơn SN48 ở …% số hộ (chênh lệch MASE48 …, khoảng tin cậy 95% […]). Trung vị MASE48 của nhóm này cao hơn tập cố định …, cho thấy mức độ lạc quan của kết quả cấp hộ do thiên lệch sống sót."
- **Nếu không:** "Trên các hộ bị loại, lợi thế của GBM toàn cục không được xác nhận (…); kết luận H2 chỉ áp dụng cho các hộ có dữ liệu gần đầy đủ."
