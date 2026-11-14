# P3 — NB31: các cách hiểu đã chốt trước khi chạy

Các điểm dưới đây được nêu khi đọc P3_NB31_duong_cong_du_lieu_nhieu_seed.md và được commit sau tag `v2-ext-protocol`, **trước mọi lượt chạy NB31** (chưa thấy kết quả nào). Chúng làm rõ những chỗ giao thức chưa nói. Không tham số, ngưỡng, seed hay cửa sổ nào đã ghi bị đổi. Riêng điểm lấy mẫu là chỗ giao thức tự mâu thuẫn, nên được ghi thành sửa đổi A2 trong AMENDMENTS.md.

1. **Lấy mẫu (sửa đổi A2).** Dùng đúng hàm lấy mẫu của NB21 với seed s: `abs(xxhash64(unique_id, ds, s)) mod 100000 < fraction · 100000`. Với 100% thì không lấy mẫu.
2. **Đầu vào.** Chỉ cần DATA NB18 (`v2-hierarchy-data`, hash manifest `196a0b01…`), tìm theo manifest như NB21. Notebook không cần STORE19/20/21. Các số của NB21 dùng để so được nhúng vào notebook lúc dựng (kèm sha256 của `data_fraction_curve.csv` và môi trường của NB21).
3. **NO_EVAL_READ.** Bảng `series_all_levels` bị lọc `ds ≤ 01/11/2013 00:00` (nhãn cuối của origin SEL cuối) ngay khi đọc. Mọi bước sau đều dùng bảng đã lọc. Bảng đặc trưng chỉ dựng tới mốc này, và lịch origin chỉ gồm 61 origin SEL. Check ghi lại max(ds) đã đọc, max(ds) của bảng đặc trưng, các origin đã dự báo và nhật ký mọi lượt chấm.
4. **Cửa sổ huấn luyện.** Như lượt SEL của NB21: các dòng L4 có nhãn, với 01/07/2012 00:00 < ds ≤ 01/09/2013 00:00.
5. **Huấn luyện.** SparkXGB với `num_workers = 4` cố định, không pilot. Mỗi fit thử SparkXGB hai lần, sau đó dùng dự phòng D11h (XGBoost một nút đọc Parquet theo lô), đúng hàm `fit_any` của NB21. Đường train của từng điểm được ghi lại. Check `DISTRIBUTED_TRAINING` là check thông tin, không chặn.
6. **train_seconds** là wall time của lời gọi fit, như `train_s` của NB21. Số dòng được đếm sau fit và nằm ngoài phần đo giờ.
7. **Chỉ số.** `mase48_L4_sel` là trung bình MASE48 theo hộ, chỉ tính các hộ `mase_eligible`, gộp 61 origin SEL. `nmae_L4_sel` là Σ|e| / Σ|y| trên mọi hộ. Cả hai tính bằng đúng hàm `sel_mase` của NB21.
8. **Quyết định H-DC.** Với mỗi seed, d(s) = MASE48(10%, s) − MASE48(100%, s), tính trên giá trị chưa làm tròn.
   - H-DC được ủng hộ khi đủ cả 10% và 100% cho cả ba seed, và mọi d(s) ≤ 0,005.
   - Có seed thiếu điểm thì kết luận là "chưa đủ điểm", không coi là ủng hộ hay bác bỏ.
   - Trong câu kết luận, "chênh tối đa" là max_s d(s), giữ dấu; d < 0 nghĩa là mẫu 10% tốt hơn.
   - "Thấp hơn khoảng … lần" là trung bình train_seconds(100%) chia trung bình train_seconds(10%), lấy qua các seed.
9. **REPRO_NB21_SEED** đòi |a − b| ≤ 1e-4 tuyệt đối cho cả 10% và 100% khi s = 20131101.
   - Đây là check không chặn.
   - Nếu FAIL, notebook ghi phiên bản thư viện của cả hai lượt, và README ghi so sánh với NB21 là "không cùng môi trường".
   - Không chạy được điểm nào của s = 20131101 thì check là SKIP.
10. **TRAIN_ROWS_MATCH_FRACTION.** Đòi |n_rows − fraction · N| ≤ 0,01 · fraction · N, với N là số dòng 100% đếm trong cùng lượt. Giá trị check ghi thêm việc N có bằng 86.088.135 dòng của NB21 hay không.
11. **SAME_FEATURES.** `GBM_FEATURES` của harness phải đúng 23 cột, theo đúng thứ tự `features` trong STORE_MANIFEST của NB21 (nhúng lúc dựng).
12. **Ngân sách và chạy tiếp.**
    - Thứ tự chạy cố định theo P3.
    - Trước mỗi điểm 30%, notebook ước lượng thời gian còn cần cho mọi điểm 10% và 100% chưa chạy. Ước lượng dùng thời gian đo được ở seed trước, nếu chưa có thì dùng thời gian NB21 × 1,25. Nếu không đủ ngân sách phiên (11,5 giờ tính từ đầu notebook), điểm 30% bị bỏ và ghi SKIP.
    - Mỗi điểm xong ghi `stages/point_<seed>_<pct>.json`. Phiên sau đặt `CONFIG['resume_root']` để bỏ qua các điểm đã xong. Bảng đặc trưng được dựng lại ở mỗi phiên, vì nó không phụ thuộc seed.
13. **Đường cong thời gian T = a + b·n.**
    - Fit bằng OLS trên các điểm cùng đường train phổ biến nhất. Mặc định là SparkXGB; điểm dùng dự phòng bị loại khỏi fit nhưng vẫn có trong bảng.
    - Khoảng tin cậy dùng bootstrap theo điểm, B = 1.000, seed 20131101, phân vị 2,5–97,5%.
14. **FEATURES_MATCH_REFERENCE** (thêm, như NB21): đối chiếu đặc trưng Spark với bản pandas `reference_features` trên 3 chuỗi × 2 origin SEL.
15. **Hình.**
    - Trái: MASE48 theo fraction, trục x log.
    - Phải: thời gian huấn luyện theo số dòng, cả hai trục log, kèm đường T = a + b·n.
    - Mỗi seed một màu cố định; ảnh 300 dpi, không có tiêu đề.
16. **Tệp check** `checks.json` theo quy ước, thêm `checks.csv` cho công cụ chỉ mục, như NB29.
