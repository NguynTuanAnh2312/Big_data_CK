# P3 — NB31: Đường cong lượng dữ liệu của GBM với nhiều hạt giống (quyết định D22)

## 1. Mục tiêu
NB21 cho thấy GBM_L4 huấn luyện trên 10%, 30% và 100% dòng cấp hộ có MASE48 trên SEL gần như bằng nhau (0,7574 / 0,7574 / 0,7582), nhưng chỉ với **một** hạt giống chia mẫu và một random_state. NB31 lặp lại thí nghiệm với hai hạt giống mới để biết kết luận "10% dữ liệu đã đủ" có vững không.

## 2. Giả thuyết và tiêu chí đăng ký trước
- **H-DC:** Với cấu hình GBM_L4 cố định, MASE48 cấp hộ trên SEL khi huấn luyện trên 10% dòng không kém hơn khi huấn luyện trên 100% dòng quá 0,005 (khoảng 0,7% giá trị).
- **Tiêu chí ủng hộ:** với **mọi** hạt giống s ∈ {20131101, 20131102, 20131103}: MASE48(10%, s) − MASE48(100%, s) ≤ 0,005.
- **Phụ:** độ lệch chuẩn giữa các hạt giống của MASE48 ở mỗi tỷ lệ; đường cong thời gian huấn luyện theo số dòng (fit T = a + b·n).

## 3. Thiết kế
- Mô hình: **GBM_L4** đúng như NB21 (mất mát tuyệt đối, trọng số ν/s48, 23 đặc trưng, siêu tham số D11b), huấn luyện bằng SparkXGBRegressor với 4 worker (nếu lỗi OOM thì dự phòng như D11h và ghi lại).
- Dữ liệu huấn luyện: như lượt SEL của NB21 (lịch sử từ 01/07/2012 tới trước SEL).
- Tỷ lệ: 10%, 30%, 100%. Lấy mẫu theo dòng bằng `sample(fraction, seed=s)` trên cùng bảng đặc trưng; với 100% không lấy mẫu.
- Hạt giống: s = 20131101 (lặp lại NB21, dùng làm check tái lập), 20131102, 20131103. Cùng giá trị s được dùng cho cả lấy mẫu và `random_state` của XGBoost.
- Đánh giá: **chỉ SEL** (61 origin), MASE48 và nMAE cấp hộ, như NB21. Không chấm EVAL.
- Thứ tự chạy: (s = 20131102: 10% → 30% → 100%), (s = 20131103: …), rồi s = 20131101 cuối cùng làm check tái lập. Nếu hết ngân sách phiên Kaggle, ưu tiên đủ 10% và 100% cho cả ba hạt giống; 30% là phụ.

## 4. Check
- `REPRO_NB21_SEED`: với s = 20131101, MASE48 L4 SEL tái lập NB21 (0,7573697660 cho 10%; 0,7581988020 cho 100%) trong sai số 1e-4. Nếu FAIL (ví dụ do khác phiên bản thư viện), ghi phiên bản và vẫn báo kết quả, nhưng đánh dấu so sánh với NB21 là "không cùng môi trường".
- `SAME_FEATURES`: danh sách đặc trưng đúng 23 cột như NB21.
- `NO_EVAL_READ`.
- `TRAIN_ROWS_MATCH_FRACTION`: số dòng huấn luyện nằm trong ±1% của tỷ lệ × tổng dòng.

## 5. Đầu ra
`tables/NB31_data_curve_seeds.csv` (cột: seed, fraction, n_rows, train_seconds, mase48_L4_sel, nmae_L4_sel), `NB31_data_curve_summary.csv` (trung bình, độ lệch chuẩn, min, max theo fraction); `figures/NB31_data_curve_seeds.png` (trái: MASE48 theo fraction, mỗi seed một đường mảnh + trung bình đậm; phải: thời gian huấn luyện theo số dòng, trục log).

## 6. Câu kết luận đã chốt
- **Nếu H-DC được ủng hộ:** "Qua ba hạt giống, MASE48 cấp hộ khi huấn luyện trên 10% dữ liệu chỉ chênh tối đa … so với 100% dữ liệu, trong khi thời gian huấn luyện thấp hơn khoảng … lần. Kết luận '10% dữ liệu đã đủ cho cấu hình này' vững qua các hạt giống."
- **Nếu không:** "Với hạt giống …, huấn luyện trên 10% dữ liệu kém hơn 100% dữ liệu …; do đó lượng dữ liệu cần thiết phụ thuộc vào mẫu được rút, và kết luận ở NB21 chỉ là một trường hợp."
