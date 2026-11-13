# P1 — NB29: các cách hiểu đã chốt trước khi chạy

Các điểm dưới đây được nêu khi đọc P1_NB29_fold2_mua_dong_2012.md, được người chủ dự án chấp thuận ngày 14/11/2026, và được commit **trước** tag `v2-ext-protocol`, trước mọi lượt chạy NB29 trên dữ liệu thật. Chúng làm rõ chỗ giao thức chưa nói, không đổi tham số, ngưỡng, seed hay cửa sổ nào đã ghi.

1. **Đầu vào.** Silver của NB01 được tìm theo hash manifest như NB17/NB18. `household_dims.csv` và `calendar_holidays.csv` lấy từ output NB17. `v2-hierarchy-data` (DATA fold 1) dùng cho `REPRO_FOLD1_SN48` và để đếm số hộ chung với 4.367 hộ. Bảng fold 1 lấy từ thư mục run NB23 và NB23b.
2. **Tách notebook.** NB29a = bước 1–4; NB29b = bước 5–10. run_id cùng tiền tố `V2_29_FOLD2_` (`V2_29_FOLD2_A_…`, `V2_29_FOLD2_B_…`). NB29a ghi mốc trung gian để chạy lại tiếp được.
3. **Khóa EVAL₂.** Khóa chặn việc *chấm* (ghép số thực với dự báo để tính chỉ số) cho mọi origin ≥ 01/11/2012 khi chưa có `sel2_frozen.json`. Sinh dự báo cho origin EVAL₂ ở NB29a được phép (dữ liệu đầu vào chỉ tới mốc phát hành). Mọi lượt gọi hàm chấm được ghi thời điểm.
4. **Ngày lễ.** Lịch ngày lễ lấy từ `calendar_holidays.csv` của NB17 (gói holidays, D4), truyền qua tham số `holidays` của harness; mặc định của harness không đổi.
5. **BU.** Không huấn luyện GBM_L4_mean; ứng viên BU cố định là GBM_L4_kwh_BU (P1 bước 4 chỉ định), không chạy lựa chọn D12(b).
6. **Phạm vi.** Chỉ day-ahead. Intraday và V1 không thuộc NB29.
7. **Lượng dữ liệu GBM.** Thử 100%; nếu SparkXGB lỗi bộ nhớ hai lần thì chuyển XGBoost một nút (D11h); nếu vẫn lỗi thì 30%, rồi 10%. Ghi mức thực dùng.
8. **Lưới phân cấp** bắt đầu 23/11/2011 00:30, kết thúc 01/03/2013 00:00. Trước cửa sổ chọn hộ, đầu vào của chuỗi tổng hợp đọc theo D8.
9. **Phần dư reconcile.** Như NB23: các origin SEL₂ đầu chưa đủ 7 origin trước thì dùng MinT-wls cấu trúc; EVAL₂ lấy phần dư từ SEL₂.
10. **H-F2.** Block = 7 origin liên tiếp từ 01/11/2012 (17 block). Mỗi lượt lấy lại các tuần có hoàn lại, gộp sae và n theo chuỗi, tính MASE48 trung bình đều năm cấp và chênh D18 − D14g₂. B = 2.000, seed 20121101.
11. **Kiểm định phụ (a)** theo từng chuỗi L0–L2 (11 chuỗi) như NB23, Holm trong họ.
12. **D14g₂** chọn trong 14 cặp: 2 nền × (base + 6 phương pháp).
13. **R2** dùng bảng `cost_tier` của NB23, bỏ mô hình intraday và V1.
14. **Khoảng dự báo** không tính trong NB29; H-F2 dùng dự báo điểm.
15. **NO_INFO_AFTER_ORIGIN.** 50 cặp (chuỗi, origin) ngẫu nhiên, seed 20131101: tính lại đặc trưng bằng `reference_features` trên dữ liệu ≤ origin, đối chiếu với đặc trưng Spark, ghi max(ts_end) đã đọc.
16. **Tệp check.** `checks.json` theo quy ước, thêm `checks.csv` cho công cụ chỉ mục.
17. **Mặt nạ F1** tính lại trên cửa sổ chọn hộ mới; báo số origin EVAL₂ thực được chấm.
18. **Hạn chế ghi trong README:** V1 đã dùng 01–02/2013; một số lựa chọn thiết kế chung của V2 có gốc từ bằng chứng V1.
