# P6 — NB34: các cách hiểu đã chốt trước khi chạy

Các điểm dưới đây được nêu khi đọc `P6_NB34_co_lo_gia_lap.md` và được commit sau tag `v2-ext-protocol`, **trước mọi lượt chạy NB34** (chưa thấy kết quả nào). Chúng chỉ làm rõ chỗ giao thức chưa nói; không tham số, ngưỡng, seed hay biến thể nào bị đổi.

1. **Đầu vào.**
   - DATA NB18 (`196a0b01…`).
   - Output NB21 (`V2_21_GBM_20261111T075233Z`, STORE `d51c309d…`), gồm cả thư mục `models/`.
   - STORE NB21b (`cbfd2026…`).
   - STORE NB23 (`f93be970…`), chỉ dùng cho check phụ: nếu không gắn thì check đó là SKIP.
2. **Đường dự báo cơ sở: `eval_only`.** NB21 chỉ lưu booster EVAL-refit (`models/GBM_agg_eval`); không có booster của lượt SEL. Theo P6 mục 3 bước 2:
   - Chỉ chấm 119 origin EVAL.
   - Phần dư cho MinT-wlsvar/MinT-shrink lấy từ tối đa 28 origin EVAL trước đó.
   - Origin có ít hơn 7 origin trước (7 origin đầu) dùng MinT-wls cấu trúc theo `reconcile_origin` (`min_rows = 48 × 7`, như NB23).
   - S50 cũng chạy theo đúng đường này.
   - Notebook vẫn kiểm sự vắng mặt của booster SEL và ghi `base_path` vào `summary.json`.
3. **Chia lộ.** Dùng đúng mã của NB18: `row_number` trong ô (tariff, acorn_grp), sắp theo `xxhash64(meter_id, seed)` rồi `meter_id`.
   - `feeder = floor((rn−1)/size)`.
   - Lộ cuối dưới `feeder_min` gộp vào lộ trước.
   - Ô có ít hơn `size` hộ là một lộ.
   - `acorn_grp` là cột đã gộp quyền riêng tư trong `dim_household`.
4. **S50_REPRODUCES_NB18.** S50 phải cho đúng 89 lộ với cùng membership như `feeder_id` của NB18. Thêm hai check cùng loại: S50-r1 và S50-r2 phải trùng `feeder_id_s1` và `feeder_id_s2` mà NB18 đã sinh với seed 20131102 và 20131103.
5. **L3_SIZES_WITHIN_RULE.** Mọi lộ có cỡ trong [feeder_min, 2 × feeder_size), trừ lộ là cả một ô có ít hơn feeder_size hộ. Đây là ngoại lệ của chính quy tắc NB18; ô Std/Other-U có 31 hộ và ô ToU/Other-U có 5 hộ.
6. **Chuỗi L3 mới.** Dựng bằng hàm `agg_day` của NB24, chép nguyên văn: tích ma trận thành viên thưa theo ngày, quy tắc tổng hợp của NB18. Một lượt dựng cho mọi lộ của năm biến thể, trên khoảng [đầu cửa sổ thang đo − 1 ngày, 28/02/2014 00:00].
   - Check `S50_SERIES_MATCH_NB18`: chuỗi L3 của S50 phải trùng chuỗi L3 đã lưu của NB18 trên toàn khoảng (y lệch ≤ 1e-6 tương đối; các cột đếm và cờ phải trùng).
7. **s48 và ν của chuỗi L3 mới.** Dùng mã J1e của NB18, chép nguyên văn, trên cửa sổ thang đo 01/03/2013 00:30 – 01/09/2013 00:00. Mã cho ra s48_mae, s48_mse, s48_pairs, mean_load_scale và energy_28d.
   - Check: với S50, các giá trị này trùng `dim_series` (tương đối 1e-9).
   - ν (`norm`) và các đặc trưng tĩnh lấy từ `series_static` của harness.
8. **Dự báo L3.** `dayahead_features` của harness cho 119 origin EVAL, rồi `predict_boosters` với booster `GBM_agg_eval`. `load_booster`, `BoosterRef` và `_long` lấy từ JOB_CODE của NB25 (nguyên văn): ŷ = max(p, 0) · norm, như NB21.
   - **GBM_FEATURES_MATCH_NB21** có hai phần:
     - (a) 23 đặc trưng đúng thứ tự trong manifest NB21;
     - (b) dự báo L3 của S50 trùng dự báo `GBM_agg` L3 EVAL đã lưu của NB21: tỷ lệ dòng lệch tương đối > 1e-5 không quá 1e-4.
9. **Nền RB_GBM.** L0–L2 lấy dự báo `GBM_agg` EVAL đã lưu của NB21 (không đổi giữa các biến thể). L3 là dự báo mới. L4 là `GBM_L4_kwh` của NB21b. Check `BASE_COMPLETE` đòi không có ô thiếu.
10. **Điều hòa.** `reconcile_origin` của harness, theo vòng origin trên driver, đúng như `recon_chunk` của NB23:
    - X là phần dư y − ŷ của các origin trước, mỗi (origin, h) một dòng; bỏ dòng có y thiếu.
    - Biến thể `base` là dự báo chưa điều hòa.
    - Sáu phương pháp: BU, TD, MinT-ols, MinT-wls, MinT-wlsvar, MinT-shrink.
11. **Chấm.** Với mỗi chuỗi, tổng đủ (n, sae, sse, say, sy) gộp 119 origin EVAL, h = 1…48.
    - MASE48 của chuỗi = (sae/n)/s48, chỉ với chuỗi `mase_eligible`.
    - MASE48 của một cấp = trung bình đều của MASE48 các chuỗi, như `level_metrics`.
    - ΔMASE48 (%) = 100 · (MASE48 phương pháp / MASE48 base − 1).
12. **Kiểm định.** Dùng `series_pair` và `sign_boot` của NB23 (sign test hai phía, bootstrap theo lộ lấy trung bình chênh lệch, phân vị 2,5–97,5%).
    - Mỗi kiểm định dùng một bộ sinh mới `default_rng(20131101)`, B = 2.000, nên kết quả không phụ thuộc thứ tự.
    - Cùng các lần rút đó, notebook tính khoảng tin cậy của ΔMASE48 (%) = 100 · (trung bình A / trung bình B − 1) cho hình.
    - Holm áp lên 10 p-value của sign test (5 biến thể × MinT-wls, MinT-shrink).
13. **Tiêu chí H3 vững.** Ở cả năm biến thể, `boot_hi` (cận trên 97,5% của trung bình MASE48(MinT-wls) − MASE48(base) theo lộ) < 0.
14. **Check phụ S50_VS_NB23 (không chặn).** Ở L3, tổng sae và n theo lộ của S50 cho base, BU, TD, MinT-ols và MinT-wls phải trùng `eval` RB_GBM EVAL của NB23 (tương đối 1e-5). MinT-wlsvar và MinT-shrink khác nhau ở 28 origin EVAL đầu, vì NB23 có thêm phần dư SEL; chênh lệch của hai phương pháp này được báo, không kiểm.
15. **COHERENT_ALL_VARIANTS.** max |P_agg − C · P_bottom| < 1e-6 ở mọi khe, mọi origin, mọi phương pháp điều hòa và mọi biến thể.
16. **NO_TUNING.**
    - Không huấn luyện mô hình nào; sha256 của booster được ghi lại.
    - Danh sách đặc trưng bằng NB21.
    - `resid_origins = 28`, `resid_min_origins = 7` bằng cấu hình NB23.
    - Các tham số MinT nằm trong harness, không đổi.
17. **Quyền riêng tư.** Chuỗi L3 mới chỉ nằm trong thư mục tạm. Đầu ra chỉ có tổng đủ theo chuỗi và chỉ số.
18. **Hình.** ΔMASE48 (%) ở L3 của MinT-wls và MinT-shrink theo năm biến thể, kèm khoảng tin cậy bootstrap 95%, có đường 0. Ảnh 300 dpi, không tiêu đề.
19. **FIXTURE.**
    - 223 hộ giả trong bốn ô (60, 45, 110, 8 hộ), có lộ cuối bị gộp và ô nhỏ.
    - Cửa sổ thang đo và EVAL thu nhỏ: thang đo tháng 9/2013; EVAL gồm 21 origin từ 01/11/2013.
    - DATA giả (L0–L4 và dim_series) tính bằng pandas, độc lập với đường Spark.
    - Một booster XGBoost nhỏ huấn luyện trên số giả.
    - Dự báo L0–L2 và L4 giả. Phần (b) của GBM_FEATURES_MATCH_NB21 và S50_VS_NB23 là SKIP, vì dự báo L3 đã lưu và NB23 không có ở dữ liệu giả.
    - Ô này không đọc dữ liệu thật.
20. **Tệp check** `checks.json` theo quy ước, thêm `checks.csv` như NB29–NB33.
