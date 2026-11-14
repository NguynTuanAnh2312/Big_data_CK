# P4 — NB32: các cách hiểu đã chốt trước khi chạy

Các điểm dưới đây được nêu khi đọc `P4_NB32_h1_bootstrap_phu_thuoc.md` và được commit sau tag `v2-ext-protocol`, **trước mọi lượt chạy NB32** (chưa thấy kết quả nào). Chúng chỉ làm rõ chỗ giao thức chưa nói; không tham số, ngưỡng, seed hay cửa sổ nào bị đổi.

1. **Đầu vào.**
   - DATA NB18 (`v2-hierarchy-data`, hash manifest `196a0b01…`).
   - STORE của NB21b (`V2_21B_GBMID_20261111T133333Z`, hash `cbfd2026…`): dự báo day-ahead `GBM_L4_kwh` cấp hộ.
   - STORE của NB24 (`V2_24_AGGCURVE_20261111T211604Z`, hash `d1822489…`): `agg_groups.parquet` (950 nhóm), `agg_curve.parquet`, `curve_bootstrap.parquet` và H1 trong manifest.
   - Cả ba được tìm theo manifest và kiểm sha256 từng tệp. STORE24 phải ghi đúng hash của DATA và STORE21B đang dùng.
2. **Nhóm của NB24.** Đọc từ `agg_groups.parquet`. Notebook sinh lại 950 nhóm bằng `default_rng(2024)` theo đúng thủ tục NB24 và đòi trùng membership đã lưu (check `NB24_GROUPS_REPRODUCED`).
3. **Tổng đủ theo ngày.** "Ngày d" là một origin EVAL: 48 khe từ d 00:30 đến d+1 00:00, đúng đơn vị của `aggregate_eval` trong harness.
   - Chuỗi nhóm và dự báo `GBM_L4_kwh_BU` của nhóm dùng nguyên văn hàm `agg_day` và `bu_origin` của NB24 (nhân ma trận thành viên thưa).
   - Một khe được tính khi mọi thành viên có dự báo; giá trị thực của nhóm theo quy tắc NB18 như NB24.
   - Bảng `NB32_group_daily_sums.parquet` có một dòng cho mỗi (thiết kế, nhóm, origin) với n, sse, sy, sae, say. Bảng không có cột theo khe.
4. **Chỉ EVAL.** Bảng chuỗi bị lọc 01/11/2013 00:00 < ds ≤ 28/02/2014 00:00 ngay khi đọc, và dự báo bị lọc theo 119 origin EVAL. Không tính s48, MASE hay bất kỳ thứ gì trên SEL.
5. **Khối tuần (B1).** Khối k gồm các origin có (origin − 01/11/2013) // 7 = k, với k = 0…16. Ngày 19/01/2014 (bị che, n = 0) vẫn nằm trong khối của nó.
6. **Thứ tự rút ngẫu nhiên của B1.** Dùng một bộ sinh `default_rng(20231101)`. Mỗi lần lặp rút 17 khối có hoàn lại, rồi rút nhóm có hoàn lại trong từng N theo thứ tự lưới (số nhóm rút bằng số nhóm hợp lệ của N đó). Khối được chọn nhiều lần thì cộng nhiều lần.
7. **Điểm fit và lần fit lại.**
   - Hàm `fit_curve`, `boot_fit` và cách lấy phân vị (`inverted_cdf`) chép nguyên văn từ NB24.
   - Điểm ước lượng của mọi thiết kế dùng lưới 9 điểm khởi đầu của NB24.
   - Mỗi lần fit lại trong bootstrap (B1, B2, B2_N≤500) dùng đúng hai điểm khởi đầu như `boot_fit` của NB24: điểm ước lượng của thiết kế đó, và cùng điểm với p = 1, α₁ × 0,5.
   - Một lần fit lại thất bại thì bị loại khỏi phân vị và được đếm. Nếu dưới 99% lần fit thành công thì check `BOOTSTRAP_FITS_OK` FAIL; check này không chặn.
8. **Điểm ước lượng của B1** là fit trên 950 nhóm với tổng toàn kỳ, tức đúng fit của `REPRO_NB24_POINT`. B1 chỉ thay khoảng tin cậy.
9. **Nhóm không hợp lệ.** Như NB24: nhóm có W ≤ 0 hoặc CV không hữu hạn bị loại. Trong bootstrap, nhóm như vậy sau khi lấy lại cũng bị loại khỏi lần fit đó.
10. **B2.**
    - Hộ được xếp theo `l4_id` như NB24.
    - Một bộ sinh `default_rng(20241101)` gọi `permutation(4367)` một lần cho mỗi N, theo thứ tự lưới.
    - Nhóm r của cỡ N là đoạn [r·N, (r+1)·N) của hoán vị, với r < R(N) = min(50, ⌊4.367/N⌋).
    - Bootstrap dùng `default_rng(20241102)` và lấy lại trong từng N theo thứ tự lưới; N chỉ có 1 nhóm thì giữ nguyên.
    - Phân tích độ nhạy B2_N≤500 dùng cùng nhóm, fit trên N ≤ 500, và bootstrap với một bộ sinh mới cũng là `default_rng(20241102)`.
11. **Dòng NB24 trong `NB32_h1_fits.csv`.** Điểm ước lượng lấy từ H1 trong manifest STORE24. Khoảng tin cậy là phân vị `inverted_cdf` của `curve_bootstrap.parquet` (GBM_L4_kwh_BU, EVAL, cv_rmse) và phải trùng H1 đã lưu.
12. **REPRO_NB24_POINT.** Fit trên tổng toàn kỳ của 950 nhóm phải cho |p − 0,884182| ≤ 1e-3 và |√α₁ − 0,041432| ≤ 1e-3 (√α₁ tính theo tỷ lệ, không theo %). Mốc so là giá trị đầy đủ của NB24.
13. **DAILY_SUMS_ADD_UP.**
    - Với mỗi nhóm NB24: Σ_d n bằng đúng n của NB24.
    - Σ_d sse và Σ_d sy lệch tương đối không quá 1e-9 so với sse = (CV·W)²·n và sy = W·n, dựng lại từ `agg_curve.parquet`.
14. **W\*.** Báo theo đơn vị của fit (kWh mỗi nửa giờ) và thêm cột kWh/h (× 2) như NB24. Khi α₁ = 0 thì W\* = ∞.
15. **Kết luận.** `h1_supported` = (cận trên p < 1) và (cận dưới √α₁ > 0).
    - H1 "vững" khi thỏa ở cả B1 và B2.
    - "Vững một phần" khi thỏa ở đúng một trong hai.
    - "Không vững" khi thỏa ở cả hai đều không.
    - B2_N≤500 chỉ là phân tích độ nhạy, không vào tiêu chí.
    - Câu kết luận là câu đã chốt ở mục 7 của P4.
16. **PRIVACY_NO_GROUP_SERIES.** Chuỗi nhóm chỉ nằm trong thư mục tạm và bị xóa khi xong. Check quét mọi parquet trong thư mục output và đòi không tệp nào có cột `ds`, `y` hay `h`.
17. **Hình.** Hai panel (p và √α₁), mỗi thiết kế một khoảng tin cậy nằm ngang kèm điểm ước lượng, có đường tham chiếu p = 1 và √α₁ = 0. Ảnh 300 dpi, không tiêu đề.
18. **FIXTURE.** Ô FIXTURE sinh 60 hộ giả, EVAL thu nhỏ còn 21 ngày (3 khối, một ngày bị che), lưới [1, 2, 3, 5, 10, 20, 30, 50] với 6 nhóm mỗi cỡ, và B = 50. Nó cũng sinh STORE21B và STORE24 giả nhất quán với dữ liệu giả. STORE24 giả được tính bằng pandas, độc lập với đường Spark. Ô này không đọc dữ liệu thật.
19. **Tệp check.** `checks.json` theo quy ước, thêm `checks.csv` như NB29–NB31.
