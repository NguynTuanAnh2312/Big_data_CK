# P7 — NB35: các cách hiểu đã chốt trước khi chạy

Các điểm dưới đây được nêu khi đọc `P7_NB35_thoi_tiet.md` và được commit sau tag `v2-ext-protocol`, **trước mọi lượt chạy NB35** (chưa thấy kết quả nào). Chúng chỉ làm rõ chỗ giao thức chưa nói; không tham số, ngưỡng, seed hay cửa sổ nào bị đổi.

1. **Đầu vào.**
   - DATA NB18 (`196a0b01…`).
   - Tệp `weather_hourly_darksky.csv` của bộ dữ liệu Smart meters in London, đúng tệp NB17 đã đọc. Tệp này không có manifest. Notebook nhận diện nó bằng tên, rồi kiểm theo kết quả NB17: 21.165 dòng; giờ đầu 2011-11-01 00:00:00; giờ cuối 2014-03-31 22:00:00; đúng 2 giờ thiếu (2013-09-09 23:00 và 2013-09-10 00:00); không giờ trùng. sha256 của tệp được ghi vào `inputs.json`.
   - STORE NB21 (`d51c309d…`): chỉ dùng cho `BASE_REPRO` và để báo số NB21 bên cạnh.
   - STORE NB21b (`cbfd2026…`): dùng cho check đường ống sàn sai số (điểm 11).
   - STORE NB24 (`d1822489…`): 950 nhóm và H1 đã lưu.
2. **Biến thời tiết.** Dùng `temperature`, `apparentTemperature`, `humidity`, `windSpeed`. Tệp DarkSky theo giờ không có `cloudCover`, nên cột này bị bỏ và được ghi vào bảng phủ (đúng như P7 mục 2 cho phép). Cột `time` là UTC (kết luận của NB17).
3. **Nối as-of lùi.** Với thời điểm yêu cầu τ, giá trị là quan trắc gần nhất có `time ≤ τ`, nếu `τ − time ≤ 3 giờ`; nếu không thì NaN. Không nội suy, không điền tiến. Cài đặt là `pandas.merge_asof(direction='backward', tolerance=3h)` trên lưới nửa giờ. Mọi đặc trưng thời tiết chỉ phụ thuộc `ds` (và origin D suy ra từ `ds`), nên chúng được tính một lần trong một bảng nhỏ theo `ds`, rồi nối broadcast vào bảng đặc trưng của harness.
4. **A1: 12 cột, chỉ dùng thông tin có tại origin D 00:00.**
   - `o_temperature`, `o_humidity`, `o_windSpeed`: as-of tại D 00:00. Đây là "nhiệt độ, độ ẩm, gió lúc D 00:00"; cột mây bị bỏ theo điểm 2.
   - `p24_temp_mean`, `p24_temp_min`, `p24_temp_max`: trên các quan trắc giờ có `time ∈ (D − 24 giờ, D]`.
   - `p24_hdd`: trung bình của `max(0; 15,5 − temperature)` trên cùng các quan trắc.
   - `d1_temperature`, `d1_apparentTemperature`, `d1_humidity`, `d1_windSpeed`: as-of tại t − 24 giờ, với t là khe mục tiêu. Mọi t − 24 giờ ≤ D 00:00.
   - `d1_hdd = max(0; 15,5 − d1_temperature)`.
5. **A2: A1 cộng 6 cột "oracle".**
   - `t_temperature`, `t_apparentTemperature`, `t_humidity`, `t_windSpeed`: as-of tại t.
   - `t_hdd = max(0; 15,5 − t_temperature)`.
   - `dD_temp_mean`: trung bình nhiệt độ quan trắc có `time ∈ (D, D + 24 giờ]`, tức ngày của các khe mục tiêu.
6. **Thứ tự đặc trưng.** 23 đặc trưng của NB21, rồi 12 cột A1, rồi 6 cột A2. Giá trị thiếu để NaN; XGBoost tự xử lý.
7. **Mô hình và lịch.** Có 3 biến thể (gốc, A1, A2) × 2 họ mô hình × 2 lượt huấn luyện = 12 lần fit.
   - **`GBM_agg`:** dòng L0–L3, 100%, trọng số `weight`, `reg:absoluteerror`.
   - **`GBM_L4_kwh`:** 30% dòng L4, lấy mẫu bằng `xxhash64(unique_id, ds, 20131101)` như NB21b; trọng số `weight_kwh`; `reg:squarederror`.
   - **Hai lượt huấn luyện:** lượt SEL train đến 01/09/2013 00:00 rồi dự báo 61 origin SEL; lượt EVAL train đến 01/11/2013 00:00 rồi dự báo 119 origin EVAL.
   - **Siêu tham số:** D11b, `random_state = 20131101`. Đường fit là `fit_any` của NB21: SparkXGB 4 worker, thử 2 lần, rồi dự phòng XGBoost một máy.
   - **BU:** `bottom_up` của harness cộng dự báo `GBM_L4_kwh` của mỗi biến thể lên L0–L3.
8. **Mô hình gốc được huấn luyện lại trong notebook.** Điều này cần cho `BASE_REPRO` và để đo chi phí trên cùng máy.
   - Mọi so sánh A1/A2 với gốc dùng bản gốc chạy lại, cùng đường mã và cùng môi trường.
   - P7 chỉ quy định trường hợp `BASE_REPRO` FAIL (so với bản chạy lại); khi PASS, hai bản gốc trùng nhau trong 1e-3.
   - Số của NB21/NB21b được báo thêm trong một cột riêng.
9. **E-W1.**
   - **MASE48 và nMAE theo cấp:** `aggregate_eval`, `series_metrics` và `level_metrics` của harness, trên SEL và EVAL. Các cặp so sánh:
     - `GBM_agg±A` ở L0–L3;
     - `GBM_L4_kwh±A` ở L4;
     - `GBM_L4_kwh±A_BU` ở L0–L3.
   - ΔMASE48 (%) = 100 · (MASE48 biến thể / MASE48 gốc cùng họ − 1).
   - **DM-HLN:** dùng `dm_hln` của NB23 nguyên văn (HAC lag 7), trên MAE theo ngày (sae/n của mỗi origin EVAL), ở 11 chuỗi L0–L2. Có hai họ:
     - `GBM_agg+A1` so với `GBM_agg`;
     - `GBM_agg+A2` so với `GBM_agg`.
     - Holm áp trong mỗi họ (11 p-value).
   - **Tiêu chí "A1 giúp":** ΔMASE48 của `GBM_agg+A1` ở L0 trên EVAL ≤ −2%, **và** ở L0 p Holm < 0,05 với chênh lệch trung bình < 0.
10. **E-W2.**
    - **Nhóm:** 950 nhóm NB24, đọc từ `agg_groups.parquet` và sinh lại bằng `default_rng(2024)` như NB32.
    - **Tổng hợp:** chuỗi thực và BU của nhóm trên EVAL dùng `agg_day` và `bu_origin` của NB24, chép nguyên văn như NB32.
    - **Fit:** CV(RMSE) gộp, `fit_curve` của NB24.
    - **Bootstrap:** B = 1.000 với seed **2024**, đúng như P7 viết. NB24 đã dùng seed 24 cho bootstrap; điều này không ảnh hưởng tiêu chí, vì mốc so sánh là con số cố định.
    - **Ba mô hình:** `GBM_L4_kwh_BU` gốc chạy lại, `+A1_BU` và `+A2_BU`.
    - **Tiêu chí "sàn giảm":** cận trên 97,5% của √α₁ (A1 hoặc A2) < 0,040412, tức cận dưới 2,5% của √α₁ đã lưu trong H1 của NB24 (4,04%).
    - W* báo bằng kWh/h như NB24 (2 · W* theo nửa giờ).
11. **`FLOOR_PIPELINE_REPRO` (thêm, chặn, chạy trước mọi lần fit).** BU từ dự báo `GBM_L4_kwh` đã lưu của NB21b, đi qua đường ống ở điểm 10, phải cho lại p và √α₁ của NB24 trong 1e-3. Check này bảo đảm sàn của A1/A2 được đo bằng cùng phép đo với NB24.
12. **Ngày lạnh.**
    - Nhiệt độ trung bình của ngày D là trung bình nhiệt độ quan trắc có `time ∈ (D, D + 24 giờ]`.
    - "10% ngày lạnh nhất EVAL" là ⌈0,1 · 119⌉ = 12 origin EVAL có nhiệt độ trung bình thấp nhất (hòa thì lấy ngày sớm hơn). "Các ngày còn lại" là 107 origin kia.
    - MASE48 của mỗi tầng gộp sae/n trên các origin của tầng, với cùng s48.
13. **Chi phí.** Đo trong cùng phiên: thời gian fit của từng lần fit, số dòng train, đường fit, và tỷ lệ so với bản gốc cùng họ và cùng lượt. Thời gian dựng bảng thời tiết và nối vào bảng đặc trưng được ghi riêng.
14. **Các check của P7 mục 5.**
    - **`WEATHER_UTC_ASOF`:** chọn 100 cặp (khe nửa giờ trong [01/07/2012, 28/02/2014], biến) bằng `default_rng(20131101)`. Dựng lại từ tệp gốc: thời điểm quan trắc được dùng phải ≤ thời điểm yêu cầu và cách không quá 3 giờ; giá trị phải là NaN khi và chỉ khi không có quan trắc nào trong 3 giờ đó.
    - **`A1_NO_FUTURE`:** chọn 50 bộ (chuỗi, origin) từ bảng đặc trưng, seed 20131101. Giá trị A1 trên các dòng đó phải trùng bảng thời tiết theo `ds`, và thời điểm quan trắc muộn nhất mà mọi cột A1 dùng phải ≤ origin.
    - **`A2_LABELLED_ORACLE`:** mọi dòng có A2 trong mọi bảng đều có cột `oracle_note` khác rỗng. Mọi nhãn A2 trong hình đều chứa chữ "oracle", và mỗi hình có A2 ghi câu nhãn của P7.
    - **`BASE_REPRO`:** |MASE48 L0 SEL của `GBM_agg` chạy lại − 0,6892289| ≤ 1e-3. Số mốc là MASE48 L0 SEL của `GBM_agg` trong `eval_series` của NB21. Check này không chặn: FAIL thì vẫn so với bản chạy lại, như điểm 8.
15. **Chạy tiếp.** Mỗi lần fit xong ghi `stages/<họ>_<biến thể>_<lượt>.json` cùng các tổng đủ nhỏ:
    - (chuỗi × origin) ở L0–L3;
    - (chuỗi × tầng) ở L4;
    - tổng EVAL của 950 nhóm.

    Phiên bị ngắt thì đặt `CONFIG['resume_root']` để bỏ qua phần đã xong. Dự báo cấp hộ chỉ nằm trong thư mục tạm.
16. **FIXTURE.**
    - 48 hộ giả: 2 tariff × 2 ACORN × 2 lộ, có chuỗi tổng.
    - Tệp thời tiết giả theo giờ, không có `cloudCover`, có một khoảng trống 5 giờ.
    - STORE21b và STORE24 giả. Nhóm, chỉ số và H1 của STORE24 giả được tính bằng pandas, độc lập với đường Spark.
    - 30 cây; SEL 10 origin, EVAL 21 origin.
    - `BASE_REPRO` là SKIP. Ô này không đọc dữ liệu thật.
17. **Tệp check** `checks.json` theo quy ước, thêm `checks.csv` như NB29–NB34.
