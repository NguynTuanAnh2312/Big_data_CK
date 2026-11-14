# P8 — NB36: các cách hiểu đã chốt trước khi chạy

Các điểm dưới đây được nêu khi đọc `P8_NB36_ho_bi_loai.md` và được commit sau tag `v2-ext-protocol`, **trước mọi lượt chạy NB36** (chưa thấy kết quả nào). Chúng chỉ làm rõ chỗ giao thức chưa nói; không tham số, ngưỡng, seed hay cửa sổ nào bị đổi.

1. **Đầu vào.**
   - Silver NB01 (DATA NB01, hash manifest `25bf7c8d…`, như NB29a/NB33). Chỉ kiểm hash manifest, không kiểm sha256 từng tệp (167 triệu dòng), như NB33.
   - DATA NB18 (`196a0b01…`).
   - **Toàn bộ** output NB21 (`V2_21_GBM_20261111T075233Z`: STORE `d51c309d…` và thư mục `models/`).
   - STORE NB23 (`f93be970…`).
2. **Bảng lý do loại của NB17.**
   - Hai bảng được nhúng vào notebook lúc dựng (nén zlib, kèm sha256), lấy từ run NB17 `V2_17_AUDIT_PANEL_20261109T103746Z` đã commit:
     - `tables/D_panel_by_household.csv` (sha256 `78da5d3b…`, khớp MANIFEST của NB17);
     - `tables/household_dims.csv` (`57f22175…`).
   - Notebook dùng `meter_id`, `reason`, `stdorToU` và `acorn_group_v2`.
   - ACORN theo quy tắc NB18: `Unknown` → `Other-U`. Check `DIMS_RULE_MATCH_PANEL` đòi quy tắc này cho lại đúng `tariff`/`acorn_grp` của `dim_household` ở mọi hộ của tập cố định.
3. **Tập hộ bị loại.** Gồm mọi `meter_id` của Silver không thuộc `dim_household` và có ít nhất một dòng Silver với `source_timestamp ∈ (01/11/2013 00:00, 28/02/2014 00:00]`.
   - Lý do loại lấy từ bảng NB17. Hộ không có trong bảng nhận lý do `NOT_IN_NB17`; check `REASONS_FOUND` (không chặn) báo số hộ này.
   - Hộ không còn khe nào có y sau mặt nạ được ghi với 0 khe chấm.
4. **Chuỗi cấp hộ.** Dùng hàm `e2` của job NB25b (NB18 J1a), chép nguyên văn và chạy trong không gian tên riêng. Thư mục `silver` của job trỏ tới Silver NB01, như NB33.
   - **Lịch sử:** [27/02/2013 00:30, 28/02/2014 00:00]. Mốc đầu sớm hơn đầu cửa sổ thang đo hai ngày, để quy tắc điền ≤ 2 khe không phụ thuộc mốc này.
   - Điền tối đa 2 khe; mặt nạ là các khe `is_masked` của L0 trong DATA (ngày 19/01/2014).
   - Dòng chuỗi theo phần "bottom" của `e3`: `n_meters = 1{y có}`, `n_expected = 1`, `is_complete = (n_meters = 1) ∧ ¬is_masked`.
5. **s48, ν và điều kiện MASE48.** Dùng mã J1e của NB18 (chép nguyên văn như NB34) trên cửa sổ thang đo 01/03/2013 00:30 – 01/09/2013 00:00 (8.832 khe).
   - ν = `mean_load_scale`.
   - **Đủ điều kiện MASE48:** số khe có y trong cửa sổ thang đo ≥ 50% · 8.832 **và** s48 > 0.
   - **Hộ không có khe nào có y trong cửa sổ thang đo** thì không có ν, nên GBM không chấm được hộ này. Dự báo GBM của hộ là thiếu (`status = no_scale`), được đếm vào `n_missing_fc` (D8d), không bị bỏ. SN48 vẫn được chấm.
   - Đặc trưng tĩnh lấy từ `series_static` của harness.
6. **Dự báo GBM_L4.**
   - Đặc trưng: `dayahead_features` cho 119 origin EVAL, `min_present_share = 0,95`; lag thiếu để NaN.
   - Booster: `models/GBM_L4_eval` của NB21, nạp bằng `load_booster` của JOB_CODE NB25 (nguyên văn).
   - Dự báo: `predict_boosters` của harness, ŷ = max(p, 0) · ν, ép float32 như `gbm_forecasts`.
7. **SN48.** `dayahead_baselines` của harness với `models = ('SN48',)`, quy tắc dự phòng R3 (SN48 → SN336 → SWA7). Bảng đếm `status` được ghi lại.
8. **Chấm.** `scored_rows`, `aggregate_eval` và `series_metrics` của harness, `h_bucket = all`, gộp 119 origin EVAL.
   - Chỉ các khe có y được chấm.
   - Khe có y mà thiếu dự báo được đếm vào `n_missing_fc`.
   - Theo hộ: MAE = sae/n, nMAE = sae/say, MASE48 = MAE/s48 (chỉ hộ đủ điều kiện).
9. **H2-ext.** Dùng `sign_boot` của NB23 trên các hộ bị loại đủ điều kiện, có MASE48 của cả hai mô hình. Đại lượng là d = MASE48(GBM_L4) − MASE48(SN48).
   - Sign test: nhị thức hai phía.
   - Bootstrap ghép cặp theo hộ cho trung bình d: B = 2.000, `default_rng(20131101)`, phân vị 2,5–97,5%.
   - **Được ủng hộ** khi cả ba điều kiện đúng: p < 0,05; số hộ GBM tốt hơn > số hộ GBM kém hơn; `boot_hi` < 0.
10. **So sánh mô tả.**
    - **(a) Tập cố định:** đọc `eval_series` của STORE23 (`dayahead`, `base`, EVAL, `h_bucket = all`, L4, `GBM_L4` và `SN48`). Đây là cùng 119 origin.
    - **(b) Mọi hộ bị loại.**
    - **(c) Từng lý do có ≥ 30 hộ đủ điều kiện;** các lý do nhỏ hơn gộp thành `khác`.
    - Mỗi nhóm báo: số hộ, số hộ đủ điều kiện, trung vị và trung bình MASE48, nMAE gộp (Σsae/Σsay), tỷ lệ hộ GBM tốt hơn.
    - Tác động thiên lệch sống sót = trung vị MASE48 GBM_L4 (b) − (a).
11. **Check.**
    - **`DISJOINT_FROM_PANEL`:** không hộ nào của tập đánh giá nằm trong 4.367 hộ.
    - **`BOOSTER_IS_EVAL_REFIT`:** NB25 không ghi sha256 của booster. Nó nạp `models/GBM_L4_eval` của chính run NB21 này (đường dẫn trong check `MODELS_FOUND` của NB25), và dự báo `GBM_L4` của nó trùng kho NB21 tuyệt đối (check tham chiếu của NB25, sai số tối đa 0). Vì vậy check gồm hai phần:
      - (a) booster nằm ở `models/GBM_L4_eval` cạnh STORE có manifest `d51c309d…`;
      - (b) dự báo của 100 hộ ở điểm 12 trùng dự báo `GBM_L4` EVAL đã lưu của NB21: tỷ lệ dòng lệch tương đối > 1e-5 không quá 1e-4.

      sha256 của booster được ghi lại.
    - **`PANEL_REPRO_SUBSET`:** xem điểm 12.
    - **`PRIVACY`:** đầu ra không có `meter_id` thô (quét mẫu `MAC\d{6}`) và không có cột `ds`. Mã hộ băm là 16 ký tự đầu của sha256(`'NB36|' + meter_id`).
    - **Thêm:**
      - `SERIES_MATCH_NB18` và `SCALE_MATCH_NB18`: kiểm đường Silver trên 100 hộ ở điểm 12;
      - `DIMS_RULE_MATCH_PANEL`, `REASONS_FOUND`;
      - `NO_TRAINING`: không huấn luyện và không chọn gì trên các hộ này.
12. **100 hộ của tập cố định.** Chọn bằng `default_rng(20131101).choice(sorted(l4_id), 100, replace=False)`, rồi đi đúng đường của hộ bị loại (Silver → `e2` → J1e → đặc trưng → booster → chấm).
    - **`PANEL_REPRO_SUBSET`:** Σsae và Σn của 100 hộ so với `eval_series` `GBM_L4` EVAL của NB21: Σsae lệch tương đối ≤ 1e-6, Σn bằng nhau. Sai số theo từng hộ được báo kèm.
    - **`SERIES_MATCH_NB18`:** chuỗi của 100 hộ trùng chuỗi L4 của DATA trên [01/03/2013 00:30 − 1 ngày, 28/02/2014] (y lệch ≤ 1e-9; cờ trùng).
    - **`SCALE_MATCH_NB18`:** s48, `mean_load_scale` trùng `dim_series` (tương đối 1e-9).
13. **Hình** `NB36_mase_ecdf.png`: ECDF của MASE48 `GBM_L4` cho tập cố định và tập bị loại đủ điều kiện, hai đường, có đường dọc tại 1. Ảnh 300 dpi, không tiêu đề.
14. **FIXTURE.**
    - Silver giả gồm 30 hộ của tập cố định và 18 hộ bị loại thuộc đủ các lý do. Có hộ bắt đầu muộn, hộ kết thúc sớm, hộ có khoảng trống dài và một hộ không có dữ liệu trong cửa sổ thang đo.
    - DATA giả được tính bằng pandas.
    - STORE21 giả: booster nhỏ, kèm dự báo và `eval_series` tính bằng đường Spark của harness trên DATA, không qua Silver. Nhờ vậy các check tái lập so được đường Silver với đường DATA.
    - STORE23 giả là `eval_series` của cùng đường đó.
    - Ô này không đọc dữ liệu thật.
15. **Tệp check** `checks.json` theo quy ước, thêm `checks.csv` như NB29–NB34.
