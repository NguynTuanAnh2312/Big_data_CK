# 11 — Các chỗ báo cáo lệch với repo, cần sửa

**Phạm vi đối chiếu:** báo cáo Word `REPORT_CK_ANH_TUYEN_FINAL_v2.docx` (bản 15/11/2026), so với `REPORT_PACK_20261112` (RP1), `REPORT_PACK_EXT_20261115` (RP2), thư mục `results/` (R) và mã nguồn.

**Kết luận chung:**

- Các con số chính của mục 1.5 khớp với RP1 và RP2: Bảng 1.8, 1.9, 1.10, đoạn fold 2, đoạn NB36, đoạn thời tiết, và mức lệch 0,6–1,6% giữa hai lần huấn luyện.
- Phần lớn các điểm dưới đây là **thiếu thông tin** hoặc **thiếu bằng chứng**, không phải số sai.

**Mức ưu tiên:**

- **Cao:** có thể bị hỏi trực tiếp, hoặc khẳng định không có bằng chứng.
- **Trung bình:** thiếu chi tiết quan trọng.
- **Thấp:** chỉnh cho chính xác.

## Bảng các sai lệch

| # | Ưu tiên | Vị trí trong báo cáo | Nội dung hiện tại | Giá trị / nội dung đúng | Nguồn |
|---|---|---|---|---|---|
| 1 | Trung bình | Mục 1.3.2 (đoạn bộ phối hợp V1) | "Trên giai đoạn kiểm tra, tầng này tăng trọng số của LightGBM từ khoảng 0,18 ở các cửa sổ có tải bằng 0 lên 0,55 ở các cửa sổ có tải trên 0,5 kWh" | **Số đúng** (nhóm đã xác nhận 19/11/2026; khớp Hình 1.20b của báo cáo giai đoạn 1). Thiếu một chi tiết: các cửa sổ được nhóm theo **tải thực tế**, tức thông tin chưa biết lúc dự báo. Nên viết: "…khi nhóm các cửa sổ theo tải thực tế, trọng số của LightGBM tăng từ khoảng 0,18 … lên 0,55 …; nhóm theo tải trung bình 48 khe trước mốc dự báo thì tăng từ 0,14 lên 0,47." Nên đưa `RENEWAL_13_20261107T192432_902149Z_EVIDENCE.zip` (output Kaggle của NB13) vào repo để có tệp kiểm | BAO_CAO_BIG_DATA.docx, Hình 1.20a–b; NB13 trên Kaggle (chưa có trong repo) |
| 2 | Cao | Mục 1.3.2 và mục 1.5 (V1), Bảng 1.11 | Không nói mô hình V1 được chấm TEST là bản fit theo fold nào | Thêm một câu: "Các mô hình V1 được chấm TEST là bản fit theo fold autumn (TRAIN đến hết 31/08/2013, mỗi mô hình 5 triệu cửa sổ mẫu; dừng sớm trên tháng 9, chọn trên tháng 10/2013); không fit lại theo lượt cuối" | R/10_final_test_20261107/pre_test_freeze.json → actual_base_train; your_model_plan.json → final_scope_proposal ("do not claim that refit was performed") |
| 3 | Cao | Mục 1.3.2 / 1.5 (V1) | Không nhắc rằng tầng phối hợp không đạt ngưỡng 1% đã chốt trên validation | Thêm: "Trên validation 10/2013, tầng phối hợp giảm MAE 0,75% so với trung bình đều, dưới ngưỡng 1% đã đặt trước (`eligible_to_freeze_as_candidate = false`), nhưng vẫn được chấm trên TEST như một trong 14 phương pháp" | R/09_v2_hybrid_20261107/summary.json → decision |
| 4 | Trung bình | Mục 1.3.2 / 1.5 (V1) | Không nhắc tháng 9/2013 được dùng hai lần | Thêm: "Tháng 9/2013 vừa dùng để dừng sớm mô hình thành phần, vừa dùng để hiệu chỉnh tầng phối hợp; kiểm tra loại bỏ ảnh hưởng này (NB16b) chưa có kết quả" | pre_test_freeze.json → gate_calibration.scope; NB16b **[KHÔNG CÓ BẰNG CHỨNG TRONG REPO]** |
| 5 | Trung bình | Bảng 1.2 (nhóm đặc trưng GBM) | Dòng "Thống kê trượt": "Trung bình và độ lệch chuẩn cùng khe trong 7 ngày; trung bình và cực đại của ngày trước". Dòng "Thuộc tính tĩnh": "Cấp, số hộ, biểu giá, nhóm ACORN" | Thống kê trượt thêm "**trung bình tải ngày của 7 ngày trước (`d7_mean`)**". Thuộc tính tĩnh thêm "**tỷ số tải trung bình / s48 (`mean_rel`), tính trên cửa sổ thang đo 03–08/2013**". Có thêm hai mục này thì tổng mới đủ 23 đặc trưng như Bảng 1.6 ghi | v2_harness.py → GBM_FEATURES; RP2/05_CHECKS.csv → NB34 GBM_FEATURES_LIST_MATCH_NB21 |
| 6 | Trung bình | Bảng 1.6 (tham số thực nghiệm) | Không có tỷ lệ dữ liệu huấn luyện GBM | Thêm dòng "GBM (XGBoost) – Tỷ lệ dòng huấn luyện": GBM_agg 100%; GBM_L4 100% (86.088.135 dòng); GBM_L4_kwh 30%; GBM_ID và GBM_ID_kwh 10% số origin | V2_21_GBM_20261111T075233Z/summary.json → fraction_used; V2_21B_GBMID_20261111T133333Z/STORE/STORE_MANIFEST.json → da_kwh_fraction, id_fraction_used |
| 7 | Trung bình | Bảng 1.6, dòng Spark | "số phân vùng shuffle … 8" | 8 chỉ đúng cho đo hiệu năng dự báo (NB25, J6). ETL dùng 96 (bước CSV → Silver) và 64 (lưới và ROLLUP); NB01 dùng 96. Ghi rõ: "8 (dự báo); 96/64 (ETL)" | build_scaling_notebook.py → shuffle_partitions 8; build_etl_throughput_notebook.py → e1_shuffle_partitions 96, e23_shuffle_partitions 64; R/01_source_20261104/config.json |
| 8 | Trung bình | Bảng A.3, dòng NB01–NB06 | Liệt kê NB01, NB02, NB04, NB06; ghi "độ phủ và chia tập (NB04)" | Thêm **NB03** (hợp đồng chia tập thời gian, `SPLIT_CONTRACT.json`) và **NB05** (chạy thử tài nguyên, khóa ngân sách 5 triệu cửa sổ/fold). Việc chia tập thuộc NB03, không thuộc NB04 | R/03_splits_20261104/summary.json; R/05_*/summary.json; training_budget.json |
| 9 | Thấp | Bảng A.3, dòng NB09 và NB12–NB16 | Không có NB09a, NB16b | Thêm NB09a (kiểm tra nhiều seed) và NB16b (kiểm tra rò rỉ của tầng phối hợp), cả hai ghi "chưa có kết quả trong repo" | seed_confirmation_plan.json; **[KHÔNG CÓ BẰNG CHỨNG TRONG REPO]** cho kết quả |
| 10 | Thấp | Bảng A.2, dòng NB18 | `V2_18_HIERARCHY_20261109T141121Z` | Đây là run chính thức trên Kaggle. Thư mục bằng chứng trong repo là `V2_18_HIERARCHY_20261109T130633Z`, cùng nội dung (DATA `196a0b01…`). Nên thêm chú thích | RP1/00_INDEX.md, dòng 25–26 |
| 11 | Thấp | Mục 1.5, đoạn giải thích GBM ("đặc biệt là ảnh hưởng của lịch và ngày lễ") | Ngụ ý GBM học được nhiều từ lịch và ngày lễ | Theo gain của GBM_L4, đặc trưng lịch đóng góp ít: `slot_local` 1,3%, trong khi `sw_mean` 41,9% và `lag1` 18,1%. Nên viết "chủ yếu từ cấu trúc chung của các độ trễ cùng khe", hoặc ghi rõ đây là [SUY LUẬN] | RP1/tables/NB21_feature_importance_gain.csv |
| 12 | Thấp | Bảng B.2, dòng "Cỡ và cách chia lộ" | "biến thể 50 hộ tái lập kết quả gốc trong 0,3%" | Đúng nhưng chưa đủ: BU, MinT-ols, MinT-wls khớp tới khoảng 10⁻⁸; chỉ MinT-shrink lệch tối đa 0,29%. Có thể ghi "trong 10⁻⁸ (MinT-shrink: 0,3%)" | RP2/05_CHECKS.csv → NB34 S50_VS_NB23 |

## Các điểm đã kiểm và khớp (không cần sửa)

| Điểm kiểm | Báo cáo | Repo | Nguồn |
|---|---|---|---|
| Bảng 1.8 (MASE48 theo cấp) | 0,764 / 0,743 / 0,704 ở L0… | 0,7636 / 0,7431 / 0,7042 | RP1/tables/NB23_dayahead_mase48_eval.csv |
| Bảng 1.9 (H1–H3) | p = 0,884; 4.339/4.365; 88/89 | Trùng | RP1/03_NUMBERS.json → h1, test.H2, test.H3 |
| Bảng 1.10 (7 kiểm tra) | 0,034 [−0,023; 0,091]; 1,08; 805/824… | Trùng | RP2/tables/NB29_hf2_test.csv; NB33_speedups.csv; NB36_h2ext_test.csv |
| Fold 2: GBM kém SN48 ở L0, L1 | 2,16 và 1,98 so với 1,90 và 1,84 | 2,1585 / 1,9797 so với 1,9019 / 1,8358 | RP2/tables/NB29_fold_comparison.csv |
| Fold 2: D14g₂ thấp hơn SN48 ở cả 5 cấp | Có | Trùng (L4: 1,182 so với 1,412) | như trên |
| Hai lần huấn luyện lệch 0,6–1,6% ở cấp tổng | 0,6–1,6% | GBM_agg L0: EVAL −0,63%, SEL −1,65% | RP2/tables/NB35_mase48_by_level.csv (cột MASE48_nb21_ref) |
| GBM ngắn hạn tốt hơn Persistence "khoảng sáu lần" ở cấp tổng | 6 lần | 2,8641 / 0,4823 = 5,94 | RP1/tables/NB23_intraday_mase48_eval.csv |
| Gate V1 dự báo thấp hơn khoảng 12% ở cấp hộ | 12% | 11,7% | RP1/03_NUMBERS.json → v1.bias.gate.L4 |
| ETL 29 phút, dự báo 56 s | Có | 1.716,5 s; 56,07 s | etl.*, j.J6_k4_p8 |
| Karp–Flatt J2 khoảng 0,08 | 0,08 | 0,078 | RP1/tables/NB25_scaling_strong_karp_flatt.csv |
| Fold 2: GBM tính theo NB29a dùng đúng tỷ lệ P1 | Không nêu | 100% / 100% / 30% | RP2/summaries/NB29a_summary.json → gbm.fractions |
| Phân công, số buổi họp | 13 buổi, 28 giờ; 50/50 | — (chỉ có trong báo cáo) | Báo cáo, Bảng 1.12 |
| Bảng A.2, run NB11 `RENEWAL_11_EDA_20261107T173421Z` (bổ sung 19/11/2026) | Hình 1.3–1.5: mùa đông cao nhất, đáy rạng sáng, đỉnh khoảng 19:00, ACF có đỉnh ở 1 ngày và 1 tuần | Tháng cao nhất 02/2012 (0,2807), thấp nhất 08/2013 (0,1641); đáy 04:00, đỉnh 19:30 / 19:00; ACF trung vị: 48 khe 0,319, 336 khe 0,311, 24 khe 0,023 | `RENEWAL_11_EDA_20261107T173421Z/summary.json → key_numbers`; tables/H2, H4, H5 |
| Bảng A.2, run NB19 chính thức `V2_19_BACKTEST_20261110T154501Z` (bổ sung 19/11/2026) | Là run chính thức | STORE `63a0487b…`, DATA `196a0b01…`, cùng build `25add6fc` với run 143019Z. So với 143019Z: 19/19 kiểm tra cùng trạng thái PASS; `mase48_by_level.csv`, `nmae_by_level.csv` trùng từng byte; `eval_level_wide.csv` lệch tối đa 6·10⁻¹⁴; `total_daily_dayahead.csv` trùng sau khi sắp lại thứ tự dòng. Bảng và hình NB19 trong pack vì vậy đúng với run chính thức | `V2_19_BACKTEST_20261110T154501Z/` so với `V2_19_BACKTEST_20261110T143019Z/` |

## Gợi ý thứ tự sửa

1. Sửa mục 2 và 3 trước khi bảo vệ: đây là các câu hội đồng dễ hỏi vặn ("mô hình V1 học đến tháng nào?", "tầng phối hợp có qua ngưỡng không?").
2. Sửa mục 1 (thêm "nhóm theo tải thực tế") và các mục 4–8: chỉ cần bổ sung, không đổi kết luận.
3. Mục 9–12: chú thích thêm nếu còn thời gian.

**Cập nhật 19/11/2026:** đã đưa vào repo hai run còn thiếu (NB11 `173421Z`, NB19 `154501Z`) và đối chiếu khớp (xem bảng trên), nên bỏ hai mục sai lệch cũ về chúng; các mục sau được đánh số lại. Số 0,18 → 0,55 được nhóm xác nhận là đúng.
