# 07 — Bảng "trước và sau"

Ký hiệu nguồn xem ở `00_TONG_QUAN.md`. Mức thay đổi được tính từ hai cột Trước và Sau, theo đúng các giá trị trong nguồn.

## 1. Dữ liệu

| Bước | Trước | Sau | Mức thay đổi | Nguồn |
|---|---|---|---|---|
| Số dòng: CSV thô → Silver | 167.932.474 | 167.811.461 | −121.013 dòng (−0,072%): 5.560 dòng `Null` + 115.453 dòng trùng | R/01_source_20261104/row_conservation_table.csv |
| Dung lượng: CSV → Silver Parquet | 8.542.818.238 B | 534.710.191 B (NB01, 513 tệp); 538.676.513 B (NB25b, 96 tệp) | Nhỏ hơn khoảng 16 lần | RP1/01_PROTOCOL.md D19; R/01_source_20261104/data_files.json; RP1/03_NUMBERS.json → etl.bytes_silver |
| Thời gian quét khoảng 10 triệu dòng: CSV → Parquet | 14,40 s | 1,51 s | Nhanh khoảng 9,5 lần | R/06_systems_20261104/timing_summary.csv |
| Dung lượng ghi khoảng 10 triệu dòng: CSV → Parquet | 493.198.151 B | 46.589.570 B | Nhỏ khoảng 10,6 lần | R/06_systems_20261104/storage_and_preparation.csv |
| Silver → cửa sổ V1 đủ 336 bước | 167.811.461 | 158.779.533 | Giữ 94,6% | R/04_features_20261105/summary.json |
| Tập hộ: F0 → F1 | 3.931 hộ | 4.367 hộ | +436 hộ nhờ che ngày 19/01/2014 | RP1/03_NUMBERS.json → panel.F0, panel.F1 |
| Hộ có dữ liệu → tập cố định | 5.561 công tơ | 4.367 hộ | Loại 1.194 (601 đoạn thiếu dài, 303 không có dữ liệu, 239 độ phủ thấp, 41 kết thúc sớm, 10 bắt đầu muộn) | RP1/02_SETUP.md |
| Lưới cấp hộ → toàn phân cấp | 127.236.912 dòng (L4) | 130.150.512 dòng (L0–L4) | +100 chuỗi tổng hợp | RP1/03_NUMBERS.json → hier.rows.L4, feat.rows |
| s48 của chuỗi tổng hợp (D6) | Total/Std 22,55 > Total 16,67 (vô lý) | s48 tính trên khe có ≥ 95% số hộ: Total 44,64 | Sửa trước khi chấm | RP1/01_PROTOCOL.md D6; dim_series.parquet |

## 2. Độ chính xác ngày hôm sau (V2, EVAL, MASE48)

| Bước | Trước | Sau | Mức thay đổi | Nguồn |
|---|---|---|---|---|
| SN48 → GBM, L0 | 1,2755 | 0,7636 | −40,1% | RP1/tables/NB23_dayahead_mase48_eval.csv |
| SN48 → GBM, L1 | 1,2561 | 0,7644 | −39,1% | như trên |
| SN48 → GBM, L2 | 1,2323 | 0,8153 | −33,8% | như trên |
| SN48 → GBM, L3 | 1,2072 | 0,8796 | −27,1% | như trên |
| SN48 → GBM, L4 | 1,2436 | 0,9355 | −24,8% | như trên |
| GBM → GBM + MinT-shrink, L0 | 0,7636 | 0,7042 | −7,8% | như trên |
| GBM → GBM + MinT-shrink, L1 | 0,7644 | 0,7278 | −4,8% | như trên |
| GBM → GBM + MinT-shrink, L2 | 0,8153 | 0,7901 | −3,1% | như trên |
| GBM → GBM + MinT-shrink, L3 | 0,8796 | 0,8644 | −1,7% | như trên |
| Nền RB_GBM ở L4: gốc → MinT-shrink | 1,0079 | 1,0076 | ≈ 0 | như trên |
| Nền RB_GBM ở L4: gốc → MinT-ols | 1,0079 | 1,8652 | +85% (tệ hơn) | như trên |
| D14g → D18 (trung bình 5 cấp, EVAL) | 0,82189 | 0,80335 | −2,3% (khám phá) | RP1/03_NUMBERS.json → sys.* |
| D14g₂ → D18 (fold 2012–13, EVAL₂) | 1,33934 | 1,37285 | +2,5% (không xác nhận) | RP2/tables/NB29_hf2_test.csv |
| GBM chưa điều hòa → MinT-shrink (fold 2, L0) | 2,1585 | 1,7199 | −20,3% | RP2/tables/NB29_fold_comparison.csv |

## 3. Cộng gộp và khoảng dự báo

| Bước | Trước | Sau | Mức thay đổi | Nguồn |
|---|---|---|---|---|
| Lệch tổng ở L0 (EVAL): BU trung vị → BU theo kWh | +15,62% tải | +0,21% tải | Gần như hết lệch | RP1/03_NUMBERS.json → bias.* |
| Lệch cộng khớp: D14g → sản phẩm A | 15,1% | 0 (sai số làm tròn) | Cộng khớp tuyệt đối | recon.d14g.incoherence |
| Khoảng tĩnh → khoảng trượt 28 ngày: coverage80 L0 | 0,7189 | 0,7876 | +6,9 điểm phần trăm | RP1/tables/NB23b_interval_scores_by_level.csv |
| Khoảng tĩnh → trượt: sai lệch coverage80 trung bình L0–L4 | 0,0780 | 0,0168 | −78% | RP1/03_NUMBERS.json → calib.* |
| Khoảng tĩnh → trượt: Winkler80/s48 L0 | 3,729 | 3,457 | −7,3% | NB23b_interval_scores_by_level.csv |

## 4. Hiệu năng

| Bước | Trước | Sau | Mức thay đổi | Nguồn |
|---|---|---|---|---|
| ETL toàn bộ: local[1] → local[4] | 3.769,5 s | 1.716,5 s | Tăng tốc 2,20 lần | RP1/03_NUMBERS.json → etl.total_s.* |
| Dự báo ngày mai J6: local[1] → local[4] | 82,55 s | 56,07 s | Tăng tốc 1,47 lần | j.J6_* |
| Fit local J2: local[1] → local[4] | 245,32 s | 132,17 s | Tăng tốc 1,86 lần | RP1/tables/NB25_scaling_strong_karp_flatt.csv |
| Quét 50 triệu dòng (NB06): local[1] → local[4] | 15,49 s | 7,03 s | Tăng tốc 2,2 lần | R/06_systems_20261104/timing_summary.csv |
| Chi phí dự báo: AutoETS → GBM/baseline | 15,96 core-giây/1.000 | khoảng 1,05 (toàn hệ thống J6); 0,021 (baseline) | Rẻ hơn khoảng 15 lần so với AutoETS | NB20_cost_core_seconds.csv; J6 |

## 5. Lượng dữ liệu huấn luyện

| Bước | Trước (100% dòng) | Sau (10% dòng) | Mức thay đổi | Nguồn |
|---|---|---|---|---|
| GBM_L4, MASE48 L4 trên SEL (NB21, một seed) | 0,758199 | 0,757370 | −0,0008 (10% nhỉnh hơn) | RP1/tables/NB21_data_fraction_curve.csv |
| Thời gian train GBM_L4 (NB21) | 3.320,9 s | 347,3 s | Nhanh khoảng 9,6 lần | như trên |
| Ba seed (NB31) | MASE48 0,75797 (trung bình) | 0,75732 | Chênh từ −0,0010 đến −0,0002 | RP2/tables/NB31_data_curve_summary.csv |
| Thời gian train (NB31, trung bình 3 seed) | 3.585,9 s | 380,9 s | Nhanh khoảng 9,4 lần | như trên |

## 6. V1 (TEST 11/2013–02/2014, MAE kWh)

| Bước | Trước | Sau | Mức thay đổi | Nguồn |
|---|---|---|---|---|
| Persistence → LSTM gốc | 0,091293 | 0,075711 | −17,1% | R/10_final_test_20261107/test_metrics.csv |
| LSTM → trung bình đều | 0,075711 | 0,074442 | −1,68% (chiếm 72% tổng mức giảm) | như trên |
| Trung bình đều → phối hợp thích nghi | 0,074442 | 0,073953 | −0,66% (chiếm 28%) | test_comparison.csv |
| Persistence → phối hợp thích nghi | 0,091293 | 0,073953 | −19,0% | test_metrics.csv |
| LSTM → LSTM attention | 0,075711 | 0,075689 | −0,03% (gần như không đổi) | như trên |

## 7. Thời tiết (NB35)

| Bước | Trước (gốc) | Sau | Mức thay đổi | Nguồn |
|---|---|---|---|---|
| MASE48 L0 EVAL, GBM_agg + A1 | gốc huấn luyện lại | — | +3,69% (tệ hơn) | RP2/tables/NB35_mase48_by_level.csv |
| MASE48 L0 EVAL, GBM_agg + A2 (oracle) | gốc huấn luyện lại | — | −7,25% (không ý nghĩa sau Holm) | như trên |
| Sàn √α₁ | 4,08% | 4,96% (A1), 4,49% (A2) | Tăng | RP2/tables/NB35_h1_floor.csv |
