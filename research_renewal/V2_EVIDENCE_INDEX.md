# Chỉ mục bằng chứng V2

Tệp này do `build_evidence_index.py` sinh ra từ các thư mục `V2_*` đã commit; không sửa tay. Chạy lại script sau mỗi run mới.

| Notebook | Run | PASS | FAIL | SKIP | Check không PASS | Phút | Trạng thái | Hiệu chỉnh | Ghi chú |
|---|---|---:|---:|---:|---|---:|---|---|---|
| 17_audit_panel_protocol_cpu | `V2_17_AUDIT_PANEL_20261109T103746Z` | 7 | 3 | 0 | D_PANEL_AT_LEAST_MIN, E_FILE_MATCHES_HOLIDAYS_PACKAGE, E_HOLIDAYS_COVER_STUDY | 9.0 | dùng | — | FAIL đã xử lý theo protocol: panel 4.367 < 4.500 hộ (D1, báo cáo chứ không sửa); tệp ngày lễ đọc sai định dạng, chuyển sang gói holidays (D4) |
| 18_hierarchy_build_cpu | `V2_18_HIERARCHY_20261109T111452Z` | 24 | 1 | 0 | SCALE_DEFINED_L4 | 19.1 | thay thế | — | thay bởi run 2 (D6: mẫu số s48 của chuỗi tổng hợp) |
| 18_hierarchy_build_cpu | `V2_18_HIERARCHY_20261109T130633Z` | 26 | 0 | 0 | — | 21.2 | dùng | — | cùng nội dung với run 141121Z trên Kaggle (DATA 196a0b01), là DATA mà NB19 trở đi dùng |
| 19_backtest_harness_cpu | `V2_19_BACKTEST_20261110T143019Z` | 19 | 0 | 0 | — | 25.5 | thay thế | — | thay bởi run 154501Z trên Kaggle (cùng DATA, đầu ra dùng cho NB20 trở đi) |
| 20_local_models_cpu | `V2_20_LOCAL_20261110T170212Z` | 21 | 0 | 0 | — | 146.2 | thay thế | — | giữ trong hồ sơ; AutoETS chọn mô hình không mùa vụ, thay bằng AutoETS_ZZA (D10) |
| 20_local_models_cpu | `V2_20_LOCAL_20261110T203647Z` | 23 | 0 | 0 | — | 109.1 | dùng | — |  |
| 21_global_gbm_spark_cpu | `V2_21_GBM_20261111T075233Z` | 37 | 0 | 0 | — | 241.3 | dùng | — |  |
| 21b_gbm_intraday_kwh_cpu | `V2_21B_GBMID_20261111T133333Z` | 41 | 0 | 0 | — | 247.9 | dùng | — |  |
| 22_v1_intraday_component_cpu | `V2_22_V1ID_20261111T185419Z` | 45 | 0 | 1 | GBM_ID_H1_IN_STORE21B | 7.4 | dùng | CORRECTION.md | SKIP: store NB21b được build trước khi lưu GBM_ID h=1 cấp hộ, nên phép so cặp h=1 với GBM_ID bị bỏ |
| 23_select_reconcile_stats_cpu | `V2_23_SELREC_20261111T195548Z` | 49 | 0 | 0 | — | 46.8 | dùng | CORRECTION.md |  |
| 23b_final_system_intervals_cpu | `V2_23B_FINAL_20261112T080352Z` | 35 | 0 | 0 | — | 23.6 | dùng | — |  |
| 24_aggregation_curve_cpu | `V2_24_AGGCURVE_20261111T211604Z` | 30 | 0 | 0 | — | 5.6 | dùng | — |  |
| 25_scaling_throughput_cpu | `V2_25_SCALING_20261112T041015Z` | 52 | 0 | 0 | — | 174.2 | dùng | CORRECTION.md |  |
| 25b_etl_throughput_cpu | `V2_25B_ETL_20261112T082157Z` | 19 | 0 | 0 | — | 256.6 | dùng | — |  |
| 26_serving_dashboard_cpu | `V2_26_SERVE_20261112T090846Z` | 41 | 0 | 0 | — | 1.8 | thay thế | — | thay bởi run 094224Z: cùng dữ liệu serve, app nhúng trang Cảnh báo đã sửa (bổ sung D17d) |
| 26_serving_dashboard_cpu | `V2_26_SERVE_20261112T094224Z` | 41 | 0 | 0 | — | 2.0 | dùng | — |  |
| 27_api_streaming_cpu | `V2_27_APISTREAM_20261112T100026Z` | 16 | 0 | 0 | — | nan | dùng | — |  |

Tổng: 17 run, 526 check PASS, 4 FAIL, 1 SKIP.

## Input được dùng nhưng không có thư mục run trên máy

Các hash dưới đây được một run kiểm khi đọc input, nhưng thư mục của run sinh ra chúng chỉ có trên Kaggle (ví dụ run lại cùng nội dung).

| Loại input | Hash (12 ký tự đầu) |
|---|---|
| data | `196a0b014bbb` |
| store19 | `63a0487bb787` |

## Các tệp hiệu chỉnh

- [`V2_22_V1ID_20261111T185419Z/CORRECTION.md`](V2_22_V1ID_20261111T185419Z/CORRECTION.md): Đính chính sau run (2026-11-12)
- [`V2_23_SELREC_20261111T195548Z/CORRECTION.md`](V2_23_SELREC_20261111T195548Z/CORRECTION.md): Correction for V2_23_SELREC_20261111T195548Z
- [`V2_25_SCALING_20261112T041015Z/CORRECTION.md`](V2_25_SCALING_20261112T041015Z/CORRECTION.md): Hiệu chỉnh hình của V2_25_SCALING_20261112T041015Z

## Các deviation đã đăng ký (protocol_v2.json)

Phần lớn deviation được ghi trước run mà nó điều chỉnh; những cái có sau khi đã thấy kết quả (D3, D10, D18) tự ghi rõ điều đó. Cột nội dung là câu đầu tiên, chi tiết ở `PROTOCOL_V2.md`.

| ID | Ngày | Nội dung (câu đầu) |
|---|---|---|
| D1 |  | Panel F0 gave 3,931 < 4,500; pre-registered ladder applied: F1 masks the 48 slots of 2014-01-19 for every series; F2 adds nobody |
| D2 |  | Masking 2014-01-19 removes the 48 targets of EVAL origin 2014-01-19 at every level; that origin is scored on no slots (118 effective EVAL origins) and day-ahead lags that fall on the masked day are missing for origins 20… |
| D3 |  | NB17 clock decision rule revised AFTER the first run (any single 46/50 day -> local; +/-0.75 around +/-2) |
| D4 |  | Holiday file parsed month-first in the first run (wrong); calendar source switched to the holidays package (England), file kept only as a cross-check. |
| D5 |  | Hierarchy size differs from the design estimate: ~4,467 series (89 pseudo-feeders) instead of ~5,680 (~110) |
| D6 | 2026-11-09 | Scale denominator for aggregate series |
| D7 | 2026-11-09 | Households with s48 = 0 over the scale window (MAC003627, MAC004067: zero load Mar-Aug 2013) get mase_eligible = false: excluded from the L4 mean of MASE48, kept in pooled nMAE and in every aggregate. |
| D8 | 2026-11-09 | NB19 harness choices fixed before any model is scored |
| D9 | 2026-11-10 | NB20 local models, fixed before any local model is scored |
| D10 | 2026-11-11 | AutoETS specification changed AFTER the first NB20 run (V2_20_LOCAL_20261110T170212Z) had scored SEL and EVAL |
| D11 | 2026-11-11 | NB21 global GBM, fixed before any GBM is scored on LCL |
| D12 | 2026-11-11 | NB21b rules, fixed before any NB21b model is scored |
| D13 | 2026-11-11 | NB22 rules (V1 intraday component), fixed before any V1 forecast is scored in the V2 harness |
| D14 | 2026-11-12 | NB23 rules (selection, reconciliation, intervals, tests), fixed before NB23 scores anything |
| D15 | 2026-11-12 | NB24 rules (aggregation curve, H1), fixed before NB24 scores anything |
| D16 | 2026-11-12 | NB25 rules (throughput and scaling), fixed before NB25 measures anything |
| D17 | 2026-11-12 | NB26/NB27 rules (serving), fixed before either runs on real outputs |
| D18 | 2026-11-12 | NB23b rules (final two-product system, rolling intervals), fixed before NB23b runs |
| D19 | 2026-11-12 | NB25b rules (end-to-end ETL throughput), fixed before NB25b measures anything |
