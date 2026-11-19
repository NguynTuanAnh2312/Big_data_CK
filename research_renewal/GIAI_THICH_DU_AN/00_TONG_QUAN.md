# 00 — Tổng quan dự án "Dự báo tiêu thụ điện năng ở quy mô lớn"

Tài liệu này giúp trưởng nhóm nắm toàn bộ dự án trước buổi báo cáo và vấn đáp. Mọi con số đều kèm nguồn trong repo `energy_forecasting/research_renewal/`.

## Cách đọc nguồn

| Viết tắt | Đường dẫn trong repo |
|---|---|
| `[R]` | `results/` (bằng chứng V1, NB01–NB10) |
| `[RP1]` | `report_pack/REPORT_PACK_20261112/` (gói bằng chứng V2, NB17–NB27) |
| `[RP2]` | `REPORT_PACK_EXT_20261115/` (gói bằng chứng kiểm tra độ vững, NB29–NB36) |
| `[P]` | `protocol_ext/` (giao thức đã gắn thẻ Git của NB29–NB36) |
| `[PV2]` | `protocol_v2.json`, `PROTOCOL_V2.md` (giao thức V2, thẻ `v2-protocol`) |
| `[H]` | `v2_harness.py` (mã dùng chung của V2) |

Ví dụ `[nguồn: RP1/03_NUMBERS.json → etl.ledger.raw_rows]` nghĩa là mở tệp `03_NUMBERS.json` trong gói V2 và tìm khóa `etl.ledger.raw_rows`.

**Nhãn quy ước:**

- `[KHÔNG CÓ BẰNG CHỨNG TRONG REPO]`: repo không chứa tệp kết quả để kiểm. Kèm theo là cách kiểm tra.
- `[SUY LUẬN]`: nhận định của người viết, không phải số đo. Kèm theo là căn cứ.

---

## 1. Bài toán trong một đoạn

Dự án dự báo **điện năng tiêu thụ (kWh) của ngày hôm sau, theo từng nửa giờ** (48 giá trị cho mỗi ngày). Dự báo làm cho **mọi chuỗi ở năm cấp tổng hợp**:

- toàn bộ tập hộ (L0);
- 2 nhóm biểu giá (L1);
- 8 nhóm biểu giá × ACORN (L2);
- 89 lộ giả lập (L3);
- 4.367 hộ (L4).

Tổng cộng là 4.467 chuỗi [nguồn: RP1/02_SETUP.md, mục 1].

**Thời điểm phát hành** là 00:00 UTC của ngày D. Lúc đó hệ thống chỉ được dùng dữ liệu có nhãn ≤ D 00:00 [nguồn: RP1/01_PROTOCOL.md, mục A, "dayahead_origin"].

**Người dùng:** đơn vị vận hành lưới điện.

- Dự báo tổng dùng để cân bằng cung cầu.
- Dự báo lộ dùng để cảnh báo quá tải.
- Dự báo hộ dùng để phát hiện bất thường.

[nguồn: báo cáo Word, mục 1.1]

**Đo bằng:**

- **MASE48:** sai số so với cách "lặp lại hôm qua". Ví dụ, GBM có MASE48 = 0,7636 ở cấp tổng trên EVAL, tức sai số chỉ bằng 76% sai số của cách lặp lại ngày hôm trước tính trên mùa hè 2013 [nguồn: RP1/03_NUMBERS.json → da.mase48.eval.GBM_agg.L0].
- **nMAE:** sai số tính theo phần trăm tải.
- Ngoài ra đo **thời gian chạy và chi phí tính toán**, vì "quy mô lớn" được coi là thuộc tính của cả hệ thống.

Bên cạnh bài toán chính, hệ thống giữ một **thành phần dự báo 30 phút tới cho từng hộ**, kế thừa từ giai đoạn 1 (V1).

## 2. Vì sao đây là bài toán dữ liệu lớn

| Đặc trưng | Con số trong dự án | Nguồn |
|---|---|---|
| Khối lượng (Volume) | Tệp CSV nguồn có 167.932.474 dòng, nặng 8.542.818.238 byte (≈ 8,5 GB). Lưới cấp hộ có 127.236.912 dòng. Bảng đặc trưng GBM có 130.150.512 dòng. | RP1/03_NUMBERS.json → etl.ledger.raw_rows, hier.rows.L4, feat.rows; dung lượng CSV: RP1/01_PROTOCOL.md, D19(a) |
| Đa dạng (Variety) | Số đo nửa giờ; thông tin hộ (5.566 ID, biểu giá, ACORN); lịch ngày lễ; bảng giá động Tariffs.xlsx (17.520 nửa giờ); thời tiết DarkSky (21.165 dòng theo giờ) | RP1/01_PROTOCOL.md, "Kết quả NB17" |
| Độ xác thực (Veracity) | 5.560 dòng giá trị `Null`; 115.453 dòng trùng hoàn toàn; 25.405 đoạn khoảng trống (456.658 khe thiếu); sự cố toàn hệ thống ngày 19/01/2014; múi giờ không được ghi rõ | R/01_source_20261104/row_ledger.json; R/02_time_20261104/summary.json → coordinate_gaps; RP1/01_PROTOCOL.md |
| Tốc độ (Velocity) | Dữ liệu là lịch sử, nên luồng chỉ được **mô phỏng**: phát lại 7 ngày EVAL, chấm 700 cặp chuỗi × ngày, không trùng và không sót | RP1/03_NUMBERS.json → stream.rows, stream.duplicates |
| Giá trị (Value) | Dashboard 8 trang, API (độ trễ trung vị khoảng 30 ms), dự báo ngày mai cho toàn hệ thống trong khoảng 56 giây | RP1/03_NUMBERS.json → api.p50_ms, j.J6_k4_p8.median_s |

## 3. Sơ đồ luồng dữ liệu

```
CSV thô (167,9 triệu dòng, 8,5 GB)
  │  NB01 / NB25b-E1: Spark đọc, phân loại dòng, gộp trùng, loại "Null"
  ▼
Silver Parquet (167.811.461 dòng, 0,54 GB, phân vùng year_month × meter_bucket)
  │  V1: NB04 tạo cửa sổ 336 bước (158,8 triệu cửa sổ)  →  V1 mô hình 30 phút (NB07–NB10)
  │  V2: NB17 chọn tập hộ cố định (4.367) → NB18 lưới + ROLLUP (5 cấp, 4.467 chuỗi)
  ▼
Lưới/Gold V2: series_all_levels (130.150.512 dòng = 4.467 chuỗi × 29.136 khe)
  │  dayahead_features (hàm cửa sổ Spark): 23 đặc trưng
  ▼
Mô hình: baseline (NB19) · local AutoETS/AutoTheta (NB20) · GBM toàn cục (NB21, NB21b)
  │  kho dự báo Parquet + kho eval (tổng đủ)
  ▼
Chọn mô hình theo SEL (R1–R4) + điều hòa MinT (NB23) → hệ thống cuối (NB23b)
  │  khoảng dự báo trượt 28 ngày
  ▼
Đánh giá: MASE48/nMAE, H1 (NB24), H2/H3 (NB23), hiệu năng (NB25/25b)
  ▼
Phục vụ: bản trích công khai (≥ 5 hộ) → DuckDB → Streamlit (NB26); FastAPI + Structured Streaming (NB27)
  ▼
Kiểm tra độ vững chốt trước (NB29–NB36) → gói bằng chứng (NB28, NB28b)
```

## 4. Ba chặng của dự án

### Chặng 1: V1 (NB00–NB16), dự báo 30 phút tới cho từng công tơ

- **Câu hỏi:** mô hình nào dự báo tốt nhất kWh của 30 phút kế tiếp cho từng hộ?
- **Cách làm:**
  - Làm sạch dữ liệu thành tầng Silver.
  - Tạo 158,8 triệu cửa sổ lịch sử 336 bước.
  - So sánh 14 phương pháp, từ baseline đến LSTM, LightGBM và bộ phối hợp.
- **Kết quả chính:** bộ phối hợp thích nghi LSTM–LightGBM có MAE thấp nhất trên TEST, 0,073953 kWh. Mức này giảm 2,32% so với LSTM gốc [nguồn: R/10_final_test_20261107/test_metrics.csv; test_comparison.csv].
- **Vì sao sinh ra V2:**
  - V1 chỉ giải quyết một cấp (hộ) và một tầm dự báo (một bước).
  - Ở cấp hộ, khác biệt giữa các mô hình học máy chỉ vài phần trăm, trong khi khoảng cách với baseline lớn hơn nhiều [nguồn: báo cáo Word, mục 1.5]. [SUY LUẬN] Vì vậy cải thiện thêm mô hình cấp hộ cho lợi ích nhỏ.
  - V1 chưa trả lời được câu hỏi vận hành: cấp nào dự báo được, và các cấp có cộng khớp không.

### Chặng 2: V2 (NB17–NB28), hệ thống dự báo phân cấp ngày hôm sau

- **Câu hỏi:** câu hỏi hệ thống Q-HT và ba giả thuyết H1, H2, H3, chốt trước khi chấm EVAL [nguồn: PV2, thẻ `v2-protocol`].
- **Kết quả chính:**
  - Ba giả thuyết đều được ủng hộ.
  - Quy tắc chọn đăng ký trước (D14g) cho cấu hình xác nhận.
  - Hệ thống hai sản phẩm (D18) tốt hơn trên EVAL nhưng chỉ là kết quả khám phá.
- **Vì sao sinh ra chặng 3:** D18 được đề xuất **sau khi** đã thấy EVAL, và một số kết luận dựa trên giả định chưa kiểm. Ví dụ: các nhóm trong H1 được coi là độc lập; lộ chỉ chia theo một cách duy nhất.

### Chặng 3: kiểm tra độ vững (NB29–NB36), chốt trước bằng thẻ `v2-ext-protocol`

- **Câu hỏi:** các kết luận V2 có đứng vững trên một fold khác, với seed khác, khi tính phụ thuộc, với cỡ lộ khác, khi thêm thời tiết, và trên các hộ bị loại không?
- **Kết quả:**
  - **3 kiểm tra ủng hộ:** NB31, NB32, NB34.
  - **4 kiểm tra không như kỳ vọng:**
    - NB29: D18 không được xác nhận;
    - NB33: không ủng hộ giải thích siêu phân luồng;
    - NB35: thời tiết không hạ được sàn sai số;
    - NB36: H2-ext không xác nhận theo tiêu chí.

  [nguồn: RP2/00_INDEX.md]

## 5. Bảng tổng hợp toàn bộ notebook

"Phút" là thời gian chạy ghi trong bằng chứng. "—" nghĩa là không có số trong repo.

| NB | Tệp | Mục đích | Đầu vào chính | Đầu ra chính | Phút | Kết quả một dòng | Mục báo cáo |
|---|---|---|---|---|---|---|---|
| 00 | 00_study_design_and_execution_contract | Công bố thiết kế V1, không chạy dữ liệu | — | Hợp đồng thực hiện | — | Thiết kế | — |
| 01 | 01_official_london_source_rebuild_cpu | CSV → Silver | LCL CSV chính thức | Silver 167.811.461 dòng | 44,4 [R/01…/summary.json → seconds = 2.664,3] | Bảo toàn dòng: 167.932.474 = 5.560 + 115.453 + 167.811.461 | 1.4.2, Bảng 1.4 |
| 02 | 02_time_semantics_and_data_acceptance | Kiểm quy ước thời gian, khoảng trống | Silver | Bảng khe quanh ngày đổi giờ, khoảng trống | 7,6 | 25.405 đoạn khoảng trống, 456.658 khe thiếu | 1.4.1 |
| 02b | 02b_time_evidence_and_build_readiness | Thu hồ sơ nguồn về thời gian | Internet | Tài liệu nhà phát hành | — | [KHÔNG CÓ BẰNG CHỨNG TRONG REPO] riêng; tài liệu nằm trong R/02_time_20261104 | — |
| 03 | 03_chronological_train_validation_test | Hợp đồng chia tập theo thời gian | Silver | SPLIT_CONTRACT.json | 5,4 | 3 fold phát triển + lượt cuối | — (V1) |
| 04 | 04_causal_features_and_common_targets | Đặc trưng nhân quả, cửa sổ 336 bước | Silver | 158.779.533 cửa sổ | 210,1 | 94,6% số dòng Silver có đủ 336 bước lịch sử | Bảng A.3 |
| 05 | 05_resource_pilot_and_budget_lock | Đo tài nguyên, khóa ngân sách | Silver, đặc trưng NB04 | BUDGET_REVIEW.json | 3,1 + 9,7 | 5 triệu TRAIN, 1 triệu STOP, batch 512, 40 epoch | — |
| 06 | 06_big_data_system_benchmarks | Đo Spark, CSV và Parquet | Silver TRAIN | timing_summary.csv | 13,0 | Parquet quét nhanh khoảng 9,5 lần so với CSV | 1.4.2 |
| 07 | 07_matched_forecasting_baselines | Baseline và tuyến tính, 3 fold | Đặc trưng NB04 | all_fold_metrics.csv | 24,0 / 22,7 / 39,1 | Persistence là baseline tốt nhất (MAE 0,0851) | 1.5 (tóm tắt) |
| 08 | 08_model_development | LSTM, MLP, LightGBM × 3 fold | Đặc trưng NB04 | candidate_selection.json | 13,0 giờ (chỉ tính fit) | LSTM H64 lr 0,001 và LightGBM 127 lá gần bằng nhau | 1.5 (tóm tắt) |
| 09 | 09_your_model_attention_lstm | LSTM có attention | Mô hình NB08 | Checkpoint attention | 61,1 | Không tốt hơn LSTM gốc trên validation | 1.3.2 |
| 09v2 | 09_your_model_v2_hybrid | Bộ phối hợp thích nghi | 3 mô hình thành phần | forecast_gate.pt | 19,0 | Giảm 0,75% so với trung bình đều, dưới ngưỡng 1% | 1.3.2 |
| 09a | 09a_seed_stability | Seed 142/242 | NB08 | — | — | [KHÔNG CÓ BẰNG CHỨNG TRONG REPO] | — |
| 09 diag | 09_your_model_v2_paired_diagnostics_cpu | Phân tích ghép cặp | Dự báo V2 | — | — | [KHÔNG CÓ BẰNG CHỨNG TRONG REPO] | — |
| 10 | 10_final_test_and_report_results | TEST cuối 14 phương pháp | Mô hình autumn | test_metrics.csv | 54,7 | Bộ phối hợp: MAE 0,073953 | 1.5, Bảng 1.11 |
| 11 | 11_exploratory_data_analysis / 11_silver_… | EDA trên Silver | Silver | Hình 1.3–1.5 | — | Run `RENEWAL_11_EDA_20261107T173421Z`, thư mục bằng chứng có trong repo (bổ sung 19/11/2026); 22 tệp, đọc đủ 167.811.461 dòng Silver | 1.4.1 |
| 12–16 | 12_…, 13_…, 14_…, 15_…, 16_… | Phân tích bổ sung V1 | Gói RENEWAL_12_16_ANALYSIS_INPUTS.zip | — | — | Đầu ra [KHÔNG CÓ BẰNG CHỨNG TRONG REPO]; chỉ có notebook và gói đầu vào. Riêng NB13: số 0,18 → 0,55 được nhóm xác nhận và có trong báo cáo cũ (Hình 1.20b), tệp `RENEWAL_13_20261107T192432_902149Z_EVIDENCE.zip` chưa đưa vào repo | Báo cáo giai đoạn 1 |
| 16b | 16b_combiner_leakage_and_significance_cpu | Sửa rò rỉ của bộ phối hợp, kiểm định có phụ thuộc | NB10 | — | — | [KHÔNG CÓ BẰNG CHỨNG TRONG REPO] | — |
| 17 | 17_audit_panel_protocol_cpu | Kiểm toán, chọn tập hộ | Silver + tệp phụ | Tập 4.367 hộ | 9,0 | F0 = 3.931 → F1 = 4.367 | 1.4.2 |
| 18 | 18_hierarchy_build_cpu | Lưới + ROLLUP 5 cấp | Silver, tập hộ | DATA (196a0b01…) | 21,2 | 1/2/8/89/4.367 chuỗi; lệch cộng khớp ≤ 1,36·10⁻¹² | Bảng 1.4 |
| 19 | 19_backtest_harness_cpu | Bộ kiểm định ngược + baseline | DATA | STORE19 | 25,5 | SN48 L0 EVAL 1,2755 | Bảng 1.8 |
| 20 | 20_local_models_cpu | AutoETS, AutoTheta | DATA | STORE20 | 109,1 | Không vượt SN48 ở L0 | Bảng 1.8 |
| 21 | 21_global_gbm_spark_cpu | GBM toàn cục | DATA | STORE21 + booster | 241,3 | GBM_agg L0 0,7636; GBM_L4 L4 0,9355 | Bảng 1.8 |
| 21b | 21b_gbm_intraday_kwh_cpu | GBM theo kWh, GBM intraday | DATA | STORE21b | 247,9 | BU theo kWh lệch 0,21% | 1.5 |
| 22 | 22_v1_intraday_component_cpu | Đưa V1 vào khung V2 | Dự báo NB10 | STORE22 | 7,4 | Tái tạo V1 lệch 4·10⁻¹⁶ | 1.5 |
| 23 | 23_select_reconcile_stats_cpu | Chọn mô hình, MinT, kiểm định | STORE19–22 | STORE23 | 46,8 | H2, H3 được ủng hộ; D14g = RB_SEL/base | Bảng 1.8, 1.9 |
| 23b | 23b_final_system_intervals_cpu | Hai sản phẩm, khoảng trượt | STORE23 | STORE23b | 23,6 | D18 EVAL 0,80335 so với D14g 0,82189 | 1.5 |
| 24 | 24_aggregation_curve_cpu | Đường cong H1 | DATA, STORE21b | STORE24 | 5,6 | p = 0,884; √α₁ = 4,14% | Bảng 1.9 |
| 25 | 25_scaling_throughput_cpu | Hiệu năng dự báo | Các kho | Bảng benchmark | 174,2 | Dự báo ngày mai 56,07 s | Bảng 1.7 |
| 25b | 25b_etl_throughput_cpu | Hiệu năng ETL | CSV | Bảng benchmark | 256,6 | 3.769 s → 1.717 s, tăng tốc 2,20 lần | Bảng 1.7 |
| 26 | 26_serving_dashboard_cpu | Bản trích + dashboard | Các kho | `serve/` (79,86 MB) | 2,0 | 100 chuỗi công khai | 1.5, Phụ lục C |
| 27 | 27_api_streaming_cpu | API + streaming | `serve/` | Bảng độ trễ | — | p50 = 29,9 ms; streaming khớp lô | 1.5 |
| 28 | 28_report_pack | Gói bằng chứng V2 | Bằng chứng NB17–27 | REPORT_PACK_20261112 | — | — | Phụ lục A |
| 28b | 28b_report_pack_ext | Gói bằng chứng mở rộng | NB29–36 | REPORT_PACK_EXT_20261115 | — | — | Phụ lục B |
| 29a | 29a_fold2_build_cpu | Fold 2: dữ liệu + mô hình | Silver | DATA2/STORE2 | 229,9 | Tập hộ 3.921 (F2) | 1.5, Bảng 1.10 |
| 29b | 29b_fold2_select_eval_cpu | Fold 2: chọn + chấm | STORE2 | Bảng H-F2 | 30,3 | D18 không được xác nhận | Bảng 1.10 |
| 30a/30b | 30a_dataproc_…, 30b_… | Đo trên cụm Dataproc | — | — | — | **Không chạy** (sửa đổi A3, ngân sách) | 1.6 |
| 31 | 31_data_curve_seeds_cpu | 10/30/100% × 3 seed | DATA | Bảng đường cong | 298,7 | H-DC được ủng hộ | Bảng 1.10 |
| 32 | 32_h1_dependence_bootstrap_cpu | H1 với bootstrap phụ thuộc | NB24 | Bảng fit | 2,9 | H1 vững | Bảng 1.10 |
| 33 | 33_hyperthreading_pinning_cpu | Ghim CPU | Silver | Bảng tăng tốc | 193,3 | H-HT không được ủng hộ | Bảng 1.10 |
| 34 | 34_feeder_size_robustness_cpu | Cỡ lộ 25/50/100 | NB21, NB23 | Bảng H3 | 12,7 | H3 vững | Bảng 1.10 |
| 35 | 35_weather_ablation_cpu | Thời tiết A1/A2 | DATA, DarkSky | Bảng sàn sai số | 204,1 | Thời tiết không giúp | Bảng 1.10 |
| 36 | 36_excluded_households_cpu | 828 hộ bị loại | Silver, NB21 | Bảng H2-ext | 7,0 | Không xác nhận theo tiêu chí | Bảng 1.10 |

**Nguồn thời gian chạy:**

- V1: `elapsed_seconds_before_packaging` trong `R/*/summary.json`. NB08 lấy tổng `fit_seconds` trong `R/08_development_20261106/fit_resources.csv`.
- V2: `RP1/00_INDEX.md`.
- NB29–NB36: `RP2/00_INDEX.md`.
- NB04 còn một lượt bị chặn vì hết đĩa, mất 104,5 phút [R/04_build_blocked_disk_20261105/summary.json]; lượt này không tính vào bảng.

## 6. Các quyết định thiết kế quan trọng

| # | Đã chọn | Phương án khác đã cân nhắc | Vì sao | Bằng chứng |
|---|---|---|---|---|
| 1 | Tầng Silver Parquet, phân vùng `year_month × meter_bucket` | Giữ nguyên CSV | Nhỏ hơn khoảng 16 lần, quét nhanh khoảng 9,5 lần | CSV 8.542.818.238 B so với Silver 538.676.513 B [RP1/03_NUMBERS.json → etl.bytes_silver]; quét 10 triệu dòng: 14,40 s so với 1,51 s [R/06_systems_20261104/timing_summary.csv] |
| 2 | Tập hộ cố định, che ngày 19/01/2014 cho mọi chuỗi (bậc F1) | Loại các hộ bị ảnh hưởng; F2 (hạ độ phủ còn 90%) | Mặt nạ chung giữ được tính cộng khớp; F1 tăng từ 3.931 lên 4.367 hộ | RP1/03_NUMBERS.json → panel.F0, panel.F1 |
| 3 | Lộ giả lập khoảng 50 hộ, seed 20131101 | Không có cấp lộ; dùng lộ thật | Bộ dữ liệu không công bố hộ nào thuộc lộ nào | PV2 → hierarchy.feeder_rule |
| 4 | Tách SEL (chọn) và EVAL (đối chiếu), gắn thẻ Git trước khi chấm EVAL | Một tập kiểm tra duy nhất | Chọn mô hình không được nhìn tập dùng để báo cáo | RP1/01_PROTOCOL.md, C.12 "khóa test" |
| 5 | MASE48 với s48 tính trên cửa sổ thang đo 03–08/2013 | MAPE; MASE độ trễ 1 | Thang tải giữa các cấp chênh hàng nghìn lần; MAPE nổ khi tải gần 0 | PV2 → metrics |
| 6 | Mô hình GBM toàn cục (một mô hình cho nhiều chuỗi) | Mỗi chuỗi một mô hình (AutoETS, AutoTheta) | Rẻ hơn khoảng 3 bậc, chính xác hơn | Chi phí: SN48 0,021, AutoETS 15,96 core-giây/1.000 dự báo [RP1/tables/NB20_cost_core_seconds.csv] |
| 7 | Chia mọi giá trị tải cho ν; trọng số ν/s48 | Chia cho số hộ; chia cho s48 | Một mô hình phục vụ được cả hộ (0,19 kWh) lẫn tổng (829 kWh); hàm mất mát trùng tử số MASE48 | D11(a) [RP1/01_PROTOCOL.md] |
| 8 | Dự báo trực tiếp 48 bước, `h` là một đặc trưng | Dự báo đệ quy | Độ trễ 1–7 ngày cùng khe đều đã biết tại thời điểm phát hành | [H] → dayahead_features |
| 9 | Hai hàm mất mát ở cấp hộ: tuyệt đối (trung vị) và bình phương theo kWh (kỳ vọng) | Một mô hình duy nhất | Tổng các trung vị thấp hơn thực khoảng 16%; tổng các kỳ vọng chỉ lệch 0,21% | RP1/03_NUMBERS.json → bias.GBM_L4_BU_med.EVAL, bias.GBM_L4_kwh_BU.EVAL |
| 10 | Quy tắc chọn R1–R4 (ưu tiên mô hình đơn giản, dự phòng, gắn cờ) | Chọn mô hình có MAE nhỏ nhất | Tránh chọn nhầm do nhiễu; có phương án khi lỗi | PV2 → selection_rules |
| 11 | MinT ở dạng rút gọn (ma trận 100 × 100) | Thư viện hierarchicalforecast; ma trận đầy đủ 4.467 × 4.467 | Đủ rẻ để chạy mọi ngày phát hành | D14(f) [RP1/01_PROTOCOL.md]; 02_SETUP mục 5 |
| 12 | Khoảng dự báo bằng quantile trượt 28 ngày theo từng chuỗi | Khoảng tĩnh hiệu chỉnh trên SEL | Sai lệch coverage80 giảm từ 0,078 xuống 0,017 | RP1/03_NUMBERS.json → calib.* |
| 13 | Hệ thống hai sản phẩm D18 (**khám phá**) | Giữ D14g | Sửa lệch cộng khớp 15% của D14g | D18 [RP1/01_PROTOCOL.md]; không được xác nhận ở NB29 |
| 14 | Chỉ công khai nhóm ≥ 5 hộ, không công khai L4 | Công khai mọi chuỗi | Bảo vệ riêng tư cấp hộ | PV2 → hierarchy.public_rule |
| 15 | Kiểm tra độ vững được chốt trước bằng thẻ `v2-ext-protocol` | Chạy rồi mới chọn tiêu chí | Tránh chọn kết quả đẹp | [P]/TAG_TIME.txt (2026-11-13T18:03:06Z) |
