# 04 — Kiểm tra độ vững, NB29–NB36

## Bối cảnh chung

- Tám giao thức P1–P8 được viết, commit và gắn thẻ Git **`v2-ext-protocol`**, commit `f99663de2b2ca5f741e160486f7bfd7084e35ed4`, lúc **2026-11-13T18:03:06Z**. Thời điểm này **trước** mọi lượt chạy [nguồn: P/TAG_TIME.txt; RP2/01_PROTOCOL_EXT.md].
- Mỗi giao thức chốt trước:
  - câu hỏi;
  - tiêu chí;
  - tham số;
  - **hai câu kết luận**, cho trường hợp "ủng hộ" và "không".
- Các cách hiểu chi tiết (tệp `*_CACH_HIEU.md`) và các sửa đổi A1–A3 đều được commit **trước** lượt chạy tương ứng, với ghi chú "chưa thấy kết quả" [RP2/02_DECISIONS.md].
- Phiên sớm nhất (NB29a) bắt đầu 2026-11-13T19:11Z, sau giờ gắn thẻ.

| NB | Quyết định | Kết luận | Check |
|---|---|---|---|
| 29 | D20 | **Không ủng hộ** D18 (H2, H3 lặp lại được) | 29a: 50 PASS / 1 FAIL không chặn; 29b: 39 PASS |
| 30 | D21 | **Không chạy** | — |
| 31 | D22 | Ủng hộ | 14 PASS / 1 FAIL không chặn |
| 32 | D23 | Ủng hộ (vững) | 25 PASS |
| 33 | D24 | **Không ủng hộ** | 17 PASS / 2 SKIP |
| 34 | D25 | Ủng hộ (vững) | 28 PASS |
| 35 | D26 | **Không ủng hộ** (thời tiết không hạ sàn) | 33 PASS / 1 FAIL không chặn |
| 36 | D27 | **Không xác nhận** theo tiêu chí | 28 PASS |

[RP2/05_CHECKS.csv; RP2/00_INDEX.md]

---

## NB29 — Fold mùa đông 2012–2013 (P1, D20)

- **Câu hỏi:** hệ thống hai sản phẩm D18 có thắng cấu hình do quy tắc D14g chọn trên một fold độc lập không?
- **Vì sao cần:** D18 được nghĩ ra **sau khi** đã thấy EVAL 2013–14. Cách trung thực duy nhất để biến nó thành kết quả xác nhận là thử trên một mùa đông khác, với quy tắc đã chốt, không sửa.
- **Tiêu chí H-F2:** cận trên khoảng tin cậy 95% của (D18 − D14g₂) < 0.
  - Chênh lệch tính trên MASE48 trung bình đều 5 cấp.
  - Khoảng tin cậy bằng block bootstrap theo tuần trên các origin EVAL₂: B = 2.000, seed 20121101 [P/P1_NB29_fold2_mua_dong_2012.md, mục 2].
- **Cách làm:** chạy lại **toàn bộ** chuỗi (dịch đúng một năm) trong hai phiên Kaggle.

  | Bước | Nội dung |
  |---|---|
  | Chọn hộ | Cửa sổ (01/09/2012, 28/02/2013] |
  | Thang đo | (01/03/2012, 01/09/2012] |
  | SEL₂ | 01/09–31/10/2012, 61 origin |
  | EVAL₂ | 01/11/2012–27/02/2013, 119 origin |
  | Huấn luyện GBM | Từ dòng đầu Silver (23/11/2011) |

  - 29a dựng dữ liệu và mô hình (229,9 phút); 29b chọn và chấm (30,3 phút).
  - Lựa chọn trên SEL₂ được khóa vào `sel2_frozen.json` lúc 2026-11-14T05:18:29Z, **trước** lần chấm EVAL₂ đầu tiên [RP2/summaries/NB29b_summary.json → sel2_frozen_utc].
  - GBM dùng đúng tỷ lệ dòng của giao thức: 100% cho GBM_agg và GBM_L4, 30% cho GBM_L4_kwh [RP2/summaries/NB29a_summary.json → gbm.fractions].
- **Kết quả:**
  - **Tập hộ:** 3.921 hộ ở bậc F2; F0 cũng ra 3.921 hộ; 655 hộ bị loại chỉ vì EVAL₂. Phân cấp 1/2/8/79/3.921 chuỗi [RP2/tables/NB29_panel_ladder.csv; NB29_hierarchy_counts.csv].
  - **D14g₂ (quy tắc trên SEL₂):** chọn **RB_SEL/MinT-shrink**, MASE48 trung bình SEL₂ 0,94687; D18 đạt 0,94325 [RP2/tables/NB29_d14g2_choice.csv].
  - **H-F2 trên EVAL₂:** D18 = 1,37285; D14g₂ = 1,33934; chênh lệch **+0,0335**, khoảng tin cậy **[−0,0228; 0,0910]**, chứa 0 [RP2/tables/NB29_hf2_test.csv].
  - **Kiểm định phụ (b):** sản phẩm A kém D14g₂ ở **62/79** lộ; p = 3,59·10⁻⁷, p sau Holm = 4,31·10⁻⁶ [RP2/tables/NB29_secondary_tests.csv].
  - **Tái lập H2:** 3.877/3.920 hộ; khoảng tin cậy theo hộ [−0,340; −0,271], theo tuần [−0,337; −0,282].
  - **Tái lập H3:** 74/79 lộ. Cả hai **lặp lại được**.
- **Câu kết luận đã chốt (nhánh "không"):** "Trên fold mùa đông 2012–2013, lợi thế của hệ thống hai sản phẩm không được xác nhận (chênh lệch 0,0335, khoảng tin cậy 95% chứa 0). D18 giữ vai trò kết quả khám phá; kết luận chính của đồ án dựa trên D14g."

**Vì sao D18 không được xác nhận:**

- Trên fold 2, quy tắc D14g **tự thích nghi**: nó chọn nền chọn-theo-chuỗi **cộng MinT-shrink**, không phải bản chưa điều hòa như ở fold 1.
- Vì vậy D14g₂ đã cộng khớp, và lợi thế cấu trúc của D18 (sửa lệch cộng khớp) không còn.
- Ở L3, A (nền RB_GBM) kém nền RB_SEL đã điều hòa ở 62/79 lộ.
- [SUY LUẬN] Nền RB_GBM yếu hơn ở fold này vì GBM_agg kém (mục kế tiếp).

**Vì sao GBM chưa điều hòa kém SN48 ở L0–L1 trên fold 2:**

- Số liệu: MASE48 EVAL₂ ở L0 của GBM là 2,159, SN48 là 1,902; ở L1 lần lượt là 1,980 và 1,836 [RP2/tables/NB29_fold_comparison.csv].
- Giải thích được ghi trong báo cáo: lịch sử huấn luyện ngắn và không đầy đủ, vì nhiều công tơ chỉ bắt đầu ghi trong năm 2012.
  - Bằng chứng: ở L0 chỉ có 2.526 cặp khe hợp lệ trong cửa sổ thang đo, tức tháng 3–8/2012.
  - **Nguyên nhân chưa được kiểm định trực tiếp.**
- MinT-shrink bù lại phần lớn: giảm MASE48 20,3% ở L0 và 6,2% ở L3 (fold 1 chỉ 7,8% và 1,7%).

**Check `SCALE_PAIRS_AGGREGATES` FAIL nghĩa là gì:**

- Quy tắc dựng phân cấp đòi mỗi chuỗi tổng hợp có số cặp (khe t, khe t−48) hợp lệ trong cửa sổ thang đo ≥ **4.392**, tức 50% số khe.
- Ở fold 2: tối thiểu 2.285 cặp (ở L3), trung vị 2.609,5, L0 có 2.526 [RP2/04_OPEN_ISSUES_EXT.md].
- Nghĩa là s48 (mẫu số MASE48) của các chuỗi tổng hợp fold 2 được ước lượng trên ít hơn một nửa số khe, nên kém chắc chắn hơn.
- Check này **không chặn**: nó ghi lại sai lệch chứ không dừng lượt chạy.
- **Hệ quả:** giá trị MASE48 chỉ nên so sánh **trong cùng một fold**.

**Ảnh hưởng tới kết luận chính:** kết luận chính của đồ án dựa trên D14g (xác nhận); D18 vẫn là kết quả khám phá. H2 và H3 được củng cố vì lặp lại trên fold độc lập.

---

## NB30 — Dataproc nhiều nút (P2, D21): KHÔNG CHẠY

- **Sửa đổi A3** (14/11/2026, trước mọi lượt chạy): NB30 không được chạy vì chi phí Google Cloud ước tính 7–10 USD, kèm rủi ro phát sinh nếu cụm không bị xóa, nằm ngoài ngân sách [P/AMENDMENTS.md, A3].
- Mã 30a, 30b và thư mục `dataproc/` đã dựng và chạy thử bằng dữ liệu giả (FIXTURE), giữ trong repo.
- **Hệ quả:** bằng chứng mở rộng chỉ là Spark `local` trên một máy. Các câu hỏi Q-C1 đến Q-C3 về cụm **chưa được trả lời**.

---

## NB31 — Đường cong lượng dữ liệu với ba seed (P3, D22)

- **Câu hỏi:** kết luận "10% dữ liệu là đủ" của NB21 có vững qua nhiều seed không?
- **Vì sao cần:** NB21 chỉ dùng **một** seed lấy mẫu.
- **Tiêu chí H-DC:** với **mọi** seed s ∈ {20131101, 20131102, 20131103}: MASE48(10%, s) − MASE48(100%, s) ≤ 0,005 trên SEL.
- **Sửa đổi A2** (trước khi chạy): hàm lấy mẫu là hàm băm `xxhash64(unique_id, ds, s) mod 100000 < fraction · 100000`, đúng như NB21, thay cho `sample()` [P/AMENDMENTS.md, A2].
- **Kết quả** [RP2/tables/NB31_hdc_test.csv]:

  | Seed | MASE48 10% | MASE48 100% | Chênh lệch |
  |---|---|---|---|
  | 20131102 | 0,757307 | 0,757533 | −0,00023 |
  | 20131103 | 0,757311 | 0,758000 | −0,00069 |
  | 20131101 | 0,757356 | 0,758382 | −0,00103 |

  - Chênh lệch âm nghĩa là mẫu 10% còn nhỉnh hơn.
  - Thời gian huấn luyện: 100% chậm hơn 10% khoảng **9,41 lần** (381 s so với 3.586 s trung bình).
  - Fit thời gian: T = 27,8 s + 41,34 s mỗi triệu dòng, R² = 0,9998 [NB31_train_time_fit.csv].
- **Kết luận đã chốt:** ủng hộ. "Kết luận '10% dữ liệu đã đủ cho cấu hình này' vững qua các hạt giống."
- **Check không chặn:** `REPRO_NB21_SEED` FAIL. Seed 20131101 ở mức 100% lệch 1,8·10⁻⁴ so với NB21, vượt dung sai 10⁻⁴, trong cùng môi trường; nhiều khả năng do SparkXGB không tất định tuyệt đối.
- **Ảnh hưởng:** củng cố việc dùng 30% dòng cho GBM_L4_kwh. Đây là kết luận về **cấu hình này**, không phải tỷ lệ tối ưu tổng quát.

## NB32 — H1 với bootstrap tính phụ thuộc (P4, D23)

- **Câu hỏi:** H1 có còn đúng khi tính hai nguồn phụ thuộc mà NB24 bỏ qua không?
  - Các nhóm cỡ lớn chia nhau rất nhiều hộ.
  - Sai số theo ngày có tự tương quan.
- **Thiết kế:**
  - **B1, bootstrap hai chiều:** lấy lại 17 khối tuần của EVAL **và** lấy lại nhóm trong từng N. B = 1.000, seed 20231101.
  - **B2, nhóm không chồng lấn:** R(N) = min(50, ⌊4.367/N⌋) nhóm rời nhau mỗi cỡ, tổng 600 nhóm. Bootstrap B = 1.000.
  - Hàm fit lấy nguyên văn từ NB24.
- **Tiêu chí "vững":** H1 thỏa ở **cả** B1 và B2.
- **Kết quả** [RP2/tables/NB32_h1_fits.csv]:

  | Thiết kế | p [CI] | √α₁ [CI] | Ghi chú |
  |---|---|---|---|
  | B1 | 0,884 [0,857; 0,909] | 4,14% [3,51%; 4,86%] | |
  | B2 | 0,877 [0,847; 0,907] | 3,47% [3,12%; 3,79%] | |
  | B2, chỉ N ≤ 500 | 0,855 [0,825; 0,894] | 1,63% [0,00%; 2,95%] | Phân tích độ nhạy, không vào tiêu chí |

  - Tái lập điểm NB24 chính xác tới 1,6·10⁻¹⁰.
- **Kết luận:** **H1 vững.**
  - Lưu ý trung thực: sàn sai số chủ yếu được xác định bởi các nhóm lớn. Bỏ các nhóm > 500 hộ thì khoảng tin cậy của √α₁ chứa 0.
- **Thời gian chạy:** 2,9 phút.

## NB33 — Ghim CPU, kiểm tra siêu phân luồng (P5, D24)

- **Câu hỏi:** ETL tăng tốc 2,20 lần trên `local[4]` dù chỉ có 2 lõi vật lý. Có phải nhờ siêu phân luồng không?
- **Cách làm:** dùng `taskset` ghim tiến trình Spark vào CPU cụ thể. Máy có hai lõi vật lý {0, 2} và {1, 3}.

  | Cấu hình | CPU được dùng | Ý nghĩa |
  |---|---|---|
  | A | 1 CPU | Gốc |
  | B | 2 lõi vật lý riêng | Song song thật |
  | C | 2 luồng **trên cùng 1 lõi** | Siêu phân luồng |
  | D | 4 CPU logic | Toàn máy |

  - Tải W1: ETL lưới trên 25% công tơ. Tải W2: AutoETS cho 100 chuỗi.
  - Mỗi cấu hình 5 lần đo, bỏ 1 lần khởi động.
- **Tiêu chí H-HT:** cả ba điều kiện đúng:
  1. W1: T(A)/T(C) ≥ 1,15;
  2. W2: S(B) > S(C);
  3. W1: S(D) > S(B).
- **Kết quả** [RP2/tables/NB33_speedups.csv; NB33_hht_conditions.csv]:

  | Tải | S(B) | S(C) | S(D) |
  |---|---|---|---|
  | W1 | 1,74 | **1,08** | 2,02 |
  | W2 | 1,87 | 0,96 | 1,79 |

  - Điều kiện 1 **sai** (1,08 < 1,15); điều kiện 2 và 3 đúng.
  - Affinity được kiểm thật ở 48/48 lần chạy; đầu ra giống hệt nhau giữa các cấu hình.
  - Không đọc được xung nhịp và `perf` trên máy ảo (2 SKIP).
- **Kết luận đã chốt:** "Phép ghim CPU không ủng hộ giải thích siêu phân luồng (W1: T(A)/T(C) = 1,08 < 1,15); nguyên nhân của tăng tốc vượt số lõi vật lý vẫn chưa được xác định."
- **Ảnh hưởng:** báo cáo giữ cách viết thận trọng. [SUY LUẬN] Khi ghim, W1 chỉ đạt 2,02 lần, xấp xỉ trần 2 lõi vật lý, nên con số 2,20 của NB25b có thể do khác biệt giữa các lượt chạy. Điều này chưa kiểm định.

## NB34 — Cỡ và cách chia lộ giả lập (P6, D25)

- **Câu hỏi:** kết luận H3 có phụ thuộc vào cỡ lộ hay seed chia không?
- **Cách làm:**
  - Năm biến thể: S25 (175 lộ), S50 (89 lộ, tái lập NB18), S100 (46 lộ), S50-r1 và S50-r2 (seed 20131102 và 20131103, đều 89 lộ).
  - Dùng booster EVAL đã lưu của NB21; chỉ chấm 119 origin EVAL (`base_path = eval_only`, vì NB21 không lưu booster lượt SEL).
- **Tiêu chí:** ở **cả năm** biến thể, cận trên khoảng tin cậy của MASE48(MinT-wls) − MASE48(gốc) ở L3 < 0.
- **Kết quả** (ΔMASE48 ở L3 so với gốc) [RP2/tables/NB34_h3_tests.csv]:

  | Biến thể | MinT-wls | MinT-shrink | Số lộ MinT-wls tốt hơn |
  |---|---|---|---|
  | S25 | −5,31% | −6,00% | 173/175 |
  | S50 | −1,41% | −1,69% | 88/89 |
  | S100 | −2,12% | −2,43% | 45/46 |
  | S50-r1 | −1,78% | −2,05% | 88/89 |
  | S50-r2 | −1,84% | −2,09% | 88/89 |

  - Cận trên khoảng tin cậy nằm trong [−0,0437; −0,0080], đều < 0.
  - S50 tái lập NB23: BU, MinT-ols, MinT-wls khớp tới khoảng 10⁻⁸; MinT-shrink lệch tối đa 0,29% (tương đối) [RP2/05_CHECKS.csv → NB34 S50_VS_NB23].
- **Kết luận:** **H3 vững.**
- **Dự đoán phụ không đúng:** giao thức dự đoán lộ nhỏ được lợi ít hơn. Thực tế ngược lại: lộ nhỏ có dự báo gốc kém hơn, nên điều hòa sửa được nhiều hơn.

## NB35 — Thời tiết và sàn sai số (P7, D26)

- **Câu hỏi:** thêm thời tiết làm giảm sai số và sàn √α₁ ≈ 4,1% bao nhiêu?
- **Dữ liệu và đặc trưng:**
  - DarkSky theo giờ, nối "lấy giá trị gần nhất về trước", tối đa 3 giờ.
  - **A1** (thực tế, 12 cột): thời tiết đã biết tại 00:00 ngày D: nhiệt độ, độ ẩm, gió; nhiệt độ trung bình, nhỏ nhất, lớn nhất 24 giờ trước; HDD; thời tiết cùng giờ ngày D−1.
  - **A2** (cận trên, thêm 6 cột): thời tiết **quan trắc** tại khe mục tiêu. Gọi là "oracle", không khả thi khi vận hành.
  - Cột `cloudCover` không có trong tệp nên bị bỏ; giao thức cho phép.
- **Mô hình:** huấn luyện lại GBM_agg và GBM_L4_kwh cho gốc, A1, A2, mỗi loại hai lượt (SEL và EVAL), tổng 12 lần fit, cùng siêu tham số D11b.
- **Tiêu chí:**
  - "A1 giúp": ΔMASE48 L0 EVAL ≤ −2% **và** DM-HLN có ý nghĩa sau Holm.
  - "Sàn giảm": cận trên của √α₁ (A1 hoặc A2) < 4,04%.
- **Kết quả:**
  - ΔMASE48 L0 EVAL: **A1 +3,69%** (tệ hơn); **A2 −7,25%**.
  - p sau Holm ở L0: A1 1,000; A2 0,347. Cả hai **không** có ý nghĩa [RP2/tables/NB35_dm_tests.csv].
  - Sàn √α₁ [RP2/tables/NB35_h1_floor.csv]:

    | Mô hình | √α₁ [CI] |
    |---|---|
    | Gốc (huấn luyện lại) | 4,08% [3,98; 4,17] |
    | A1 | 4,96% [4,85; 5,06] |
    | A2 | 4,49% [4,39; 4,59] |

  - Thời gian huấn luyện tăng **18–19% với A1** và **30–32% với A2** cho GBM_agg; **22–24%** và **34–38%** cho GBM_L4_kwh. Ví dụ GBM_L4_kwh lượt EVAL: 1.002 s → 1.225 s (A1), 1.347 s (A2).
  - Các cột thời tiết chỉ chiếm 4–8% tổng gain [RP2/tables/NB35_cost.csv → train_time_increase_pct, weather_gain_share].
- **Kết luận:** "A1 giúp" không đạt. Câu chốt: "Thời tiết không làm giảm sàn sai số một cách có ý nghĩa; phần sàn còn lại đến từ các yếu tố khác hoặc từ giới hạn của cấu hình mô hình."
- **Check không chặn `BASE_REPRO` FAIL:** GBM_agg huấn luyện lại cho MASE48 L0 SEL 0,6779, so với 0,6892 của NB21, lệch 1,1·10⁻²; dung sai là 10⁻³.
  - Mọi so sánh A1/A2 dùng bản gốc chạy lại trong cùng notebook [P/P7_NB35_CACH_HIEU.md, điểm 8].
  - Bài học: hai lần huấn luyện cùng cấu hình cũng lệch vài phần trăm, nên chênh lệch nhỏ phải đọc cùng kiểm định.

## NB36 — Các hộ bị loại khỏi tập cố định (P8, D27)

- **Câu hỏi:** kết luận H2 có mở rộng được cho các hộ bị loại (thiên lệch sống sót) không?
- **Cách làm:**
  - Dựng lại chuỗi của **828** hộ bị loại từ Silver, bằng cùng hàm lưới NB18.
  - Chấm booster GBM_L4 EVAL của NB21 và SN48 trên các khe họ còn dữ liệu.
  - 100 hộ của tập cố định đi cùng đường mã và tái lập NB21 chính xác tới khoảng 10⁻¹⁶.
- **Tiêu chí H2-ext:** sign test p < 0,05 với đa số hộ GBM tốt hơn, **và** cận trên khoảng tin cậy 95% (bootstrap theo hộ, B = 2.000) của chênh lệch MASE48 trung bình < 0.
- **Kết quả:**
  - 824 hộ đủ điều kiện MASE48. GBM tốt hơn ở **805/824** (97,7%), p = 3,1·10⁻²¹⁰.
  - Chênh lệch trung bình **−0,172**, khoảng tin cậy **[−0,310; +0,029]**, **chứa 0** [RP2/tables/NB36_h2ext_test.csv].
  - Trung vị MASE48 GBM: hộ bị loại 0,838, tập cố định 0,851 [RP2/tables/NB36_metrics_by_group.csv].
  - Lý do loại: 601 hộ đoạn thiếu dài, 176 hộ độ phủ thấp, 41 hộ kết thúc sớm, 10 hộ bắt đầu muộn.
- **Kết luận đã chốt (nhánh "không"):** "Trên các hộ bị loại, lợi thế của GBM toàn cục không được xác nhận (…); kết luận H2 chỉ áp dụng cho các hộ có dữ liệu gần đầy đủ."
- **Diễn giải** (theo báo cáo, mục 1.5): một số ít hộ có sai số rất lớn kéo giá trị trung bình lên, làm khoảng bootstrap rộng ra. Trung vị gần như không đổi.
