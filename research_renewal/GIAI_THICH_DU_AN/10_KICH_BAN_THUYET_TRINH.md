# 10 — Kịch bản thuyết trình

Nguồn của các con số xem trong các tệp 03, 04 và mục "20 con số" bên dưới. Thời lượng ghi theo giây.

## 1. Kịch bản 5 phút (6 slide)

| Slide | Nội dung cần nói | Con số cần nhớ | Thời lượng |
|---|---|---|---|
| 1. Bài toán | "Mỗi ngày, đơn vị vận hành lưới cần biết ngày mai tải bao nhiêu ở mọi cấp, từ toàn hệ thống tới từng hộ. Chúng em xây một nhà máy dự báo trên Spark cho dữ liệu công tơ London." | 167,9 triệu dòng; 4.467 chuỗi; 5 cấp | 40 s |
| 2. Dữ liệu và pipeline | "Dữ liệu thô 8,5 GB CSV được làm sạch thành tầng Silver Parquet, bảo toàn từng dòng. Sau đó chọn 4.367 hộ đủ dữ liệu, dựng phân cấp bằng một phép ROLLUP." | 8,54 GB → 0,53 GB; ETL 29 phút trên 4 luồng | 50 s |
| 3. Mô hình | "Một GBM toàn cục, chuẩn hóa theo tải từng chuỗi, với trọng số làm hàm mất mát trùng độ đo MASE48. Các cấp tổng hợp được điều hòa bằng MinT để cộng khớp." | 23 đặc trưng; 86 triệu dòng; MinT giải hệ 100 × 100 | 50 s |
| 4. Kết quả | "GBM giảm sai số 25–40% so với baseline ở mọi cấp. Sai số giảm theo luật lũy thừa khi gộp hộ: 75% ở một hộ, 4,7% ở 4.000 hộ, với sàn khoảng 4%." | −40,1% (L0); p = 0,884; sàn 4,14%; W\* ≈ 655 hộ | 60 s |
| 5. Hệ thống và độ tin cậy | "Dự báo ngày mai cho toàn hệ thống mất 56 giây. Mọi tiêu chí được gắn thẻ Git trước khi chấm; 4 trên 7 kiểm tra độ vững không như kỳ vọng và được báo đúng như vậy." | 56,07 s; 2 thẻ Git; 4/7 | 60 s |
| 6. Kết luận | Ba thông điệp chính (mục 4). | — | 40 s |

**Tổng:** khoảng 5 phút.

## 2. Kịch bản 10 phút (11 slide)

| Slide | Nội dung cần nói | Con số cần nhớ | Thời lượng |
|---|---|---|---|
| 1. Mở đầu và động cơ | Vận hành lưới cần dự báo nhiều cấp và nhất quán. Đề tài có ba câu hỏi: hệ thống nhanh đến đâu (Q-HT); sai số giảm thế nào khi gộp hộ (H1); mô hình nào tốt ở từng cấp (H2, H3). | — | 50 s |
| 2. Dữ liệu | LCL, CC BY 4.0. Nói rõ các lỗi: Null, trùng, khoảng trống, ngày 19/01/2014. Múi giờ được xác định bằng thực nghiệm. | 167.932.474 dòng; 5.561 công tơ; 115.453 dòng trùng | 60 s |
| 3. Pipeline Spark | CSV → Silver → tập hộ → lưới → ROLLUP. Nhấn: bảo toàn dòng, cộng khớp tới 10⁻¹². | 127,2 triệu dòng lưới L4; 130,2 triệu dòng toàn phân cấp | 60 s |
| 4. Hai giai đoạn | V1: dự báo 30 phút cấp hộ, bộ phối hợp LSTM–LightGBM tốt nhất, nhưng khác biệt chỉ vài phần trăm. Vì vậy V2 chuyển sang câu hỏi "cấp nào dự báo được". | V1 MAE 0,073953; −19,0% so với Persistence | 50 s |
| 5. Thiết kế đánh giá | SEL để chọn, EVAL để đối chiếu. MASE48 với mẫu số trên mùa hè. Đăng ký trước bằng thẻ Git. | 61 / 119 origin | 50 s |
| 6. GBM toàn cục | Chia theo ν; trọng số ν/s48 làm mất mát trùng MASE48. Trung vị không cộng được (lệch 15,6%), kỳ vọng thì cộng được (0,21%). | 23 đặc trưng; 10% dữ liệu đủ | 70 s |
| 7. Điều hòa MinT | Giải thích trực quan. Dạng rút gọn 100 × 100 chạy 19 s mỗi ngày. H3: 88/89 lộ. OLS làm hỏng cấp hộ. | λ = 0,472; L0 0,7636 → 0,7042 | 60 s |
| 8. Kết quả chính | Bảng MASE48 theo cấp. H2: 4.339/4.365 hộ. Đường cong H1. D14g là kết quả xác nhận, D18 là khám phá. | p = 0,884; sàn 4,14%; W\* ≈ 655 | 70 s |
| 9. Hiệu năng và sản phẩm | ETL 29 phút; dự báo 56 s; Karp–Flatt 0,36. Dashboard 8 trang, API 30 ms, streaming không trùng, riêng tư k ≥ 5. | 2,20×; 1,47×; 1,05 core-giây/1.000 dự báo | 60 s |
| 10. Kiểm tra độ vững | 8 giao thức gắn thẻ trước. Ủng hộ: dữ liệu 10%, H1 với phụ thuộc, H3 theo cỡ lộ. Không như kỳ vọng: D18 ở fold 2, ghim CPU, thời tiết, hộ bị loại. NB30 không chạy. | +0,0335 [−0,023; 0,091] | 60 s |
| 11. Giới hạn và kết luận | Lộ giả lập, một máy, thiên lệch sống sót. Sau đó nêu ba thông điệp. | — | 40 s |

**Tổng:** khoảng 10 phút.

## 3. Hai mươi con số phải thuộc lòng

| # | Con số | Ý nghĩa | Nguồn |
|---|---|---|---|
| 1 | 167.932.474 | Số dòng CSV thô | R/01_source_20261104/row_ledger.json |
| 2 | 167.811.461 | Số dòng Silver, sau khi bỏ 5.560 dòng `Null` và 115.453 dòng trùng | như trên |
| 3 | 4.367 / 4.467 | Số hộ của tập cố định / tổng số chuỗi của 5 cấp | RP1/02_SETUP.md |
| 4 | 89 | Số lộ giả lập, mỗi lộ khoảng 50 hộ | NB18_feeder_sizes_main_seed.csv |
| 5 | 23 | Số đặc trưng của GBM | v2_harness.py → GBM_FEATURES |
| 6 | 0,7636 → 0,7042 | MASE48 L0: GBM → GBM + MinT-shrink (−7,8%) | NB23_dayahead_mase48_eval.csv |
| 7 | −40,1% / −24,8% | Mức GBM giảm MASE48 so với SN48 ở L0 / L4 | như trên |
| 8 | 4.339/4.365 | Số hộ GBM thắng SN48 (H2) | RP1/03_NUMBERS.json → test.H2 |
| 9 | 88/89 | Số lộ MinT-wls thắng dự báo gốc (H3) | test.H3 |
| 10 | 0,884 | Số mũ p của luật lũy thừa (H1) | h1.* |
| 11 | 4,14% | Sàn sai số √α₁ | h1.* |
| 12 | 655 hộ | W\*: điểm cân bằng giữa sai số riêng và sai số chung | h1.* |
| 13 | 75% → 4,7% | CV(RMSE) ở 1 hộ → 4.000 hộ | curve.gbm.cv.* |
| 14 | 15,6% / 0,21% | Lệch tổng khi cộng dự báo trung vị / kỳ vọng | bias.* |
| 15 | 0,82189 / 0,80335 | MASE48 EVAL trung bình 5 cấp của D14g (xác nhận) / D18 (khám phá) | sys.* |
| 16 | +0,0335 | Chênh lệch D18 − D14g₂ ở fold 2; khoảng tin cậy chứa 0, nên không xác nhận | NB29_hf2_test.csv |
| 17 | 1.716,5 s | ETL toàn bộ trên `local[4]`, tăng tốc 2,20 lần | etl.* |
| 18 | 56,07 s | Dự báo ngày mai cho 214.416 dự báo | j.J6_k4_p8 |
| 19 | 0,073953 | MAE TEST của bộ phối hợp V1, −19,0% so với Persistence | R/10_final_test_20261107/test_metrics.csv |
| 20 | 0,7876 | Coverage80 L0 của khoảng trượt 28 ngày, so với 0,7189 của khoảng tĩnh | NB23b_interval_scores_by_level.csv |

## 4. Ba thông điệp chính để kết bài

1. **Cấp tổng hợp quyết định độ chính xác.** Dự báo một hộ luôn sai khoảng 75%. Gộp tới vài trăm hộ thì sai số giảm theo luật lũy thừa xuống gần sàn 4%. Mô hình tốt giúp ở mọi cấp, nhưng không vượt được giới hạn này.
2. **Thiết kế đúng quan trọng hơn mô hình phức tạp.** Một GBM toàn cục với chuẩn hóa và trọng số đúng, kết hợp MinT, thắng mọi baseline. Muốn cộng lên được thì phải dự báo kỳ vọng, không phải trung vị. Toàn hệ thống chỉ mất khoảng 1 phút mỗi ngày.
3. **Kết quả đáng tin vì được đăng ký trước.** Mọi tiêu chí có trước kết quả; kết quả xác nhận (D14g) tách khỏi kết quả khám phá (D18); và những gì không như kỳ vọng vẫn được báo.

## 5. Mẹo khi trả lời

- Câu hỏi về con số: nói con số, rồi nói nguồn ("trong bảng NB23…").
- Câu hỏi về điều không có bằng chứng (NB16b, NB09a): nói thẳng "hai kiểm tra này đã thiết kế nhưng chưa chạy".
- Câu hỏi về số 0,18 → 0,55: "từ NB13, nhóm theo tải thực tế, Hình 1.20b của báo cáo giai đoạn 1; nhóm theo tải 48 khe trước mốc dự báo thì 0,14 → 0,47".
- Câu hỏi bẫy: xem nhóm 15 trong `08_HOI_DAP_VAN_DAP.md`.
