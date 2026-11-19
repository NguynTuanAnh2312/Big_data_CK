# 08 — Ngân hàng câu hỏi vấn đáp

Mỗi câu gồm ba phần:

- **Ngắn:** đọc trong khoảng 20 giây.
- **Mở rộng:** có số liệu và nguồn.
- **Hỏi vặn:** câu nối tiếp có thể gặp, kèm câu trả lời.

Ký hiệu nguồn xem ở `00_TONG_QUAN.md`.

---

## Nhóm 1. Đề tài, mục tiêu, tính mới, đóng góp

**Q1. Đề tài của nhóm là gì?**
- **Ngắn:** Xây dựng và đánh giá một hệ thống dự báo điện năng ngày hôm sau cho 4.467 chuỗi ở 5 cấp, từ toàn bộ tập hộ xuống từng hộ, trên Spark, với dữ liệu công tơ Low Carbon London.
- **Mở rộng:** Mỗi ngày hệ thống sinh 48 dự báo nửa giờ cho mọi chuỗi. Các cấp tổng hợp cộng khớp, mỗi dự báo có khoảng 80%/95%, kết quả phục vụ qua dashboard, API và luồng dữ liệu. Ngoài độ chính xác, dự án đo cả thời gian (dự báo toàn hệ thống khoảng 56 s) và chi phí [RP1/03_NUMBERS.json → j.J6_k4_p8.median_s].
- **Hỏi vặn:** "Sao không chỉ dự báo tổng tải?" → Vì người vận hành cần dự báo ở nhiều cấp: lộ để chống quá tải, hộ để phát hiện bất thường, tổng để cân bằng. Ba cấp này phải nhất quán với nhau.

**Q2. Mục tiêu cụ thể là gì?**
- **Ngắn:** Trả lời một câu hỏi về hệ thống (Q-HT) và ba giả thuyết về độ chính xác (H1, H2, H3), tất cả chốt trước khi chấm.
- **Mở rộng:**
  - Q-HT: nhanh đến đâu, giới hạn tăng tốc ở đâu.
  - H1: sai số giảm theo luật lũy thừa và có sàn dương.
  - H2: GBM toàn cục tốt hơn SN48 ở cấp hộ.
  - H3: MinT cải thiện cấp lộ.
  - Tiêu chí nằm trong `protocol_v2.json`, gắn thẻ `v2-protocol`.
- **Hỏi vặn:** "Kết quả ra sao?" → Cả ba giả thuyết được ủng hộ. Q-HT: ETL toàn bộ khoảng 29 phút, dự báo ngày mai khoảng 1 phút trên 4 luồng.

**Q3. Tính mới của đồ án là gì?**
- **Ngắn:** Kết hợp trong một hệ thống tái lập được bốn yếu tố: dữ liệu công khai LCL, xử lý phân tán có đo hiệu năng, dự báo phân cấp có điều hòa, và định lượng sai số theo mức tổng hợp.
- **Mở rộng:** Mỗi công trình liên quan chỉ làm một phần:
  - Ali và cs. 2024 dùng Spark nhưng chỉ dự báo tổng và không đo tăng tốc.
  - Ben Taieb và cs. 2021 làm MinT nhưng không báo chi phí.
  - Sevlian & Rajagopal 2018 có luật lũy thừa nhưng trên dữ liệu khác, tầm 1 giờ.

  [báo cáo Word, mục 1.2.2, Bảng 1.1]
- **Hỏi vặn:** "Có phát minh thuật toán mới không?" → Không. Đóng góp là ở hệ thống, phép đo và các phát hiện thực nghiệm, ví dụ trung vị và kỳ vọng khi cộng gộp, chứ không phải thuật toán mới.

**Q4. Đóng góp cụ thể có thể đo được?**
- **Ngắn:** Bốn đóng góp có số liệu: đường cong sai số, hệ thống chạy được ở quy mô đầy đủ, phát hiện về hàm mất mát, và một hồ sơ đăng ký trước.
- **Mở rộng:**
  1. Đường cong sai số theo cỡ nhóm: p = 0,884, sàn 4,14%, W\* ≈ 655 hộ.
  2. Hệ thống chạy được: 168 triệu dòng, 4.467 chuỗi, 1 phút mỗi ngày.
  3. Hàm mất mát quyết định khả năng cộng: trung vị lệch 15,6%, kỳ vọng lệch 0,21%.
  4. Hồ sơ đăng ký trước, có 7 kiểm tra độ vững.
- **Hỏi vặn:** "Cái nào quan trọng nhất?" → Đường cong H1, vì nó cho biết mức sai số kỳ vọng ở bất kỳ cỡ nhóm hộ nào. Đó là điều người vận hành cần khi đặt kỳ vọng.

**Q5. Đồ án đi qua những giai đoạn nào?**
- **Ngắn:** Ba chặng: V1 (dự báo 30 phút cấp hộ), V2 (hệ thống phân cấp ngày hôm sau), và kiểm tra độ vững NB29–36.
- **Mở rộng:**
  - V1 chọn ra bộ phối hợp LSTM–LightGBM, MAE 0,073953.
  - V1 cho thấy ở cấp hộ khác biệt giữa các mô hình chỉ vài phần trăm. V2 đổi câu hỏi sang "cấp nào dự báo được".
  - Chặng 3 kiểm lại các kết luận V2 bằng giao thức gắn thẻ mới.
- **Hỏi vặn:** "V1 có bị bỏ không?" → Không. Bộ phối hợp V1 là thành phần dự báo 30 phút cấp hộ (NB22) và là mô hình tốt nhất ở tầm đó (MASE48 0,6869).

**Q6. Ai được lợi từ hệ thống?**
- **Ngắn:** Đơn vị vận hành lưới phân phối.
- **Mở rộng:**
  - Dự báo tổng dùng để cân bằng cung cầu.
  - Dự báo lộ dùng để cảnh báo quá tải. Dashboard có trang cảnh báo đỉnh với precision 0,32, recall 0,25.
  - Dự báo hộ dùng để phát hiện bất thường.
- **Hỏi vặn:** "Cảnh báo 0,32 thì dùng được không?" → Chỉ đủ làm danh sách ưu tiên xem xét, không đủ làm cảnh báo tự động. Báo cáo nói rõ điều này.

**Q7. Kết quả quan trọng nhất trong một câu?**
- **Ngắn:** Sai số tương đối giảm từ khoảng 75% ở một hộ xuống khoảng 4,7% ở 4.000 hộ, theo luật lũy thừa với số mũ 0,884 và sàn khoảng 4%. GBM toàn cục cộng điều hòa vượt baseline ở mọi cấp.
- **Mở rộng:** [RP1/03_NUMBERS.json → curve.gbm.cv.N1, curve.gbm.cv.N4000, h1.*]
- **Hỏi vặn:** "Sàn 4% nghĩa là gì?" → Phần sai số chung (thời tiết, sự kiện…) không triệt tiêu khi gộp hộ. Mô hình chỉ dùng lịch sử tải không vượt được mức này trên dữ liệu này.

**Q8. Kết quả nào không như kỳ vọng?**
- **Ngắn:** Bốn kết quả: D18 không được xác nhận ở fold 2012–13; ghim CPU không ủng hộ giải thích siêu phân luồng; thời tiết không hạ được sàn; H2 không xác nhận theo tiêu chí trên các hộ bị loại.
- **Mở rộng:** [RP2/00_INDEX.md] Cả bốn được báo đúng theo câu kết luận đã chốt.
- **Hỏi vặn:** "Sao không bỏ đi cho đẹp?" → Vì đã đăng ký trước. Bỏ đi là chọn kết quả, làm mất giá trị của mọi kết luận khác.

## Nhóm 2. Dữ liệu và chất lượng dữ liệu

**Q9. Dữ liệu lấy ở đâu, giấy phép gì?**
- **Ngắn:** Bộ SmartMeter Energy Consumption Data in London Households của dự án Low Carbon London, UK Power Networks công bố trên London Datastore, giấy phép CC BY 4.0.
- **Mở rộng:** 167.932.474 dòng, khoảng 8,5 GB CSV, từ 23/11/2011 đến 28/02/2014, 5.561 công tơ có số đo [R/01_source_20261104/row_ledger.json].
- **Hỏi vặn:** "Có dữ liệu cá nhân không?" → Có mã công tơ và số đo từng hộ. Vì vậy phần công khai chỉ gồm nhóm ≥ 5 hộ.

**Q10. Đơn vị số đo là gì?**
- **Ngắn:** kWh trong mỗi nửa giờ, không phải kW.
- **Mở rộng:** Hộ trung bình 0,19 kWh/nửa giờ, tương đương công suất trung bình khoảng 0,38 kW. Tổng 4.367 hộ là 829 kWh/nửa giờ [dim_series.parquet].
- **Hỏi vặn:** "Đổi sang kW thế nào?" → kW trung bình của khe = kWh trong nửa giờ × 2.

**Q11. Dữ liệu có những lỗi gì?**
- **Ngắn:** Giá trị `Null`, dòng trùng, khoảng trống, một ngày sự cố toàn hệ thống, và múi giờ không ghi rõ.
- **Mở rộng:**
  - 5.560 dòng `Null`; 115.453 dòng trùng.
  - 25.405 đoạn khoảng trống với 456.658 khe thiếu.
  - Ngày 19/01/2014: 48 khe, mỗi khe khoảng 11–12% số hộ cùng mất dữ liệu.

  [R/01, R/02; RP1/01_PROTOCOL.md]
- **Hỏi vặn:** "Có khóa xung đột không?" → 0 khóa. Không có trường hợp cùng công tơ, cùng giờ mà hai giá trị khác nhau.

**Q12. Xử lý giá trị 0 thế nào?**
- **Ngắn:** Giữ nguyên, vì 0 là số đo thật, không phải thiếu.
- **Mở rộng:** 2.001.552 dòng bằng 0 (1,19% Silver). Có 2 hộ tải 0 suốt tháng 3–8/2013, nên s48 = 0; hai hộ này bị loại khỏi trung bình MASE48 (D7).
- **Hỏi vặn:** "Sao không coi 0 là lỗi?" → Không có bằng chứng 0 là lỗi; hộ đi vắng thật sự tiêu thụ gần 0. Loại đi sẽ làm sai phân phối.

**Q13. Múi giờ được xác định thế nào?**
- **Ngắn:** Bằng thực nghiệm ở 4 ngày đổi giờ. Kết luận: GMT cố định, nhãn ở cuối khoảng đo.
- **Mở rộng:**
  - Chỉ 1/17.313 ngày-công tơ có 46 khe, không ngày nào có 50 khe.
  - Hồ sơ tải dịch khoảng ±2 bước quanh đổi giờ, trong khi các cặp đối chứng ≤ 0,17 bước.

  [RP1/01_PROTOCOL.md]
- **Hỏi vặn:** "Có sửa quy tắc sau khi chạy không?" → Có (D3). Quy tắc bản 1 cho kết luận "giờ địa phương" dựa trên 1 ngày-công tơ; bản 2 được báo cáo kèm cả hai kết luận.

**Q14. Ngày 19/01/2014 xử lý thế nào?**
- **Ngắn:** Che 48 khe đó ở mọi chuỗi, không loại các hộ bị ảnh hưởng.
- **Mở rộng:** Nhờ mặt nạ chung, tập hộ tăng từ 3.931 (F0) lên 4.367 (F1). Phân cấp vẫn cộng khớp. EVAL còn 118 ngày được chấm.
- **Hỏi vặn:** "Sao không điền giá trị?" → Điền 11–12% số hộ trong cả một ngày là bịa dữ liệu ở quy mô lớn. Che thì trung thực hơn.

**Q15. ACORN là gì và gom thế nào?**
- **Ngắn:** Phân loại kinh tế – xã hội khu dân cư; gom thành Affluent (A–E), Comfortable (F–J), Adversity (K–Q), và Other-U (U, `ACORN-`, trống).
- **Mở rộng:** Trong tập cố định: 1.683 / 1.217 / 1.431 / 36 hộ. Other-U gồm 35 `ACORN-U` và 1 `ACORN-`.
- **Hỏi vặn:** "Other-U ở ToU chỉ 5 hộ có vi phạm riêng tư không?" → Không. Ngưỡng là k ≥ 5, đúng bằng 5.

**Q16. Std và ToU khác nhau thế nào?**
- **Ngắn:** Std là giá cố định; ToU là hộ tham gia thử nghiệm giá động năm 2013, có ba mức High/Low/Normal.
- **Mở rộng:** Tập cố định có Std 3.478 hộ và ToU 889 hộ. Tệp Tariffs.xlsx có 17.520 nửa giờ (Normal 15.072, Low 1.660, High 788) nhưng chỉ được khảo sát, không dùng làm đặc trưng.
- **Hỏi vặn:** "Sao không dùng giá động?" → Chưa có bảng giá sạch, và EVAL chỉ có giá động ở tháng 11–12/2013 (D11(e)). Đây là hướng phát triển.

## Nhóm 3. Tiền xử lý, Silver/Gold, Parquet

**Q17. Tầng Silver là gì?**
- **Ngắn:** Bản dữ liệu đã làm sạch, ghi dạng Parquet, phân vùng theo tháng và nhóm công tơ: mỗi khóa (công tơ, thời điểm) một dòng.
- **Mở rộng:** 167.811.461 dòng, 513 tệp, khoảng 0,53 GB [R/01_source_20261104/data_files.json].
- **Hỏi vặn:** "Có Bronze/Gold không?" → Bronze là CSV gốc. "Gold" ở V1 là bảng đặc trưng cửa sổ 336 bước; ở V2 là lưới phân cấp `series_all_levels` cùng bảng đặc trưng.

**Q18. Vì sao Parquet nhanh hơn CSV?**
- **Ngắn:** Lưu theo cột, có nén, có thống kê min/max để bỏ qua khối không cần đọc, có phân vùng thư mục.
- **Mở rộng:** Quét khoảng 10 triệu dòng mất 14,40 s với CSV và 1,51 s với Parquet. Dung lượng 493 MB so với 46,6 MB [R/06_systems_20261104].
- **Hỏi vặn:** "Lọc theo tháng có nhanh hơn không?" → Ở phép đo này thì không: 0,40 s và 0,43 s, vì tập lọc chỉ có 392 dòng. Lợi thế lớn nằm ở các phép quét rộng.

**Q19. Phương trình bảo toàn dòng là gì?**
- **Ngắn:** 167.932.474 = 5.560 (loại) + 115.453 (trùng gộp) + 167.811.461 (Silver).
- **Mở rộng:** Mỗi lần chạy ETL ở NB25b đều phải khớp đúng sổ dòng này; cả 6 lần đều khớp [RP1/00_INDEX.md, NB25b].
- **Hỏi vặn:** "Dòng trùng gộp thế nào?" → Gộp theo khóa (công tơ, thời điểm). Nếu mọi bản trùng cùng giá trị thì giữ một dòng và ghi `raw_multiplicity`; nếu khác giá trị thì cách ly (ở đây có 0 trường hợp).

**Q20. Vì sao đọc CSV với schema toàn chuỗi?**
- **Ngắn:** Để Spark không tự đoán kiểu và âm thầm biến giá trị lỗi thành null mà không ghi lại lý do.
- **Mở rộng:** Sau khi đọc mới `try_cast` và gán `row_reason`. Mọi dòng đều được phân loại, nên đối soát được [hàm `source_frame`].
- **Hỏi vặn:** "FAILFAST nghĩa là gì?" → Gặp dòng hỏng cấu trúc (sai số cột) thì dừng hẳn, thay vì bỏ qua lặng lẽ.

**Q21. Tập hộ cố định chọn thế nào?**
- **Ngắn:** Hộ có độ phủ ≥ 95% và không có đoạn thiếu dài hơn 2 khe trong cửa sổ 09/2013–02/2014, sau khi che ngày sự cố.
- **Mở rộng:** F0 cho 3.931 hộ; F1 cho 4.367 hộ. Chỉ 0,0099% số khe được điền tiến.
- **Hỏi vặn:** "4.367 dưới mục tiêu 4.500 thì sao?" → Thang dự phòng đã đến bậc cuối (F2 cũng ra 4.367), nên khoản thiếu được khai báo là độ lệch D1, không sửa quy tắc.

**Q22. Thiên lệch sống sót là gì?**
- **Ngắn:** Chỉ giữ các hộ có dữ liệu tốt, nên kết quả có thể đẹp hơn thực tế với các hộ dữ liệu kém.
- **Mở rộng:** 568 hộ đạt quy tắc trên SEL nhưng bị loại vì EVAL. NB36 chấm lại 824 hộ bị loại: 97,7% hộ GBM vẫn tốt hơn SN48, nhưng khoảng tin cậy của chênh lệch trung bình chứa 0.
- **Hỏi vặn:** "Vậy kết luận H2 còn đúng không?" → Đúng cho các hộ có dữ liệu gần đầy đủ. Trên hộ dữ liệu kém, chưa xác nhận theo tiêu chí đã chốt.

**Q23. Điền tiến tối đa 2 khe nghĩa là gì?**
- **Ngắn:** Nếu thiếu 1–2 nửa giờ liên tiếp thì lấy giá trị đo ngay trước; thiếu dài hơn thì để trống.
- **Mở rộng:** Cài bằng `last(y_obs, ignorenulls)` trên cửa sổ 2 dòng trước; sau đó áp mặt nạ. Chỉ 0,0099% số khe bị điền.
- **Hỏi vặn:** "Sao không nội suy?" → Nội suy dùng giá trị **sau** khe thiếu, tức thông tin tương lai, gây rò rỉ.

**Q24. Cửa sổ 336 bước của V1 là gì?**
- **Ngắn:** 7 ngày × 48 nửa giờ số đo liền trước khe cần dự báo.
- **Mở rộng:** Chỉ khe có đủ 336 khe liền trước mới hợp lệ: 158.779.533 trên 167.811.461 dòng Silver (94,6%) [R/04_features_20261105/summary.json].
- **Hỏi vặn:** "Sao không điền khe đứt?" → Chính sách là không điền, để mô hình không học từ dữ liệu bịa.

## Nhóm 4. Dữ liệu lớn và Spark

**Q25. Vì sao cần Spark?**
- **Ngắn:** Các bảng trung gian từ 127 đến 168 triệu dòng; dựng lưới, ROLLUP, hàm cửa sổ và huấn luyện cần chạy song song, ngoài bộ nhớ.
- **Mở rộng:** Lưới L4 có 127.236.912 dòng; bảng đặc trưng có 130.150.512 dòng; dữ liệu huấn luyện GBM_L4 có 86.088.135 dòng.
- **Hỏi vặn:** "pandas có làm được không?" → Ở J2 (fit 100 chuỗi), Spark `local[1]` chỉ chậm hơn pandas 2,7%, nên overhead nhỏ. Nhưng pandas không xử lý được bảng 130 triệu dòng × 23 cột trong RAM một cách thoải mái, và không có đường lên cụm.

**Q26. ROLLUP làm gì?**
- **Ngắn:** Một phép `GROUP BY ROLLUP(tariff, acorn_grp, feeder_id)` sinh cùng lúc mọi cấp tổng hợp.
- **Mở rộng:** `GROUPING_ID()` cho biết cấp. Vì mọi cấp tính trong một phép trên cùng lưới, lệch cộng khớp lớn nhất là 1,36·10⁻¹² kWh.
- **Hỏi vặn:** "Sao không cộng từng cấp riêng?" → Phải quét dữ liệu nhiều lần, và dễ lệch nếu bộ lọc giữa các cấp khác nhau.

**Q27. applyInPandas là gì, dùng ở đâu?**
- **Ngắn:** Spark nhóm dữ liệu theo khóa, rồi gọi một hàm pandas cho từng nhóm; các nhóm chạy song song.
- **Mở rộng:**
  - NB20: mỗi nhóm là một chuỗi, fit AutoETS.
  - NB23: mỗi nhóm là một khối origin, chạy MinT.
  - NB24: mỗi nhóm là một ngày, nhân ma trận thành viên thưa.
- **Hỏi vặn:** "Nhược điểm?" → Toàn bộ dữ liệu một nhóm phải vừa RAM của một worker, và có chi phí chuyển đổi Arrow.

**Q28. mapInPandas khác gì?**
- **Ngắn:** Mỗi phân vùng dữ liệu được đưa vào hàm pandas theo lô, không cần nhóm theo khóa. Dùng để chấm điểm GBM.
- **Mở rộng:** Booster được tuần tự hóa một lần; mỗi tác vụ tự dự báo phần của mình, không gom về driver (`predict_boosters` trong v2_harness.py).
- **Hỏi vặn:** "Sao không dùng `model.transform` của SparkXGB?" → Cách này dùng được cho cả mô hình SparkXGB lẫn XGBoost một máy. NB25 kiểm cho kết quả trùng tuyệt đối với kho đã lưu.

**Q29. Broadcast join là gì?**
- **Ngắn:** Gửi bảng nhỏ tới mọi worker để nối với bảng lớn mà không phải xáo trộn (shuffle) bảng lớn.
- **Mở rộng:** Dùng khi gắn thuộc tính hộ (4.367 dòng) vào lưới 127 triệu dòng, và khi gắn đặc trưng tĩnh hay bảng thời tiết theo `ds`.
- **Hỏi vặn:** "Khi nào không broadcast được?" → Khi bảng nhỏ không vừa bộ nhớ worker. Dự án đặt ngưỡng 64 MB.

**Q30. Phân vùng (partition) quan trọng thế nào?**
- **Ngắn:** Phân vùng quyết định mức song song và lượng dữ liệu phải đọc.
- **Mở rộng:**
  - Silver phân vùng `year_month × meter_bucket`.
  - Kho dự báo phân vùng `horizon_type/model/origin_month`, không bao giờ theo `unique_id`, vì như thế quá nhiều tệp nhỏ.
  - Quét số phân vùng J6: 8 phân vùng cho 56,07 s, 32 cho 60,16 s.
- **Hỏi vặn:** "Nhiều tệp nhỏ có hại không?" → NB06: 32 tệp và 2 tệp quét gần như nhau (1,44 s và 1,47 s) ở cỡ 10 triệu dòng. Ở cỡ lớn hơn, chi phí liệt kê tệp tăng.

**Q31. Chạy `local` thì sao gọi là dữ liệu lớn?**
- **Ngắn:** Vì dữ liệu và thuật toán đều ở quy mô lớn và chạy bằng mô hình lập trình phân tán. `local[k]` chỉ là cách triển khai trên một máy với k luồng.
- **Mở rộng:** Cùng mã job chạy được trên YARN hoặc Dataproc mà không sửa: NB25b có tệp job tự chứa, NB30 có mã Dataproc. Đơn vị xử lý là 168 triệu dòng và 130 triệu dòng đặc trưng.
- **Hỏi vặn:** "Có chứng minh mở rộng trên cụm không?" → Chưa. NB30 không chạy vì ngân sách (A3), và đây là giới hạn đã nêu.

**Q32. Nếu có cụm thật thì điều gì xảy ra?**
- **Ngắn:** Các bước song song tốt (ETL, đặc trưng, fit local) sẽ tăng tốc theo số nút. Bước điều hòa và lắp ráp trên driver sẽ là nút cổ chai.
- **Mở rộng:** Karp–Flatt của J6 khoảng 0,36. Theo Amdahl, trần tăng tốc khoảng 1/0,36 ≈ 2,8 lần nếu không phân tán thêm bước này.
- **Hỏi vặn:** "Có kế hoạch không?" → P2 đã viết sẵn: 2/4/8 worker `n2-standard-4`, J1-ETL và J6, kèm tiêu chí đăng ký trước.

**Q33. Structured Streaming dùng thế nào?**
- **Ngắn:** Phát lại số đo theo ngày, mỗi ngày một tệp; mỗi batch so số đo với dự báo, cập nhật sai số trượt và đếm số lần vượt P90.
- **Mở rộng:** 7 ngày, 700 cặp chuỗi × ngày; dừng sau 4 ngày rồi chạy tiếp trên checkpoint. Kết quả: 0 dòng trùng, khớp xử lý lô tới 8,4·10⁻¹⁶.
- **Hỏi vặn:** "Có phải thời gian thực không?" → Không. Đây là mô phỏng trên dữ liệu lịch sử. Nó giả định số đo hôm trước đã có đủ lúc phát hành.

## Nhóm 5. Chia tập và chống rò rỉ

**Q34. Vì sao chia theo thời gian?**
- **Ngắn:** Vì dự báo luôn dùng quá khứ đoán tương lai. Chia ngẫu nhiên thì mô hình thấy dữ liệu xung quanh khe cần đoán, làm sai số thấp giả tạo.
- **Mở rộng:** V1 có 3 fold và lượt cuối (NB03). V2 có thang đo 03–08/2013, SEL 09–10/2013, EVAL 11/2013–02/2014.
- **Hỏi vặn:** "Vì sao có nhiều fold ở V1?" → Để chọn cấu hình theo trung bình 3 mùa, không theo một mùa may mắn.

**Q35. SEL và EVAL khác nhau thế nào?**
- **Ngắn:** SEL dùng để chọn mô hình, phương pháp điều hòa và khoảng dự báo. EVAL chỉ dùng để đối chiếu và kiểm định.
- **Mở rộng:** SEL có 61 origin (01/09–31/10/2013); EVAL có 119 origin (01/11/2013–27/02/2014), trong đó 118 được chấm.
- **Hỏi vặn:** "Nếu chọn trên EVAL thì sao?" → Kết quả lạc quan giả tạo, vì mô hình được chọn đúng trên tập dùng để báo cáo.

**Q36. Rò rỉ thông tin đã chặn bằng cách nào?**
- **Ngắn:** Năm cơ chế:
  1. đặc trưng chỉ dùng `ts_end ≤ origin`;
  2. thang đo nằm trước SEL và EVAL;
  3. mỗi mô hình fit hai lần (đến 31/08 cho SEL, đến 31/10 cho EVAL);
  4. phần dư MinT chỉ lấy 28 ngày trước;
  5. hàm chỉ số từ chối EVAL khi chưa có thẻ.
- **Mở rộng:** Có phép thử tương đương: đặc trưng Spark phải bằng bản pandas chỉ nhận dữ liệu ≤ origin (`FEATURES_MATCH_REFERENCE`).
- **Hỏi vặn:** "Thời tiết thì sao?" → Thí nghiệm NB35 có biến thể A2 dùng thời tiết quan trắc, được dán nhãn "oracle". Biến thể này không khả thi khi vận hành, chỉ là cận trên.

**Q37. Vì sao fit mô hình hai lần?**
- **Ngắn:** Để dự báo SEL chỉ dùng dữ liệu đến trước SEL, và dự báo EVAL dùng dữ liệu đến trước EVAL, giống vận hành thật.
- **Mở rộng:** `selection_train_end` = 2013-09-01 00:00; `evaluation_train_end` = 2013-11-01 00:00 [CONFIG NB21].
- **Hỏi vặn:** "Sao không fit lại mỗi ngày?" → Chi phí lớn. Đây là phương án thứ cấp "monthly refit" trong giao thức, chưa làm.

**Q38. V1 có rò rỉ không?**
- **Ngắn:** Mô hình thành phần không rò rỉ. Nhưng bộ phối hợp dùng tháng 9/2013 để hiệu chỉnh, trong khi tháng này cũng đã dùng để dừng sớm mô hình thành phần.
- **Mở rộng:** `pre_test_freeze.json` ghi "September was also used to stop base model fits". NB16b được viết để sửa điểm này, nhưng kết quả không có trong repo.
- **Hỏi vặn:** "Vậy 0,66% có đáng tin không?" → Cần đọc thận trọng. 72% lợi ích đến từ trung bình đều, vốn không cần hiệu chỉnh nên không bị ảnh hưởng.

**Q39. Vì sao thang đo tính trên mùa hè?**
- **Ngắn:** Để mẫu số MASE48 nằm hoàn toàn trước SEL và EVAL, không dùng thông tin của cửa sổ đánh giá.
- **Mở rộng:** Hệ quả là trên mùa đông, chính SN48 có MASE48 khoảng 1,24–1,28. Vì vậy so sánh luôn giữa các mô hình trên cùng cửa sổ.
- **Hỏi vặn:** "Có làm méo so sánh không?" → Không. Mọi mô hình chia cho cùng s48 của cùng chuỗi, nên thứ hạng không đổi.

**Q40. "Khóa test" trong mã là gì?**
- **Ngắn:** Hàm `assert_test_lock` từ chối tính chỉ số trên origin ≥ 01/11/2013 nếu thẻ giao thức không trỏ tới commit có thật.
- **Mở rộng:** Ở NB29b có thêm khóa `sel2_frozen.json` (có sha256), ghi lúc 05:18:29Z ngày 14/11, trước lần chấm EVAL₂ đầu tiên.
- **Hỏi vặn:** "Nếu người làm sửa mã để bỏ khóa?" → Git ghi lại mọi thay đổi, và hash commit của mã chạy được ghi trong `summary.json` của từng run.

**Q41. Ngày lễ lấy từ đâu?**
- **Ngắn:** Gói `holidays` (England). Tệp ngày lễ đi kèm dữ liệu bị đọc sai định dạng ở lần đầu (D4).
- **Mở rộng:** Danh sách 12 ngày được cố định trong mã (`ENGLAND_BANK_HOLIDAYS`) và đối chiếu với gói. Sửa đổi A1 làm tương tự cho fold 2012–13.
- **Hỏi vặn:** "Ngày lễ có rò rỉ không?" → Không. Ngày lễ biết trước, là thông tin hợp lệ tại thời điểm phát hành.

**Q42. Tại sao không dùng giá trị 30 phút trước cho bài toán ngày hôm sau?**
- **Ngắn:** Lúc phát hành (00:00 ngày D) chưa có số đo của ngày D. Khe gần nhất đã biết là 00:00 ngày D, tức trước khe xa nhất tới 24 giờ.
- **Mở rộng:** Vì vậy baseline phù hợp là SN48 (cùng khe hôm qua), không phải Persistence. Ở intraday, Persistence mới là baseline mạnh.
- **Hỏi vặn:** "V1 thì sao?" → V1 là dự báo một bước 30 phút, nên Persistence là baseline tốt nhất (MAE 0,0851 so với 0,1220 của SN48).

## Nhóm 6. Mô hình V1: LSTM, attention, LightGBM, bộ phối hợp

**Q43. LSTM của V1 cấu trúc thế nào?**
- **Ngắn:** LSTM 1 lớp, 64 đơn vị ẩn, đọc 48 khe gần nhất. Trạng thái ẩn cuối nối với 6 biến lịch rồi qua 70 → 32 → 1. Tổng 19.457 tham số.
- **Mở rộng:** Mạng dự báo **phần dư** so với số đọc cuối, học bằng MAE trên kWh với Adam (lr 0,001), dừng sớm patience 6 [your_model_plan.json; R/08_development_20261106].
- **Hỏi vặn:** "Sao chỉ đọc 48 khe mà không đọc 336?" → Theo thiết kế đã chốt. Thông tin tuần trước đã có trong LightGBM (336 lịch sử thô), và bộ phối hợp kết hợp hai nguồn này.

**Q44. Vì sao dự báo phần dư?**
- **Ngắn:** Để mạng chỉ học "thay đổi bao nhiêu" so với số đọc cuối, không phải học lại mức tải.
- **Mở rộng:** Persistence (số đọc cuối) đã là baseline mạnh ở tầm 30 phút: MAE 0,08510 trung bình 3 fold [R/07_baselines_20261106/equal_fold_summary.csv]. Đặt nó làm điểm xuất phát giúp mạng không bắt đầu từ một dự báo tệ.
- **Hỏi vặn:** "Kết quả có tốt hơn Persistence không?" → Có. Trên TEST, LSTM có MAE 0,075711, Persistence 0,091293, tức giảm 17,1%.

**Q45. Attention có giúp không?**
- **Ngắn:** Không đáng kể. Trên TEST, MAE 0,075689 so với 0,075711 của LSTM gốc, tức −0,03%.
- **Mở rộng:**
  - Cổng attention khởi tạo bằng 0, nên lúc đầu mô hình y hệt LSTM gốc.
  - Trên validation tháng 10, MAE gần như bằng (0,0665357 so với 0,0665308) [R/09_v2_hybrid_20261107/validation_metrics.csv].
- **Hỏi vặn:** "Vậy giữ lại làm gì?" → Nó được dùng làm thành phần thứ ba của bộ phối hợp. Việc nó không tốt hơn được báo đúng như vậy.

**Q46. LightGBM của V1 cấu hình thế nào?**
- **Ngắn:** 354 đầu vào (336 lịch sử thô + 18 đặc trưng), mất mát L1, `learning_rate` 0,05, 127 lá, tối đa 2.000 vòng, patience 100.
- **Mở rộng:**
  - Bản 31 lá chạm trần 2.000 vòng ở cả 3 fold, tức chưa hội tụ.
  - Bản 127 lá dừng tự nhiên ở 897 / 936 / 1.288 vòng [R/08_development_20261106/fit_resources.csv].
  - MAE trung bình 3 fold 0,069426, gần như bằng LSTM (0,069425).
- **Hỏi vặn:** "Có nới số vòng sau khi thấy 31 lá chạm trần không?" → Không. Ngân sách không được nới sau khi thấy kết quả.

**Q47. Bộ phối hợp thích nghi hoạt động thế nào?**
- **Ngắn:** Một mạng nhỏ 12 → 16 → 4 nhận 3 dự báo cùng 9 biến bối cảnh, xuất 3 trọng số softmax và một số hạng hiệu chỉnh có biên.
- **Mở rộng:**
  - Tổng 276 tham số.
  - Lớp ra khởi tạo bằng 0, nên lúc đầu đúng bằng trung bình đều.
  - Biên hiệu chỉnh = min(0,005 + 0,25 × mean48; 0,25) kWh.
  - Hiệu chỉnh trên 01–21/09/2013, dừng sớm trên 22–30/09; epoch tốt nhất 7 [hybrid_forecast.py; R/10_final_test_20261107/pre_test_freeze.json].
- **Hỏi vặn:** "Vì sao không dùng trọng số cố định?" → Trọng số cố định không đổi theo tải. Dữ liệu cho thấy LightGBM tốt hơn ở tải cao, LSTM tốt hơn ở tải thấp [test_errors_by_observed_load.csv].

**Q48. Bộ phối hợp tốt hơn bao nhiêu?**
- **Ngắn:** So với LSTM gốc, MAE giảm 2,32%, khoảng tin cậy [2,18%; 2,45%]. So với trung bình đều chỉ giảm 0,66%, khoảng tin cậy [0,57%; 0,73%].
- **Mở rộng:** Bộ phối hợp tốt hơn LSTM ở 4.850/5.193 công tơ. 72% mức giảm (so với LSTM) đến từ việc lấy trung bình đều, chỉ 28% từ tầng thích nghi [R/10_final_test_20261107/test_comparison.csv; paired_meter_MAE_intervals.csv].
- **Hỏi vặn:** "Vậy tầng thích nghi có đáng không?" → Đóng góp nhỏ. Trên validation nó chỉ giảm 0,75%, dưới ngưỡng 1% đã chốt, nên repo ghi `eligible_to_freeze_as_candidate: false`. Nhóm vẫn chấm nó trên TEST và phải nói rõ điều này.

**Q49. NB10 chấm TEST bằng mô hình nào? Có fit lại không?**
- **Ngắn:** Bằng mô hình fit theo fold **autumn**: TRAIN đến hết 31/08/2013, dừng sớm trên tháng 9, chọn trên tháng 10. **Không** fit lại theo lượt cuối.
- **Mở rộng:**
  - `pre_test_freeze.json` ghi `actual_base_train` và `gate_calibration`.
  - `your_model_plan.json` ghi rõ "declared change … do not claim that refit was performed".
  - Mỗi mô hình học 5.000.000 cửa sổ mẫu.
- **Hỏi vặn:** "Có ảnh hưởng gì?" → Mô hình không thấy tháng 9–10/2013, tức hai tháng ngay trước TEST. [SUY LUẬN] Sai số TEST có thể hơi bi quan so với bản fit lại; điều này không làm lợi cho mô hình.

**Q50. Vì sao V1 học trên 5 triệu cửa sổ chứ không phải toàn bộ?**
- **Ngắn:** Vì giới hạn RAM, đĩa và quota GPU của Kaggle. Cache 1 triệu cửa sổ đã chiếm khoảng 1,5 GB.
- **Mở rộng:**
  - `training_budget.json`: 1.512.000.640 byte cho 1 triệu cửa sổ; TRAIN + STOP khoảng 9,07 GB.
  - Mô hình học trên mẫu nhưng được **chấm trên toàn bộ** 27.697.598 cửa sổ TEST.
- **Hỏi vặn:** "Mẫu có làm mô hình yếu đi không?" → Chưa đo ở V1. Ở V2, NB21 và NB31 cho thấy 10% dòng là đủ cho GBM, nhưng đó là mô hình khác.

**Q51. Chi phí huấn luyện V1?**
- **Ngắn:** Khoảng 13 giờ cho 18 lần fit ở NB08: LSTM 179,2 phút, LightGBM 482,0 phút, MLP 119,1 phút.
- **Mở rộng:** NB04 (dựng đặc trưng) mất 210,1 phút; lượt trước đó hết đĩa sau 6.270 s. NB10 chấm TEST mất 54,7 phút trên GPU [R/04*, R/08*, R/10*/summary.json].
- **Hỏi vặn:** "So với V2?" → GBM_L4 ở V2 train 100% dòng (86 triệu) mất 3.321 s trên `local[4]` CPU [NB21_data_fraction_curve.csv].

## Nhóm 7. GBM toàn cục: đặc trưng, hàm mất mát, trọng số, tỷ lệ dữ liệu

**Q52. "Mô hình toàn cục" là gì?**
- **Ngắn:** Một mô hình duy nhất học trên dữ liệu của mọi chuỗi cùng lúc, thay vì mỗi chuỗi một mô hình riêng.
- **Mở rộng:**
  - GBM_L4 học 86.088.135 dòng của 4.367 hộ. GBM_agg học trên 100 chuỗi tổng hợp.
  - Chi phí dự báo toàn hệ thống khoảng 1 core-giây cho 1.000 dự báo (J6), so với 15,96 của AutoETS [NB20_cost_core_seconds.csv].
- **Hỏi vặn:** "Chuỗi khác nhau như thế thì một mô hình có học được không?" → Có, nhờ chuẩn hóa chia ν và các đặc trưng tĩnh (`level`, `log_n_households`, `mean_rel`…) cho mô hình biết đang dự báo chuỗi nào.

**Q53. 23 đặc trưng gồm những gì?**
- **Ngắn:** 7 lag cùng khe (1–7 ngày trước), 5 thống kê (`sw_mean`, `sw_std`, `d1_mean`, `d1_max`, `d7_mean`), 5 lịch, bước h, và 5 đặc trưng tĩnh của chuỗi.
- **Mở rộng:**
  - Lịch: `slot_local`, `dow_local`, `is_weekend`, `is_holiday`, `is_xmas`.
  - Tĩnh: `level`, `log_n_households`, `tariff_code`, `acorn_code`, `mean_rel`.
  - Nguồn: `GBM_FEATURES` trong v2_harness.py.
- **Hỏi vặn:** "Sao không có thời tiết?" → Bản chính chỉ dùng lịch sử tải. NB35 thử thêm thời tiết và không cải thiện có ý nghĩa.

**Q54. `mean_rel` là gì?**
- **Ngắn:** `mean_rel` = ν / s48: tải trung bình chia cho MAE của SN48, cả hai tính trên cửa sổ thang đo 03–08/2013.
- **Mở rộng:**
  - Nó đo độ đều đặn của chuỗi: hộ trung vị khoảng 1,69, chuỗi Total khoảng 18,6.
  - Cùng giá trị này cũng là trọng số huấn luyện [hàm `series_static`, v2_harness.py; dim_series.parquet].
- **Hỏi vặn:** "Có rò rỉ không?" → Không. Cửa sổ 03–08/2013 nằm trước cả SEL và EVAL.

**Q55. Vì sao chia mọi giá trị tải cho ν?**
- **Ngắn:** Để mọi chuỗi cùng một thang (quanh 1). Nhờ vậy hộ 0,19 kWh và tổng 829 kWh học chung được một mô hình.
- **Mở rộng:** Phương án chia cho s48 bị loại ở bước chạy thử, vì các chuỗi tổng hợp nằm xa các hộ trong không gian đặc trưng [D11(a)]. Dự báo trả về là ŷ = max(0, p) × ν.
- **Hỏi vặn:** "s48 = 0 thì sao?" → Có chặn: `scale = max(ν, 0,001)`. Hai hộ có s48 = 0 không vào trung bình MASE48 (D7).

**Q56. Trọng số ν/s48 có tác dụng gì?**
- **Ngắn:** Làm cho mất mát huấn luyện **bằng đúng** tử số MASE48: w·|y/ν − ŷ/ν| = |y − ŷ|/s48.
- **Mở rộng:** Mô hình tối ưu trực tiếp độ đo dùng để chấm, và mỗi chuỗi được đối xử theo thang của chính nó. Ví dụ, sai 0,05 kWh ở hộ trung vị có "giá" bằng sai 23,6 kWh ở chuỗi Total.
- **Hỏi vặn:** "Không có trọng số thì sao?" → `GBM_L4_mean` (bình phương, không trọng số) bị vài hộ ν nhỏ chi phối: tổng lệch −18,1% ở L0. Mô hình này bị loại theo D12(b).

**Q57. Vì sao có cả bản trung vị và bản kỳ vọng?**
- **Ngắn:** Mất mát tuyệt đối cho trung vị, rất hợp để chấm MASE48 từng hộ. Mất mát bình phương cho kỳ vọng, và chỉ kỳ vọng mới cộng lên đúng.
- **Mở rộng:**
  - Cộng trung vị các hộ: tổng thấp hơn thực 15,62%.
  - Cộng kỳ vọng (`GBM_L4_kwh`): lệch chỉ 0,21% [RP1/03_NUMBERS.json → bias.*].
  - Lý do: E(Σ y) = Σ E(y); trung vị không có tính chất này, và tải hộ lệch phải.
- **Hỏi vặn:** "Sao không dùng bản kỳ vọng cho cả cấp hộ?" → Ở cấp hộ, MASE48 (độ đo theo trị tuyệt đối) ưu tiên trung vị: GBM_L4 được chọn ở 97,16% số hộ theo quy tắc SEL.

**Q58. GBM_L4 dùng bao nhiêu dữ liệu? 10% có đủ không?**
- **Ngắn:** GBM_L4 dùng 100% (86 triệu dòng); GBM_L4_kwh dùng 30%. Trên SEL, mức 10% cho MASE48 0,757370, còn nhỉnh hơn mức 100% (0,758199), và nhanh hơn khoảng 9,6 lần.
- **Mở rộng:**
  - NB21 thử 10/30/100% và lấy mức lớn nhất chạy được.
  - NB31 lặp lại với 3 seed: chênh lệch 10% − 100% từ −0,0010 đến −0,0002, đều ≤ 0,005 [RP2/tables/NB31_hdc_test.csv].
- **Hỏi vặn:** "Vậy dùng 100% làm gì?" → Giao thức chốt trước "dùng mức lớn nhất chạy được". Đường cong phẳng là phát hiện sau đó và không được dùng để sửa lựa chọn.

**Q59. Siêu tham số có được tinh chỉnh không?**
- **Ngắn:** Không. Bộ D11b được cố định trước: 300 cây, độ sâu 8, lr 0,1, `min_child_weight` 100, `subsample` và `colsample` 0,8, `max_bin` 256.
- **Mở rộng:** Cố định để khác biệt giữa các cấp phản ánh dữ liệu chứ không phản ánh tinh chỉnh, và để tránh chọn theo EVAL [RP1/02_SETUP.md, mục 2].
- **Hỏi vặn:** "Tinh chỉnh có tốt hơn không?" → Có thể. Đó là hướng mở; kết quả hiện tại có thể coi là mức tối thiểu GBM đạt được.

**Q60. Dự báo 48 bước làm thế nào?**
- **Ngắn:** Dự báo trực tiếp: h là một đặc trưng, một mô hình cho mọi bước, không đệ quy.
- **Mở rộng:** Mọi đặc trưng (lag cùng khe 1–7 ngày, thống kê ngày D−1) đã biết lúc 00:00 ngày D, nên không cần dự báo trung gian và sai số không tích lũy.
- **Hỏi vặn:** "h có ích gì nếu các lag đều là cùng khe?" → h cho mô hình biết khoảng cách tới số đo mới nhất. Với các khe đầu ngày, số đo cuối ngày D−1 gần hơn nhiều.

**Q61. SparkXGBRegressor phân tán huấn luyện thế nào?**
- **Ngắn:** Barrier mode khởi động 4 worker cùng lúc. Mỗi worker tính histogram gradient trên phần dữ liệu của mình, rồi allreduce để cùng chọn một điểm chia.
- **Mở rộng:**
  - Kết quả là một mô hình duy nhất, tương đương học trên toàn bộ dữ liệu.
  - Mọi lượt fit NB21 chạy bằng `spark_xgb_nw4` [V2_21_GBM_20261111T075233Z/summary.json → train_paths].
  - Dự phòng: XGBoost một máy đọc Parquet theo lô (D11(h)).
- **Hỏi vặn:** "Có tất định không?" → Không tuyệt đối. NB31 lệch 1,8·10⁻⁴ so với NB21 cùng seed; NB35 lệch 1,1·10⁻² ở L0 trên SEL.

**Q62. GBM_ID, GBM_ID_kwh, GBM_ID_agg dùng để làm gì?**
- **Ngắn:** Là họ dự báo intraday (h = 1…4, tức 30 phút–2 giờ). Chúng tham gia chọn mô hình intraday nhưng **không** thuộc hệ thống ngày hôm sau D18 và không được phục vụ.
- **Mở rộng:**
  - GBM_ID được chọn ở 98,0% hộ; GBM_ID_agg ở L0; GBM_ID_kwh_BU ở 98,9% lộ [NB23_selection_share_by_level.csv].
  - So với V1 ở NB22 (h = 1, L4): gate V1 tốt hơn ở 4.065 hộ, kém ở 10 hộ; MASE48 0,6869 so với 0,7436 [NB22_l4_h1_sign_tests.csv; NB22_h1_mase48_by_level.csv].
- **Hỏi vặn:** "So sánh đó công bằng chứ?" → Không cùng tập khóa (`GBM_ID_H1_IN_STORE21B` SKIP), nên chỉ là bằng chứng mô tả. Dù vậy chiều kết quả rất rõ: V1 thắng.

## Nhóm 8. Phân cấp và điều hòa MinT

**Q63. Phân cấp gồm những gì?**
- **Ngắn:** 5 cấp, 4.467 chuỗi: Tổng (1), Biểu giá (2), Biểu giá × ACORN (8), Lộ giả lập (89), Hộ (4.367).
- **Mở rộng:** Ma trận S có 4.467 × 4.367 phần tử; 100 hàng đầu là phần tổng hợp C [RP1/02_SETUP.md, mục 1].
- **Hỏi vặn:** "Sao phải cộng khớp?" → Người vận hành nhìn số tổng và số lộ cùng lúc. Nếu tổng các lộ khác số tổng, họ không biết tin số nào.

**Q64. "Cộng khớp" (coherent) nghĩa là gì?**
- **Ngắn:** Dự báo cha bằng đúng tổng dự báo các con, ở mọi khe.
- **Mở rộng:** D14g lệch 15,1% vì cấp hộ dùng dự báo trung vị. Sản phẩm A của D18 cộng khớp tới sai số làm tròn [recon.d14g.incoherence].
- **Hỏi vặn:** "Khoảng dự báo có cộng khớp không?" → Không. Đây là giới hạn đã nêu và là hướng phát triển.

**Q65. MinT là gì? Giải thích không dùng công thức.**
- **Ngắn:** MinT sửa mọi dự báo cùng lúc sao cho cộng khớp. Phần sửa dồn nhiều hơn vào các chuỗi có dự báo kém tin cậy, để tổng phương sai sai số nhỏ nhất.
- **Mở rộng:** Công thức (1.2): ỹ = S(S′W⁻¹S)⁻¹S′W⁻¹ŷ. W là độ bất định của từng chuỗi; bốn biến thể khác nhau ở cách ước lượng W (ols, wls, wlsvar, shrink).
- **Hỏi vặn:** "Tại sao lại làm tốt hơn?" → Nó gom thông tin của mọi cấp. Ví dụ, dự báo tổng mượt và chính xác sẽ "kéo" các lộ về đúng mức chung.

**Q66. Bốn biến thể MinT khác nhau thế nào?**
- **Ngắn:** OLS coi mọi chuỗi như nhau; wls theo số hộ; wlsvar theo phương sai phần dư; shrink dùng hiệp phương sai phần dư co về đường chéo.
- **Mở rộng:** Trên EVAL ở L0, từ gốc 0,7636: OLS 0,7455, wls 0,7049, shrink **0,7042** [NB23_dayahead_mase48_eval.csv].
- **Hỏi vặn:** "Giao thức H3 dùng biến thể nào?" → MinT-wls, chốt trước. Hệ thống D18 dùng MinT-shrink vì nó tốt nhất trên SEL.

**Q67. Hệ số co λ = 0,472 nghĩa là gì?**
- **Ngắn:** Ma trận hiệp phương sai dùng khoảng 53% ước lượng đầy đủ và 47% phần đường chéo.
- **Mở rộng:** Chỉ có 28 ngày × 48 khe phần dư cho hàng nghìn chuỗi, nên ma trận đầy đủ rất nhiễu. Phương pháp Schäfer–Strimmer chọn λ từ dữ liệu [RP1/03_NUMBERS.json → recon.shrink.lambda, trung vị].
- **Hỏi vặn:** "λ = 1 thì sao?" → Thành wlsvar, bỏ qua mọi tương quan.

**Q68. Làm sao chạy MinT mỗi ngày cho 4.467 chuỗi mà chỉ mất 19 s?**
- **Ngắn:** Dùng dạng rút gọn theo ràng buộc: chỉ phải giải hệ 100 × 100 (bằng số chuỗi tổng hợp), không nghịch đảo ma trận 4.467 × 4.467.
- **Mở rộng:** b = ŷ_b − (JWU)(U′WU)⁻¹(ŷ_a − Cŷ_b). Phần shrink chỉ cần ma trận Gram T × T. Các khối origin chạy song song bằng `applyInPandas` [hàm `mint_general`, v2_harness.py; S5 = 19,07 s].
- **Hỏi vặn:** "Nếu lên 1 triệu hộ?" → [SUY LUẬN] Hệ cần giải vẫn có cỡ bằng số chuỗi tổng hợp, nhưng phép nhân với phần cấp hộ tăng tuyến tính, và ước lượng shrink sẽ cần lấy mẫu hoặc chia khối.

**Q69. Vì sao MinT-ols làm hỏng cấp hộ?**
- **Ngắn:** Sai số dự báo ở cấp tổng bị chia ngược xuống 4.367 hộ. Với hộ tải rất nhỏ, một phần sửa nhỏ cũng là sai số tương đối lớn.
- **Mở rộng:** Nền RB_GBM ở L4: gốc 1,0079; OLS 1,8652 (+85%); wls 1,4838; shrink 1,0076 [NB23_dayahead_mase48_eval.csv].
- **Hỏi vặn:** "Vậy D18 xử lý thế nào?" → Sản phẩm B ở L4 không điều hòa: dùng trực tiếp dự báo chọn theo từng hộ, và không cộng lên.

**Q70. Có dự báo âm sau điều hòa không?**
- **Ngắn:** Có, 0,16% số dự báo sau MinT-shrink. Không chặn tại 0, để giữ cộng khớp tuyệt đối.
- **Mở rộng:** [RP1/03_NUMBERS.json → recon.shrink.neg_share] [SUY LUẬN] Phần lớn rơi vào các chuỗi có tải gần 0.
- **Hỏi vặn:** "Thực tế không thể âm, sao không chặn?" → Chặn thì tổng con khác cha. Đây là đánh đổi có chủ đích, đã ghi trong giao thức.

**Q71. Lộ giả lập được tạo thế nào?**
- **Ngắn:** Trong mỗi ô biểu giá × ACORN, xếp hộ theo hàm băm `xxhash64(LCLid, 20131101)` rồi cắt thành nhóm khoảng 50 hộ.
- **Mở rộng:** 89 lộ, cỡ trung bình 49,07, độ lệch chuẩn 5,66; lộ cuối dưới 25 hộ được gộp vào lộ trước [NB18_feeder_sizes_main_seed.csv].
- **Hỏi vặn:** "Kết quả có phụ thuộc cách chia không?" → NB34: với cỡ 25/50/100 và hai seed khác, MinT-wls vẫn cải thiện L3 ở cả 5 biến thể.

## Nhóm 9. Độ đo và kiểm định thống kê

**Q72. MASE48 là gì?**
- **Ngắn:** MAE của mô hình chia cho MAE của cách "lặp hôm qua" (s48) tính trên mùa hè 2013.
- **Mở rộng:** MASE48 < 1 nghĩa là tốt hơn SN48 trên thang mùa hè. MASE48 của một cấp là trung bình đều MASE48 các chuỗi trong cấp [hàm `level_metrics`].
- **Hỏi vặn:** "SN48 trên EVAL có MASE48 bằng 1 không?" → Không, khoảng 1,21–1,28, vì mùa đông biến động hơn mùa hè.

**Q73. Vì sao không dùng MAPE?**
- **Ngắn:** MAPE chia cho y. Tải hộ có rất nhiều khe gần 0 (1,19% bằng đúng 0), nên MAPE có thể vô hạn.
- **Mở rộng:** MASE48 chia cho một hằng số dương của chuỗi, nên ổn định. nMAE chia cho tổng tải, nên cũng ổn định.
- **Hỏi vặn:** "nMAE và MASE48 khác gì?" → nMAE gộp theo tải nên chuỗi lớn chi phối; MASE48 lấy trung bình đều nên mỗi chuỗi có tiếng nói như nhau.

**Q74. Vì sao MASE48 L4 lấy trung bình trên 4.365 hộ, không phải 4.367?**
- **Ngắn:** Hai hộ có tải 0 suốt tháng 3–8/2013 nên s48 = 0, MASE48 không xác định.
- **Mở rộng:** Hai hộ này có `mase_eligible = false`, nhưng vẫn vào nMAE và mọi chuỗi tổng hợp (D7).
- **Hỏi vặn:** "Có ảnh hưởng tới chuỗi tổng không?" → Không. Chuỗi tổng vẫn dùng đủ 4.367 hộ.

**Q75. Kiểm định Diebold–Mariano làm gì?**
- **Ngắn:** So hai dự báo trên **cùng một chuỗi** theo thời gian. H0: hai dự báo chính xác như nhau.
- **Mở rộng:** d_D = MAE ngày D của A − của B, với n ≈ 118 ngày. Phương sai HAC Newey–West độ trễ 7, hiệu chỉnh mẫu nhỏ HLN, so với phân phối t(n−1). D14g tốt hơn SN48 có ý nghĩa ở 11/11 chuỗi L0–L2.
- **Hỏi vặn:** "Vì sao độ trễ 7?" → Sai số ngày có chu kỳ tuần, nên các ngày gần nhau không độc lập.

**Q76. Sign test dùng khi nào?**
- **Ngắn:** Khi có nhiều chuỗi (L3, L4): đếm số chuỗi A thắng B, rồi kiểm định nhị thức với p = 0,5.
- **Mở rộng:** H2: 4.339/4.365 hộ. H3: 88/89 lộ. NB36: 805/824 hộ, p = 3,1·10⁻²¹⁰.
- **Hỏi vặn:** "Sao không chỉ dùng sign test?" → Nó chỉ cho biết chiều, không cho biết độ lớn. Vì vậy tiêu chí kết hợp thêm khoảng tin cậy bootstrap của chênh lệch.

**Q77. Bootstrap theo hộ và theo tuần khác nhau thế nào?**
- **Ngắn:** Theo hộ: rút lại các hộ, coi hộ độc lập. Theo tuần: rút lại các khối 7 ngày và áp chung cho mọi hộ, giữ được cú sốc chung và tự tương quan.
- **Mở rộng:** H2 theo hộ [−0,3179; −0,2958], theo tuần [−0,3146; −0,3004]. Cả hai cận trên đều < 0, nên ủng hộ.
- **Hỏi vặn:** "Cái nào đáng tin hơn?" → Theo tuần thận trọng hơn với phụ thuộc thời gian. Tiêu chí H2 đòi **cả hai**.

**Q78. Hiệu chỉnh Holm để làm gì?**
- **Ngắn:** Khi làm nhiều kiểm định, xác suất có ít nhất một kết quả "có ý nghĩa giả" tăng lên. Holm nâng p để kiểm soát điều đó.
- **Mở rộng:** 11 kiểm định ở mức 0,05 thì xác suất có ít nhất một dương tính giả khoảng 43%. NB35: A2 ở L0 có p = 0,043, sau Holm thành 0,347, nên không có ý nghĩa.
- **Hỏi vặn:** "Sao không dùng Bonferroni?" → Holm mạnh hơn mà vẫn kiểm soát cùng tỷ lệ lỗi.

**Q79. Coverage và Winkler đọc thế nào?**
- **Ngắn:** Coverage là tỷ lệ giá trị thật rơi vào khoảng (nên gần 80% hoặc 95%). Winkler phạt cả độ rộng lẫn việc rơi ra ngoài; nhỏ hơn là tốt hơn.
- **Mở rộng:** Khoảng trượt 28 ngày: coverage80 L0 0,7876 so với 0,7189 của khoảng tĩnh; Winkler80/s48 3,457 so với 3,729 [NB23b_interval_scores_by_level.csv].
- **Hỏi vặn:** "Có chỗ nào chưa đạt?" → Coverage95 ở L4 là 0,9375, thấp hơn danh định 0,95.

**Q80. CV(RMSE) dùng ở đâu?**
- **Ngắn:** Ở đường cong H1 (NB24): RMSE chia cho tải trung bình của nhóm.
- **Mở rộng:** Trung vị: N = 1 là 75,0%; N = 50 là 13,4%; N = 4.000 là 4,7%. Đây là đại lượng mà luật lũy thừa Sevlian–Rajagopal mô tả.
- **Hỏi vặn:** "Sao không dùng MASE48 cho H1?" → Các nhóm rút ngẫu nhiên không có s48 riêng được chốt trước. CV(RMSE) là đại lượng của tài liệu gốc, nên so sánh được.

## Nhóm 10. Kết quả và cách diễn giải: H1, H2, H3, D14g, D18

**Q81. Kết quả H1 là gì?**
- **Ngắn:** Sai số tương đối CV(RMSE) giảm theo luật lũy thừa với số mũ p = 0,884 [0,859; 0,909], tức < 1, và tiến về sàn √α₁ = 4,14% [4,04%; 4,24%], tức > 0. H1 được ủng hộ.
- **Mở rộng:** Đường cong lấy từ 950 nhóm (19 cỡ × 50 nhóm), dự báo nhóm bằng tổng dự báo GBM_L4_kwh, bootstrap B = 1.000 [RP1/03_NUMBERS.json → h1.*].
- **Hỏi vặn:** "p < 1 nghĩa là gì trong thực tế?" → Sai số các hộ không độc lập hoàn toàn. Gộp hộ giúp giảm sai số, nhưng chậm hơn mức 1/√N mà trường hợp độc lập cho phép.

**Q82. W\* ≈ 655 hộ nghĩa là gì?**
- **Ngắn:** Đó là cỡ nhóm mà phần sai số riêng của các hộ và phần sai số chung bằng nhau. Lớn hơn mức này, thêm hộ không giảm sai số được bao nhiêu nữa.
- **Mở rộng:** W\* ≈ 309,6 kWh/h ≈ 655 hộ, khoảng tin cậy [572; 760] hộ [h1.*].
- **Hỏi vặn:** "Ứng dụng?" → [SUY LUẬN] Ở trạm có trên khoảng 650 hộ, muốn giảm sai số phải bổ sung thông tin mới (thời tiết, sự kiện); gộp thêm hộ không còn mấy tác dụng.

**Q83. Kết quả H2 là gì?**
- **Ngắn:** GBM_L4 tốt hơn SN48 ở 4.339/4.365 hộ. Chênh lệch MASE48 −0,3081, khoảng tin cậy theo hộ [−0,3179; −0,2958], theo tuần [−0,3146; −0,3004]. H2 được ủng hộ.
- **Mở rộng:** [RP1/03_NUMBERS.json → test.H2.*] Kết quả lặp lại trên fold 2012–13: 3.877/3.920 hộ (NB29).
- **Hỏi vặn:** "Còn các hộ bị loại?" → NB36: 805/824 hộ GBM tốt hơn, nhưng khoảng tin cậy của trung bình chứa 0, nên chưa xác nhận theo tiêu chí.

**Q84. Kết quả H3 là gì?**
- **Ngắn:** MinT-wls tốt hơn dự báo gốc ở 88/89 lộ. Chênh lệch −0,0124, khoảng tin cậy [−0,0154; −0,0079]. H3 được ủng hộ.
- **Mở rộng:** Lặp lại trên fold 2 (74/79 lộ), và vững qua 5 cách chia lộ (NB34).
- **Hỏi vặn:** "−0,0124 có nhỏ quá không?" → Khoảng 1,4% ở L3. Mức giảm tuy nhỏ nhưng có được gần như miễn phí (19 s mỗi ngày) và nhất quán ở gần như mọi lộ.

**Q85. D14g là gì? Vì sao gọi là kết quả xác nhận?**
- **Ngắn:** D14g là hệ thống mà quy tắc chọn đã chốt trước chọn ra trên SEL: RB_SEL/base (chọn theo từng chuỗi, không điều hòa), MASE48 trung bình SEL 0,712569.
- **Mở rộng:** Cả quy tắc lẫn tiêu chí đều có trước khi chấm EVAL. Trên EVAL, D14g đạt 0,82189 và tốt hơn SN48 có ý nghĩa ở 11/11 chuỗi L0–L2.
- **Hỏi vặn:** "Nó thắng RB_GBM/MinT-shrink bao nhiêu?" → Rất sát nút trên SEL: 0,712569 so với 0,712626. Nhóm vẫn theo đúng quy tắc.

**Q86. D18 là gì?**
- **Ngắn:** Hệ thống hai sản phẩm. Sản phẩm A ở L0–L3 là RB_GBM/MinT-shrink, cộng khớp. Sản phẩm B ở L4 là lựa chọn theo từng hộ và không cộng lên.
- **Mở rộng:** MASE48 trung bình 5 cấp: SEL 0,69248, EVAL 0,80335, so với D14g 0,71257 và 0,82189 [RP1/03_NUMBERS.json → sys.*].
- **Hỏi vặn:** "Vì sao tách hai sản phẩm?" → Cộng dự báo trung vị các hộ cho tổng thấp hơn thực khoảng 15%. Vì vậy cấp tổng phải lấy từ một nguồn riêng.

**Q87. Vì sao D18 chỉ là kết quả khám phá?**
- **Ngắn:** Vì nó được nghĩ ra **sau khi** NB23 đã chấm EVAL. Ở fold độc lập 2012–13 (NB29), nó không được xác nhận.
- **Mở rộng:** H-F2: D18 − D14g₂ = +0,0335, khoảng tin cậy [−0,0228; 0,0910], chứa 0 [RP2/tables/NB29_hf2_test.csv].
- **Hỏi vặn:** "Vậy dashboard đang dùng gì?" → Bản trích phục vụ dùng sản phẩm A (L0–L3) vì nó cộng khớp. Kết luận khoa học thì dựa trên D14g.

**Q88. "Trung vị không cộng được" phát hiện ra thế nào?**
- **Ngắn:** Khi so độ lệch của tổng: cộng dự báo trung vị của 4.367 hộ cho tổng thấp hơn thực 15,62%, còn cộng dự báo kỳ vọng chỉ lệch 0,21%.
- **Mở rộng:** Đây là lý do có mô hình GBM_L4_kwh và có thiết kế hai sản phẩm [bias.*; Gneiting 2011].
- **Hỏi vặn:** "Phát hiện này có mới không?" → Về lý thuyết thì đã biết. Đóng góp của nhóm là đo được độ lớn của nó trên dữ liệu thật, ở bài toán này.

**Q89. Lợi thế của GBM so với SN48 thay đổi theo cấp thế nào?**
- **Ngắn:** Giảm dần khi xuống cấp thấp: −40,1% ở L0, −39,1% ở L1, −33,8% ở L2, −27,1% ở L3, −24,8% ở L4 (MASE48 EVAL).
- **Mở rộng:** [NB23_dayahead_mase48_eval.csv] Ở cấp thấp, phần nhiễu riêng của từng hộ (không dự báo được) chiếm tỷ trọng lớn hơn.
- **Hỏi vặn:** "Đường cong H1 có nói gì về điều này?" → Có. Lợi thế (theo CV(RMSE)) của GBM tăng từ 26% ở N = 1 lên 47% ở N = 4.000.

**Q90. Mô hình local AutoETS có tốt không?**
- **Ngắn:** Không. AutoETS_ZZA ở L0 có MASE48 1,4198, kém SN48 (1,2755), và đắt hơn baseline khoảng 760 lần.
- **Mở rộng:** Chi phí 15,96 core-giây cho 1.000 dự báo so với 0,021 [NB20_*]. Lượt đầu tự chọn mô hình không có mùa vụ, sai nặng (D10).
- **Hỏi vặn:** "Có phải do chạy sai không?" → Đặc tả ZZA (bắt buộc mùa vụ cộng) được chọn trên chuỗi ngoài LCL trước khi chạy lại. [SUY LUẬN] Cửa sổ fit 8 tuần và mùa vụ 48 khe không đủ cho chu kỳ tuần.

## Nhóm 11. Kiểm tra độ vững NB29–36 và các kết quả không như kỳ vọng

**Q91. Vì sao làm thêm 8 kiểm tra?**
- **Ngắn:** Để thử xem các kết luận chính có còn đúng khi đổi mùa, đổi seed, đổi cách chia, tính phụ thuộc, thêm thời tiết, hay xét các hộ bị loại.
- **Mở rộng:** Tám giao thức P1–P8 được gắn thẻ `v2-ext-protocol` lúc 2026-11-13T18:03:06Z, trước mọi lượt chạy. Mỗi giao thức có sẵn hai câu kết luận cho hai trường hợp.
- **Hỏi vặn:** "Kết quả chung?" → 3 kiểm tra ủng hộ (NB31, NB32, NB34), 4 không như kỳ vọng (NB29, NB33, NB35, NB36), 1 không chạy (NB30).

**Q92. NB29 cho kết quả gì?**
- **Ngắn:** Trên mùa đông 2012–13, D18 **không** thắng D14g₂: chênh +0,0335, khoảng tin cậy chứa 0. H2 và H3 lặp lại được.
- **Mở rộng:** D14g₂ tự chọn RB_SEL/MinT-shrink (đã cộng khớp), nên lợi thế cấu trúc của D18 biến mất. Sản phẩm A kém D14g₂ ở 62/79 lộ [NB29_secondary_tests.csv].
- **Hỏi vặn:** "Vậy D18 sai?" → Không phải sai. Nó chưa được chứng minh tốt hơn ở fold độc lập, nên vẫn là kết quả khám phá.

**Q93. Vì sao GBM kém SN48 ở L0–L1 trên fold 2?**
- **Ngắn:** Báo cáo giải thích: lịch sử huấn luyện ngắn và thiếu, vì nhiều công tơ chỉ bắt đầu ghi trong năm 2012. Nguyên nhân này chưa được kiểm định trực tiếp.
- **Mở rộng:** L0: GBM 2,159 so với SN48 1,902. Check `SCALE_PAIRS_AGGREGATES` FAIL: L0 chỉ có 2.526 cặp khe trong cửa sổ thang đo, dưới ngưỡng 4.392 [RP2/04_OPEN_ISSUES_EXT.md]. MinT-shrink bù lại 20,3% ở L0.
- **Hỏi vặn:** "Có so MASE48 fold 1 với fold 2 được không?" → Không, vì mẫu số s48 khác nhau. Chỉ so trong cùng fold.

**Q94. NB30 vì sao không chạy?**
- **Ngắn:** Chi phí Google Cloud ước khoảng 7–10 USD, kèm rủi ro phát sinh, nằm ngoài ngân sách. Quyết định này (sửa đổi A3) được ghi trước mọi lượt chạy.
- **Mở rộng:** Mã 30a, 30b và `dataproc/` đã dựng và chạy thử bằng FIXTURE [P/AMENDMENTS.md, A3].
- **Hỏi vặn:** "Vậy khả năng mở rộng trên cụm là chưa biết?" → Đúng. Các câu hỏi Q-C1 đến Q-C3 chưa có câu trả lời.

**Q95. NB31 cho kết quả gì?**
- **Ngắn:** Kết luận "10% dữ liệu là đủ" vững qua 3 seed. Chênh lệch 10% − 100% nằm trong [−0,00103; −0,00023], đều ≤ 0,005.
- **Mở rộng:** Thời gian huấn luyện 100% gấp khoảng 9,41 lần 10% [NB31_hdc_test.csv]. Check `REPRO_NB21_SEED` FAIL không chặn: lệch 1,8·10⁻⁴.
- **Hỏi vặn:** "Kết luận áp cho mọi mô hình?" → Không, chỉ cho cấu hình GBM này.

**Q96. NB32 cho kết quả gì?**
- **Ngắn:** H1 vững khi tính phụ thuộc. Bootstrap hai chiều: p = 0,884 [0,857; 0,909], √α₁ = 4,14% [3,51%; 4,86%]. Nhóm không chồng lấn: p = 0,877, √α₁ = 3,47%.
- **Mở rộng:** [RP2/tables/NB32_h1_fits.csv] Lưu ý: nếu bỏ các nhóm trên 500 hộ, khoảng tin cậy của √α₁ chứa 0.
- **Hỏi vặn:** "Vậy sàn có thật không?" → Có, nhưng nó được xác định chủ yếu bởi các nhóm lớn. Đây là phân tích độ nhạy, không thuộc tiêu chí.

**Q97. NB33 cho kết quả gì?**
- **Ngắn:** Không ủng hộ giải thích siêu phân luồng: 2 luồng trên cùng 1 lõi chỉ nhanh hơn 1,08 lần, dưới ngưỡng 1,15.
- **Mở rộng:** W1: S(B) = 1,74; S(C) = 1,08; S(D) = 2,02 [NB33_speedups.csv]. Nguyên nhân của mức 2,20 lần ở NB25b chưa xác định.
- **Hỏi vặn:** "Vậy 2,20 có sai không?" → Không sai, đó là số đo. [SUY LUẬN] Khi ghim CPU chỉ đạt 2,02, sát trần 2 lõi, nên 2,20 có thể do biến động giữa các lượt chạy; chưa kiểm định.

**Q98. NB34 cho kết quả gì?**
- **Ngắn:** H3 vững: MinT-wls cải thiện L3 ở cả 5 cách chia (cỡ 25/50/100, 3 seed).
- **Mở rộng:** Lộ 25 hộ được lợi nhiều nhất (−5,31%); lộ 50 hộ khoảng −1,4% đến −1,8%. Dự đoán phụ "lộ nhỏ được lợi ít" bị bác bỏ [NB34_h3_tests.csv].
- **Hỏi vặn:** "Vì sao lộ nhỏ được lợi nhiều hơn?" → Dự báo gốc của lộ nhỏ kém hơn, nên điều hòa có nhiều chỗ để sửa.

**Q99. NB35 cho kết quả gì?**
- **Ngắn:** Thời tiết không giúp. A1 (thời tiết biết lúc phát hành) làm L0 tệ đi 3,69%. A2 (oracle) tốt hơn 7,25% nhưng không có ý nghĩa sau Holm. Sàn còn tăng lên 4,96% (A1).
- **Mở rộng:** Thời gian huấn luyện tăng 18–38%. Các cột thời tiết chiếm 4–8% gain [NB35_*].
- **Hỏi vặn:** "Vì sao thời tiết lại không giúp?" → Chưa xác định. [SUY LUẬN] Lag 1–7 ngày đã mang thông tin nhiệt độ; và một mô hình chung cho mọi cấp chưa học được phản ứng nhiệt riêng của từng cấp.

**Q100. NB36 cho kết quả gì?**
- **Ngắn:** Trên 824 hộ bị loại, GBM thắng 805 hộ (97,7%), nhưng khoảng tin cậy của chênh lệch trung bình [−0,310; +0,029] chứa 0. Không xác nhận theo tiêu chí.
- **Mở rộng:** Trung vị MASE48 GBM gần như giữ nguyên: 0,838 so với 0,851 ở tập cố định. Vài hộ sai số rất lớn kéo rộng khoảng [NB36_*].
- **Hỏi vặn:** "Nói chung GBM có tốt cho hộ dữ liệu kém không?" → Ở đa số hộ thì có. Nhưng theo tiêu chí đã chốt (trên trung bình) thì chưa xác nhận, và nhóm báo đúng như vậy.

## Nhóm 12. Hiệu năng và khả năng mở rộng

**Q101. ETL toàn bộ mất bao lâu?**
- **Ngắn:** 1.716,5 s (khoảng 29 phút) trên `local[4]`, so với 3.769,5 s trên `local[1]`: tăng tốc 2,20 lần.
- **Mở rộng:** CSV → Silver 1.152,7 s; lưới L4 325,4 s; ROLLUP 238,4 s; thông lượng 97.833 dòng CSV/giây [RP1/03_NUMBERS.json → etl.*].
- **Hỏi vặn:** "Có đúng dữ liệu không?" → 6 lần chạy đều khớp sổ dòng NB01 và dấu vân tay dữ liệu NB18.

**Q102. Dự báo một ngày mất bao lâu?**
- **Ngắn:** 56,07 s cho 214.416 dự báo (4.467 chuỗi × 48 bước) trên `local[4]`.
- **Mở rộng:** S1 đặc trưng 15,64 s; S2 chấm GBM 6,88 s; S3 baseline 8,22 s; S4 lắp ráp 4,56 s; S5 điều hòa 19,07 s [NB25_bench_summary.csv].
- **Hỏi vặn:** "Mục tiêu là gì?" → Dưới 60 phút. Thực tế khoảng 1 phút.

**Q103. Vì sao tăng tốc ETL vượt 2 dù chỉ có 2 lõi vật lý?**
- **Ngắn:** Chưa xác định. NB33 đã thử giải thích bằng siêu phân luồng và không ủng hộ.
- **Mở rộng:** Karp–Flatt của ETL tính theo lõi vật lý là −0,089: âm, nên không còn diễn giải được như phần tuần tự.
- **Hỏi vặn:** "Có thể do I/O chồng lấp không?" → [SUY LUẬN] Có thể: khi một luồng chờ đọc đĩa thì luồng khác tính toán. Nhưng chưa đo.

**Q104. Karp–Flatt là gì, J6 có e = 0,36 nghĩa là gì?**
- **Ngắn:** Karp–Flatt ước lượng phần tuần tự từ tăng tốc đo được. e = 0,36 nghĩa là khoảng 36% công việc của J6 hành xử như tuần tự.
- **Mở rộng:** e = (1/S − 1/p)/(1 − 1/p), với S = 1,472 và p = 2 lõi vật lý. Theo Amdahl, trần tăng tốc là 1/0,36 ≈ 2,8.
- **Hỏi vặn:** "Phần tuần tự ở đâu?" → S4 (lắp ráp trên driver) chỉ tăng tốc 1,17 lần; S5 tăng 1,56 lần.

**Q105. Nút cổ chai của hệ thống ở đâu?**
- **Ngắn:** Bước điều hòa S5 dài nhất (19,07 s). Bước lắp ráp S4 khó song song nhất (1,17 lần).
- **Mở rộng:** [NB25_scaling_strong_karp_flatt.csv] Ở ETL, bước CSV → Silver chiếm khoảng 2/3 thời gian.
- **Hỏi vặn:** "Cải thiện thế nào?" → Phân tán thêm bước điều hòa và lắp ráp ra executor; đọc CSV song song trên cụm.

**Q106. Size-up là gì, kết quả ra sao?**
- **Ngắn:** Đo thời gian khi tăng cỡ dữ liệu: T = 11,20 s + 1,13 ms × số hộ, R² = 0,998.
- **Mở rộng:** Thời gian tăng tuyến tính theo số hộ, và phần lớn là chi phí cố định [RP1/03_NUMBERS.json → sizeup.*].
- **Hỏi vặn:** "Ngoại suy 100.000 hộ?" → [SUY LUẬN] Khoảng 11,2 + 113 ≈ 124 s trên cùng máy, nếu bộ nhớ đủ. Chưa kiểm chứng.

**Q107. Chi phí core-giây cho 1.000 dự báo tính thế nào?**
- **Ngắn:** Thời gian thực × số luồng được cấp phát ÷ (số dự báo / 1.000). J6: 56,07 × 4 / 214,416 ≈ 1,05.
- **Mở rộng:** Đây là tài nguyên được cấp phát, không phải thời gian CPU thực đo (báo cáo, mục 1.3). Baseline 0,021; AutoETS 15,96.
- **Hỏi vặn:** "Sao không đo CPU thực?" → Máy ảo Kaggle không cho truy cập bộ đếm phần cứng (NB33 có 2 SKIP vì lý do này).

**Q108. Số phân vùng shuffle ảnh hưởng thế nào?**
- **Ngắn:** Với J6, 8 phân vùng (56,07 s) nhanh hơn 32 (60,16 s). Dữ liệu một ngày nhỏ, nhiều phân vùng chỉ thêm chi phí lập lịch.
- **Mở rộng:** ETL dùng 96 hoặc 64 phân vùng vì dữ liệu lớn hơn nhiều [R/01*/config.json; NB25b].
- **Hỏi vặn:** "Chọn số phân vùng thế nào?" → Quy tắc kinh nghiệm: mỗi phân vùng khoảng 100–200 MB. Dự án đo trực tiếp thay vì đoán.

**Q109. Spark có chậm hơn pandas thuần không?**
- **Ngắn:** Ở J2 (fit 100 chuỗi), Spark `local[1]` chỉ chậm hơn vòng lặp pandas 2,7%.
- **Mở rộng:** Overhead của Spark nhỏ so với phần tính toán. Lợi ích là song song hóa: `local[4]` nhanh hơn 1,86 lần.
- **Hỏi vặn:** "Với tác vụ nhỏ thì sao?" → Chi phí cố định (khởi động, lập lịch) chiếm phần lớn: hằng số 11,2 s trong size-up.

## Nhóm 13. Sản phẩm: dashboard, API, streaming, quyền riêng tư

**Q110. Dashboard có những gì?**
- **Ngắn:** 8 trang Streamlit: tổng quan, xem theo phân cấp, cảnh báo đỉnh, bản đồ nhiệt, giám sát mô hình, sai số theo mức tổng hợp, hiệu năng, nguồn gốc dữ liệu.
- **Mở rộng:** Cả 8 trang chạy không lỗi dưới `streamlit.testing` [NB26_app_page_tests.csv]. Dashboard đọc bản trích `serve/` (79,86 MB) qua DuckDB.
- **Hỏi vặn:** "Có dữ liệu cấp hộ không?" → Không. Chỉ có 100 chuỗi L0–L3 với ≥ 5 hộ.

**Q111. Vì sao dùng DuckDB?**
- **Ngắn:** DuckDB là cơ sở dữ liệu phân tích nhúng trong tiến trình, đọc thẳng Parquet bằng SQL, không cần máy chủ.
- **Mở rộng:** DuckDB tính lại sai số từ bản trích và khớp NB23b tới 1,06·10⁻¹⁵ [serve.*].
- **Hỏi vặn:** "Sao không cho dashboard đọc Spark?" → Spark khởi động chậm và nặng. Dashboard chỉ cần đọc vài chục MB, nên DuckDB phù hợp hơn.

**Q112. API có những gì?**
- **Ngắn:** FastAPI với `/health`, `/series` và `/forecast`. Độ trễ p50 29,9 ms, p95 35,7 ms trên 300 yêu cầu.
- **Mở rộng:** `/series` không bao giờ liệt kê L4; yêu cầu chuỗi L4 bị từ chối bằng 403/404 [v2_app/api/main.py; NB27_api_latency.csv].
- **Hỏi vặn:** "Có xác thực không?" → Không. Đây là bản demo chạy cục bộ; khi triển khai thật phải thêm.

**Q113. Bảo vệ riêng tư thế nào?**
- **Ngắn:** Ba lớp: bản trích chỉ có L0–L3 với ≥ 5 hộ; app tự dừng nếu thấy dữ liệu cấp hộ; API từ chối L4.
- **Mở rộng:** Kiểm thử cài lỗi: app phải dừng khi nạp bản có một dòng L4, hoặc bản có một nút 3 hộ. Văn bản công khai không chứa mã `MAC\d{6}`.
- **Hỏi vặn:** "k = 5 có đủ không?" → k-ẩn danh là mức tối thiểu phổ biến. [SUY LUẬN] Với chuỗi thời gian, tổng của 5 hộ vẫn có thể rò rỉ nếu kẻ tấn công biết 4 hộ còn lại; đây là giới hạn.

**Q114. Structured Streaming chứng minh điều gì?**
- **Ngắn:** Cập nhật sai số tăng dần được, dừng rồi chạy lại không xử lý trùng, và khớp kết quả xử lý lô.
- **Mở rộng:** 7 ngày, 700 cặp, 0 dòng trùng, sai lệch 8,4·10⁻¹⁶, 3.461 lần vượt P90 bằng đúng số đếm theo lô [stream.*].
- **Hỏi vặn:** "Checkpoint làm gì?" → Ghi lại tệp nào đã xử lý và trạng thái. Khi chạy lại, Spark tiếp tục từ đó, không đọc lại.

**Q115. Cảnh báo đỉnh hoạt động thế nào?**
- **Ngắn:** Cảnh báo khi P90 của nửa giờ cao nhất ngày mai vượt quantile 0,95 của 28 đỉnh ngày trước.
- **Mở rộng:** Trên EVAL: 8,2% lộ-ngày bị cảnh báo, sự kiện thật 10,4%; precision 0,32, recall 0,25. Quy tắc được bổ sung sau khi thấy kết quả (D17).
- **Hỏi vặn:** "Có dùng được không?" → Chỉ làm danh sách ưu tiên xem xét, chưa đủ để cảnh báo tự động.

**Q116. Khoảng dự báo trên dashboard tính thế nào?**
- **Ngắn:** Lấy quantile của sai số chuẩn hóa (y − ŷ)/s48 trong 28 ngày trước, cho từng chuỗi và nhóm bước h, rồi cộng vào dự báo.
- **Mở rộng:** Cần ≥ 168 giá trị; thiếu thì gộp theo cấp, rồi mới đến khoảng tĩnh. Khoảng = max(0, ŷ + q·s48) (D18b).
- **Hỏi vặn:** "Vì sao 28 ngày?" → Đủ dài để có mẫu, đủ ngắn để theo được mùa. Khoảng tĩnh lệch coverage 0,078 so với 0,017 của khoảng trượt.

**Q117. Sản phẩm cuối cùng chạy thế nào trong một ngày?**
- **Ngắn:** ETL cập nhật → đặc trưng → chấm GBM → baseline → lắp ráp → điều hòa → khoảng → ghi bản trích → dashboard/API đọc.
- **Mở rộng:** Các bước dự báo mất tổng 56,07 s. Bản trích 79,86 MB. API p50 29,9 ms.
- **Hỏi vặn:** "Có tự động hóa chưa?" → Repo không có bộ lập lịch (Airflow, cron…); các bước chạy trong notebook. Mã job tự chứa đã có ở NB25b.

## Nhóm 14. Giới hạn, đạo đức, hướng phát triển

**Q118. Giới hạn lớn nhất của đồ án?**
- **Ngắn:** Lộ là giả lập, và mọi thứ chỉ chạy trên một máy. Vì vậy cả tương quan không gian thật lẫn khả năng mở rộng trên cụm đều chưa được kiểm chứng.
- **Mở rộng:** L3 là nhóm ngẫu nhiên khoảng 50 hộ (NB18). NB30 không chạy (A3). Xem `06_MO_HINH_DE_XUAT.md`, mục 5.
- **Hỏi vặn:** "Kết luận nào bị ảnh hưởng nhiều nhất?" → H3 và cảnh báo đỉnh theo lộ. H1 và H2 ít bị ảnh hưởng hơn, vì H1 dùng nhóm ngẫu nhiên có chủ đích và H2 ở cấp hộ.

**Q119. Thiên lệch sống sót ảnh hưởng thế nào?**
- **Ngắn:** Kết quả cấp hộ đại diện cho các hộ có dữ liệu gần đầy đủ. Với hộ dữ liệu kém, H2 chưa được xác nhận theo tiêu chí (NB36).
- **Mở rộng:** 568 hộ bị loại chỉ vì cửa sổ EVAL. Tiêu chí chọn hộ có dùng thông tin của EVAL (độ phủ), nhưng không dùng sai số [RP1/02_SETUP.md].
- **Hỏi vặn:** "Chọn hộ theo EVAL có phải rò rỉ không?" → Không phải rò rỉ về giá trị tải. Đó là thiên lệch chọn mẫu, và đã được khai báo.

**Q120. Có vấn đề đạo đức nào?**
- **Ngắn:** Dữ liệu tiêu thụ từng hộ có thể tiết lộ thói quen sinh hoạt (đi vắng, giờ ngủ). Vì vậy dự án chỉ công khai nhóm từ 5 hộ trở lên và không đưa mã công tơ vào văn bản công khai.
- **Mở rộng:** Dữ liệu gốc đã được UKPN công bố theo CC BY 4.0. Nhóm vẫn thêm các lớp bảo vệ ở tầng phục vụ (Q113).
- **Hỏi vặn:** "Dự báo cấp hộ có thể bị lạm dụng không?" → Có thể, ví dụ suy ra nhà có người hay không. Đó là lý do API từ chối L4.

**Q121. Kết quả có tổng quát hóa được không?**
- **Ngắn:** Còn hạn chế: một thành phố, giai đoạn 2011–2014, trước khi xe điện và bơm nhiệt phổ biến.
- **Mở rộng:** Luật lũy thừa của Sevlian & Rajagopal được thấy trên dữ liệu khác, nên hình dạng đường cong có thể tổng quát. [SUY LUẬN] Các tham số cụ thể (p, sàn) có thể khác.
- **Hỏi vặn:** "Áp dụng cho Việt Nam được không?" → Phương pháp áp dụng được. Các con số phải đo lại trên dữ liệu công tơ Việt Nam, vốn có khí hậu và thói quen khác.

**Q122. Hướng phát triển chính?**
- **Ngắn:** Chạy trên cụm; đưa thời tiết vào hiệu quả hơn bằng dự báo thời tiết thật; làm khoảng dự báo cộng khớp; dùng dữ liệu có lộ thật.
- **Mở rộng:** Báo cáo, mục 1.6; NB30 đã có mã Dataproc sẵn.
- **Hỏi vặn:** "Nếu có thêm một tháng, làm gì trước?" → Chạy NB30 trên cụm, vì đây là câu hỏi "dữ liệu lớn" còn bỏ ngỏ duy nhất, và mã đã sẵn sàng.

**Q123. Những quyết định nào đưa ra sau khi thấy kết quả?**
- **Ngắn:** D3 (múi giờ), D10 (AutoETS ZZA), D12 (loại GBM_L4_mean), D17 bổ sung (cảnh báo đỉnh), D18 (hai sản phẩm).
- **Mở rộng:** Tất cả được liệt kê công khai [RP1/01_PROTOCOL.md, mục B; báo cáo, Bảng B.1]. D18 vì vậy được dán nhãn khám phá và được kiểm lại ở NB29.
- **Hỏi vặn:** "Vậy có phải sửa cho đẹp không?" → Không. Các quyết định này sửa lỗi kỹ thuật hoặc thêm một thiết kế mới, và kết quả lượt đầu vẫn được giữ. D18 không được xác nhận cũng được báo.

**Q124. V1 còn vấn đề gì chưa giải quyết?**
- **Ngắn:** Bộ phối hợp dùng tháng 9/2013 để hiệu chỉnh, trong khi tháng này cũng dùng để dừng sớm mô hình thành phần. Kết quả kiểm tra sửa lỗi này (NB16b) không có trong repo.
- **Mở rộng:** [KHÔNG CÓ BẰNG CHỨNG TRONG REPO] cho kết quả NB16b và NB09a (nhiều seed): hai notebook này đã thiết kế nhưng chưa chạy. NB11 đã có đầu ra trong repo (`RENEWAL_11_EDA_20261107T173421Z`). NB12, NB14–16 chưa có đầu ra trong repo.
- **Hỏi vặn:** "Con số 0,18 → 0,55 trong báo cáo lấy ở đâu?" → Từ NB13, phân tích bộ phối hợp trên toàn bộ 27.697.598 khóa TEST, nhóm theo tải thực tế (Hình 1.20b của báo cáo giai đoạn 1). Run `RENEWAL_13_20261107T192432_902149Z` trên Kaggle. Nếu hỏi tiếp "tải thực tế đâu có biết lúc dự báo?" → Đúng, đây là số mô tả. Nhóm theo trung bình 48 khe trước mốc dự báo (thông tin có sẵn) thì LightGBM tăng 0,14 → 0,47 (Hình 1.20a), cùng xu hướng.

**Q125. Giới hạn của khoảng dự báo?**
- **Ngắn:** Coverage95 ở L4 là 0,9375, dưới mức 0,95. Khoảng không cộng khớp giữa các cấp.
- **Mở rộng:** Khoảng tính theo phân phối thực nghiệm của phần dư 28 ngày, theo từng chuỗi, không có mô hình xác suất chung [NB23b_interval_scores_by_level.csv].
- **Hỏi vặn:** "Sửa thế nào?" → Điều hòa các mẫu bootstrap của dự báo, hoặc dùng conformal theo cấp.

## Nhóm 15. Câu hỏi bẫy và phản biện

**Q126. "Sao không dùng deep learning cho V2?"**
- **Ngắn:** Vì V1 đã cho thấy deep learning (LSTM) không hơn gradient boosting (LightGBM) ở cấp hộ: MAE 0,069425 so với 0,069426. Trong khi đó, chi phí huấn luyện và triển khai trên Spark lớn hơn nhiều.
- **Mở rộng:** GBM toàn cục có SparkXGB phân tán sẵn và chấm 214.416 dự báo trong vài giây (S2 6,88 s). Bộ phối hợp V1 vẫn có trong hệ thống cho tầm 30 phút.
- **Hỏi vặn:** "Transformer cho chuỗi thời gian thì sao?" → Chưa thử. [SUY LUẬN] Với chuỗi tải hộ nhiễu cao, các nghiên cứu cạnh tranh (như M5) cho thấy mô hình cây toàn cục thường ngang hoặc hơn; đây là hướng mở.

**Q127. "10% dữ liệu là đủ thì cần Big Data làm gì?"**
- **Ngắn:** 10% là của **một bước** (huấn luyện GBM_L4). ETL, dựng lưới 127 triệu dòng, đặc trưng 130 triệu dòng, và dự báo + chấm điểm đều phải chạy trên **toàn bộ** dữ liệu.
- **Mở rộng:** Mẫu 10% vẫn là 8,6 triệu dòng × 23 cột. Hơn nữa, ta chỉ **biết** 10% là đủ sau khi đã chạy 100% để so sánh (NB21, NB31).
- **Hỏi vặn:** "Vậy dùng 10% trong vận hành?" → Có thể, cho cấu hình này. Nó nhanh hơn khoảng 9,4 lần, và kết luận vững qua 3 seed.

**Q128. "Lộ giả lập có thực tế không?"**
- **Ngắn:** Không hoàn toàn. Đó là nhóm ngẫu nhiên khoảng 50 hộ cùng biểu giá và ACORN, không phải lộ hạ áp thật. Nhóm luôn gọi nó là "proxy".
- **Mở rộng:** LCL không công bố hộ thuộc lộ nào. NB34 cho thấy kết luận H3 không phụ thuộc vào cỡ hay seed chia. 93,3% số lộ giả lập nằm trong dải 5–95% của các nhóm ngẫu nhiên cùng cỡ.
- **Hỏi vặn:** "Lộ thật khác gì?" → Lộ thật có tương quan không gian (cùng khu, cùng thời tiết vi mô). [SUY LUẬN] Điều này có thể làm sàn sai số cao hơn và lợi ích của MinT khác đi.

**Q129. "D18 tốt hơn sao không chọn?"**
- **Ngắn:** Vì nó được nghĩ ra sau khi đã thấy EVAL, và ở fold độc lập 2012–13 nó không thắng được (+0,0335, khoảng tin cậy chứa 0). Chọn nó làm kết quả chính là tự lừa mình.
- **Mở rộng:** Kết luận chính dựa trên D14g, do quy tắc chốt trước chọn. D18 được báo là khám phá. Trên fold 1, D18 tốt hơn khoảng 2,3%.
- **Hỏi vặn:** "Vậy nên dùng cái nào khi vận hành?" → Cần cộng khớp thì sản phẩm A (MinT-shrink). Trên fold 2, chính D14g₂ cũng chọn bản có MinT-shrink; tức điều hòa luôn hữu ích ở cấp tổng hợp.

**Q130. "Sai số cấp hộ 43% có phải là kém không?"**
- **Ngắn:** Không. Đó là tính bất định nội tại của một hộ (bật ấm đun nước lúc nào không ai biết). SN48 ở cùng cấp sai 57%; GBM giảm được 25%.
- **Mở rộng:** nMAE L4: GBM 42,66%, SN48 56,94% [NB23_dayahead_nmae_eval.csv]. Đường cong H1: CV(RMSE) 75% ở 1 hộ, 4,7% ở 4.000 hộ.
- **Hỏi vặn:** "Vậy dự báo cấp hộ có ích gì?" → Để phát hiện bất thường và lập kế hoạch theo nhóm. Không ai dùng nó để vận hành lưới cho riêng từng hộ.

**Q131. "Sao chia V1 và V2, có phải V1 thất bại?"**
- **Ngắn:** V1 không thất bại: nó đạt mô hình 30 phút tốt nhất (giảm 19% so với Persistence). Nhưng nó cho thấy ở cấp hộ khác biệt giữa các mô hình chỉ vài phần trăm, nên câu hỏi giá trị hơn là "cấp nào dự báo được".
- **Mở rộng:** V2 đổi tầm (ngày hôm sau), đổi cấp (5 cấp) và thêm trọng tâm hệ thống (đo hiệu năng). Bộ phối hợp V1 được giữ trong NB22.
- **Hỏi vặn:** "Có phải đổi đề vì kết quả xấu?" → Không. Kết quả V1 vẫn được báo trong báo cáo (Bảng 1.11) và đầy đủ trong repo. Lưu ý: báo cáo chưa nêu việc bộ phối hợp chỉ giảm 0,75% trên validation, dưới ngưỡng 1% (xem `11_SAI_LECH_CAN_SUA.md`).

**Q132. "Kết quả có bị chọn cho đẹp không?"**
- **Ngắn:** Không. Giao thức và câu kết luận được gắn thẻ Git trước khi chấm, và 4/7 kiểm tra không như kỳ vọng vẫn được báo.
- **Mở rộng:** Thẻ `v2-protocol` và `v2-ext-protocol`; hash commit ghi trong `summary.json` mỗi run; `sel2_frozen.json` có sha256; hàm `assert_test_lock` chặn chấm EVAL khi không có thẻ.
- **Hỏi vặn:** "Thẻ Git có sửa được không?" → Có thể xóa và tạo lại, nhưng hash commit và thời điểm đã ghi trong các run thì không khớp nữa. [SUY LUẬN] Để chắc chắn hơn nên đẩy thẻ lên máy chủ bên ngoài; hiện repo chỉ commit cục bộ.

**Q133. "Có chạy lại được không?"**
- **Ngắn:** Có. Mỗi notebook sinh ra từ một tệp builder Python. Mỗi run ghi config, hash dữ liệu, hash commit, và `checks.json` với các check PASS/FAIL.
- **Mở rộng:** Các lần tái lập: NB22 khớp NB10 tới 4,16·10⁻¹⁶; NB32 khớp NB24 tới 1,6·10⁻¹⁰; NB34 S50 khớp NB23 tới khoảng 10⁻⁸ (BU, ols, wls; MinT-shrink lệch tối đa 0,29%); ETL 6/6 lần khớp sổ dòng.
- **Hỏi vặn:** "Nhưng GBM lệch giữa hai lần train?" → Đúng: 1,8·10⁻⁴ (NB31) và khoảng 1,6% ở L0 (NB35), do SparkXGB không tất định tuyệt đối. Nhóm báo điều này và chỉ so trong cùng lượt chạy.

**Q134. "MASE48 0,93 ở cấp hộ thì GBM chỉ hơn baseline có 7%?"**
- **Ngắn:** Không. Mẫu số là SN48 trên **mùa hè**. So trực tiếp trên mùa đông thì SN48 là 1,2436 và GBM là 0,9355, tức GBM tốt hơn 24,8%.
- **Mở rộng:** [NB23_dayahead_mase48_eval.csv] MASE48 chỉ dùng để so giữa các mô hình trên cùng cửa sổ.
- **Hỏi vặn:** "Sao không lấy mẫu số trên mùa đông?" → Như thế sẽ dùng chính EVAL để chuẩn hóa, tức rò rỉ thông tin.

**Q135. "Giả thuyết NB33 sai, có phải phép đo hiệu năng sai?"**
- **Ngắn:** Không. Số đo đúng; chỉ có **giải thích** (siêu phân luồng) không được ủng hộ.
- **Mở rộng:** Affinity được kiểm thật ở 48/48 lần chạy, và đầu ra giống hệt nhau giữa các cấu hình. Báo cáo viết thận trọng: "nguyên nhân chưa được xác định".
- **Hỏi vặn:** "Không giải thích được thì có đáng tin không?" → Con số là số đo trung vị lặp lại. Không giải thích được thì nói là không giải thích được, không bịa ra một giải thích.

**Q136. "Sao không so với mô hình của công trình khác?"**
- **Ngắn:** Các công trình liên quan dùng dữ liệu, tầm và độ đo khác, nên không có con số so được trực tiếp. Nhóm so với các baseline chuẩn (SN48, SWA7, AutoETS, AutoTheta) trên cùng dữ liệu.
- **Mở rộng:** Bảng 1.1 của báo cáo so về **phạm vi** (Spark, phân cấp, đo hiệu năng, luật lũy thừa), không so con số.
- **Hỏi vặn:** "Vậy làm sao biết GBM tốt?" → Nó thắng mọi baseline ở mọi cấp với kiểm định có ý nghĩa, và thắng ở 99,4% số hộ.

## Nhóm 16. Phân công nhóm

**Q137. Nhóm phân công thế nào?**
- **Ngắn:** Hai thành viên, mỗi người 50%. Nguyễn Tuấn Anh phụ trách bài toán, giao thức, ETL, GBM, MinT, hệ thống và phần lớn kiểm tra độ vững. Bùi Quang Tuyến phụ trách tài liệu, EDA, mô hình local, H1, hiệu năng, thời tiết và sản phẩm demo.
- **Mở rộng:** Báo cáo, Bảng 1.12. Nhóm gặp nhau 13 buổi, tổng 28 giờ; trao đổi qua Zalo, Microsoft Teams và Google Drive.
- **Hỏi vặn:** "Ai làm V1?" → Bảng 1.12 mô tả công việc cho đồ án chung, không tách riêng V1. [KHÔNG CÓ BẰNG CHỨNG TRONG REPO] về phân công V1. Cách kiểm: hỏi nhóm, hoặc xem tác giả commit trong `git log`.

**Q138. (Hỏi Tuấn Anh) Giao thức thực nghiệm do bạn viết gồm những gì?**
- **Ngắn:** Câu hỏi Q-HT, H1–H3, tiêu chí từng giả thuyết, cửa sổ SEL/EVAL, quy tắc chọn R1–R4, và quy tắc chọn hệ thống D14g. Tất cả gắn thẻ `v2-protocol` trước khi chấm EVAL.
- **Mở rộng:** `protocol_v2.json`, `PROTOCOL_V2.md`. Các kiểm tra bổ sung P1–P8 gắn thẻ `v2-ext-protocol`.
- **Hỏi vặn:** "Nếu kết quả trái giả thuyết thì sao?" → Câu kết luận cho cả hai nhánh đã viết sẵn. Ví dụ NB29 đi vào nhánh "không".

**Q139. (Hỏi Tuấn Anh) Giải thích pipeline ETL bạn xây.**
- **Ngắn:** Đọc CSV với schema toàn chuỗi → phân loại từng dòng → gộp khóa trùng → Silver Parquet → chọn tập hộ → lưới đầy đủ và điền tiến ≤ 2 khe → ROLLUP thành 5 cấp.
- **Mở rộng:** 167.932.474 → 167.811.461 dòng; lưới L4 127.236.912 dòng; toàn phân cấp 130.150.512 dòng; 1.716,5 s trên `local[4]`.
- **Hỏi vặn:** "Lỗi khó nhất?" → s48 của chuỗi tổng hợp (D6): Total/Std lớn hơn Total. Đã sửa bằng cách tính theo trung bình mỗi hộ ở khe đủ ≥ 95% số hộ.

**Q140. (Hỏi Tuấn Anh) Vì sao hệ thống hai sản phẩm?**
- **Ngắn:** Cộng dự báo trung vị của hộ cho tổng thấp hơn thực khoảng 15%. Vì vậy cấp tổng phải lấy từ nguồn riêng có điều hòa (A), còn cấp hộ giữ dự báo trung vị (B).
- **Mở rộng:** Xem Q86–Q88. Fold 2 không xác nhận lợi thế của D18.
- **Hỏi vặn:** "Bạn có thất vọng khi NB29 không xác nhận?" → Đó là mục đích của kiểm tra: biến một ý tưởng khám phá thành kết luận đáng tin, hoặc không. Kết quả không là thông tin có giá trị.

**Q141. (Hỏi Quang Tuyến) Giải thích đường cong H1 bạn làm.**
- **Ngắn:** Rút 950 nhóm hộ ở 19 cỡ, tính CV(RMSE) của tổng dự báo kỳ vọng, rồi fit CV = √(α₀/W^p + α₁). Kết quả p = 0,884, sàn 4,14%, W\* ≈ 655 hộ.
- **Mở rộng:** NB32 kiểm lại bằng bootstrap hai chiều và nhóm không chồng lấn: H1 vững.
- **Hỏi vặn:** "Vì sao dùng dự báo kỳ vọng?" → Vì tổng dự báo trung vị bị lệch khoảng 15%. Chỉ dự báo kỳ vọng mới cộng lên đúng.

**Q142. (Hỏi Quang Tuyến) Đo hiệu năng thế nào cho đúng?**
- **Ngắn:** Bỏ lượt khởi động, lặp lại nhiều lần, báo trung vị (theo Hoefler và Belli); đo `local[1/2/4]`; tính tăng tốc và Karp–Flatt theo cả lõi logic lẫn lõi vật lý.
- **Mở rộng:** J6 1,47 lần; ETL 2,20 lần; NB33 ghim CPU bằng `taskset`, kiểm affinity ở 48/48 lần chạy.
- **Hỏi vặn:** "Vì sao kết quả NB33 trái với dự kiến?" → Siêu phân luồng chỉ cho 1,08 lần. Nhóm báo đúng câu kết luận đã chốt; nguyên nhân của mức 2,20 còn mở.

**Q143. (Hỏi Quang Tuyến) Sản phẩm demo bảo vệ riêng tư thế nào?**
- **Ngắn:** Bản trích chỉ L0–L3 có ≥ 5 hộ; app có hàm chặn, dừng khi gặp dữ liệu L4 hoặc nút < 5 hộ; API từ chối L4.
- **Mở rộng:** Hàm chặn được kiểm bằng hai bản sao cài lỗi (NB26). API p50 29,9 ms (NB27).
- **Hỏi vặn:** "Thời tiết NB35 bạn làm cho kết quả gì?" → A1 tệ hơn 3,69%, A2 tốt hơn 7,25% nhưng không có ý nghĩa sau Holm; sàn không giảm.

**Q144. Vì sao mỗi người 50%?**
- **Ngắn:** Hai phần việc tương đương về khối lượng: một người lo trục dữ liệu–mô hình–hệ thống, người kia lo phân tích–hiệu năng–sản phẩm–viết báo cáo.
- **Mở rộng:** Báo cáo, Bảng 1.12. Tuấn Anh viết mục 1.3 và 1.5; Quang Tuyến viết mục 1.1, 1.2, 1.4, 1.6 và Phụ lục A–C.
- **Hỏi vặn:** "Nếu một người vắng thì người kia trả lời phần đó được không?" → Cả hai nên đọc thuộc bộ tài liệu này, đặc biệt `10_KICH_BAN_THUYET_TRINH.md` (20 con số) và nhóm 10–11 ở trên.
