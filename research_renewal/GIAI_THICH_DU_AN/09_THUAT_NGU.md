# 09 — Bảng thuật ngữ

Xếp theo ABC tiếng Việt, không phân biệt hoa thường; chữ số đứng trước chữ cái. Nguồn của các ví dụ xem trong các tệp 01–07.

| Thuật ngữ | Tiếng Anh | Định nghĩa một câu | Ví dụ trong dự án |
|---|---|---|---|
| ACORN | ACORN classification | Phân loại kinh tế – xã hội của khu dân cư theo mã bưu chính. | Gom thành Affluent / Comfortable / Adversity / Other-U: 1.683 / 1.217 / 1.431 / 36 hộ |
| Amdahl (định luật) | Amdahl's law | Nếu phần f của chương trình buộc phải chạy tuần tự thì tăng tốc tối đa là 1/(f + (1−f)/k). | f ≈ 0,36 (J6) cho trần khoảng 2,8 lần |
| applyInPandas | applyInPandas | Spark nhóm dữ liệu theo khóa rồi gọi một hàm pandas cho từng nhóm; các nhóm chạy song song. | NB20 fit AutoETS cho từng chuỗi; NB23 chạy MinT cho từng khối origin |
| AutoETS | AutoETS | Mô hình làm trơn mũ, tự chọn dạng sai số và xu hướng theo AICc. | AutoETS_ZZA L0 MASE48 1,4198, kém SN48; 15,96 core-giây cho 1.000 dự báo |
| AutoTheta | AutoTheta | Mô hình tách chuỗi thành đường xu hướng và phần dao động, dự báo từng phần rồi ghép lại. | L0 MASE48 1,9817 |
| Barrier mode | Barrier execution mode | Chế độ Spark khởi động mọi tác vụ cùng lúc để chúng trao đổi với nhau, như khi huấn luyện phân tán. | SparkXGBRegressor với `num_workers = 4` |
| Baseline | Baseline | Phương pháp đơn giản dùng làm mốc so sánh. | SN48, SN336, SWA7 (V2); Persistence (V1) |
| Block bootstrap | Block bootstrap | Bootstrap rút lại cả khối thời gian liên tiếp để giữ tự tương quan. | 17 khối tuần của EVAL, áp chung cho mọi hộ (H2) |
| Bootstrap | Bootstrap | Ước lượng độ bất định bằng cách rút lại mẫu có hoàn lại nhiều lần. | Paired bootstrap B = 2.000 cho H2, H3; B = 1.000 cho H1 |
| Bộ phối hợp thích nghi | Adaptive combiner (gate) | Mạng nhỏ chọn trọng số cho nhiều dự báo theo bối cảnh, cộng một số hạng hiệu chỉnh có biên. | Mạng 12 → 16 → 4, 276 tham số; MAE TEST 0,073953 |
| Broadcast join | Broadcast join | Gửi bảng nhỏ tới mọi worker để nối với bảng lớn mà không phải xáo trộn bảng lớn. | Gắn thuộc tính 4.367 hộ vào lưới 127 triệu dòng |
| BU (từ dưới lên) | Bottom-up | Dự báo cấp trên bằng cách cộng dự báo cấp dưới. | `GBM_L4_kwh_BU` được chọn ở L0, L1 |
| Checkpoint | Checkpoint | Nơi Spark Streaming ghi lại phần đã xử lý để chạy tiếp mà không xử lý lại. | Dừng sau 4 ngày, chạy tiếp, 0 dòng trùng (NB27) |
| Coverage | Coverage | Tỷ lệ giá trị thật nằm trong khoảng dự báo. | Coverage80 L0: 0,7876 (khoảng trượt) so với 0,7189 (khoảng tĩnh) |
| Cộng khớp | Coherent | Dự báo cấp cha bằng đúng tổng dự báo các con. | Sản phẩm A cộng khớp; D14g lệch 15,1% |
| Cửa sổ thang đo | Scale window | Khoảng thời gian dùng để tính s48 và ν, nằm trước mọi cửa sổ đánh giá. | `ts_end` ∈ (01/03/2013, 01/09/2013] |
| CV(RMSE) | Coefficient of variation of RMSE | RMSE chia cho tải trung bình. | N = 1: 75,0%; N = 4.000: 4,7% (NB24) |
| D14g | — | Hệ thống do quy tắc đăng ký trước chọn trên SEL; là kết quả **xác nhận**. | RB_SEL/base; EVAL 0,82189 |
| D18 | — | Hệ thống hai sản phẩm A (L0–L3 điều hòa) và B (L4), đề xuất sau khi thấy EVAL; là kết quả **khám phá**. | EVAL 0,80335; không xác nhận ở NB29 |
| Dataproc | Google Cloud Dataproc | Dịch vụ cụm Spark được quản lý trên Google Cloud. | NB30 có mã sẵn nhưng không chạy (A3) |
| DM test | Diebold–Mariano test | Kiểm định hai dự báo trên cùng một chuỗi có cùng độ chính xác hay không. | Có HAC độ trễ 7 và hiệu chỉnh HLN; D14g tốt hơn SN48 ở 11/11 chuỗi L0–L2 |
| DuckDB | DuckDB | Cơ sở dữ liệu phân tích nhúng, đọc Parquet trực tiếp bằng SQL. | Dashboard đọc bản trích 79,86 MB; khớp NB23b tới 1,06·10⁻¹⁵ |
| Đăng ký trước | Pre-registration | Viết sẵn câu hỏi, tiêu chí và câu kết luận trước khi xem kết quả. | Thẻ `v2-protocol` và `v2-ext-protocol` |
| Điền tiến | Forward fill | Điền khe thiếu bằng giá trị đo ngay trước đó. | Tối đa 2 khe; chỉ 0,0099% số khe được điền |
| Điều hòa | Reconciliation | Sửa các dự báo để chúng cộng khớp theo phân cấp. | MinT-shrink giảm MASE48 L0 từ 0,7636 xuống 0,7042 |
| Độ trễ | Lag | Giá trị của chuỗi ở một thời điểm trước đó. | `lag1`…`lag7` = cùng khe 1–7 ngày trước (V2) |
| ETL | Extract–Transform–Load | Quy trình đọc, biến đổi và ghi dữ liệu. | CSV → Silver → lưới → ROLLUP: 1.716,5 s trên `local[4]` |
| EVAL | Evaluation window | Cửa sổ chỉ dùng để đối chiếu và kiểm định, không dùng để chọn. | 119 origin, 01/11/2013–27/02/2014 (118 được chấm) |
| FIXTURE | Test fixture | Bộ dữ liệu giả nhỏ để chạy thử notebook trước khi chạy thật. | Mọi notebook NB29–36 có chế độ FIXTURE |
| Fold | Fold | Một lần chia tập train/validation theo thời gian. | V1 có winter, summer, autumn; NB29 là fold mùa đông 2012–13 |
| GBM | Gradient boosting machine | Mô hình cộng dồn nhiều cây quyết định, mỗi cây sửa sai của các cây trước. | XGBoost 300 cây, độ sâu 8 |
| GROUPING_ID | GROUPING_ID | Hàm SQL cho biết một dòng ROLLUP thuộc mức tổng hợp nào. | Phân biệt L0, L1, L2, L3 trong một phép ROLLUP |
| HAC | Heteroskedasticity and autocorrelation consistent | Ước lượng phương sai có tính đến tự tương quan. | Newey–West độ trễ 7 trong DM test |
| Holm | Holm–Bonferroni | Thủ tục hiệu chỉnh p khi làm nhiều kiểm định. | NB35: p 0,043 thành 0,347 |
| Horizon (bước dự báo) | Forecast horizon | Khoảng cách từ thời điểm phát hành đến khe được dự báo. | h = 1…48 (ngày hôm sau); h = 1…4 (intraday) |
| Karp–Flatt | Karp–Flatt metric | Ước lượng phần tuần tự từ tăng tốc đo được. | J6: e = 0,361; ETL: −0,089 |
| Khe | Slot | Một khoảng nửa giờ. | 48 khe mỗi ngày; nhãn ở cuối khoảng |
| Khoảng dự báo trượt | Rolling interval | Khoảng dự báo lấy từ quantile phần dư của 28 ngày gần nhất. | Sai lệch coverage giảm từ 0,078 xuống 0,017 |
| local[k] | Spark local mode | Chạy Spark trên một máy với k luồng. | `local[1]`, `local[2]`, `local[4]` trong NB25 |
| Lộ giả lập | Proxy feeder | Nhóm ngẫu nhiên khoảng 50 hộ thay cho lộ hạ áp thật. | 89 lộ, cỡ trung bình 49,07 |
| mapInPandas | mapInPandas | Spark đưa từng phân vùng vào một hàm pandas theo lô. | Chấm GBM bằng booster đã lưu (S2, 6,88 s) |
| MASE48 | Mean absolute scaled error (lag 48) | MAE của mô hình chia cho s48. | GBM L4: 0,9355; SN48 L4: 1,2436 |
| mean_rel | — | ν/s48 của chuỗi; đo độ đều đặn của chuỗi và cũng là trọng số huấn luyện. | Hộ trung vị khoảng 1,69; Total khoảng 18,6 |
| MinT | Minimum trace reconciliation | Phương pháp điều hòa làm tổng phương sai sai số nhỏ nhất. | Bốn biến thể ols, wls, wlsvar, shrink |
| Mô hình local | Local model | Mỗi chuỗi một mô hình riêng. | AutoETS, AutoTheta cho 100 chuỗi L0–L3 |
| Mô hình toàn cục | Global model | Một mô hình học trên mọi chuỗi cùng lúc. | GBM_L4 học 86.088.135 dòng của 4.367 hộ |
| nMAE | Normalised MAE | Tổng sai số tuyệt đối chia cho tổng tải. | D18: 3,05% (L0), 42,57% (L4) |
| Nu (ν) | Mean load | Tải trung bình của chuỗi trên cửa sổ thang đo. | Hộ trung vị 0,1593 kWh; Total 829,03 kWh |
| Origin | Forecast origin | Thời điểm phát hành dự báo. | 00:00 UTC mỗi ngày; SEL 61 origin, EVAL 119 |
| Parquet | Apache Parquet | Định dạng lưu theo cột, có nén và thống kê khối. | 8,54 GB CSV thành 0,53 GB |
| Partition | Partition | Một phần dữ liệu do một tác vụ xử lý, hoặc một thư mục con trên đĩa. | Silver phân vùng `year_month × meter_bucket` |
| Persistence | Persistence | Dự báo bằng giá trị đo gần nhất. | V1: MAE TEST 0,091293 |
| Quantile | Quantile | Giá trị mà một tỷ lệ cho trước của dữ liệu nằm dưới nó. | Quantile 0,1 và 0,9 cho khoảng 80% |
| Rò rỉ thông tin | Data leakage | Dùng thông tin mà lúc phát hành thực tế chưa có. | Chặn bằng `ts_end ≤ origin` và `assert_test_lock` |
| ROLLUP | GROUP BY ROLLUP | Phép SQL sinh mọi mức tổng hợp trong một lần tính. | Lệch cộng khớp lớn nhất 1,36·10⁻¹² kWh |
| s48 | Seasonal-naive scale | MAE của cách "lặp hôm qua" trên cửa sổ thang đo. | Hộ trung vị 0,0944; Total 44,64 |
| Sàn sai số | Error floor (√α₁) | Mức sai số tương đối không giảm thêm dù gộp thêm hộ. | 4,14% [4,04%; 4,24%] |
| SEL | Selection window | Cửa sổ dùng để chọn mô hình, điều hòa và khoảng. | 61 origin, 01/09–31/10/2013 |
| Shrinkage | Shrinkage | Co ma trận ước lượng nhiễu về một dạng đơn giản hơn để ổn định. | Schäfer–Strimmer, λ trung vị 0,472 |
| Shuffle | Shuffle | Bước Spark chuyển dữ liệu giữa các tác vụ theo khóa. | J6: 8 phân vùng nhanh hơn 32 |
| Siêu phân luồng | Hyper-threading (SMT) | Hai luồng logic chia sẻ một lõi vật lý. | NB33: chỉ nhanh hơn 1,08 lần |
| Sign test | Sign test | Kiểm định tỷ lệ chuỗi A thắng B có khác 50% không. | H2: 4.339/4.365 hộ |
| Silver | Silver layer | Tầng dữ liệu đã làm sạch, mỗi khóa một dòng. | 167.811.461 dòng, 513 tệp Parquet |
| SN48 | Seasonal naïve 48 | Dự báo bằng giá trị cùng khe ngày hôm trước. | MASE48 EVAL L0: 1,2755 |
| Spark | Apache Spark | Hệ xử lý dữ liệu phân tán theo mô hình tác vụ song song. | PySpark 4.0.4 |
| Structured Streaming | Structured Streaming | API Spark xử lý dữ liệu đến dần theo batch nhỏ. | Phát lại 7 ngày EVAL, 700 cặp chuỗi × ngày |
| Tăng tốc | Speedup S(k) | Thời gian chạy 1 luồng chia cho thời gian chạy k luồng. | ETL S(4) = 2,20; J6 S(4) = 1,47 |
| Thiên lệch sống sót | Survivorship bias | Kết quả lệch vì chỉ giữ những đối tượng "sống sót" qua bộ lọc. | 568 hộ bị loại chỉ vì EVAL; NB36 |
| ToU | Time-of-Use tariff | Biểu giá điện thay đổi theo thời gian. | 889 hộ ToU, 3.478 hộ Std |
| W\* | Crossover load | Tải nhóm mà ở đó sai số riêng và sai số chung bằng nhau. | Khoảng 655 hộ [572; 760] |
| Winkler | Winkler score | Điểm khoảng dự báo, phạt độ rộng và việc rơi ra ngoài. | Winkler80/s48 L0: 3,457 so với 3,729 |
| XGBoost | XGBoost | Thư viện gradient boosting nhanh, có bản phân tán trên Spark. | 3.4.1, `tree_method = hist` |
