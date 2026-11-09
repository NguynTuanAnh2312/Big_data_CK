# Dựng nhà máy dự báo cho 5.680 chuỗi điện

**Kết luận chính:** cách thiết kế lại đúng nhất là đổi *đơn vị sản phẩm*. V1 giao một mô hình 1 bước cho hộ gia đình. V2 giao một **hệ thống** chạy trên Spark: mỗi ngày, hệ thống tự sinh dự báo day-ahead 48 nửa giờ và intraday 1–4 bước cho toàn bộ khoảng **5.680 chuỗi**. Số chuỗi này gồm khoảng 5.561 hộ, khoảng 110 pseudo-feeder, 8 nhóm Tariff×ACORN, 2 nhóm tariff và 1 chuỗi tổng. Hệ thống tự chấm lại các dự báo bằng backtest rolling-origin hằng ngày, tự chọn mô hình cho từng chuỗi, reconcile để các cấp cộng khớp nhau, đo chính throughput của nó, rồi công bố lên một dashboard vận hành chỉ hiện nhóm từ 5 hộ trở lên. "Forecasting at scale" được hiểu đúng như trong các nguồn gốc: Taylor & Letham nói về nhiều chuỗi, ít chuyên gia và tự gắn cờ dự báo cần xem lại; Amazon nói về một hệ thống end-to-end trên Spark cho hàng triệu mặt hàng ([Taylor & Letham, *The American Statistician* 72(1)](https://econpapers.repec.org/RePEc:taf:amstat:v:72:y:2018:i:1:p:37-45); [Böse et al., PVLDB 10(12)](https://www.vldb.org/pvldb/vol10/p1694-schelter.pdf)). Rubric Big Data công khai cũng chấm đúng các thuộc tính đó: Scalability 20% và Measurements 5% ở TU Delft; ở IU, phần ML bị trừ 80% nếu mô hình không train phân tán ([TU Delft](https://abs-tudelft.github.io/sbd/lab1/rubric.html); [IU](https://firas-jolha.github.io/bigdata/html/bs/BS%20-%20Final%20Project.html)). V2 trả lời bốn câu hỏi có số đo. (1) Sai số giảm theo luật nào khi cộng N hộ, và sàn sai số nằm ở đâu trên LCL. (2) Mô hình local hay global thắng ở từng cấp, và tốn bao nhiêu core-giây cho 1.000 dự báo. (3) Reconciliation lợi ở cấp nào. (4) Dự báo "ngày mai cho cả hệ thống" mất bao lâu, và scaling ra sao. Khoảng trống so với tài liệu là có thật. Bài duy nhất chạy Spark trên LCL chỉ dự báo tải tổng và không đo scaling ([Ali et al. 2024](https://link.springer.com/10.1186/s40537-024-00909-6)). Bài reconciliation xác suất trên smart meter Anh dùng EDRP chứ không dùng LCL, và không báo thời gian chạy ([Ben Taieb et al. 2021](https://orbi.umons.ac.be/bitstream/20.500.12907/32880/1/2020_jasa_hts_prob.pdf)). Luật scaling theo cỡ tổng hợp mới chỉ được đo trên một utility Mỹ ([Sevlian & Rajagopal, IJEPES 98:350–361](https://ibl.kb.nl/article/0000000010209/98/C/13/lang/uk)). Bản mặc định tốn khoảng **25 ngày công**, bản tối thiểu khoảng **11 ngày**. Gần như không cần GPU. Mọi kết quả V1 vẫn hợp lệ và trở thành thành phần intraday cấp hộ của hệ thống.

## 1. Tóm tắt điều hành: sản phẩm là kho dự báo, không phải một mô hình

### Bài toán được định nghĩa lại như một thuộc tính của hệ thống

Phát biểu bài toán của V2 gồm ba thao tác: sinh dự báo, chấm dự báo, và công bố dự báo. **Mỗi ngày D lúc 00:00 GMT, hệ thống dùng dữ liệu đến hết D−1 để sinh dự báo day-ahead cho 48 nửa giờ của ngày D, và sinh dự báo intraday 1–4 bước cuốn chiếu mỗi nửa giờ. Việc này làm cho mọi chuỗi ở mọi cấp phân cấp. Hệ thống chấm lại khi có số thực, tự chọn mô hình theo chuỗi, reconcile, ghi mọi thứ vào một kho Parquet có `run_id`, và công bố lên dashboard.** Câu hỏi nghiên cứu cũng đổi theo. Câu cũ là "mô hình nào có MAE thấp nhất cho một hộ". Câu mới là "ở quy mô này, cấp nào dự báo được, bằng mô hình nào, tốn bao nhiêu". Đơn vị phân tích chuyển từ một mô hình sang một quần thể chuỗi.

Trong cách hiểu này, scale có bốn nghĩa, và nghĩa nào cũng là thuộc tính của hệ thống chứ không của mô hình. Nghĩa thứ nhất là nhiều chuỗi với ít chuyên gia. Taylor & Letham đề xuất kết hợp mô hình cấu hình được với phân tích hiệu năng tự động, có khả năng "automatically flag forecasts for manual review" ([Taylor & Letham](https://peerj.com/preprints/3190.html)). Nghĩa thứ hai là một pipeline end-to-end phân tán. Hệ thống Amazon gồm bốn thành phần ghép lỏng (tích hợp dữ liệu, dự báo, đánh giá, sinh đầu ra) nối với nhau qua filesystem phân tán. Trên 25 máy, runtime tăng tuyến tính từ 232 s lên 832 s khi số mặt hàng tăng từ 1M lên 5M ([Böse et al.](https://www.vldb.org/pvldb/vol10/p1694-schelter.pdf)). Nghĩa thứ ba là lựa chọn local hay global: một mô hình global giữ độ phức tạp cố định khi số chuỗi tăng ([Montero-Manso & Hyndman](https://arxiv.org/abs/2008.00444v3)). Nghĩa thứ tư là backtest tự động, với seasonal naive là baseline bắt buộc ([Uber](https://www.uber.com/blog/forecasting-introduction/)). Ngành điện có đúng hai mẫu kiến trúc này. E-REDES chạy khoảng 200 nghìn chuỗi 15 phút, mỗi chuỗi một mô hình local qua `applyInPandas`, mỗi ngày chọn mô hình có MAE ngày trước thấp nhất, inference khoảng 3 giờ trên 40 node, kèm dashboard "Model Monitoring" ([Databricks Community](https://community.databricks.com/t5/technical-blog/customer-blog-efficient-distributed-energy-load-forecasting-with/bc-p/110903)). AWS dùng một DeepAR global cho mọi công tơ ([AWS](https://aws.amazon.com/blogs/industries/aws-releases-smart-meter-data-analytics-platform)).

### V1 giữ nguyên giá trị, nhưng phần dự báo chưa có quy mô

V1 đã hoàn thành và hợp lệ. LCL 167.932.474 dòng đi qua Spark 4.0.4 local (4 lõi logic, 2 lõi vật lý) thành Silver Parquet 167.811.461 dòng cho 5.561 công tơ, rồi thành Gold 158.779.533 cửa sổ. Parquet nhỏ hơn CSV 10,6× và đọc nhanh hơn 8,4×. `local[4]` đạt speedup khoảng 2,0–2,2×. Gate trên LSTM và LightGBM đạt MAE **0,073953**, so với **0,091293** của persistence, trên TEST 11/2013–02/2014. Như vậy V1 làm tốt phần *dữ liệu* ở quy mô lớn. Phần *dự báo* thì chưa: mô hình train một máy, chỉ có một horizon và một cấp, không có kho dự báo cho toàn bộ hộ, không có backtest lưu thành bảng, không có số đo throughput của chính việc dự báo, và demo chỉ chạy cho một hộ. Bảng sau tóm tắt các thay đổi.

| Trục | V1 | V2 |
|---|---|---|
| Đơn vị sản phẩm | Một mô hình 1 bước | Kho dự báo cho ~5.680 chuỗi × 2 horizon × nhiều mô hình |
| Cấp | Hộ | Total → Tariff → Tariff×ACORN → pseudo-feeder → hộ |
| Horizon | 30 phút (h=1) | Day-ahead h=1..48 (chính); intraday h=1..4 |
| Train | Python một máy, mẫu 5M | Local song song (`applyInPandas`) + GBM global (`SparkXGBRegressor`) |
| Đánh giá | Một split cố định | Rolling-origin hằng ngày: 61 origin để chọn, 119 origin để đánh giá |
| Chọn mô hình | Gate học trọng số | Chọn theo chuỗi từ bảng backtest + cờ review (gate V1 giữ cho intraday) |
| Nhất quán | Không có | Reconciliation BU/TD/MinT, test coherence < 1e−6 |
| Big Data | Benchmark ETL | Throughput, strong/weak scaling, chi phí của *job dự báo* |
| Demo | Nhập lịch sử một hộ | Dashboard 8 trang, nhóm ≥5 hộ, mọi số truy về `run_id` |

### Năm sản phẩm đầu ra và khoảng trống nghiên cứu

V2 giao năm hiện vật kiểm chứng được. Thứ nhất là **kho dự báo**: day-ahead cho cả ~5.680 chuỗi, mỗi mô hình khoảng 32,4 triệu dòng (5.680 × 119 × 48), cộng intraday cấp hộ khoảng 127 triệu dòng cho mỗi mô hình 4 bước. Đầu ra của việc dự báo vì thế lớn ngang dữ liệu đầu vào, và tự nó đã là một bài toán Big Data. Thứ hai là **đường cong sai số theo cỡ tổng hợp trên LCL**, fit theo dạng Sevlian–Rajagopal và có CI bootstrap. Thứ ba là **bảng độ chính xác phân cấp đã reconcile**, có kiểm định theo từng cấp. Thứ tư là **throughput và scaling đo được**: thời gian dự báo ngày mai cho cả hệ thống, speedup, Karp–Flatt và chi phí cho mỗi 1.000 dự báo. Thứ năm là **dashboard vận hành** công khai trên Streamlit Community Cloud.

Khoảng trống được bảo vệ bằng bốn điểm thiếu của các công trình gần nhất. Hệ thống quy mô lớn như của Böse et al. là hệ thống bán lẻ độc quyền, không báo độ chính xác, và tác giả nói không có hệ thống công khai nào để so ([Böse et al.](https://www.vldb.org/pvldb/vol10/p1694-schelter.pdf)). Ali et al. chạy Spark trên đúng LCL (5.567 hộ, hơn 167 triệu bản ghi, Dataproc 1 master + 3 worker), nhưng chỉ dùng MLlib, chỉ dự báo mục tiêu tổng hợp, và **không có số speedup hay runtime theo cỡ dữ liệu của riêng mình** ([Ali et al. 2024](https://link.springer.com/10.1186/s40537-024-00909-6)). Ben Taieb et al. làm reconciliation xác suất trên 1.578 công tơ EDRP, không phải LCL, và không báo runtime ([Ben Taieb et al. 2021](https://orbi.umons.ac.be/bitstream/20.500.12907/32880/1/2020_jasa_hts_prob.pdf)). Luật scaling của Sevlian & Rajagopal đến từ một utility duy nhất (PG&E) với các mô hình không tinh chỉnh ([arXiv 1404.0058](https://arxiv.org/pdf/1404.0058)). Theo các nguồn đã rà, **chưa có công trình nào gộp trong một pipeline tái lập được**: dữ liệu công khai LCL, engine phân tán có số đo throughput và scaling, phân cấp từ hộ lên tổng có reconciliation, và định lượng độ chính xác theo cỡ tổng hợp. Lưu ý là các công trình LCL 2023–2026 có train phân tán chưa được tìm hết. Phát biểu khoảng trống vì vậy phải viết là "theo các nguồn đã rà", không viết là "chưa ai làm".

## 2. Bốn câu hỏi nghiên cứu, mỗi câu một tiêu chí đo được

Tiêu chí thành công được tách làm hai loại. Loại thứ nhất là **tiêu chí hoàn thành**: phép đo được thực hiện đúng giao thức, bất kể kết quả ra sao. Loại thứ hai là **giả thuyết đăng ký trước**: kết quả có thể âm, và kết quả âm vẫn được báo cáo. Cách tách này tránh việc biến "kết quả đẹp" thành điều kiện để đồ án đạt.

| RQ | Câu hỏi | Tiêu chí hoàn thành (đo được) | Giả thuyết đăng ký trước |
|---|---|---|---|
| RQ1 Độ chính xác theo cỡ tổng hợp | Sai số day-ahead (CV(RMSE), nMAE) giảm theo N thế nào trên LCL? Sàn sai số và tải tới hạn W* ở đâu? | ≥15 cỡ N từ 1 đến 5.000, R = 50 tổ hợp mỗi cỡ, 2 mô hình (SN48 và mô hình chọn), fit √(α₀/W^p + α₁) với CI bootstrap 95% cho p, √α₁, W* | H1: p < 1 (cận trên CI của p < 1); √α₁ của day-ahead > 0 |
| RQ2 Local vs global ở quy mô lớn | Ở mỗi cấp, họ local thống kê, GBM global và DL V1 xếp hạng ra sao về MASE48, và tốn bao nhiêu tính toán? | Mọi chuỗi × 119 origin có dự báo của ≥4 họ mô hình; bảng cấp × mô hình có CI; core-giây/1.000 dự báo và thời gian train cho từng họ; tỷ lệ chọn mô hình theo cấp | H2: GBM global có MASE48 thấp hơn SN48 ở L4 (sign test trên các hộ, Holm) |
| RQ3 Lợi ích reconciliation theo cấp | BU, TD, MinT thay đổi MASE48 so với base ở mỗi cấp bao nhiêu? | Coherence max |ŷ_cha − Σŷ_con| < 1e−6 ở mọi origin; bảng ΔMASE% theo cấp × phương pháp kèm kiểm định | H3: MinT-wls_struct ≤ base ở L3 (kiểm định chính, đăng ký trước) |
| RQ4 Throughput và scaling | Dự báo "ngày mai cho toàn hệ thống" mất bao lâu? Scaling theo lõi, partition và số chuỗi ra sao? | J6 (một origin, mọi chuỗi, mô hình đã chọn, reconcile, ghi) đo ≥5 lần, CI95 của median trong ±5%; strong scaling `local[1/2/4]`, weak scaling, size-up; Karp–Flatt với p = 4 và p = 2 | Mục tiêu thiết kế (không dựa trên benchmark nào): J6 < 60 phút trên `local[4]` |

Có hai tiêu chí ngang hàng với bốn RQ. **Sản phẩm**: dashboard công khai chạy được, mọi con số truy được về `run_id`, và quy tắc ≥5 hộ có test tự động. **Tái lập**: một lệnh (NB28) tái tạo mọi bảng và hình từ các bảng lõi. Cả hai đều có thể kiểm bằng nhị phân đạt/không đạt.

## 3. Thiết kế đích: chín tầng, sáu bảng lõi, một quy ước thời gian

### 3.1 Sơ đồ phân tầng

```
┌──────────────────────────────────────────────────────────────────────────────────────────┐
│ T0 NGUỒN     LCL CSV 167,9M dòng │ informations_households │ Tariffs.xlsx │ Open-Meteo GMT │ bank holidays │
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ T1 BRONZE/SILVER [V1, giữ]  Spark → silver/readings (LCLid, ts_end, kwh) 167,8M, 5.561 công tơ │
│ T1' GOLD V1 [giữ]  158,8M cửa sổ → chỉ dùng cho thành phần intraday V1                    │
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ T2 SERIES LAYER (NB17–18)                                                                │
│   panel cố định → lưới đầy đủ (sequence+explode, ffill ≤2 khe) → dim_household(feeder_id)│
│   rollup(tariff, acorn_grp, feeder_id) ∪ L4 → gold/series_all_levels (~5.680 chuỗi, ~49M) │
│   S (CSR ~5.680×5.561) + tags + dim_series(mase_scale, weights)                          │
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ T3 FEATURE LAYER (NB21)  Spark window: lags ≥48 / lags từ origin; lịch; tĩnh; tariff;    │
│   thời tiết (ablation) → gold/features_dayahead, gold/features_intraday                  │
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ T4 MODEL LAYER                                                                           │
│   (a) LOCAL  groupBy(unique_id).applyInPandas(statsforecast n_jobs=1): SN48, SN336, SWA, │
│       AutoETS, AutoTheta, MSTL[48,336]         — mọi cấp (L4: chỉ mô hình rẻ)            │
│   (b) GLOBAL SparkXGBRegressor(num_workers=4): GBM-L4 (hộ) + GBM-agg (L0–L3, y/n_hộ)     │
│       [dự phòng: DistributedMLForecast lags≥48 | LightGBM một máy đọc Parquet]           │
│   (c) INTRADAY V1  LSTM/gate h=1 (dự báo TEST V1 chuyển schema) + GBM h=1..4 từ origin   │
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ T5 BACKTEST ENGINE (NB19)  origins hằng ngày 00:00 GMT: SEL 61 (T9–T10/2013),            │
│   EVAL 119 (01/11/2013–27/02/2014); metrics store bằng Spark join + groupBy              │
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ T6 SELECTION + RECONCILIATION (NB23)  chọn theo chuỗi trên SEL → groupBy(origin).        │
│   applyInPandas(HierarchicalReconciliation: BU, TD, MinTSparse ols/wls_struct,           │
│   MinT wls_var; mint_shrink pilot) → khoảng thực nghiệm theo (cấp × h-bucket)            │
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ T7 STORES  forecasts │ eval │ selection │ reconcile_diag │ agg_curve │ runs  (Parquet)    │
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ T8 SERVING (NB26)  Spark → serve/*.parquet (chỉ L0–L3, n_hộ ≥5, <100 MB) → DuckDB        │
│   → Streamlit 8 trang (Community Cloud) │ FastAPI /forecast (local, tùy chọn)            │
│   │ streaming replay foreachBatch → monitor/ (tùy chọn)                                  │
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ T9 OBSERVABILITY  runs registry (git_sha, protocol_tag, cấu hình, wall_s, stage metrics) │
│   sparkMeasure StageMetrics hoặc event log + REST API; setJobGroup cho mọi job           │
└──────────────────────────────────────────────────────────────────────────────────────────┘
```

Thiết kế này gộp ba mẫu thực hành được ghi nhận. Mẫu thứ nhất là local song song bằng `applyInPandas`, với kết quả union, đóng dấu ngày chạy rồi append ([Databricks](https://databricks.com/blog/2021/04/06/fine-grained-time-series-forecasting-at-scale-with-facebook-prophet-and-apache-spark-updated-for-spark-3.html)). Mẫu thứ hai là global train phân tán. Mẫu thứ ba là bộ bảng đầu ra kiểu Many Model Forecasting: `scoring_output`, `evaluation_output`, `model_output`, `reconciliation_output` ([Databricks MMF](https://github.com/databricks-industry-solutions/many-model-forecasting)). Điều kiện "scalable" theo TU Delft được dùng làm luật thiết kế. Không bước nào được `collect()` dữ liệu cấp chuỗi về driver, ngoại trừ hai bảng nhỏ: `dim_household` (5.561 dòng) và ma trận S. Mỗi job phải ghi chú bước nào gây shuffle và vì sao. Rubric đó cho điểm tối đa phần scalability khi có các chú thích này ([TU Delft](https://abs-tudelft.github.io/sbd/lab1/rubric.html)).

### 3.2 Hợp đồng dữ liệu và quy ước thời gian

Mọi phép nối đều dựa trên quy ước thời gian, nên quy ước này được cố định thành hợp đồng. DateTime của LCL là **GMT, không chỉnh theo BST**, và mỗi giá trị là kWh **của nửa giờ trước nhãn**. Bản 4TU (chỉ có năm 2013) nói rõ điều này, và hai mốc đầu, cuối của bản đó (`2013-01-01 00:30` đến `2014-01-01 00:00`) khớp với quy ước end-of-interval ([4TU](https://doi.org/10.4121/FBBE775B-48D8-469F-A39B-B64488BFD6FD)). Trang London Datastore không nói gì về múi giờ ([London Datastore](https://data.london.gov.uk/dataset/smartmeter-energy-use-data-in-london-households)). Vì vậy NB17 kiểm lại bằng thực nghiệm trên bốn ngày chuyển giờ: mỗi ngày GMT phải có tối đa 48 khe.

| Khái niệm | Định nghĩa trong mã |
|---|---|
| `ts_end` | Nhãn gốc, kiểu `TimestampNTZ`, hiểu là UTC; đặt `spark.sql.session.timeZone=UTC` |
| `ts_start` | `ts_end − 30 phút`; ngày của số đo là `to_date(ts_start)`, nên số đo nhãn 00:00 thuộc ngày hôm trước |
| `slot` | `(hour(ts_start)·60 + minute(ts_start))/30` ∈ 0..47 trên lưới GMT; đặc trưng lịch lấy từ `ts_start_local = from_utc_timestamp(ts_start, 'Europe/London')` |
| Origin day-ahead | `origin = D 00:00 UTC`. Tập thông tin là mọi dòng có `ts_end ≤ origin`. Mục tiêu là `ds = D 00:30 … D+1 00:00`, với `h = (ds − origin)/1800 s` ∈ 1..48 |
| Origin intraday | Mỗi nửa giờ o; tập thông tin `ts_end ≤ o`; mục tiêu `o + 30·h` phút, h ∈ 1..4 |
| Đơn vị | kWh mỗi nửa giờ. kW = kWh × 2, chỉ dùng khi hiển thị và khi đối chiếu với Sevlian |
| Thời tiết | Open-Meteo Historical (ERA5), `timezone=GMT`, điểm (51,51; −0,13). Khe `ds` nhận thời tiết của giờ `floor_hour(ds − 30 phút)`. Không nội suy giờ sang nửa giờ |
| Tariff dToU | Mức giá của khe mục tiêu được báo lúc 08:00 D−1, nên là future covariate hợp lệ cho origin D 00:00. Chỉ áp cho hộ `ToU` trong năm 2013; năm 2014 không có tín hiệu |
| Khóa và kiểu | `(unique_id, ds)` duy nhất; `y ≥ 0`; mọi nối dims dùng `validate='m:1'` |

Thời tiết và tariff cần thêm hai chú thích. Open-Meteo cung cấp ERA5 từ 1940, múi giờ mặc định GMT, và có `temperature_2m`, `apparent_temperature` cùng các biến khác ([Open-Meteo](https://open-meteo.com/en/docs/historical-weather-api)). Đây là **dữ liệu tái phân tích**, nên thời tiết thực đo của ngày D là thông tin "oracle" đối với day-ahead. Haben et al. cảnh báo rằng phần lớn các bài báo dùng thời tiết quan trắc thay cho thời tiết dự báo, làm độ chính xác bị lạc quan ([Haben et al.](https://ar5iv.labs.arxiv.org/html/2106.00006)). Vì thế mô hình chính không dùng thời tiết của ngày D. Thời tiết chỉ xuất hiện trong một ablation có nhãn "oracle weather". Về tariff, LCL gửi tín hiệu giá lúc 08:00 ngày hôm trước, với ba mức High 67,20, Default 11,76 và Low 3,99 p/kWh ([LCL Close Down Report](https://www.ofgem.gov.uk/sites/default/files/docs/lcl_close_down_report_0.pdf)). Cột và múi giờ của `Tariffs.xlsx` chưa đọc được [CHƯA KIỂM]. NB17 kiểm bằng cách đếm số dòng của năm 2013: 17.520 dòng nghĩa là tệp theo GMT nửa giờ.

Mỗi bảng có **test hợp đồng** chạy trong CI trên một mẫu vàng (50 công tơ × 2 tuần). Các test gồm: khóa duy nhất; lưới đầy đủ (đúng 48 khe mỗi ngày trong panel); coherence (|cha − Σcon| < 1e−6); không có dòng nào có `ts_end > origin` trong tập thông tin của bất kỳ origin nào; và đúng schema Parquet (kiểu, nullability).

### 3.3 Tầng chuỗi: một bảng dài cho mọi cấp

Tầng chuỗi dựng `gold/series_all_levels` hoàn toàn bằng Spark, theo bốn bước.

1. Lưới đầy đủ: `F.sequence(start, end, INTERVAL 30 MINUTES)` + `explode`, cross join với các công tơ trong panel (khoảng 5.561 × 8.600 khe ≈ 48M dòng), rồi left join số đo.
2. Điền khoảng trống ngắn: `F.last('kwh', ignorenulls=True).over(w.rowsBetween(-2, 0))` chỉ điền tối đa 2 khe. Khoảng trống dài hơn vẫn là null và làm công tơ bị loại khỏi panel.
3. Gắn thuộc tính hộ: `F.broadcast(dim_household)` gắn tariff, nhóm ACORN và feeder mà không phải shuffle 167,8M dòng.
4. Tổng hợp: một lần `rollup(tariff, acorn_grp, feeder_id)` sinh các grouping set của L0–L3 trong một shuffle, và `grouping_id()` cho biết cấp. Kết quả được union với L4.

Định danh mang cấu trúc phân cấp, ví dụ `Total/ToU/Affluent/F003/MAC000123`, nên `tags` dựng lại rất đơn giản. Bảng ghi `partitionBy('level')`, sort theo `unique_id, ds`. Tổng cộng khoảng 5.680 chuỗi × 8.600 khe ≈ 49M dòng, vừa với local mode. Ma trận S và `tags` dựng trên driver từ `dim_household` (5.561 dòng) bằng `aggregate(df, spec, sparse_s=True)` của hierarchicalforecast. Hàm này trả về một `SMatrix` giữ S thưa và chỉ tạo mảng dense khi cần. Kết quả truyền thẳng vào `reconcile()` được ([HF at scale](https://nixtlaverse.nixtla.io/hierarchicalforecast/examples/hierarchicalforecastingatscale.html.md)). S cỡ khoảng 5.680 × 5.561, mỗi cột khoảng 5 phần tử khác 0 (khoảng 28 nghìn), nên dạng thưa là lựa chọn tự nhiên. Không chạy `aggregate()` trên panel 167,8M dòng, vì như vậy phải đưa dữ liệu về pandas/polars trên driver.

### 3.4 Tầng mô hình: ba họ, một schema đầu ra

**Họ local** dùng `groupBy('unique_id').applyInPandas(fn, schema)`. Bên trong `fn` là một `StatsForecast(models, freq='30min', n_jobs=1)`. Đặt `n_jobs=1` để không lồng song song bên trong UDF. Theo tài liệu Spark 4.0, grouped map "requires a full shuffle", và mọi dữ liệu của một nhóm được nạp hết vào bộ nhớ ([pyspark group_ops 4.0.1](https://spark.apache.org/docs/4.0.1/api/python/_modules/pyspark/sql/pandas/group_ops.html)). `maxRecordsPerBatch` không chia nhỏ nhóm ([Databricks](https://docs.databricks.com/aws/en/pandas/pandas-function-apis)). Ở đây mỗi nhóm chỉ là một chuỗi khoảng 8.600 dòng (khoảng 140 KB), nên rủi ro thật nằm ở *chênh lệch thời gian CPU giữa các nhóm*, không nằm ở bộ nhớ. Lặp qua các origin được làm *bên trong* `fn`, để lịch sử của mỗi chuỗi chỉ phải gửi đi một lần. Còn một đường ngắn hơn: truyền thẳng Spark DataFrame vào `StatsForecast.forecast(df=sdf, h=48, level=[80,95])` và nhận về Spark DataFrame qua Fugue ([statsforecast Spark](https://nixtlaverse.nixtla.io/statsforecast/docs/distributed/spark.html.md)). Tuy vậy, trang đó không có ví dụ `cross_validation` và không nói gì về partitioning. Vì thế đường này chỉ dùng trong pilot để so tốc độ.

```python
OUT = ("run_id string, horizon_type string, model string, reconciler string, level tinyint, "
       "unique_id string, origin timestamp_ntz, ds timestamp_ntz, h smallint, yhat float, "
       "lo80 float, hi80 float, lo95 float, hi95 float, status string")
def fit_local(key, pdf):                       # một chuỗi, mọi origin
    sf = StatsForecast(models=MODELS[level_of(key)], freq="30min", n_jobs=1)
    out = []
    for origin in ORIGINS:                      # vòng lặp origin tường minh, dễ kiểm toán
        hist = pdf[(pdf.ds <= origin) & (pdf.ds > origin - TRAIN_WIN)]
        try:    fc = sf.forecast(df=hist, h=48, level=[80, 95]); status = "ok"
        except Exception: fc = seasonal_naive(hist, 48); status = "fallback_sn48"
        out.append(melt_to_long(fc, origin, status))  # wide → long theo schema OUT
    return pd.concat(out)
sdf.repartition(16, F.xxhash64("unique_id")).groupBy("unique_id").applyInPandas(fit_local, OUT)
```

Vòng lặp origin tường minh tốn nhiều lần fit hơn `cross_validation(..., step_size=48, refit=7)`, nhưng kiểm toán dễ hơn, vì origin được đặt đúng 00:00. Theo tài liệu, `cross_validation` đặt cutoff tính ngược từ cuối dữ liệu. `refit` nhận kiểu bool hoặc int, và khi `refit` không phải `True` thì mô hình phải có `forward` ([statsforecast core](https://nixtlaverse.nixtla.io/statsforecast/src/core/core.html.md)). Việc AutoETS và MSTL có `forward` hay không thì [CHƯA KIỂM]. Cách làm được chốt như sau. Refit hằng tuần trên cửa sổ 8 tuần gần nhất (`TRAIN_WIN = 2.688` khe). Giữa hai lần refit, dùng `forward` nếu mô hình có; nếu không, fit lại mỗi origin cho các mô hình rẻ. Partition dùng hash `xxhash64(unique_id)`, không dùng `repartitionByRange`. Lý do: định danh có tiền tố phân cấp sẽ dồn mọi chuỗi tổng hợp (là các chuỗi tốn CPU nhất) vào cùng một range.

**Họ global GBM** tính đặc trưng bằng window Spark, rồi train `xgboost.spark.SparkXGBRegressor`. `features_col` nhận thẳng một danh sách tên cột, `num_workers` quy định số task train song song, và XGBoost "repartitions the input to `num_workers`" ([XGBoost Spark](https://xgboost.readthedocs.io/en/stable/tutorials/spark_estimator.html)). Day-ahead dùng **một mô hình cho cả 48 bước**. Lý do là mọi lag ≥ 48 của mọi khe trong ngày D đều đã biết tại origin D 00:00. Ví dụ, với ds = D+1 00:00, lag 48 là D 00:00 ≤ origin. Mô hình vì vậy là direct, không cần đệ quy. Có hai mô hình. GBM-L4 train trên các hộ. GBM-agg train trên khoảng 120 chuỗi L0–L3, với mục tiêu chuẩn hóa `y/n_households` rồi nhân ngược lại khi dự báo. Phương án dự phòng là `DistributedMLForecast`, nhưng có một điểm cần biết. Bản phân tán **không hỗ trợ `max_horizon`** (Nixtla trả lời "it's not currently possible"), và `predict()` của nó chạy đệ quy ([Nixtla thread](https://linen.nixtla.io/t/22669738/is-it-somehow-possible-to-use-max-horizon-arg-in-distributed); [mlforecast distributed](https://nixtlaverse.nixtla.io/mlforecast/distributed.forecast.html.md)). Giới hạn `lags` ở mức ≥ 48 bảo đảm phép đệ quy không bao giờ dùng lại dự báo của chính nó trong 48 bước, nên về bản chất vẫn là direct. Bản phân tán cũng yêu cầu mỗi chuỗi nằm trọn trong một partition và `unique_id` phải là chuỗi ký tự ([mlforecast quick start](https://nixtlaverse.nixtla.io/mlforecast/docs/getting-started/quick_start_distributed.html.md)).

```python
feats = [f"lag{k}" for k in (48,96,144,192,240,288,336)] + ["sameslot_mean7","sameslot_std7",
         "dm1_mean","dm1_max","d7_mean","slot","dow","is_weekend","is_holiday","xmas",
         "h","acorn_idx","tariff_idx","hh_mean_tr","hh_std_tr","price_level"]   # price_level: chỉ ToU-2013
xgb = SparkXGBRegressor(features_col=feats, label_col="y", num_workers=4, tree_method="hist",
                        max_bin=256, missing=float("nan"), objective="reg:absoluteerror")  # [CHƯA KIỂM tên objective]
model = xgb.fit(train_df.sample(fraction=FRAC, seed=SEED))   # FRAC ∈ {0,1; 0,3; 1,0}: đường cong dữ liệu
```

**Họ intraday V1** dùng lại hai thứ. Thứ nhất là dự báo TEST V1 của LSTM và gate cho h=1, chuyển sang schema chung. Đây là 27,7 triệu cửa sổ trên 5.193 công tơ, đã có sẵn và chỉ cần ánh xạ cột. Thứ hai là một GBM intraday, với h là đặc trưng và các lag đo từ origin (y tại o, o−1, o−2, o−3, cùng khe hôm qua, cùng khe tuần trước). Ở các cấp tổng hợp, intraday được lấy bằng bottom-up (cộng dự báo của các hộ).

### 3.5 Backtest engine: origin hằng ngày, metrics bằng Spark

Engine nhận ba đầu vào: một lịch origin, một họ mô hình và một `run_id`. Nó ghi vào `forecasts`, sau đó chạy một job metrics riêng. Job này join `forecasts` với `series_all_levels` theo `(unique_id, ds)`, rồi `groupBy(run_id, horizon_type, model, reconciler, level, unique_id, origin, h_bucket)` để tính các *tổng đủ* (sufficient statistics). Có tổng đủ thì mọi chỉ số pooled ở mục 6 tính lại chính xác được mà không phải quét lại kho dự báo. Lịch origin được chốt như sau. **SEL** gồm 61 origin hằng ngày từ 01/09/2013 đến 31/10/2013, dùng để chọn mô hình, hiệu chỉnh khoảng dự báo và chọn tham số. **EVAL** gồm 119 origin hằng ngày từ 01/11/2013 đến 27/02/2014. Ngày 28/02/2014 bị bỏ vì dữ liệu ngày đó không đầy đủ. Hewamalage et al. coi rolling origin là thiết lập thực tế nhất. Họ lưu ý rằng một origin cố định chỉ cho một dự báo cho mỗi bước ([Hewamalage et al.](https://ar5iv.labs.arxiv.org/html/2203.10716)).

### 3.6 Reconciliation: song song theo origin

Mỗi origin độc lập với các origin khác. Vì vậy reconciliation chạy dưới dạng `forecasts.filter(...).groupBy('origin').applyInPandas(reconcile_fn)`, với S (CSR) và `tags` được broadcast. Mỗi nhóm có khoảng 5.680 × 48 ≈ 273 nghìn dòng (khoảng 10 MB), và các nhóm có cỡ bằng nhau, nên không bị skew. API là `HierarchicalReconciliation(reconcilers).reconcile(Y_hat_df, tags, S_df, Y_df, ...)`, trong đó `S_df` nhận `SMatrix`. Phương pháp nào cần dữ liệu in-sample thì `Y_df` phải có các cột đó. Riêng `bootstrap_reconcile` chỉ nhận `Frame`, không nhận `SMatrix` ([HF core](https://nixtlaverse.nixtla.io/hierarchicalforecast/core.html.md)). Danh mục reconciler được chốt theo đúng giới hạn của thư viện.

| Reconciler | Lớp | Cần in-sample | Vai trò |
|---|---|---|---|
| BU | `BottomUpSparse()` (đã kiểm hiệu năng đến khoảng 20 nghìn chuỗi) | Không | Mặc định |
| TD | `TopDownSparse(method='forecast_proportions')` | Không | Đối chứng |
| MinT-ols | `MinTraceSparse(method='ols')` | Không | Mặc định |
| MinT-wls_struct | `MinTraceSparse(method='wls_struct')` | Không | **Kiểm định chính (H3)** |
| MinT-wls_var | `MinTraceSparse(method='wls_var')` | Có (phương sai residual) | Thứ cấp |
| MinT-shrink | `MinTrace(method='mint_shrink')` (dense) | Có (hiệp phương sai đầy đủ) | **Pilot** trên 20 origin |

`MinTraceSparse` **chỉ hỗ trợ `ols`, `wls_struct`, `wls_var`**. Nó dùng bộ giải lặp `bicgstab`, và kết quả "not guaranteed to match the dense MinTrace exactly" ([HF methods](https://nixtlaverse.nixtla.io/hierarchicalforecast/methods.html)). `mint_shrink` và `mint_cov` tính một ma trận hiệp phương sai n×n đầy đủ, nên chi phí tăng theo bậc hai ([HF at scale](https://nixtlaverse.nixtla.io/hierarchicalforecast/examples/hierarchicalforecastingatscale.html.md)). Với n = 5.680, ma trận này có khoảng 32,3 triệu phần tử, tức khoảng 258 MB float64 cho mỗi origin. Với 4 task chạy đồng thời, tổng khoảng 1 GB cộng overhead. Như vậy làm được, nhưng phải pilot trước. Residual "in-sample" được lấy từ các dự báo day-ahead của **28 origin ngay trước origin đang xét**. Ở các origin EVAL đầu tiên, các origin trước đó là origin SEL. Cách này không dùng thông tin sau origin, và residual là residual h-bước thật của chính hệ thống. Bản chất toán học: ỹ = S G ŷ. Với BU, G = [0 | I]. Với OLS, G = (S′S)⁻¹S′. Với WLS, W = diag(S·1). Với MinT, G = (S′W⁻¹S)⁻¹S′W⁻¹ ([MinT, JASA 2019](https://econpapers.repec.org/RePEc:taf:jnlasa:v:114:y:2019:i:526:p:804-819)). Tên cột đầu ra (kiểu `GBM/MinTrace_method-ols`) mới chỉ được suy ra từ nhãn timing trong tài liệu [CHƯA KIỂM]. Vì thế `reconcile_fn` phải đổi tên chúng về cột `reconciler` của schema chung.

### 3.7 Kho dự báo và kho chỉ số: schema chính xác

| Bảng | Cột (kiểu) | Phân vùng / sắp xếp | Cỡ ước tính |
|---|---|---|---|
| `series_all_levels` | unique_id string, level tinyint, ds timestamp_ntz, y float, n_meters int, n_expected int, is_complete boolean | `level` / sort `unique_id, ds` | ~49M dòng |
| `dim_series` | unique_id, level, parent_id, tariff, acorn_grp, feeder_id, n_households int, mean_load_train float, s48_mae float, s48_mse float, energy_28d float, is_public boolean | — | ~5.680 |
| `forecasts` | run_id, horizon_type ('dayahead'/'intraday'), model, reconciler ('base','BU','TD','MinT-ols','MinT-wls','MinT-wlsvar','MinT-shrink'), level, unique_id, origin, ds, h smallint, yhat float, lo80, hi80, lo95, hi95 float, interval_method string, status string | `horizon_type / model / origin_month` / sort `unique_id, origin, ds`; ZSTD | 32,4M dòng mỗi mô hình day-ahead; ~127M mỗi mô hình intraday h=1..4 ở L4 |
| `eval` | run_id, horizon_type, model, reconciler, level, unique_id, origin, h_bucket ('01-12','13-24','25-36','37-48','all'; intraday '1'..'4'), n int, sae, sse, say (Σ\|y\|), sy, cov80_hits, cov95_hits, pinball_sum, winkler80_sum double | `horizon_type / model` | ~5.680 × 180 origin × 5 bucket × ~12 biến thể ≈ 60M dòng |
| `eval_level` | run_id, model, reconciler, level, h_bucket, window ('SEL','EVAL'), metric, value, ci_lo, ci_hi, n_series, n_origins | — | vài nghìn |
| `selection` | run_id, unique_id, level, horizon_type, chosen_model, score_mase48, runner_up, sn48_score, rule ('best','parsimony','fallback'), flag_review boolean, flag_date | — | ~5.680 |
| `reconcile_diag` | run_id, origin, reconciler, max_coherence_err, base_incoh_L0..L3, wall_s | — | ~119 × 6 |
| `agg_curve` | run_id, seed, N int, draw_id int, model, W_mean_kwh float, cv_rmse, nmae, mase48 float | — | ~1.000 × 2 |
| `runs` | run_id, git_sha, protocol_tag, job, stage, master, cores_logical, cores_physical, shuffle_partitions, input_partitions, aqe_coalesce boolean, n_series, n_origins, n_rows_in, n_rows_out, rep, cold_warm, wall_s, executorRunTime_ms, executorCpuTime_ms, jvmGCTime_ms, shuffleBytesWritten, peakExecutionMemory, series_per_s, forecasts_per_s, start_ts, env_json, event_log_path | — | vài trăm |

Bảng này có ba quy tắc vật lý. (1) **Không bao giờ phân vùng theo `unique_id`**, vì 5.680 thư mục sẽ sinh ra vô số tệp nhỏ. (2) Dự báo lưu bằng float32 để giảm một nửa dung lượng. (3) Ghi với `spark.sql.sources.partitionOverwriteMode=dynamic` và `mode('overwrite')`, để chạy lại một mô hình hoặc một tháng thì chỉ thay đúng phân vùng đó. Nhờ vậy job idempotent. Riêng `runs` thì luôn append. Toàn bộ kho day-ahead với khoảng 9 biến thể (5 base cộng 4 reconciled) có khoảng 290 triệu dòng. Cộng thêm intraday, kho dự báo lớn hơn bảng Silver đầu vào.

### 3.8 Serving, dashboard và quan sát hệ thống

Có ba lớp phục vụ. Lớp thứ nhất là một job Spark (NB26) sinh `serve/*.parquet`. Job này chỉ lấy các chuỗi L0–L3 có `n_households ≥ 5`, chỉ lấy mô hình được chọn cộng SN48 và các bản BU/MinT, cùng các bảng chỉ số đã tổng hợp. Tổng cộng khoảng 2,1 triệu dòng dự báo, ước tính dưới 100 MB; con số thật phải đo ở NB26. Lớp thứ hai là Streamlit đọc các tệp đó qua một kết nối DuckDB in-process. DuckDB đẩy cả phép chọn cột lẫn bộ lọc xuống bước quét Parquet, và dùng zonemap min/max để bỏ qua các row group không liên quan ([DuckDB 2.0 Parquet](https://duckdb.org/docs/2.0/data/parquet/overview.html)). Lớp thứ ba, tùy chọn, là FastAPI chạy local. Lớp quan sát gồm bảng `runs` và Spark event log (`spark.eventLog.enabled=true`, lưu trữ theo `run_id`). Stage metrics lấy bằng sparkMeasure (`StageMetrics(spark).begin()/end()`). Công cụ này báo elapsedTime, executorRunTime, executorCpuTime, jvmGCTime, shuffle bytes và peakExecutionMemory. Nó có ba giới hạn: chỉ đo task thành công, không đo thời gian chờ I/O, và buffer dữ liệu trên driver ([sparkMeasure](https://github.com/LucaCanali/sparkMeasure)). Mọi job đều đặt `setJobGroup(job, mô tả)`, để Spark UI và event log mang nhãn khớp với bảng `runs`.

## 4. Phân cấp năm tầng: pseudo-feeder ngẫu nhiên có phân tầng và panel cố định

### Năm tầng, trong đó một tầng là proxy có dán nhãn

| Tầng | Nút (ước tính, đo ở NB18) | Nguồn | Use case | Chỉ số chính |
|---|---|---|---|---|
| L0 Total | 1 | Tổng panel | Thay cho cân bằng cung/cầu của mẫu | nMAE, CV(RMSE), MASE48; MAPE chỉ để so với tài liệu |
| L1 Tariff | 2 (Std, ToU) | `stdorToU` | Thiết kế giá, đánh giá DR | như L0, cộng sai số trong ngày sự kiện High/Low 2013 |
| L2 Tariff × nhóm ACORN | 8 (2 × {Affluent, Comfortable, Adversity, Other/U}) | `Acorn_grouped` | Đặc trưng nhóm khách hàng | nMAE, MASE48 |
| L3 Pseudo-feeder | ~108–111 | Ngẫu nhiên có seed trong mỗi ô L2 | Proxy LV feeder: cảnh báo đỉnh, kế hoạch lưới | nMAE, MASE48, sai số đỉnh ngày, coverage |
| L4 Hộ | ≤5.561 (trong panel) | LCLid | Bất thường, top-N rủi ro | MAE (kWh), MASE48, RMSSE48; **không dùng MAPE** |

Hai tầng tariff và ACORN là cấu trúc thật của dữ liệu. Khoảng 1.100 hộ dToU, khoảng 4.500 hộ trả giá cố định 14,228 p/kWh ([London Datastore](https://data.london.gov.uk/dataset/smartmeter-energy-use-data-in-london-households)). Nhóm ACORN gồm Affluent, Comfortable và Adversity. Nhãn thiếu hoặc "U" được gộp thành nhóm Other/U. LCL **không có ánh xạ feeder công khai**. Vì vậy L3 là pseudo-feeder, cỡ khoảng 50 hộ. Đây đúng là cỡ trung bình của một LV feeder theo Haben et al.: "consist on average of about 50 households" ([Haben et al.](https://ar5iv.labs.arxiv.org/html/2106.00006)). Trong báo cáo và trên dashboard, L3 luôn mang nhãn "proxy, không phải feeder thật".

### Pseudo-feeder: ngẫu nhiên có seed, phân tầng theo ô Tariff×ACORN

Pseudo-feeder được tạo **phân tầng bắt buộc**, tức là chia trong từng ô Tariff × ACORN. Lý do là reconciliation cần một phân cấp *chặt*: mỗi feeder phải nằm trọn trong một nút L2 thì S mới hợp lệ. Thêm nữa, `TopDownSparse` báo lỗi khi phân cấp không chặt ([HF methods](https://nixtlaverse.nixtla.io/hierarchicalforecast/methods.html)). Thuật toán chạy tất định. Đầu tiên đánh số `rn = row_number() over (partition by tariff, acorn_grp order by xxhash64(LCLid, SEED))`, rồi gán `feeder_idx = floor((rn−1)/50)`. Nếu feeder cuối của một ô có ít hơn 25 hộ, nó bị gộp vào feeder liền trước. Nhờ vậy mọi feeder có từ 25 đến 74 hộ, và đa số có đúng 50. Một ô L2 có dưới 50 hộ trở thành đúng một feeder. Một ô có dưới 5 hộ (có thể xảy ra ở ToU × Other/U) bị gộp vào ô Other/U của tariff đó, để giữ quy tắc riêng tư. Seed chính (`SEED = 20131101`) được ghi vào `runs` và vào giao thức.

Cách làm này đổi tính thực tế lấy tính hợp lệ, và cần nói rõ cái giá. Feeder thật trộn nhiều tầng lớp xã hội và có tương quan không gian. Pseudo-feeder phân tầng thì đồng nhất hơn về ACORN và tariff, và không có tương quan vị trí. Hệ quả là sai số ở N ≈ 50 của feeder thật có thể khác. Có hai kiểm tra độ vững, đều rẻ. (a) Chạy thêm 2 seed phân công feeder. Ở hai seed này chỉ chấm SN48, BU(GBM-L4) và AutoETS, rồi báo độ phân tán của MASE48 ở L3 giữa 3 seed. (b) Đặt các pseudo-feeder lên đường cong tổ hợp *không* phân tầng ở mục 6, xem chúng có nằm trong dải N = 50 không. Nếu nằm trong dải, việc phân tầng không làm L3 dễ hay khó hơn tổ hợp ngẫu nhiên.

### Quy tắc đầy đủ: panel cố định là chính, panel động là độ nhạy

**Panel chính** là panel cố định. Một hộ vào panel khi có độ phủ ≥ 95% trên các khe từ 01/09/2013 đến 27/02/2014, và không có khoảng trống nào dài hơn 2 khe sau khi đã forward-fill tối đa 2 khe. Lợi ích: mọi (công tơ, khe) đều tồn tại, nên tổng là chính xác và S·b đúng bằng chuỗi tổng ở mọi khe. Bảng `series_all_levels` vẫn lưu `n_meters` và `n_expected`, và test hợp đồng yêu cầu hai cột này bằng nhau ở mọi khe của panel. **Cấm co giãn ngầm** kiểu `sum × n_expected / n_meters`, vì nó phá coherence. Panel cố định có hai cái giá, và cả hai phải khai báo. Thứ nhất, số hộ thực tế có thể nhỏ hơn 5.561. NB17 đo con số này, và báo cáo phải ghi. Thứ hai, độ phủ được tính cả trên cửa sổ đánh giá, nên việc chọn hộ có *một chút thiên lệch sống sót*: biết trước hộ nào còn dữ liệu đến cuối. NB17 phải báo cụ thể có bao nhiêu hộ bị loại *chỉ vì* khoảng trống trong cửa sổ EVAL. Con số đó chính là độ lớn của thiên lệch.

**Panel động** là phép kiểm độ nhạy, và chỉ làm ở L0. Chuỗi tổng ở đây gồm mọi công tơ đang báo số, giống cách UKPN ghi "the count of smart meters contributing" cho từng bản ghi và loại thiết bị không liên lạc được khỏi phép tổng ([UKPN Open Data](https://ukpowernetworks.opendatasoft.com/explore/dataset/ukpn-smart-meter-consumption-lv-feeder)). Mục tiêu dự báo là trung bình mỗi công tơ, nhân với `n_meters`. Nếu kết quả L0 của hai panel khác nhau dưới 5% về MASE48, ta có bằng chứng rằng panel cố định không làm méo kết luận.

### Ngưỡng riêng tư k = 5 là một tính năng của phân cấp

SSEN chỉ công bố dữ liệu nửa giờ ở mức "five or more smart meters from an individual circuit", trên khoảng 84.000 LV feeder ([SSEN](https://ssen.co.uk/news-views/2024/SSEN-first-DNO-publish-smart-meter-half-hourly-consumption-datasets)). Kế hoạch riêng tư của UKPN chỉ cho dùng dữ liệu hộ ở dạng tổng hợp theo trạm hoặc feeder ([UKPN DPP](https://www.ofgem.gov.uk/sites/default/files/docs/2020/02/uk_power_networks_smart_meters_data_privacy_plan.pdf)). V2 áp quy tắc "aggregation threshold k = 5", hiểu theo tinh thần k-anonymity chứ không phải k-anonymity hình thức, ở ba chỗ. (1) NB26 lọc `is_public = n_households ≥ 5 AND level ≤ 3` khi sinh bản trích. (2) App kiểm lại điều kiện này lúc nạp dữ liệu, và dừng nếu sai. (3) API từ chối mọi ID cấp L4. Phân cấp chặt và các nhóm không giao nhau loại được tấn công trừ hiệu (hai nhóm chỉ khác nhau một hộ). Các tổ hợp ngẫu nhiên của đường cong ở mục 6 chỉ được công bố dưới dạng thống kê sai số, không bao giờ công bố dưới dạng chuỗi tải.

## 5. Danh mục mô hình theo cấp và horizon, chọn tự động từ backtest

### Danh mục và cấu hình

| Họ | Mô hình (statsforecast / XGBoost) | Cấu hình | L0–L2 | L3 | L4 | Horizon |
|---|---|---|---|---|---|---|
| Baseline | `SeasonalNaive(season_length=48)` = SN48 | — | ✓ | ✓ | ✓ | DA, ID |
| Baseline | `SeasonalNaive(season_length=336)` = SN336 | — | ✓ | ✓ | ✓ | DA |
| Baseline | `SeasonalWindowAverage(season_length=48, window_size=7)` = SWA7 | Trung bình cùng khe 7 ngày | ✓ | ✓ | ✓ | DA |
| Baseline | Persistence (y tại origin) | — | ✓ | ✓ | ✓ | ID |
| Local | `AutoETS(season_length=48)` | Cửa sổ 8 tuần, refit hằng tuần | ✓ | ✓ | pilot | DA |
| Local | `AutoTheta(season_length=48)` | như trên | ✓ | ✓ | — | DA |
| Local | `MSTL(season_length=[48,336], trend_forecaster=AutoETS(model='ZZN'))` | như trên; chỉ giữ nếu chi phí ≤ 2× AutoETS | ✓ | ✓ | — | DA |
| Global | GBM-agg (`SparkXGBRegressor`, mục tiêu y/n_hộ) | Đặc trưng day-ahead | ✓ | ✓ | — | DA |
| Global | GBM-L4 (`SparkXGBRegressor`) | Đặc trưng day-ahead; đường cong 10/30/100% | BU | BU | ✓ | DA |
| Global | GBM-ID (h làm đặc trưng, lag tính từ origin) | Đặc trưng intraday | BU | BU | ✓ | ID h=1..4 |
| DL V1 | LSTM, gate (dự báo TEST V1) | Không train lại | BU | BU | ✓ | ID h=1 |

Tên lớp và tham số statsforecast theo đúng quy ước của thư viện, nhưng chưa được đối chiếu với phiên bản đang cài trong phiên này [CHƯA KIỂM]. ETS với m = 336 thường không khả thi, nên chu kỳ tuần đi qua MSTL. Ở L4, chỉ các baseline và GBM-L4 là bắt buộc. AutoETS ở L4 phải qua pilot (mục 9). Đây là chỗ lựa chọn local hay global có ý nghĩa thực tế: với 5.561 hộ, một mô hình global giữ chi phí train cố định, còn local thì chi phí tăng theo số chuỗi × số lần refit ([Montero-Manso & Hyndman](https://arxiv.org/abs/2008.00444v3)). Bằng chứng trên LCL cũng nghiêng về mô hình đơn giản ở cấp hộ. Trên khoảng 4.500 hộ LCL, persistence thắng các mô hình sâu khi chỉ có tối đa 6 tháng dữ liệu train ([arXiv 2501.05000](https://arxiv.org/pdf/2501.05000v4)). Trong BuildingsBench, persistence ensemble thắng transformer pretrained ở zero-shot trên nhà dân, gồm 713 hộ LCL ([BuildingsBench](https://ar5iv.labs.arxiv.org/html/2307.00142)).

### Đặc trưng GBM: luật as-of cho từng nhóm

| Nhóm | Day-ahead (origin D 00:00) | Intraday (origin o, h = 1..4) | Luật hợp lệ |
|---|---|---|---|
| Lag | y tại ds−48k, k = 1..7 (lag 48…336) | y tại o, o−1, o−2, o−3; y tại ds−48, ds−336 | Mọi lag phải có `ts_end ≤ origin` |
| Thống kê trượt | Trung bình và độ lệch chuẩn cùng khe 7 ngày (từ các cột lag); trung bình và max của ngày D−1; trung bình 7 ngày D−7..D−1 | Trung bình 4 và 48 khe kết thúc tại o | Thống kê theo ngày được join theo `date = D−1` cho mọi dòng mục tiêu của ngày D |
| Lịch | slot (giờ London của `ts_start`), dow, weekend, bank holiday England, cờ 24/12–01/01, h | như day-ahead | Biết trước |
| Tĩnh | Trung bình và độ lệch chuẩn của hộ trên TRAIN; chỉ số ACORN, tariff; ở GBM-agg: level, log n_hộ | như day-ahead | Chỉ fit trên dữ liệu trước cửa sổ đang chấm |
| Tariff/ToU | `price_level` của khe mục tiêu (High/Normal/Low) cho hộ ToU năm 2013; 0 cho các trường hợp khác | như day-ahead | Báo trước lúc 08:00 D−1 |
| Thời tiết (chỉ ablation) | A0: không dùng (chính). A1: nhiệt độ D−1 cùng giờ, trung bình D−1 (hợp lệ). A2: ERA5 của giờ mục tiêu (**oracle**) | A1 | A2 luôn mang nhãn "oracle weather" |

Có hai lưu ý cho bảng trên. Thứ nhất, cửa sổ EVAL chỉ có tín hiệu dToU trong tháng 11–12/2013, vì thử nghiệm chạy trong năm 2013 ([London Datastore](https://data.london.gov.uk/dataset/smartmeter-energy-use-data-in-london-households)). Hiệu ứng ToU vì vậy chỉ được phân tích ở cấp nhóm. LCL chỉ đo được mức giảm trung bình khoảng **0,05 kW/hộ**, và đánh giá dToU tự nguyện là "unlikely to be of value to the DNO" ([LCL dToU](https://www.ofgem.gov.uk/ofgem-publications/90886/2.lclinfluencingcustomerprofilesandnewinteractions.pdf)). Thứ hai, ở cửa sổ SEL (tháng 9 đến 26/10/2013), London đang ở giờ BST. Vì vậy `slot` theo giờ London khác slot GMT đúng một giờ. Đây là lý do đặc trưng lịch lấy từ `ts_start_local`.

**Cửa sổ train GBM.** Ở pha chọn mô hình, train trên 01/07/2012–31/08/2013 rồi chấm trên SEL. Ở pha đánh giá, refit trên 01/07/2012–31/10/2013 với cùng siêu tham số, rồi chấm trên EVAL. Có thêm một biến thể refit hằng tháng làm thứ cấp. Mốc 01/07/2012 được chọn vì số công tơ tăng nhanh đến giữa 2012. Theo đếm Silver của dự án, có 4.755 công tơ vào tháng 7/2012 và khoảng 5.500 từ tháng 12/2012. Tập train cấp hộ có khoảng 110–116 triệu dòng. RAM là rủi ro chính, vì riêng 116M × 25 float32 đã khoảng 11,6 GB trước overhead. Vì vậy có **đường cong dữ liệu 10/30/100%**: mỗi điểm báo cả MASE48 lẫn thời gian train, kèm 3 mẫu con ở 10% và 30%. Nếu 100% không chạy được, báo điểm lớn nhất chạy được và ghi rõ giới hạn.

### Chọn mô hình tự động và quy tắc dự phòng

Chọn mô hình là phiên bản scalable của ý tưởng gate V1, theo logic của E-REDES. Chạy một job Spark: `row_number() over (partition by unique_id order by score)` trên bảng `eval` của cửa sổ SEL, với điểm là MASE48 day-ahead pooled qua 61 origin ([Databricks Community](https://community.databricks.com/t5/technical-blog/customer-blog-efficient-distributed-energy-load-forecasting-with/bc-p/110903)). Có năm quy tắc, áp theo thứ tự. (R1) **Tiết kiệm**: nếu ứng viên tốt nhất không thắng SN48 ít nhất 1% MASE48 trên SEL, chọn SN48. (R2) **Hòa**: nếu hai ứng viên cách nhau dưới 0,5%, chọn mô hình rẻ hơn theo core-giây đo được. (R3) **Lỗi fit**: fit lỗi ở một origin thì phát SN48 với `status='fallback_sn48'`. Thiếu lag 48 (công tơ mới, không có trong panel) thì dùng SN336, và thiếu cả hai thì dùng SWA7. (R4) **Cờ review**: trong EVAL, chuỗi nào có MAE trượt 7 ngày của mô hình được chọn vượt MAE của SN48 thì được gắn `flag_review`. Đây là analyst-in-the-loop theo Taylor & Letham, *không* tự đổi mô hình ([Taylor & Letham](https://peerj.com/preprints/3190.html)). (R5) **Biến thể online "sel-online"** (thứ cấp): mỗi ngày, chọn cho từng chuỗi mô hình có MAE 7 ngày gần nhất thấp nhất. Biến thể này chỉ dùng nhãn ≤ D−1 nên hợp lệ, và giống hệt cách E-REDES vận hành. Bảng `selection` tự nó là một kết quả: tỷ lệ chuỗi chọn mỗi mô hình theo cấp. Theo Haben et al., mô hình tốt nhất đổi theo cấp, ví dụ MLR ở cấp hộ và SVR từ 32 hộ trở lên ([Haben et al.](https://ar5iv.labs.arxiv.org/html/2106.00006)). M5 cũng ghi nhận rằng chọn theo cấp cải thiện người thắng khoảng 2,3% ([M5](https://statmodeling.stat.columbia.edu/wp-content/uploads/2021/10/M5_accuracy_competition.pdf)).

**Khoảng dự báo.** Các mô hình statsforecast dùng khoảng giải tích (`level=[80,95]`). GBM và các bản reconciled dùng khoảng thực nghiệm, làm như sau. Residual có chuẩn hóa e/s48_i trên SEL được gom theo (cấp × h-bucket × mô hình). Lấy các quantile 2,5/10/90/97,5%, rồi nhân ngược với s48_i của từng chuỗi. Cách gom này dùng chung thông tin giữa các hộ mà vẫn giữ đúng thang đo của từng chuỗi. Nó là phiên bản đơn giản của split conformal: chỉ bảo đảm coverage biên dưới giả định hoán đổi được, mà chuỗi thời gian vi phạm giả định đó. Vì vậy báo cáo phải báo coverage trượt theo thời gian, không được tuyên bố coverage bảo đảm.

## 6. Giao thức đánh giá: MASE48 theo cấp là thước đo chính, đăng ký trước bằng git tag

### Chỉ số theo cấp, với một thang đo duy nhất là SN lag-48

Với chuỗi i, gọi e_t = y_t − ŷ_t trên tập chấm gồm T = (số origin × số bước) giá trị. Mẫu số chuẩn hóa được cố định trên **cửa sổ thang đo 01/03/2013–31/08/2013**. Cửa sổ này nằm trước cả SEL lẫn EVAL. Nhờ vậy mẫu số không trôi theo origin, và không dùng thông tin của cửa sổ chấm.

| Chỉ số | Công thức | Dùng ở | Ghi chú |
|---|---|---|---|
| MAE, RMSE | (1/T)Σ\|e\|; √((1/T)Σe²) | Trong một cấp | Phụ thuộc thang đo, không so giữa các cấp |
| nMAE (WAPE) | Σ\|e\| / Σ\|y\| | Mọi cấp; pooled ở L3/L4 | Ổn định khi y ≈ 0 |
| CV(RMSE) | RMSE / ȳ | Mọi cấp; trục chính của đường cong | Chính là chỉ số "CV" của Sevlian ([arXiv 1404.0058](https://ar5iv.arxiv.org/html/1404.0058)) |
| **MASE48** | MAE / s48, s48 = (1/(n−48)) Σ_{t>48} \|y_t − y_{t−48}\| | **Chính**, mọi cấp | Mẫu số tính trên cửa sổ thang đo |
| RMSSE48 | √(MSE / q48), q48 = (1/(n−48)) Σ (y_t − y_{t−48})² | Mọi cấp | Cặp với mục tiêu tối ưu theo trung bình |
| Skill vs SN48 | 1 − Σ_i MAE_i(m) / Σ_i MAE_i(SN48) | Mọi cấp | Cùng dạng với skill 19,0% của V1 |
| MAPE | (100/T) Σ \|e/y\| | Chỉ L0–L2, tùy chọn | Cấm ở L3/L4 |

Mỗi lựa chọn trong bảng có lý do được trích dẫn. MAE và MASE tối ưu cho trung vị, còn các chỉ số bình phương tối ưu cho trung bình. Ở chuỗi lệch như tải hộ, hai họ chỉ số có thể xếp hạng mô hình khác nhau ([Hewamalage et al.](https://ar5iv.labs.arxiv.org/html/2203.10716)). Đó là lý do báo cả MASE48 (chính, liền mạch với MAE của V1) lẫn RMSSE48. MAPE bị cấm ở cấp thấp. Chỉ số phần trăm chỉ có nghĩa khi có số 0 có ý nghĩa, và dưới MAPE, "a flat forecast of all 0's" có thể thắng ([Hewamalage et al.](https://ar5iv.labs.arxiv.org/html/2203.10716)). M5 dùng naive một bước làm mẫu số ([M5, IJF 38(4)](https://ideas.repec.org/a/eee/intfor/v38y2022i4p1346-1364.html)). Nhưng naive lag-1 không phải baseline khả thi cho day-ahead, nên ở đây dùng seasonal lag-48. MASE48 < 1 nghĩa là thắng SN in-sample, *không* đồng nghĩa với thắng SN ngoài mẫu. Vì vậy hàng Skill vẫn bắt buộc. Cách tổng hợp trong một cấp: trung bình đều của MASE48 theo chuỗi, kèm nMAE pooled. Ở L3/L4 báo thêm trung vị, vì khi mẫu lớn, nhiều chỉ số khác nhau cùng chỉ ra các phương pháp trội ([Hewamalage et al.](https://ar5iv.labs.arxiv.org/html/2203.10716)). Mọi chỉ số được tính cho từng bước h = 1..48, cho 4 bucket và cho toàn bộ. Với origin 00:00, h trùng với giờ trong ngày. Vì vậy hình nMAE(h) phải được diễn giải theo chu kỳ ngày (đỉnh tối), không chỉ theo "sai số tăng theo horizon". Kết quả còn được phân tầng theo ngày thường và cuối tuần, bank holiday, kỳ 24/12–01/01, và ngày sự kiện dToU.

**Tóm tắt kiểu M5 là thứ cấp.** WMASE = Σ_{ℓ=0}^{4} (1/5) Σ_{i∈ℓ} w_{i|ℓ} MASE48_i, với w_{i|ℓ} = E_i / Σ_{j∈ℓ} E_j và E_i là tổng kWh của 28 ngày cuối trước mốc thang đo. M5 cũng cho mỗi cấp trọng số bằng nhau, và trọng số trong cấp theo doanh số của 28 quan sát cuối ([M5](https://statmodeling.stat.columbia.edu/wp-content/uploads/2021/10/M5_accuracy_competition.pdf)). Vì phân cấp nhất quán, Σ_{i∈ℓ} E_i bằng năng lượng của chuỗi Total ở mọi cấp, đúng như lập luận của M5. Tuy vậy, bảng chính vẫn là bảng theo cấp. M5 cho thấy người thắng chỉ dẫn đầu ở cấp 3, 7, 8, 9, và đứng thứ 11–13 ở cấp 10–12 ([M5](https://statmodeling.stat.columbia.edu/wp-content/uploads/2021/10/M5_accuracy_competition.pdf)). Một con số duy nhất sẽ che mất chính phát hiện này.

### Đánh giá reconciliation theo ba bước

Athanasopoulos & Kourentzes nêu năm chiều phải xét khi đánh giá dự báo phân cấp: thang đo và đơn vị, tính gián đoạn, horizon, nhiều cửa sổ đánh giá, và nhiều mục tiêu ra quyết định ([IJF 39(4)](https://ideas.repec.org/a/eee/intfor/v39y2023i4p1502-1511.html)). V2 đáp ứng bằng ba bước. **Bước 1, coherence.** Bảng `reconcile_diag` ghi max |ŷ_cha − Σŷ_con| < 1e−6 cho mọi origin và mọi phương pháp. Với base forecast, ghi mức *không nhất quán* tương đối theo cấp để chỉ ra vì sao cần reconcile. **Bước 2, thay đổi tương đối.** ΔMASE_ℓ(m) = 100·(MASE_ℓ(m) − MASE_ℓ(base))/MASE_ℓ(base), trình bày thành bảng cấp × {BU, TD, MinT-ols, MinT-wls, MinT-wlsvar, MinT-shrink}, áp riêng cho từng mô hình base (GBM, AutoETS, SN48). **Bước 3, kiểm định theo cấp** (mục tiếp theo). MinT luôn ước lượng W chỉ từ residual trước origin, không bao giờ từ residual của cửa sổ chấm. Tài liệu nền là bài tổng quan về reconciliation ([Athanasopoulos et al. 2024](https://ideas.repec.org/a/eee/intfor/v40y2024i2p430-456.html)).

### Kiểm định: DM-HLN ở cấp cao, bootstrap và sign test ở cấp thấp, Holm cho họ phép thử

Ở **L0–L2** (1–8 chuỗi), với mỗi chuỗi lập chuỗi chênh lệch mất mát theo ngày d_D = L̄_A(D) − L̄_B(D). Mỗi L̄ là mất mát tuyệt đối trung bình qua 48 bước của origin D, và có 119 giá trị. Kiểm định là Diebold–Mariano, với phương sai HAC Newey–West (lag 7, vì sai số ngày có tự tương quan theo chế độ thời tiết và ngày lễ). Hiệu chỉnh mẫu nhỏ theo Harvey–Leybourne–Newbold, với h = 1 trên chuỗi ngày: nhân thống kê với √((n−1)/n), rồi so với phân phối t_{n−1}. Hai nguồn gốc là Diebold & Mariano (1995) và Harvey, Leybourne & Newbold (1997), *IJF* 13(2):281–291 [chi tiết thư mục CHƯA KIỂM]. Ở **L3/L4** (khoảng 110 và 5.561 chuỗi), chạy DM cho từng chuỗi sẽ sinh quá nhiều phép thử. Thay vào đó báo hai thứ. (a) Tỷ lệ chuỗi mà A thắng B, kèm sign test. (b) CI 95% của chênh lệch trung bình cấp bằng paired bootstrap trên chuỗi (B = 2.000). Ở L4 thêm block bootstrap theo tuần trên ngày để phản ánh tương quan chéo giữa các hộ trong cùng một ngày. **Đa phép thử:** ba giả thuyết chính (H2, H3, và H1 ở mục đường cong) được đăng ký trước, mỗi giả thuyết kiểm ở α = 0,05. Mọi so sánh thứ cấp (cấp × phương pháp × mô hình) được hiệu chỉnh bằng Holm trong họ của nó. Bài tổng quan của Hewamalage et al. và các nguồn đã rà không đưa ra một khuyến nghị chuẩn cho việc hiệu chỉnh đa phép thử khi so dự báo phân cấp. Sơ đồ Holm cùng bootstrap theo chuỗi ở đây là đề xuất phương pháp của thiết kế này, và báo cáo phải nói rõ như vậy.

### Đường cong sai số theo cỡ tổng hợp: thiết kế Sevlian trên LCL

Sevlian & Rajagopal dùng khoảng 180 nghìn khách hàng PG&E. Họ lấy mẫu không hoàn lại 56 cỡ nhóm từ 1 đến 100.000, mỗi cỡ 50 nhóm ngẫu nhiên. Họ fit CV(W) = √(α₀/W^p + α₁) bằng bình phương tối thiểu phi tuyến, với CI 95% lấy từ bootstrap các điểm thực nghiệm. Ở 1 giờ tới, mô hình M1 cho p = 0,89 (CI 0,83–0,96), W* ≈ 2.179 kWh. Ở day-ahead, CV(W) = √(3562/W + 41,9), sai số không giảm được khoảng 6,47%, và tải tới hạn khoảng 85 kWh, tương đương khoảng 80 hộ ([arXiv 1404.0058](https://arxiv.org/pdf/1404.0058); [ar5iv](https://ar5iv.arxiv.org/html/1404.0058)). Bài đã đăng ở *International Journal of Electrical Power & Energy Systems* 98:350–361 (2018) ([KB.nl](https://ibl.kb.nl/article/0000000010209/98/C/13/lang/uk)), không phải IEEE TSG. DOI 10.1016/j.ijepes.2017.10.032 [CHƯA KIỂM]. Bài cũng có những bất nhất giữa bảng và phần chữ, ví dụ về tải tới hạn của M3. Vì thế chỉ nên trích các con số của M1 và của mô hình day-ahead.

Giao thức NB24 gồm tám bước.

1. Pool là panel cố định.
2. Lưới N gồm 19 cỡ chia theo log: {1, 2, 3, 5, 7, 10, 20, 30, 50, 70, 100, 200, 300, 500, 700, 1.000, 2.000, 3.000, 5.000}, với R = 50 tổ hợp mỗi cỡ, tổng 950 chuỗi. Trong một tổ hợp lấy không hoàn lại; giữa các tổ hợp lấy độc lập; seed được ghi lại. Các tổ hợp *không* phân tầng theo tariff hay ACORN.
3. Cộng dồn bằng Spark: bảng thành viên dạng `explode`, join với Silver, rồi `groupBy(group_id, ds).sum`.
4. Dự báo mỗi tổ hợp bằng SN48 và bằng họ mô hình thắng ở L2–L3 (dự kiến AutoETS hoặc GBM-agg), trên đủ 119 origin EVAL. Họ local rẻ nên chạy được trên 950 chuỗi.
5. Với mỗi tổ hợp, tính CV(RMSE), nMAE và MASE48, cùng W = tải trung bình. Quy đổi W sang kWh/giờ (×2) khi chồng hình lên đường cong Sevlian (mỗi khách hàng PG&E trung bình 1,05 kWh/h).
6. Fit bằng `scipy.optimize.curve_fit` trên log-residual (để các điểm N nhỏ không lấn át), với ràng buộc p > 0 và α ≥ 0.
7. CI bootstrap B = 1.000, lấy lại mẫu *theo tổ hợp* và phân tầng theo N. Báo p, √α₁ và W* = (α₀/α₁)^{1/p}.
8. Vẽ log–log: mỗi tổ hợp một điểm mờ, trung vị theo N, dải 5–95%, đường fit, đường tham chiếu độ dốc −½ (ứng với p = 1), và đánh dấu vị trí các nút L3, L2, L1, L0.

**Cảnh báo chồng lấn** phải in ngay dưới hình. Ở N ≥ 1.000, các tổ hợp lấy từ một pool khoảng 5.500 hộ chồng lấn rất nhiều. Hai tập con 5.000 hộ ngẫu nhiên có chung khoảng 4.500 hộ. Vì vậy độ rộng dải ở đầu lớn của đường cong *đánh giá thấp* biến thiên của quần thể, và dải ở N = 5.000 không được đọc là bất định của quần thể. Sevlian cũng gặp đúng vấn đề này ở cỡ 100 nghìn trên pool 180 nghìn.

### Bộ tối thiểu cho dự báo xác suất

| Chỉ số | Công thức | Cấp |
|---|---|---|
| Coverage 80/95 | (1/T) Σ 1{l ≤ y ≤ u}; CI bằng block bootstrap theo ngày | L0–L3 (L4 chỉ để gắn cờ) |
| Winkler 80, có chuẩn hóa | [(u − l) + (2/α)(l − y)·1{y < l} + (2/α)(y − u)·1{y > u}] / s48 | L0–L3 |
| Pinball có chuẩn hóa | Trung bình QL_τ trên τ ∈ {0,025; 0,1; 0,5; 0,9; 0,975} (với q0,5 = ŷ), chia cho s48 | L0–L3 |

Đây là bộ tối thiểu, gồm các quy tắc chấm điểm chuẩn từ Gneiting & Raftery (2007) và Winkler (1972) [chi tiết thư mục CHƯA KIỂM]. Haben et al. khuyến nghị dự báo xác suất ở cấp LV, chấm bằng CRPS hoặc pinball ([Haben et al.](https://ar5iv.labs.arxiv.org/html/2106.00006)). CRPS đầy đủ và energy score trên một phân cấp con là phần mở rộng tùy chọn. Khoảng dự báo được hiệu chỉnh trên mùa thu (SEL) rồi áp lên mùa đông (EVAL). Vì vậy phải báo coverage theo tháng, để thấy độ trôi.

### Tái dùng TEST V1, đăng ký trước và các mối đe dọa hiệu lực

**Khai báo tái dùng.** Cửa sổ 11/2013–02/2014 đã được V1 nhìn thấy. Theo định nghĩa của Kapoor & Narayanan, việc này không phải rò rỉ dữ liệu. Nó là *tái dùng tập test ở cấp thiết kế*. Dwork et al. cảnh báo rằng dùng lại holdout một cách thích nghi có thể dẫn đến overfit chính holdout đó ([Dwork et al.](https://arxiv.org/abs/1506.02629)). V2 gọi EVAL là "development test", và giảm nhẹ rủi ro bằng ba cách. (a) Mọi lựa chọn (mô hình, siêu tham số, khoảng dự báo) chỉ dùng SEL. (b) Giao thức được git tag trước khi chấm bất kỳ origin EVAL nào. (c) Tùy chọn: chạy lại *ba giả thuyết chính* trên cửa sổ thứ cấp 01/12/2012–28/02/2013, nơi Silver có khoảng 5.500 công tơ. Phương án (c) có hai cái giá, và cả hai phải ghi. Lịch sử train chỉ khoảng 5 tháng. dToU bắt đầu từ 01/2013, nên đặc trưng giá nằm ngoài phân phối. Ngoài ra, phải xác nhận trước rằng tuyến khám phá cũ chưa từng chạm đến mùa đông 2012–13 (checklist).

**Khóa test bằng mã.** Hàm metrics từ chối tính bất kỳ origin nào ≥ 2013-11-01, trừ khi biến môi trường `PROTOCOL_TAG` trỏ tới một tag có sẵn trong `git tag`. `runs.protocol_tag` ghi lại tag đó. Một git tag kèm dấu thời gian commit là đủ cho một đồ án môn học. Giao thức là một trang `PROTOCOL_V2.md` gồm 12 mục, xếp theo khung REFORMS (8 module, 32 mục) ([REFORMS](https://reforms.cs.princeton.edu/)):

1. Quy tắc panel và số hộ.
2. Định nghĩa phân cấp và seed.
3. Lịch origin SEL và EVAL.
4. Luật tập thông tin.
5. Danh sách chỉ số; chỉ số chính là MASE48 và nMAE theo cấp, day-ahead.
6. Cửa sổ thang đo.
7. Ba giả thuyết H1–H3.
8. Kiểm định và Holm.
9. Quy tắc chọn mô hình R1–R5.
10. Phương pháp khoảng dự báo và cửa sổ hiệu chỉnh.
11. Giao thức benchmark.
12. Cách ghi nhận độ lệch khỏi giao thức.

**Mối đe dọa hiệu lực.** *Nội tại:* tái dùng EVAL; forward-fill các khoảng trống ngắn; panel tính độ phủ trên cả cửa sổ chấm; thời tiết oracle trong ablation; khoảng hiệu chỉnh mùa thu áp cho mùa đông. *Cấu trúc:* pseudo-feeder không phải feeder thật; lựa chọn chỉ số tối ưu theo trung vị hay trung bình. *Bên ngoài:* London 2011–2014, một DNO; chỉ khoảng 1.100 hộ dToU; thời kỳ trước bơm nhiệt và xe điện. *Kết luận:* đa phép thử; sai số tự tương quan; chồng lấn tổ hợp ở N lớn. *Tính toán:* 2 lõi vật lý giới hạn bằng chứng về scaling; nhiễu của Kaggle/VM; dữ liệu khoảng 10 GB nhỏ hơn ngưỡng "~20GB" của Northeastern ([Northeastern](https://heather.miller.am/teaching/cs4240/spring2018/final-project.html)). Vì vậy lập luận quy mô phải dựa trên một *thiết kế scalable có số đo*, không dựa trên "dữ liệu không vừa một máy".

## 7. Giao thức benchmark: median có CI ±5%, Karp–Flatt ở hai giá trị p

### Sáu job được đo và ba thiết kế scaling

| Job | Nội dung | Đơn vị throughput |
|---|---|---|
| J1 series_build | Silver → lưới → `series_all_levels` | rows/s |
| J2 local_backtest_1origin | Mọi chuỗi × 1 origin × mô hình local đã chọn | series/s, forecasts/s |
| J3 gbm_train | `SparkXGBRegressor.fit` ở 10/30/100% | rows/s; giây theo `num_workers` ∈ {1, 2, 4} |
| J4 gbm_score | Chấm điểm 1 origin, mọi hộ và mọi chuỗi tổng hợp | forecasts/s |
| J5 reconcile | 119 origin, `groupBy(origin)` | origins/s |
| **J6 tomorrow** | Đặc trưng cho D + J2 + J4 cho mô hình đã chọn + J5 cho 1 origin + ghi | **wall-clock end-to-end** |

**Strong scaling**: cố định bài toán (J2, J4, J6 trên khoảng 5.680 chuỗi), chạy trên `local[1]`, `local[2]`, `local[4]`, với số partition {4, 8, 16, 32}. Mỗi cấu hình cần một SparkSession mới, vì không đổi được `local[k]` lúc đang chạy. **Weak scaling**: số chuỗi tỷ lệ với số lõi, tức 1.390 / 2.780 / 5.561 hộ trên `local[1/2/4]`. Lý tưởng là thời gian không đổi. **Size-up**: {500, 1.000, 2.500, 5.561} hộ trên `local[4]`, fit T = a + b·n. Trong đó a là overhead cố định (JVM, lập lịch, Arrow) và b là chi phí biên cho mỗi chuỗi. Cấu hình được cố định trong suốt đo đạc: `spark.sql.shuffle.partitions` bằng số partition của điểm đo, `spark.sql.adaptive.coalescePartitions.enabled=false` (để AQE không gộp partition làm hỏng phép đo), `spark.sql.execution.arrow.pyspark.enabled=true`, và `spark.python.worker.reuse=true` [mặc định CHƯA KIỂM]. Trạng thái cache được ghi rõ: `spark.catalog.clearCache()` trước mỗi lần lặp, còn page cache của hệ điều hành vẫn ấm và được ghi là như vậy.

### Lặp đến khi CI hẹp, báo median và tuân theo Hoefler & Belli

Quy trình đo theo Hoefler & Belli. Mỗi cấu hình có 1 lần khởi động bị bỏ. Lần này gồm khởi động JVM, khởi động Python worker và biên dịch numba của statsforecast; biên dịch numba [CHƯA KIỂM] được báo riêng thành "cold". Sau đó chạy ít nhất 5 lần đo, và lặp tiếp đến khi CI 95% của median nằm trong ±5% median, tối đa 15 lần. Hoefler & Belli lấy ví dụ đúng tiêu chí "within 5% of the median", và nhấn mạnh rằng một lần đo đơn lẻ không nói gì về phương sai ([Hoefler slides](https://blogs.fau.de/hager/files/2017/02/hoefler-scientific-benchmarking-isc-pe-invited.pdf)). CI của median là CI phi tham số theo hạng. Sắp n lần đo theo thứ tự; hạng dưới là ⌊(n − 1,96√n)/2⌋, hạng trên là ⌈1 + (n + 1,96√n)/2⌉. Với n < 6 thì không đạt được CI 95%, nên chỉ báo min, median, max và ghi rõ điều đó. Ngoài ra áp năm quy tắc của Hoefler & Belli ([Hoefler & Belli, SC15](https://www.unixer.de/publications/index.php?pub=222)). (1) Nêu baseline của speedup là `local[1]` Spark, và báo luôn thời gian tuyệt đối. Thêm một baseline phụ: statsforecast thuần pandas trên 1 lõi, để thấy overhead của Spark. (3) Tốc độ (series/s) được tổng hợp bằng trung bình điều hòa, hoặc bằng tổng công việc chia tổng thời gian. (9) Ghi đủ môi trường vào `env_json`: CPU, số lõi vật lý và logic, RAM, phiên bản Java, Spark, Python, pandas, pyarrow, statsforecast, xgboost, hierarchicalforecast, cùng các cấu hình Spark. (11) Vẽ cận trên: speedup tuyến tính, đường Amdahl với f lấy từ Karp–Flatt, và trần 2 lõi vật lý. (12) Chỉ nối điểm bằng đường khi trục là số (p, n), không nối qua các giá trị partition rời rạc.

### Karp–Flatt với p = 4 và p = 2 tách được giới hạn phần cứng khỏi giới hạn phần mềm

Định nghĩa: S(p) = T(1)/T(p), E(p) = S(p)/p, e(p) = (1/S − 1/p)/(1 − 1/p) [Karp & Flatt 1990, CACM; CHƯA KIỂM thư mục]. Phép tính phải làm với **cả p = 4 (lõi logic) lẫn p = 2 (lõi vật lý)**. Lấy chính số V1: S = 2,0–2,2 ứng với e(4) = 0,27–0,33 nhưng e(2) = −0,09 đến 0. Đọc ra như sau. Tính trên lõi vật lý, phần tuần tự gần như bằng 0. Hyper-threading thêm được một ít (S vượt nhẹ 2). Toàn bộ "phần tuần tự 0,30" khi tính theo p = 4 là trần phần cứng, không phải giới hạn của Spark. Đây là một phát hiện nhỏ nhưng có giá trị phương pháp, và báo cáo nên trình bày cả hai cột. Quy tắc chẩn đoán đi kèm: e(p) không đổi theo p là dấu hiệu của phần tuần tự thật; e(p) tăng theo p là dấu hiệu của overhead (tranh chấp, lập lịch).

**Throughput và chi phí.** Đo series/s, forecasts/s = (n_series × số bước × n_models)/wall_s, và rows/s cho các job dữ liệu. Chi phí trên máy local báo bằng **core-giây cho 1.000 dự báo** = wall_s × lõi / (n_forecasts/1.000). Trên Dataproc, dùng ($/giờ cụm × wall_giờ)/(n_forecasts/1.000), với $/giờ cụm = Σ_node (giá VM + 0,010 × vCPU). Phí Dataproc là $0,010 × vCPU × giờ, tính theo giây với tối thiểu 1 phút ([Dataproc pricing](https://cloud.google.com/dataproc/pricing)). Không đặt mục tiêu throughput dựa trên con số của Nixtla, vì đó là tuyên bố của nhà cung cấp và không kèm cấu hình phần cứng ([statsforecast](https://nixtlaverse.nixtla.io/statsforecast/index.html)). Mốc tham chiếu trung thực duy nhất là E-REDES: 200 nghìn chuỗi, khoảng 3 giờ trên 40 node ([Databricks Community](https://community.databricks.com/t5/technical-blog/customer-blog-efficient-distributed-energy-load-forecasting-with/bc-p/110903)).

**Đường cong dữ liệu cho độ chính xác** (J3): GBM-L4 ở 10/30/100% hộ, mỗi điểm báo MASE48 trên SEL cùng thời gian train. Kết quả là một mặt Pareto giữa độ chính xác và chi phí. Hình này trả lời câu hỏi "có cần toàn bộ dữ liệu không", và đó đúng là câu hỏi Big Data.

### Dataproc nhiều node là tùy chọn, có hai cấu hình theo quota

Free trial cho $300 trong 90 ngày, nhưng **không cho xin tăng quota**. Nâng lên tài khoản trả phí thì giữ được credit còn lại ([GCP free](https://docs.cloud.google.com/free/docs/free-cloud-features.md.txt)). **Cấu hình A** (trial, quota mặc định khoảng 8 vCPU mỗi region [CHƯA KIỂM]): master e2-standard-2 cộng {1, 2, 3} worker e2-standard-2. **Cấu hình B** (sau khi nâng billing và được duyệt quota 24 vCPU; việc duyệt không được bảo đảm): master n2-standard-2 cộng {1, 2, 4} worker n2-standard-4, tức 6, 10 và 18 vCPU. Workload gồm J2 và J6. Weak scaling dùng hộ nhân bản tổng hợp (×1, ×2, ×4, ID thêm hậu tố, tức 5.561 / 11.122 / 22.244 chuỗi L4) để vượt cỡ thật của LCL. Kỹ thuật nhân bản dữ liệu thật này đi theo tinh thần bộ sinh dữ liệu của Liu et al. ([Liu et al. EDBT 2015](https://scispace.com/papers/benchmarking-smart-meter-data-analytics-49titntliz)). Ước tính chi phí: một cụm 18 vCPU chạy 1 giờ tốn $0,18 phí Dataproc cộng tiền VM [giá CHƯA KIỂM]. Một cụm 8 vCPU chạy 10 giờ tốn khoảng $0,80 phí cộng $3–4 tiền VM. Ngân sách trần $40, budget alert ở $50, `--max-idle=30m`, và xóa cụm sau mỗi đợt. Kết quả phải được diễn giải trung thực theo hướng mà Böse et al. đã ghi nhận: trên dữ liệu nhỏ, overhead mạng và kế hoạch vật lý cố định của Spark làm weak scaling kém đi ([Böse et al.](https://www.vldb.org/pvldb/vol10/p1694-schelter.pdf)). Liu & Nielsen cũng thấy có điểm giao giữa các nền tảng theo cỡ dữ liệu ([Liu & Nielsen](https://arxiv.org/pdf/1606.05787)).

**Đo stage.** Ưu tiên `sparkmeasure.StageMetrics`. TaskMetrics chỉ dùng khi điều tra skew, vì overhead của nó cao hơn ([sparkMeasure notebook](https://notebook.community/LucaCanali/sparkMeasure/examples/SparkMeasure_Jupyter_Python_getting_started)). Tọa độ Maven của sparkMeasure cho Spark 4 / Scala 2.13 và tên hàm tổng hợp ra dict [CHƯA KIỂM]. Nếu không có bản build cho Spark 4, dùng dự phòng: event log cộng REST API `localhost:4040/api/v1/applications/<id>/stages` [CHƯA KIỂM].

## 8. Sản phẩm demo: tám trang đọc kho dự báo, chỉ hiện nhóm ≥5 hộ

### Tám trang, ba nhóm điều hướng

App dùng `st.Page` và `st.navigation`, đây là "the preferred commands for defining multipage apps". Truyền một dict vào `st.navigation` thì các khóa thành tiêu đề nhóm trong sidebar ([Streamlit docs](https://docs.streamlit.io/develop/concepts/multipage-apps/page-and-navigation)). Có ba nhóm: Vận hành, Đánh giá và Hệ thống. Theo những gì đã tìm, chưa có tài liệu công khai nào mô tả giao diện dashboard dự báo LV của một DNO Anh. Bộ trang dưới đây được suy ra từ use case, từ dashboard "Model Monitoring" của E-REDES, và từ các bảng đầu ra kiểu MMF, chứ không sao chép từ một sản phẩm thật.

| # | Trang (nhóm) | Hiển thị | Đọc từ (`serve/`) | Tương tác |
|---|---|---|---|---|
| 1 | Tổng quan (Vận hành) | Hàng KPI: số chuỗi đã dự báo, wall-clock J6 gần nhất ("dự báo cả hệ thống trong X phút"), nMAE 7 ngày ở Total và ở L3, số chuỗi bị gắn cờ; biểu đồ day-ahead Total: thực tế, P50, dải 80/95% | agg_forecasts, agg_actuals, eval_daily_level, runs | Chọn ngày origin (mặc định một ngày có đỉnh rõ); bật/tắt baseline SN48 |
| 2 | Drill-down (Vận hành) | Bộ chọn tầng: Level → Tariff → ACORN → pseudo-feeder; treemap theo tải trung bình, tô màu theo nMAE; so sánh base/BU/MinT; tab ToU vs Std với đánh dấu ngày sự kiện High/Low 2013 | agg_forecasts, dim_public, tariff_events | `st.selectbox` nối tầng; toggle reconciler; nhãn "proxy" cố định ở L3 |
| 3 | Cảnh báo đỉnh (Vận hành) | Bảng feeder có P90 của nửa giờ bất kỳ ngày mai vượt q95 lịch sử của feeder đó: giờ đỉnh, P50/P90, biên vượt | agg_forecasts, feeder_thresholds | Sắp xếp, ngưỡng điều chỉnh được, liên kết sang Drill-down; `column_config` dạng thanh tiến độ |
| 4 | Heatmap (Vận hành) | 48 khe × ngày cho thực tế, sai số dự báo và các lần vượt P90 của nút được chọn | agg_actuals, agg_forecasts | `px.imshow`; chọn nút và chỉ số |
| 5 | Giám sát mô hình (Đánh giá) | nMAE trượt theo cấp theo thời gian; bảng xếp hạng cấp × mô hình (MASE48, nMAE, cover80/95, ô thắng tô đậm); tỷ lệ chọn mô hình theo cấp; danh sách chuỗi bị cờ | eval_daily_level, eval_level, selection_share, flags_public | Lọc theo horizon và h-bucket |
| 6 | Vì sao quy mô lớn (Đánh giá) | Log–log CV(RMSE)/nMAE theo N, dải giữa các tổ hợp, đường fit, tham số p, √α₁, W* kèm CI; vị trí L3/L2/L1/L0; chồng đường Sevlian day-ahead | agg_curve, agg_curve_fit | Chọn chỉ số và mô hình; chú thích cảnh báo chồng lấn |
| 7 | Throughput hệ thống (Hệ thống) | Bảng `runs`; hình strong/weak scaling với cận Amdahl; Karp–Flatt ở p = 4 và p = 2; core-giây/1.000 dự báo; sơ đồ pipeline | runs, scaling_summary | Chọn job và cấu hình |
| 8 | Lineage (Hệ thống) | Nguồn dữ liệu và giấy phép, định nghĩa panel, quy tắc k = 5, sơ đồ bảng → `run_id` → git tag; `run_id` của mọi biểu đồ | lineage.json, runs | Tra một `run_id` |

Dải bất định trên biểu đồ dùng công thức của Plotly: vẽ hai trace biên với `line=dict(width=0)`, trace dưới đặt `fill='tonexty'`, màu `rgba` bán trong suốt, cộng `hoverinfo='skip'` và `showlegend=False` ([Plotly](https://plotly.com/python/continuous-error-bars/)). Có bốn quy tắc UX. Nêu rõ origin trên mọi biểu đồ, ví dụ "phát hành 00:00 D, dữ liệu đến D−1". Không bao giờ hiện số thực tương lai ở chế độ "vận hành". Dùng màu nhất quán cho thực tế và dự báo trên mọi trang. Đơn vị là kWh/nửa giờ, và cấp thấp dùng nMAE chứ không dùng MAPE.

### Công nghệ, hosting và giới hạn

Kết nối DuckDB được tạo bằng `@st.cache_resource`. Cache này dùng chung cho mọi người dùng và mọi phiên, giống một singleton, nên đối tượng phải an toàn luồng ([st.cache_resource](https://docs.streamlit.io/develop/api-reference/caching-and-state/st.cache_resource)). Mỗi truy vấn mở một `cursor()` riêng [an toàn luồng CHƯA KIỂM]. Kết quả truy vấn được cache bằng `@st.cache_data(ttl="1h", max_entries=200)`. Bản trích được phân vùng theo `level` và sort theo `unique_id, origin, ds`, để `WHERE unique_id=? AND origin=?` bỏ qua được các row group không liên quan. Host là **Streamlit Community Cloud**. Giới hạn ghi trong tài liệu "as of February 2024" là CPU tối đa 2 lõi, RAM 690 MB đến **2,7 GB**, lưu trữ tối đa 50 GB, và app ngủ "after 12 hours without traffic" ([Streamlit docs](https://docs.streamlit.io/deploy/streamlit-community-cloud/manage-your-app)). Diễn đàn có báo cáo app sập khi khoảng 9 người dùng đồng thời ([Streamlit forum](https://discuss.streamlit.io/t/community-cloud-app-crashes-with-9-simultaneous-submissions-need-to-support-62-students/122345)). Vì vậy không phát link cho cả lớp mở cùng lúc trong buổi bảo vệ. Bản trích dưới 100 MB nằm thẳng trong repo, không cần LFS (nếu cần, LFS "will now just work" ([Streamlit FAQ](https://discuss.streamlit.io/t/faq-how-to-use-large-files-in-your-streamlit-app/64621))). Mật khẩu của chế độ analyst đặt trong `st.secrets`. Tệp `secrets.toml` "should never be committed" ([Streamlit secrets](https://docs.streamlit.io/streamlit-community-cloud/deploy-your-app/secrets-management)). Hugging Face không phải phương án thay thế, vì tài khoản miễn phí giờ chỉ tạo được Static Space ([HF Spaces](https://huggingface.co/docs/hub/spaces-overview)).

**Thành phần tùy chọn.** *FastAPI* chạy local bằng `uvicorn`, dùng `lifespan` (`@asynccontextmanager`) để mở DuckDB một lần. Lưu ý: khi đã khai báo `lifespan` thì các handler `startup`/`shutdown` không còn được gọi ([FastAPI](https://fastapi.tiangolo.com/advanced/events/?h=lifespan)). Có ba endpoint: `GET /forecast?series=&origin=&quantiles=true` trả 48 dòng; `GET /series?level=` không bao giờ liệt kê L4; và `GET /health`. Trang `/docs` (Swagger) là một màn demo 20 giây. *Streaming replay* gồm một script chép mỗi "ngày mô phỏng" số thực thành một tệp Parquet vào `stream_in/`. Spark đọc bằng `readStream.parquet(...).option('maxFilesPerTrigger', 1)`; đây là file source chịu lỗi được ([Spark Structured Streaming](https://spark.apache.org/docs/4.1.2/streaming/apis-on-dataframes-and-datasets.html)). Mỗi micro-batch được join với bản trích dự báo, rồi `foreachBatch` tính sai số, nMAE trượt và cờ vượt P90, và ghi append vào `monitor/`. Khi chạy live dùng `processingTime='10 seconds'`. Khi chạy tái lập dùng `availableNow`, và tiêu chí xong là kết quả khớp bảng `eval` batch trên 7 ngày. Không cần `transformWithStateInPandas` ([Spark 4.0](https://spark.apache.org/docs/4.0.0/streaming/structured-streaming-transform-with-state.html)).

### Kịch bản bảo vệ 13 phút có đường lui

Kịch bản gồm sáu đoạn. (0:00–1:00) Bài toán và quy mô: 167,9 triệu dòng, khoảng 5.680 chuỗi, 2 horizon. (1:00–2:30) Sơ đồ kiến trúc và lineage. (2:30–7:30) Dashboard live: Tổng quan (KPI "dự báo cả hệ thống trong X phút") → Drill-down Total → ToU → Adversity → F003, bật/tắt base/MinT → Cảnh báo đỉnh của ngày đã ghim → Vì sao quy mô lớn (chỉ vào L3 trên đường cong) → Throughput, với Karp–Flatt ở p = 4 và p = 2. (7:30–9:00) Tùy chọn, chạy local: bật replayer để thấy bộ đếm cảnh báo tăng, hoặc gọi `/forecast` trong Swagger. (9:00–11:30) Ba bảng kết quả: độ chính xác theo cấp, ΔMASE của reconciliation, tham số đường cong. (11:30–13:00) Hạn chế và V1 ở vị trí thành phần intraday. **Đường lui** có ba lớp. Mở app trên Cloud trước 15 phút để nó không ngủ. Chạy sẵn `streamlit run` ở máy cá nhân trên cùng bản trích. Để sẵn trong một tab video 2–3 phút, 1080p, quay bằng OBS, đi đúng lộ trình trên. Mọi hình trong báo cáo dùng cùng một ngày origin và ghi `run_id` trong chú thích.

## 9. Lộ trình: mười hai notebook, 25 ngày mặc định, 11 ngày tối thiểu

### Notebook theo pha

Công tính theo ngày công của một người, trên Kaggle CPU 4 lõi logic, RAM khoảng 29–32 GB [CHƯA KIỂM]. Mọi con số thời gian tính toán chỉ là phỏng đoán, và sẽ được thay bằng số đo pilot.

| Pha | NB | Mục đích | Đầu vào → đầu ra | Công cụ | Chỉ số/số đo | Công | Phụ thuộc |
|---|---|---|---|---|---|---|---|
| 0 Nền | 17 audit_panel_protocol | Kiểm GMT/DST, ID 5.567/5.566/5.561, 'Null', header lặp, timestamp lệch lưới, trùng khóa, 28/02 thiếu; profile Tariffs.xlsx; panel; viết và tag `PROTOCOL_V2.md` | Silver, aux → `panel.parquet`, `audit_report.md`, tag `v2-protocol` | Spark SQL, pandas | Số hộ trong panel; % khe được ffill; số hộ bị loại chỉ vì EVAL | 1,5 | — |
| 1 Chuỗi | 18 hierarchy_build | dim_household + feeder (3 seed), lưới, rollup, S/tags, dim_series (s48, trọng số) | Silver, panel → `series_all_levels`, `dim_series`, `S.npz`, `tags.json` | Spark `sequence/explode`, `rollup`, broadcast; hierarchicalforecast `aggregate(sparse_s=True)` | Wall-clock J1; coherence | 1,5 | 17 |
| 1 | 19 backtest_harness | Lịch origin, schema 6 bảng, job metrics, khóa test; SN48, SN336, SWA7, persistence cho mọi chuỗi | → `forecasts`/`eval` (baseline), `runs` | `applyInPandas`, Spark join + groupBy | MAE…RMSSE48; throughput baseline | 1,5 | 18 |
| 2 Mô hình | 20 local_models | Pilot 100 chuỗi; AutoETS/AutoTheta/MSTL ở L0–L3 (L4 nếu pilot cho phép); SEL + EVAL | `series_all_levels` → `forecasts`, `eval` | statsforecast trong `applyInPandas`; so với đường Fugue | series/s theo mô hình; ngoại suy chi phí | 2 | 19 |
| 2 | 21 global_gbm_spark | Đặc trưng day-ahead và intraday; SparkXGB GBM-L4, GBM-agg, GBM-ID; đường cong 10/30/100%; ablation A0/A1/A2 | Silver, dims, Open-Meteo → `features_*`, models, `forecasts`, `eval` | Spark window, `xgboost.spark` | MASE48; giây train theo `num_workers` và fraction | 3 | 19 |
| 2 | 22 intraday_component | Chuyển dự báo TEST V1 (LSTM/gate) sang schema; BU intraday lên các cấp | Dự báo V1 → `forecasts` (intraday) | pandas/Spark | Tái tạo đúng 0,073953 trên tập cửa sổ V1; MAE theo h | 1 | 19 |
| 3 Tích hợp | 23 select_reconcile_stats | Chọn R1–R5; khoảng thực nghiệm; reconcile 6 phương pháp × base; DM-HLN, sign test, bootstrap, Holm; WMASE | `forecasts`, `eval` → `selection`, `forecasts` (reconciled), `reconcile_diag`, `eval_level` | hierarchicalforecast trong `groupBy(origin).applyInPandas`; scipy | Bảng phân cấp; ΔMASE; coverage | 2,5 | 20, 21, 22 |
| 3 | 24 aggregation_curve | 19 cỡ N × R = 50; SN48 + mô hình thắng; fit + bootstrap | Silver, panel → `agg_curve`, hình | Spark explode/join/groupBy; `curve_fit` | p, √α₁, W* kèm CI | 1 | 18 (mô hình từ 20/21) |
| 3 | 25 scaling_throughput | J1–J6; strong, weak, size-up; Karp–Flatt p = 4 / p = 2; core-giây/1.000 | Các job → `runs`, hình | sparkMeasure / event log | Median + CI ±5% | 1,5 | 20, 21, 23 |
| 3 | 25b dataproc (tùy chọn) | J2, J6 trên cấu hình A hoặc B; nhân bản ×1/×2/×4 | GCS → `runs`, chi phí | Dataproc | S, E, e, $/1.000 dự báo | +2 | 25 |
| 4 Sản phẩm | 26 serving_dashboard | Bản trích (k = 5), app 8 trang, deploy, test riêng tư | Bảng lõi → `serve/`, app public | Spark, DuckDB, Streamlit, Plotly | Thời gian tải trang; RAM của app | 2,5 | 23, 24, 25 |
| 4 | 27 api_streaming (tùy chọn) | FastAPI local; replay `foreachBatch` | `serve/`, Silver → `monitor/` | FastAPI, Structured Streaming | Độ trễ p50/p95; khớp batch | +1,5 | 26 |
| 5 Báo cáo | 28 report_figures | Tái tạo mọi bảng và hình bằng một lệnh | Bảng lõi → `figures/`, `tables/` | — | — | 1 | tất cả |

### Định nghĩa xong, pilot và tiêu chí cắt

| NB | Định nghĩa xong | Pilot / tiêu chí cắt |
|---|---|---|
| 17 | Mọi câu hỏi dữ liệu có câu trả lời hoặc được ghi "không giải được"; quy tắc panel được commit *trước* khi đếm; tag tồn tại trước mọi lần chấm EVAL | Panel < 4.500 hộ → hạ độ phủ xuống 90%, ghi độ lệch giao thức |
| 18 | Test coherence pass; mọi feeder có 25–74 hộ; nhãn proxy có mặt | — |
| 19 | Unit test cho mọi công thức (đối chiếu tay trên 3 chuỗi); SN48 có cho mọi chuỗi × 180 origin; khóa test hoạt động | — |
| 20 | Mọi chuỗi L0–L3 × 180 origin có dự báo và khoảng; quyết định về L4 được ghi | Pilot 100 chuỗi × 7 origin. Ngoại suy toàn bộ > 6 giờ trên `local[4]` → bỏ AutoETS ở L4. MSTL > 2× AutoETS → bỏ MSTL |
| 21 | GBM-L4 train phân tán trên ≥ 30% (lý tưởng 100%); mọi hộ được chấm điểm; ablation có nhãn | `num_workers > 1` treo ở local mode → `num_workers=1` và ghi lại; OOM → dừng ở fraction lớn nhất chạy được; SparkXGB không chạy → `DistributedMLForecast` lags ≥ 48 → LightGBM một máy đọc Parquet (ghi "không train phân tán") |
| 22 | MAE V1 tái tạo khớp đến 1e−6; BU intraday có cho các cấp | — |
| 23 | Mọi origin EVAL được reconcile; coherence < 1e−6; Table D cùng kiểm định; tỷ lệ chọn theo cấp | mint_shrink pilot trên 20 origin: > 60 s/origin hoặc > 4 GB → bỏ, giữ wls_var |
| 24 | Hình có dải, tham số có CI, cảnh báo chồng lấn | R = 50 quá đắt ở N ≥ 1.000 → R = 20 ở các cỡ đó |
| 25 | Mọi điểm có ≥ 5 lần lặp và CI ±5% (hoặc ghi rõ min/median/max); env đầy đủ | — |
| 25b | Cụm đã xóa; chi phí < $40 | Quota không được duyệt trong 48 giờ → cấu hình A; A cũng không được → bỏ |
| 26 | App public chạy; mọi số truy về `run_id`; test tự động "không có nút nào n_hộ < 5 hoặc L4" pass | RAM > 1 GB → cắt bản trích (bỏ bớt origin) |
| 27 | Replay khớp `eval` trên 7 ngày | Trễ tiến độ > 2 ngày → cắt đầu tiên |

### Lịch mặc định và bản tối thiểu

**Bản mặc định** (NB17–26 và NB28, không gồm 25b và 27) tốn **20 ngày kỹ thuật**, cộng 3,5 ngày viết và 1,5 ngày buffer, tổng **khoảng 25 ngày**, tức 5 tuần × 5 ngày. Tuần 1: NB17–19 (nền tảng và bảng baseline đầu tiên). Tuần 2: NB20 và NB21 chạy xen kẽ (thời gian chờ train GBM dùng để làm NB22), NB24 làm sớm ngay sau NB18. Tuần 3: hoàn tất NB21, làm NB23. Tuần 4: NB25, NB26. Tuần 5: NB28 và viết báo cáo. Thêm 25b và 27 thì cộng 3,5 ngày. **Bản tối thiểu, khoảng 11 ngày**, vẫn trả lời đủ bốn RQ ở dạng rút gọn:

| Hạng mục | Công |
|---|---|
| NB17 rút gọn | 1 |
| NB18 (1 seed) | 1 |
| NB19 + NB20: chỉ SN48, SWA7, AutoETS ở L0–L3, cùng 4 tuần origin EVAL | 2 |
| NB21: GBM-L4 ở 30% | 1,5 |
| NB23: base, BU, MinT-wls; chọn theo cấp; sign test | 1 |
| NB24: R = 20 | 0,5 |
| NB25: J6 + `local[1/2/4]` | 0,5 |
| NB26: 4 trang (Tổng quan, Drill-down, Cảnh báo đỉnh, Vì sao quy mô lớn) | 1,5 |
| Viết | 2 |

Các notebook có thứ tự bắt buộc: NB17 → NB18 → NB19 phải xong trước mọi mô hình, và NB23 cần cả ba họ mô hình.

### Sổ đăng ký rủi ro

| Rủi ro | Xác suất | Tác động | Giảm nhẹ | Kích hoạt |
|---|---|---|---|---|
| OOM khi SparkXGB train trên khoảng 116M dòng | Cao | Trung bình | Đường cong fraction; float32; `max_bin=256` | OOM ở 100% |
| `num_workers > 1` treo ở local mode (barrier) | Trung bình | Trung bình | `num_workers=1`; dự phòng mlforecast | Treo > 10 phút |
| AutoETS/MSTL quá chậm | Trung bình | Thấp | Pilot; bỏ ở L4 | Ngoại suy > 6 giờ |
| Panel nhỏ hơn nhiều so với 5.561 | Trung bình | Trung bình | Nới ngưỡng độ phủ, ghi độ lệch | < 4.500 |
| `Tariffs.xlsx` lệch múi giờ | Trung bình | Thấp | Kiểm 17.520 dòng; dịch giờ | ≠ 17.520 |
| `mint_shrink` tốn RAM/thời gian | Trung bình | Thấp | Pilot 20 origin; giữ wls_var | > 60 s hoặc > 4 GB |
| Streamlit Cloud ngủ hoặc sập lúc bảo vệ | Trung bình | Cao | Mở trước 15 phút; local; video | — |
| sparkMeasure không có bản cho Spark 4 | Trung bình | Thấp | Event log + REST API | Lỗi `--packages` |
| Quota Dataproc bị từ chối | Trung bình | Thấp | Cấu hình A; hoặc bỏ | 48 giờ |
| Giảng viên chấm nặng phần DL | Thấp–trung bình | Trung bình | V1 giữ nguyên làm thành phần; hỏi đề cương | Phản hồi của giảng viên |
| Kết quả âm (GBM không thắng SN48 ở L4, MinT không lợi) | Trung bình | Thấp | Giả thuyết đăng ký trước; báo trung thực | — |
| Kaggle bị ngắt phiên 12 giờ giữa backtest | Trung bình | Trung bình | Ghi Parquet theo phân vùng, chạy tiếp được nhờ `partitionOverwriteMode=dynamic` | — |

## 10. Báo cáo V2: đổi trục từ mô hình sang hệ thống

### Tên, tóm tắt và ánh xạ mẫu IUH

**Tên:** "DỰ BÁO TIÊU THỤ ĐIỆN NĂNG Ở QUY MÔ LỚN: Hệ thống dự báo phân cấp cho khoảng 5.680 chuỗi Low Carbon London trên Apache Spark". **Tóm tắt (bản nháp, số trong ngoặc vuông điền sau khi chạy):** "Đồ án xây dựng một hệ thống dự báo tiêu thụ điện ở quy mô lớn trên Apache Spark cho bộ dữ liệu Low Carbon London (167,9 triệu bản ghi nửa giờ). Mỗi ngày, hệ thống sinh dự báo day-ahead 48 nửa giờ và intraday 1–4 bước cho [5.6xx] chuỗi thuộc năm cấp, từ hộ gia đình, pseudo-feeder khoảng 50 hộ, nhóm Tariff×ACORN, nhóm tariff đến tổng. Hệ thống kết hợp mô hình thống kê local chạy song song bằng `applyInPandas`, gradient boosting global train phân tán bằng XGBoost-Spark, và mô hình học sâu LSTM có cổng phối hợp cho intraday cấp hộ. Mô hình được chọn tự động theo chuỗi từ backtest rolling-origin, và dự báo được reconcile bằng MinT. Trên 119 origin mùa đông 2013–14, sai số giảm theo luật lũy thừa của cỡ tổng hợp với p = [x] (CI [..]) và sàn [y]%. MinT giảm MASE [z]% ở cấp feeder. Dự báo cho toàn hệ thống mất [t] phút trên 4 lõi. Kết quả được công bố qua một dashboard chỉ hiển thị nhóm từ 5 hộ trở lên."

Bảng sau ánh xạ các chương vào mẫu IUH. Nội dung mục 1.2 và 1.6 được suy từ cấu trúc báo cáo R5 [cần đối chiếu mẫu gốc].

| Mục | Thay đổi | Bảng/hình mới |
|---|---|---|
| 1.1 Bài toán | Định nghĩa forecasting at scale là thuộc tính hệ thống (nhiều chuỗi, tự động, end-to-end); use case theo cấp (hộ: bất thường; feeder: kế hoạch lưới và cảnh báo đỉnh; nhóm: giá và DR); hai horizon; bốn RQ | Bảng use case × cấp × horizon |
| 1.2 Tổng quan | Bảng 12 công trình (dưới đây) và phát biểu khoảng trống; đính chính Sevlian (IJEPES) và Ben Taieb (EDRP) | T14 |
| 1.3 Mô hình tổng quát | Thay sơ đồ "cửa sổ → LSTM/LightGBM → gate" bằng sơ đồ nhà máy ở 3.1; gate V1 nằm trong nhánh intraday | H1 kiến trúc, H2 lineage |
| 1.4 Công nghệ | Spark SQL/window, `rollup`, `applyInPandas` + Arrow, `xgboost.spark`, statsforecast, hierarchicalforecast, Parquet phân vùng, DuckDB, Streamlit, sparkMeasure; PyTorch chỉ còn một dòng | Bảng công nghệ × vai trò × lý do |
| 1.5 Thực nghiệm | 1.5.1 dữ liệu và panel; 1.5.2 giao thức (đăng ký trước); 1.5.3 độ chính xác theo cấp; 1.5.4 reconciliation; 1.5.5 đường cong; 1.5.6 throughput và scaling; 1.5.7 intraday cấp hộ (V1); 1.5.8 hạn chế và mối đe dọa hiệu lực | T1–T13, H3–H10 |
| 1.6 Kết luận | Trả lời bốn RQ; hướng phát triển: feeder thật, thời tiết dự báo NWP, xác suất coherent | — |

### Bảng tổng quan tài liệu mới

| Công trình | Phương pháp | Dữ liệu / quy mô | Kết quả | Hạn chế → V2 lấp gì |
|---|---|---|---|---|
| Böse et al. 2017, PVLDB 10(12):1694–1705 ([PDF](https://www.vldb.org/pvldb/vol10/p1694-schelter.pdf)) | Hệ thống Spark 4 thành phần; GLM local/global; sample path | 1M–5M mặt hàng, EC2 | 232→832 s tuyến tính trên 25 máy; weak scaling kém vì mạng | Độc quyền, không báo độ chính xác → V2 công khai, báo cả hai |
| Salinas et al. 2020, DeepAR, IJF 36(3) ([RePEc](https://econpapers.repec.org/RePEc:eee:intfor:v:36:y:2020:i:3:p:1181-1191)) | RNN global có likelihood | Nhiều bộ dữ liệu | [số liệu CHƯA KIỂM] | Không phân cấp, không đo hệ thống → V2 dùng GBM global làm đối tác rẻ |
| Montero-Manso & Hyndman 2021, IJF 37(4) ([RePEc](https://econpapers.repec.org/RePEc:eee:intfor:v:37:y:2021:i:4:p:1632-1653)) | Lý thuyết local vs global | Bộ dữ liệu kiểu M | Global ít nhất biểu diễn được như local | Không có dữ liệu điện → V2 đo trên LCL theo cấp (RQ2) |
| Taylor & Letham 2018, Am. Stat. 72(1) ([RePEc](https://econpapers.repec.org/RePEc:taf:amstat:v:72:y:2018:i:1:p:37-45)) | Prophet + analyst-in-the-loop | Nhiều chuỗi kinh doanh | Tự động gắn cờ dự báo kém | Scale = số người phân tích, không đo tính toán → V2 có cờ review và đo throughput |
| Ali et al. 2024, J. Big Data 11:59 ([Springer](https://link.springer.com/10.1186/s40537-024-00909-6)) | Spark SQL + MLlib (Ridge/Lasso/EN, DTR) | **LCL**, 5.567 hộ, Dataproc 1 + 3 | R² > 0,96 cho tổng | Chỉ mục tiêu tổng, không đo scaling, không có cấp hộ hay reconcile → đây là đối chứng trực tiếp của V2 |
| Liu et al. EDBT 2015 / TODS 2017 ([SciSpace](https://scispace.com/papers/benchmarking-smart-meter-data-analytics-49titntliz)) | Benchmark 5 nền tảng | Bộ sinh dữ liệu từ hạt giống thật | So công sức phát triển và hiệu năng | Tác vụ mô tả, không dự báo phân cấp → V2 benchmark job dự báo |
| Liu & Nielsen ([arXiv 1606.05787](https://arxiv.org/pdf/1606.05787)) | PostgreSQL/MADlib, Hive, Spark, Spark Streaming | 10 GB thật; 200–1.000 GB tổng hợp; 16 worker | Spark tràn đĩa sau khoảng 700 GB; streaming kém sau 1,2M chuỗi | Chủ yếu dữ liệu tổng hợp → V2 dùng dữ liệu thật và nhân bản có kiểm soát |
| Sevlian & Rajagopal 2018, IJEPES 98:350–361 ([KB.nl](https://ibl.kb.nl/article/0000000010209/98/C/13/lang/uk); [arXiv](https://arxiv.org/pdf/1404.0058)) | Sáu mô hình trên tổ hợp ngẫu nhiên; luật √(α₀/W^p + α₁) | PG&E, khoảng 180 nghìn hộ | p = 0,89 (1 h); day-ahead: sàn khoảng 6,47%, tới hạn khoảng 80 hộ | Một utility, mô hình không tinh chỉnh → V2 lặp lại trên LCL với CI (RQ1) |
| Wickramasuriya et al. 2019, JASA 114(526) ([EconPapers](https://econpapers.repec.org/RePEc:taf:jnlasa:v:114:y:2019:i:526:p:804-819)) | MinT | Du lịch Úc và khác | Reconcile tối ưu theo trace | Không có dữ liệu điện → V2 áp ở cỡ khoảng 5.680 chuỗi |
| Ben Taieb et al. 2021, JASA 116(533) ([PDF](https://orbi.umons.ac.be/bitstream/20.500.12907/32880/1/2020_jasa_hts_prob.pdf)) | DepBU-MinTShrink, copula | **EDRP**, 1.578 công tơ, 1.633 chuỗi, 5 cấp | CRPS skill dương ở hầu hết cấp tổng hợp, âm ở cấp đáy | Không phải LCL, không báo runtime, không xử lý dữ liệu thiếu → V2 làm trên LCL, có runtime và panel |
| Haben et al. 2021, Applied Energy ([arXiv](https://arxiv.org/abs/2106.00006v2)) | Tổng quan dự báo LV | — | Feeder khoảng 50 hộ; số khách hàng là chỉ báo độ chính xác mạnh | Kêu gọi benchmark mở → V2 cung cấp một benchmark trên LCL |
| Emami et al. 2023, BuildingsBench ([ar5iv](https://ar5iv.labs.arxiv.org/html/2307.00142)) | Transformer pretrain 900 nghìn tòa nhà mô phỏng | 713 hộ LCL trong tập thật | Persistence thắng zero-shot ở nhà dân | Chỉ cấp tòa nhà → V2 giải thích bằng đường cong tổng hợp |
| Kong et al. 2019, IEEE TSG 10(1) ([CityU](https://scholars.cityu.edu.hk/en/publications/short-term-residential-load-forecasting-based-on-lstm-recurrent-n/)) | LSTM cấp hộ | Không phải LCL [CHƯA KIỂM] | Thắng các benchmark | Một cấp → V1 tương ứng; V2 đặt nó vào hệ thống |
| Wang et al. 2019, IEEE TSG ([arXiv](https://arxiv.org/abs/1802.04117v2)) | Tổng quan smart meter analytics | — | Phân loại ứng dụng | Khung use case cho mục 1.1 |

### Bảng, hình mới và vị trí của học sâu V1

Bảng mới gồm 14 bảng. **T1** dữ liệu và panel. **T2** phân cấp (số nút; min, median, max số hộ mỗi nút). **T3** độ chính xác day-ahead theo cấp × mô hình (MAE, nMAE, CV(RMSE), MASE48, RMSSE48, Skill, CI). **T4** hồ sơ theo h-bucket. **T5** tỷ lệ chọn mô hình theo cấp. **T6** ΔMASE của reconciliation, có p hiệu chỉnh Holm. **T7** xác suất (coverage, Winkler, pinball). **T8** intraday cấp hộ và BU. **T9** throughput theo job. **T10** strong/weak scaling cùng Karp–Flatt ở p = 4 và p = 2. **T11** chi phí. **T12** WMASE. **T13** ablation thời tiết và tariff. **T14** tổng quan tài liệu.

Hình mới gồm 10 hình. **H1** kiến trúc. **H2** lineage. **H3** đường cong tổng hợp. **H4** Total và một feeder với dải 80/95%. **H5** nMAE(h) theo cấp. **H6** heatmap. **H7** scaling có cận Amdahl. **H8** Pareto dữ liệu–độ chính xác–thời gian. **H9** ảnh dashboard. **H10** mức không nhất quán của base forecast theo cấp.

Sơ đồ mô hình tổng quát mới (H1) đọc từ trái sang phải. Bên trái là nguồn, rồi đến Silver. Từ Silver, khối "Series layer" tách ra năm cấp. Ba khối mô hình song song (Local / Global GBM / Intraday V1) đổ vào một trụ "Forecast store". Từ trụ đó có hai mũi tên ngược về khối "Backtest + Selection", và một mũi tên đi tới "Reconciliation". Cuối cùng là "Serving extract (k ≥ 5)" → Dashboard. Toàn bộ sơ đồ nằm trên một dải "Runs registry / event logs".

**Vị trí học sâu V1.** LSTM và gate được trình bày trung thực ở 1.5.7: đó là thành phần intraday h=1 cấp hộ của hệ thống, với MAE 0,073953 so với 0,091293 của persistence. Báo cáo diễn giải kết quả này bằng đường cong tổng hợp. Sai số cấp hộ phần lớn là nhiễu không giảm được bằng kiến trúc mới; nó chỉ giảm khi cộng nhiều hộ lại. Đây là lý do mô hình sâu không phải trục của đề tài. Nếu giảng viên coi trọng DL, thành phần này đã đáp ứng, và không cần GPU thêm.

## 11. Checklist trước khi bắt đầu: hai mươi điều chưa kiểm

| # | Hạng mục chưa kiểm | Cách kiểm ngày 1 | Nếu sai |
|---|---|---|---|
| 1 | Đề cương và rubric chính thức của môn IUH | Hỏi giảng viên một câu về trọng số Big Data so với mô hình | Điều chỉnh tỷ trọng mục 1.5 |
| 2 | RAM, số lõi, thời lượng phiên của Kaggle | `nproc`, `free -g`, `df -h` | Giảm fraction GBM |
| 3 | Số hộ trong panel; số hộ bị loại chỉ vì EVAL | NB17 | Nới ngưỡng, ghi độ lệch |
| 4 | Cột, số dòng (17.520?), múi giờ của `Tariffs.xlsx` | `pd.read_excel`, `value_counts` | Dịch giờ trước khi nối |
| 5 | Cột của `informations_households` (`stdorToU`, `Acorn_grouped`) | Mở tệp | Sửa dims |
| 6 | Giấy phép Open-Meteo | open-meteo.com/en/licence | Chuyển sang Meteostat (CC BY 4.0) |
| 7 | Phiên bản statsforecast; `forward` cho AutoETS/MSTL; tham số `fallback_model` | `pip show`; chạy thử `refit=7` | Dùng vòng lặp origin, fit lại mỗi origin |
| 8 | Tên lớp và tham số statsforecast (`SeasonalWindowAverage`, `AutoTheta`, `MSTL`) | `import` | Sửa cấu hình |
| 9 | `SparkXGBRegressor` ở local mode với `num_workers > 1` trên Spark 4.0.4; objective `reg:absoluteerror` | Chạy thử trên 1% dữ liệu | `num_workers=1`; `reg:squarederror` |
| 10 | Tên `lag_transforms` của mlforecast và alias `'30min'` | `import` | Dùng đặc trưng Spark |
| 11 | hierarchicalforecast 1.5.3: chữ ký `aggregate`, tên cột đầu ra, `nonnegative=True` | Ví dụ 3 cấp nhỏ | Viết lại hàm đổi tên cột |
| 12 | Cách Arrow chuyển `TimestampNTZ`/UTC trong pandas UDF | Round-trip 1 dòng qua DST | Dùng epoch int64 |
| 13 | Mặc định `spark.sql.shuffle.partitions`, `maxRecordsPerBatch`, `python.worker.reuse` | `spark.conf.get` | Đặt tường minh |
| 14 | Tọa độ sparkMeasure cho Scala 2.13 / Spark 4; tên hàm tổng hợp | `--packages` | Event log + REST API |
| 15 | Giới hạn hiện tại của Streamlit Cloud; an toàn luồng của DuckDB; `st.fragment(run_every)` | Deploy app "hello" đọc bản trích | `scope="session"`, cursor mỗi truy vấn |
| 16 | Quota vCPU mặc định của GCP, giá VM, khả năng duyệt quota | IAM & Admin → Quotas | Cấu hình A hoặc bỏ 25b |
| 17 | Tuyến khám phá cũ có từng chạm mùa đông 2012–13 không | Rà notebook và log | Bỏ cửa sổ thứ cấp |
| 18 | DOI của Sevlian (10.1016/j.ijepes.2017.10.032), Böse, DeepAR, MinT; DOI của Hoefler & Belli | Resolve DOI | Trích theo bản ghi đã xác minh |
| 19 | Độ phủ năm của `uk_bank_holidays` | So với gói `holidays` (England) | Dùng gói `holidays` |
| 20 | Nội dung mục 1.2 và 1.6 của mẫu IUH | Đối chiếu mẫu gốc | Chỉnh bảng ánh xạ |

## Kết luận

Điều mà thiết kế này thực sự đổi là *đối tượng được chấm điểm*. Trong V1, đối tượng là một con số MAE. Trong V2, đó là một hệ thống có bốn thuộc tính đo được: phủ hết các chuỗi, độ chính xác theo từng cấp, tính nhất quán giữa các cấp, và chi phí tính toán. Mỗi thuộc tính có một bảng, một giả thuyết đăng ký trước và một trang dashboard. Nhờ vậy, các kết quả "kém" ở cấp hộ trở thành dữ kiện, không còn là khuyết điểm. MAE 0,074 kWh của gate V1 là điểm đầu trái của một đường cong lũy thừa. Chính đường cong đó giải thích vì sao ngành điện dự báo theo feeder, vì sao quy định riêng tư đòi tổng hợp tối thiểu 5 hộ, và vì sao mô hình tốt nhất đổi theo cấp. Một chi tiết nhỏ cho thấy giá trị của đo đạc nghiêm túc: tính Karp–Flatt với p = 2 thay vì p = 4 biến "30% phần tuần tự" của V1 thành "gần như không có phần tuần tự, chỉ chạm trần lõi vật lý". Đây là loại kết luận mà một môn Big Data muốn sinh viên tự rút ra được.

Hệ quả thực tế ít hiển nhiên nhất là hướng này *ít rủi ro hơn* hướng chạy theo độ chính xác. Mọi hiện vật chính đều chắc chắn có, bất kể kết quả: một kho dự báo vài trăm triệu dòng, một con số "dự báo cả hệ thống trong X phút", một đường cong có CI, một bảng phân cấp và một dashboard công khai. Kết quả âm, ví dụ GBM không thắng SN48 ở cấp hộ hay MinT không lợi ở feeder, vẫn là câu trả lời hợp lệ cho câu hỏi đã đăng ký trước. Hai việc nên làm trước khi viết dòng mã đầu tiên là hỏi giảng viên về rubric và chạy NB17 để biết panel thật có bao nhiêu hộ. Hai thông tin đó quyết định gần hết các tham số còn lại.
