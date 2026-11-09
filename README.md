# Dự báo tiêu thụ điện năng ở quy mô lớn

## Trạng thái hiện hành

Nhánh London mới tại `research_renewal/`. Protocol revision 4, lộ trình `roadmap.json`, bằng chứng `status.json`. Dự báo kWh nửa giờ tiếp theo theo công tơ, Spark/Parquet một máy và CPU/T4. Clock/DST, đầu–cuối khoảng đo chưa xác minh đầy đủ; giữ giả định lưới nhãn nguồn. London từng được khảo sát; không gọi TEST hoàn toàn chưa quan sát.

**NB01–08 đã nghiệm thu trong phạm vi công bố.** RAW có 167.932.474 dòng; Silver có 167.811.461 dòng/5.561 công tơ; common336 có 158.779.533 khóa. NB07/08 dùng cùng 5 triệu TRAIN, 1 triệu STOP và toàn bộ SELECT của ba fold, tổng 21.891.615 khóa SELECT. Không cần chạy lại nguồn, benchmark hoặc các fit đã đạt.

NB08 hoàn tất 9 phiên/18 fit, 459 tệp payload khớp hash. Cấu hình chọn theo trung bình MAE ba fold: LSTM H64 lr=0,001; MLP D lr=0,0003; LightGBM 127 lá. LSTM/LightGBM có MAE rất sát nhau; Ridge baseline vẫn có RMSE trung bình thấp hơn các ứng viên mới. Một số fit chạm cap; không gọi là hội tụ hoặc thắng tuyệt đối. Các ZIP thực chạy dùng worker CLI đã kiểm, không ghi nhầm là bản native cell. Bảng và nghiệm thu tại `research_renewal/results/08_development_20261106/`; mảng dự báo/cache lớn vẫn ở external Output.

**NB09 YOUR MODEL đã nghiệm thu trong phạm vi một seed/fold autumn.** Kết quả tại `research_renewal/results/09_your_model_20261107/`: 66 payload khớp hash; 11 hàm Python native khớp AST; 5M TRAIN/1M STOP/full7.380.990 SELECT cùng cachebaseline; checkpoint baseline giữ nguyên. Đã tải checkpoint mới trên CPU và kiểm forward dữ liệu nhỏ. Micro/macro MAE tính lại từ bảng công tơ; prediction NPY đầy đủ ngoài ZIP chưa được replay từng hàng tại máy này.

YOUR MODEL gated-attention LSTM có MAE0.06653565155kWh so với LSTM gốc0.06653075579 (+0.00736%, kém nhẹ); RMSE0.16096252442 so với0.16138702351 (−0.26303%, tốt hơn). MAE vẫn là tiêu chí chính; không gọi đây là cải thiện tổng thể hoặc thay tiêu chí để ưu ái mô hình đề xuất. Bestepoch35 trong40epoch thực chạy, chạmcap trước khi hếtpatience6; không tuyên bố hội tụ. Một seed/origin chưa chứng minh ổn định.

**NB09 V2 đã hoàn thành vòng phát triển.** MAE0.06503013075kWh và RMSE0.15683525825kWh trên validationautumn, giảm2.2555%/2.8204% soLSTM gốc. MAEgiảm0.7516% so trung bìnhđều, thấp hơn mục tiêu pháttriển1%đãđặt. Kết quả được lưu nguyên tại `research_renewal/results/09_v2_hybrid_20261107/`. V2gate dùng thêm dữ liệu hiệu chỉnh tháng9, cần mô tả rõ trong báo cáo.

**Luồng hoàn tất hiện tại**. Nguồn/làm sạch/đặc trưng/chia tập → bằng chứngBigData → baseline và chọn bằngvalidation → mô hìnhđềxuất → một notebookđánhgiáTESTchung kèm bảng/hình kếtquả → báo cáo/demo/phát hành. NotebookCPUphântíchV2 là tùy chọn. Mục tiêu1% là mục tiêu pháttriển, không chặn đánhgiáTEST hoặc viếtbáocáo. `10_final_test_and_report_results.ipynb` đã sẵn sàng với gói `RENEWAL_FINAL_TEST_CODE_CONFIG.zip`. Kiểm thử CPU đã chấm 12.575 cửa sổ dữ liệu nhỏ qua hai tháng, nạp 14 phương pháp từ các checkpoint đã khóa và tính lại các độ đo. Lượt London TEST đã được nghiệm thu trên 27.697.598 cửa sổ của 5.193 công tơ. Mô hình phối hợp thích nghi đạt MAE 0,073953 kWh và RMSE 0,174847 kWh, thấp nhất trong 14 phương pháp. Bảng và hình tại `research_renewal/results/10_final_test_20261107/`. Bước tiếp theo là hoàn thiện báo cáo và demo CPU dùng cùng mô hình đã khóa. Các kiểm nhấtquán được tíchhợp trong notebookđánhgiá.

Giữ nguyên toàn bộ Output/DATA/model của lượt09. ZIP EVIDENCE không chứa full validation prediction/cache NPY. Kết quả nguồn, benchmark và các fit01–08 đã đạt vẫn được kế thừa.

**Các hướng dẫn, số liệu và gói phát hành bên dưới thuộc nhánh lịch sử.** Chúng được giữ để tái lập; không thay thế nghiệm thu của nhánh mới. Các kết luận về nguồn và giấy phép phải đọc theo bản cập nhật mới nhất, không theo từng ghi chú lịch sử riêng lẻ. Bản Word ngày 01/11 và ZIP nguồn ngày 01/11 chưa phải báo cáo/phát hành của nghiên cứu mới.

Kết quả kiểm kê, kiểm cú pháp và toàn vẹn artifact ngày 04/11 lưu ở `.local/roadmap_audit_20261104.json`. Phép kiểm này không phải huấn luyện lại hoặc chứng nhận mọi kết luận khoa học.

Đồ án môn Giới thiệu về Dữ liệu lớn — IUH. Dự báo điện năng kWh của khoảng30 phút tiếp theo cho từng công tơ, từ lịch sử điện năng và lịch biết trước. Nguồn thực nghiệm chính là London; xử lý theo lô trên một máy bằng Spark/Parquet, huấn luyện mô hình toàn cục bằng PyTorch/LightGBM.

## Phạm vi bản nộp lịch sử trước khi thiết kế lại

Theo phạm vi chốt ngày 31/10/2026, các đối chứng rolling, tuyến tính L1, đối chiếu nguồn và profiling/compaction đã chạy và được kiểm toán. Kết quả mới đã được đưa vào bản báo cáo học thuật ngày 31/10. Phần còn lại là rà soát nguồn thời gian và quyền dữ liệu, đóng gói lại bản phát hành, điền thông tin nhóm thật và chuẩn bị trình bày; dự án chưa đánh dấu final.

- 10 triệu cửa sổ TRAIN;683.726 validation;665.196 cửa sổ hồi cứu của5.198 công tơ.
- Bốn cấu hình chính: Original LSTM/SN-LSTM H64 và Original/ScaleAware LightGBM255 lá; seed 42/142/242.
- Đối chứng: Persistence, Seasonal Naive48/336, Ridge alpha1. MAE, RMSE, WAPE; trung bình độ đo từng mô hình, không ensemble hoặc chọn best seed theo TEST.
- Có ablation InputOnly/TargetOnly, CI và phân tích lỗi, benchmark dữ liệu, demo CPU từ336 quan sát lịch sử.
- TEST từng được quan sát: mọi kết quả trên đó là đánh giá hồi cứu. SN demo giữ theo lựa chọn development, dù Original LSTM có kết quả hồi cứu tốt hơn.

Báo cáo Word được giao riêng cùng gói mã nguồn và demo. Hạn nộp25/11/2026; thông tin nhóm và địa chỉ GitHub do nhóm bổ sung trước khi nộp.

Thiết kế và giới hạn: `registry/submission_scope.json`. Kết quả và hash: `registry/result_evidence.json`. Trạng thái pipeline: `registry/pipeline.json`.

## Chạy demo CPU để trình bày

Giải nén gói `ENERGY_CPU_DEMO_20261031.zip` được cung cấp riêng. Từ thư mục vừa giải nén, dùng Python3.12/3.13 64bit và môi trường riêng:

```shell
python -m venv .venv
```

Kích hoạt môi trường: Windows PowerShell dùng `.\.venv\Scripts\Activate.ps1`; Linux dùng `source .venv/bin/activate`. Cài và chạy:

```shell
python -m pip install numpy==2.1.3 pandas==2.3.3
python -m pip install torch==2.11.0 --index-url https://download.pytorch.org/whl/cpu
python verify_release.py release_verification.json
python predict_history.py --input request_example.json
```

Các phiên bản đầy đủ đã quan sát nằm trong hai tệp `requirements-demo-cpu-*.lock.txt`. Đây là version snapshot, chưa phải wheel-hash lock. Không cần Spark/GPU cho demo.

Đầu vào gồm336 số đo không âm, liên tục cách30 phút, timestamp có UTC offset và thời điểm mục tiêu ngay sau lịch sử. Đầu ra `prediction_kwh_per_30_min` là điện năng dự báo. Request mẫu là kiểm tra replay, không phải phép đánh giá accuracy mới. Model và scaler giữ nguyên từ bundle đã nghiệm thu.

Windows freshvenv và Kaggle CPU đã kiểm; chỉ cần kiểm lại khi đổi máy, môi trường hoặc bundle. `python -m energy_forecasting demo` là Ridge mini-demo lịch sử, không phải model dùng trình bày bản nộp này.

## Trình tự tái lập toàn pipeline

| Giai đoạn | Chạy gì | Đầu vào và đầu ra | Mục báo cáo |
|---|---|---|---|
|01 Thiết kế|Đọc scope, evaluation_policy, literature_review|Bài toán, tài liệu, hợp đồng đánh giá|1.1–1.2|
|02 Dữ liệu|02b,02c khi cần tái kiểm nguồn|RAW/metadata→EDA, chẩn đoán clock và ID|1.4.1|
|03 Làm sạch|03a→03b|112CSV RAW→Silver→Gold Parquet|1.4.2|
|04 Cửa sổ|04b|Gold→12mảng cache và COMPLETE.json|1.3;1.4.2|
|05 Hệ thống|05a,05b;05c là tuyến RAW→cache tích hợp|Benchmark Spark/định dạng/chi phí tích hợp|1.4–1.5|
|06 Huấn luyện|06a;06b/06c;06d/06e cho seed xác nhận|Cache→baseline/model/scaler/prediction|1.3–1.5|
|07 Phân tích|07a→07b→07c;07d kiểm scale|Prediction/model/cache→CI, ablation, chi phí, parity|1.5|
|08 Hồi cứu|08a→08b→08c|GoldTEST→cohort→dự báo đã khóa→diagnostics|1.4.4–1.6|
|09 Ứng dụng|09a→09b|Lịch sử+bundle→dự báo và kiểm môi trường|1.3;phụ lục|
|10 Đóng gói|10a,10b;gói CPU và báo cáo|Bảng/hình, source, demo và hồ sơ nộp|1.1–1.6|

Các bước đã nghiệm thu không cần chạy lại để đi đúng số thứ tự. 03a→03b→04b và05c là hai cách tái lập cùng chuỗi dữ liệu, không bắt buộc chạy cả hai. BenchmarkCPU và huấn luyệnGPU có thể chạy độc lập sau khi khóa đầu vào.

Notebook là tài liệu thực thi chính: đầu trang ghi input, CPU/T4, cấu hình và output cần giữ. EVIDENCE chứa log/bảng/hash; không mặc định chứa Parquet, NPY hoặc checkpoint. Dữ liệu/model lớn được tải riêng theo nguồn và hash trong registry. Một số notebook lịch sử giữ worker ở dạng base64; source trước khi thực thi được kiểm hash. Các notebook mới07c/08c/07d dùng Python hiển thị trực tiếp. Đây là khác biệt đóng gói, không thay định nghĩa mô hình.

## Cấu hình khi tái lập huấn luyện

Đây là hướng dẫn tái lập tùy chọn, không phải yêu cầu chạy lại bản đã hoàn tất.

| Notebook | Cấu hình để tái lập bảng chính |
|---|---|
|06b LightGBM|Seed42, chạy riêng Original và ScaleAware; giữ ngân sách và quy tắc chọn255lá đã ghi trong kết quả|
|06c LSTM|Đặt `hidden_size=64`, `seed=42`; chạy riêng Original và SN. Giá trịH32 mặc định là cấu hình khảo sát lịch sử, không phải cấu hình bảng chính|
|06d xác nhậnLSTM|H64 cố định;Original/SN×seed142/242:4lượt|
|06e xác nhậnLightGBM|255lá cố định;Original/ScaleAware×seed142/242:4lượt|
|07b factorial|InputOnly/TargetOnly×seed42/142/242:6lượt; dùng lại Original/SN H64 làm hai ô chéo|

Data engineering và benchmark dùng CPU/Spark;LSTM dùng mộtT4mỗi lượt;LightGBM dùng4luồngCPU. Không gộp haiGPU hoặc hai tài khoản thành huấn luyện phân tán. Mỗi notebook lưu environment và budget; phiên bản thực tế ở evidence có ưu tiên khi tái lập. `requirements-research.txt` liệt kê thư viện nghiên cứu;Spark còn cầnJava phù hợp. TrênKaggle giữ môi trường đã ghi nhận, không nâng cấp thư viện tùy tiện. DemoCPU dùng hướng dẫn và lockfile riêng phía trên.

## Trạng thái đã hoàn tất

- 03A/03B/04B/05C: dựng lại và đối chiếu dữ liệu/cache.
- 05A/05B:45 lượt Spark,20 lượt định dạng;05C có một phép đo tích hợp.
- 06/07:12 fit chính và6 fit factorial đã có;07C đối chiếu model và chi phíCPU.
- 08A/08B/08C:cohort và đánh giá hồi cứu,640dòng phân tầng,18khoảng bootstrap đã đối chiếu.
- 07D R2:94PASS;quét10M TRAIN và683.726 validation, kiểm bốn checkpointseed 42 trên1024fixture. R1 BLOCKED được giữ nguyên; sai khác float64 của scaler được ghi rõ, tương đươngfloat32 và các phép replay đã đạt.
- 08D:ba baseline rolling trên cùng683.726validation và665.196dòng hồi cứu;34PASS,0FAIL. Cả ba có MAE cao hơn Persistence ở hai cohort; không chọn riêng kết quả thuận lợi.
- 05D:Spark4.0.4local[4],234tệp TRAIN nguồn so với2tệp compacted,20lượt truy vấn warm-read và kiểm cùng multiset17trường;713PASS,0FAIL. Đây là benchmark một máy phiên mới.
- 02D:kiểm kê112CSV vàmetadata;118PASS,0FAIL. Đồng hồ nguồn, phiên bản giấy phép và1ID nguồn–metadata vẫn chưa khép.
- 06F:pilot Linear-L1 CPU trên200.000mẫu gradient,scaler10MTRAIN,fullvalidation;31PASS,0FAIL. Pilot không thay thế fit đầy đủ10M.
- 09A/09B/10B và máy trình bày Windows:đã nghiệm thu đúng phạm vi. Không có model mới hoặc metric giả định trong bản nộp.

## Kết quả chính và cách đọc

CSV/hình gốc: `results/report_pack_20261029`. Phân tích hồi cứu: `results/retrospective_diagnostics_20261031`. Kiểm scale: `results/scale_scaler_audit_20261031`.

Original LSTM có MAE hồi cứu0,075034kWh, giảm17,92%soPersistence trên cohort đã chọn. SN-LSTM có MAE xác thực thấp hơn nhưng MAE/RMSE hồi cứu cao hơn Original. Ở nhóm actual>P99,Persistence có MAE thấp hơn Original LSTM;thứ hạngRMSE khác. Đó là kết quả cần trình bày cùng nhau, không chỉ chọn bảng thuận lợi.

CI là percentile ghép cặp có điều kiện trên model/cohort hiện có. Phân cụm công tơ và tuần là hai phép riêng; chưa hiệu chỉnh nhiều so sánh. SD giữa seed không phải CI và không đo đầy đủ bất định chọn mẫu.

## Nguồn dữ liệu và giới hạn sử dụng

Nguồn gốc: [UK Power Networks/London Datastore](https://data.london.gov.uk/dataset/smartmeter-energy-consumption-data-in-london-households-vqm0d). Đầu vào112block đã dùng: [Kaggle jeanmidev/smart-meters-in-london](https://www.kaggle.com/datasets/jeanmidev/smart-meters-in-london). London Datastore ghi Creative Commons Attribution nhưng phiên bản giấy phép và điều kiện của bản tái đóng gói chưa được xác minh đầy đủ. Gói mã nguồn không chứa RAW/Parquet/NPY/checkpoint. Gói demo có model và fixture được cung cấp riêng phục vụ kiểm tra nội bộ; chưa được chứng nhận đủ điều kiện tái phân phối công khai.

Clock nguồn và đầu/cuối khoảng đo còn giới hạn: giữ quy ướcUTC kế thừa, không diễn giải chắc chắn giờ địa phương/DST/mùa vụ.5567hộ trong mô tả nguồn,5566IDmetadata và5561công tơ có dữ liệu hợp lệ là các đại lượng khác nhau; chênh1IDnguồn–metadata chưa giải quyết. Không tuyên bố đầy đủ toàn bộ cohort gốc.

## Chuẩn bị bảo vệ

Trình bày lần lượt: bài toán và ứng dụng; nguồn dữ liệu; sơ đồ xử lý; đặc trưng/chia tập; các mô hình và loss; kết quả dự báo; chi phí Big Data; demo; hạn chế và kết luận. Dùng bảng/hình trong bản Word hiện tại, không dùng các kết quả V1/V2 lịch sử thay bảng chính.

Demo: chạy verifier trước buổi trình bày, mở request336 điểm, chạy predict_history.py, giải thích target và đơn vịkWh, sau đó minh họa đầu vào sai bị từ chối. Chuẩn bị giải thích: vì sao TRAIN10M trong khi xử lý167,8Mdòng; vì saoTESTlà hồi cứu; vì saoSNđược giữ cho demo; tại saoMAE/RMSE có thể xếp hạng khác; phạm vi một máy và warmbenchmark.

Thông tin thành viên/MSSV/lớp, đóng góp, họp nhóm và tự đánh giá do nhóm điền thật. URLGitHub do nhóm cung cấp khi phát hành; không tạo URL hoặc lịch họp giả. Các giới hạn đã nêu phải được giữ trong báo cáo và phần trả lời giảng viên.

## Phát triển sau bản nộp

Các baseline rolling và tuyến tính L1 đã hoàn tất trong phạm vi thống nhất. Ablation cơ chế cần một câu hỏi cụ thể; tuning lớn, learning curve, full TEST, Portugal và nền tảng mới là cải tiến nâng cao để sau. Xem `registry/submission_scope.json` và `registry/rolling_baselines_plan.json`.

## Lịch sử thực hiện các đối chứng bổ sung

Bốn ZIP08D,02D,06F,05D đã được kiểm CRC,hash payload,mã nguồn và đầu ra theo từng phạm vi. Số liệu mới đã lưu trong `results/rolling_baselines_20261031`, `results/source_provenance_20261031`, `results/linear_l1_pilot_20261031`, `results/spark_compaction_20261031`. Kiểm toán cục bộ tính lại metric rolling và thống kê20trial từ payload;không quét lại RAW/cache/Gold trên Windows.

`notebooks/06g_linear_l1_full_cpu.ipynb` đã chạy riêng ba seed 42/142/242 trên cache 10 triệu TRAIN với learning rate 0,01 chọn từ pilot. Mỗi lượt lưu model và prediction validation. Ba ZIP 06G đã được kiểm toán trước khi 06H tổng hợp; metric pilot không được đưa vào bảng 10 triệu.

Hai notebook nối tiếp đã được thực hiện theo thứ tự:

|Notebook|Khi nào chạy|Đầu vào và sản phẩm|
|---|---|---|
|`06h_linear_l1_three_seed_freeze_cpu.ipynb`|Sau ba ZIP06G PASS|Ba ZIP06G seed42/142/242;kiểm hash,mã,fullTRAINrows và replay metric validation;xuất ba model khóa theo SHA,mean±SD. Không đọcTEST.|
|`08e_linear_l1_retrospective_cpu.ipynb`|Sau khi06H được nghiệm thu|Một ZIP06H đã khóa và DATA/test_cache08A thật;chạy ba model trên665.196dòng hồi cứu;không chọn lại model/seed theoTEST.|

Trước khi nhận output dự án,hai notebook đã được kiểm bằng dữ liệu thử có kiểm soát,cú pháp và hash mã nhúng. Bảng model cũ trong08E là số liệu đã nghiệm thu được chuyển nguồn,không phải kết quả suy luận lại. TEST luôn mang nhãn hồi cứu do đã được quan sát trong lịch sử.

### Cập nhật sau ba phiên06G và khóa06H ngày31/10

Ba ZIP06G seed42/142/242 đã PASS trên cache thật;best epoch lần lượt2/11/1,MAEvalidation0,0657133/0,0655347/0,0654748. ZIP06H trênKaggle đầu tiên BLOCKED vì `/kaggle/input` không có ZIP06G nào được gắn,không phải lỗi fit. Giữ hồ sơ BLOCKED. Chạy lại chính bước06H trên máy cục bộ từ ba ZIP đã tải về đạt PASS,7PASS/0FAIL,đóng băng ba model;MAEvalidation trung bình0,06557428 ± SD0,00012406. Không đọcTEST trong06G/06H.

08E lần đầu BLOCKED vì chỉ tìm ZIP nguyên mà `/kaggle/input` không có ZIP06H; hồ sơ này được giữ lại. Bản sửa chấp nhận ZIP nguyên hoặc thư mục đã giải nén và kiểm các hash đã khóa. Lượt mới trên cache08A thật đạt 70PASS/0FAIL. Ba seed tuyến tính L1 cho MAE hồi cứu 0,08465108 ± SD 0,00017360 kWh và RMSE 0,18725246 ± SD 0,00018561 kWh trên 665.196 cửa sổ. MAE thấp hơn Ridge và Persistence, nhưng cao hơn bốn mô hình chính; RMSE cao hơn Ridge. Tập TEST từng được quan sát nên đây là đánh giá hồi cứu, không phải holdout độc lập. ZIP và phép đối chiếu prediction đã lưu nằm trong `results/linear_l1_retrospective_20261031` và `.local/08e_acceptance.json`. Không cần chạy lại 06G/06H/08E cho phạm vi đã chốt.

05D không chứng minh tính toán phân tán hay cold-read; 02D không xác nhận timezone/giấy phép. Bản Word học thuật đã cập nhật bằng các kết quả 08D, 06F–08E và 05D tại `D:/Big_data_project/BAO_CAO_BIG_DATA_IUH_CAP_NHAT_2026-10-31_R2.docx`; đã kiểm kết xuất 33 trang. Các phần nâng cao khác vẫn để sau khi khép báo cáo hiện tại. Người dùng tự đăng GitHub khi bản đóng gói cuối được cập nhật.


## Bản hoàn thiện ngày 01/11/2026

Gói `ENERGY_PROJECT_SOURCE_HOAN_THIEN_20261101.zip` đồng bộ mã nguồn, notebook, cấu hình, hồ sơ kết quả và báo cáo học thuật 34 trang ở `report/`. Tệp DELIVERY_MANIFEST.json ghi SHA256 từng tệp. Báo cáo giữ cấu trúc IUH 1.1–1.6; lịch sử V1/V2/ECFS nằm trong phụ lục. Các bảng sai số không thay đổi; không có lượt huấn luyện mới.

Đối chiếu nguồn 02E R2: bản CSV gốc và 112 block cùng 5.566 định danh, nhưng bản gốc có thêm 115.453 dòng; chưa phân rã nguyên nhân ở cấp bản ghi. Con số mô tả 5.567 hộ không phải số ID quan sát trong hai bản phát hành. Metadata JSON-LD của London Datastore dẫn giấy phép CC BY 4.0; điều này xác minh phiên bản giấy phép nguồn công bố, không bao trùm mọi thành phần bổ sung của bản Kaggle. Quy ước timezone/DST và đầu–cuối khoảng đo cho đúng snapshot 112 tệp chưa được chứng minh. Xem registry/source_documentation_review_20261101.json và results/source_reference_20261101/independent_acceptance.json.

Đây là gói học thuật cục bộ để tái lập và rà soát, không phải chứng nhận quyền phân phối lại toàn bộ thành phần. Không đóng gói RAW, Parquet, cache NPY hay checkpoint. Gói demo CPU đã kiểm trước đó giữ nguyên. Nhóm tự điền thông tin, phân công, nhật ký họp, tự đánh giá và URL GitHub bằng dữ liệu thật. TEST giữ nhãn đánh giá hồi cứu. Những giới hạn nguồn được công bố trong báo cáo; không coi việc hoàn thiện văn bản là bằng chứng mọi giới hạn khoa học đã được giải quyết.



## Nghiên cứu thiết kế lại từ 03/11/2026

Theo yêu cầu mới, chỉ dùng London và huấn luyện lại với nhiều mốc thời gian. Các ngân sách 10M/cấu hình SN cũ thuộc hồ sơ lịch sử, không mặc định áp dụng cho nhánh mới. TEST London vẫn có lịch sử được quan sát. Giao thức đang thiết kế nằm ở `research_renewal/protocol.json`; trạng thái và phạm vi kiểm tra mã ở `research_renewal/status.json`.

Bắt đầu bằng `research_renewal/01_official_london_source_rebuild_cpu.ipynb` trên Kaggle CPU. Gắn CSV/ZIP nguồn chính thức từ02E nếu còn, hoặc bật Internet để notebook tải đúng archive đã khóa SHA256. Không gắn cache hoặc mô hình cũ. Notebook tạo Silver mới, quarantine và ledger; gửi EVIDENCE ZIP, đồng thời giữ DATA để tạo dataset cho bước tiếp theo. Mã nguồn hiển thị trực tiếp, notebook dưới1MB. Lượt Spark toàn bộ London của notebook 01 đã được đối chiếu; chuyển sang notebook 02 về ngữ nghĩa thời gian và nghiệm thu dữ liệu. Thiết kế các mô hình mới là kế hoạch, chưa có kết quả và chưa tuyên bố tốt hơn.
