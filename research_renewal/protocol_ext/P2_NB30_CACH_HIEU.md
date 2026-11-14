# P2 — NB30: các cách hiểu đã chốt trước khi chạy

Các điểm dưới đây được nêu khi đọc `P2_NB30_dataproc_nhieu_nut.md`. Chúng được commit sau tag `v2-ext-protocol` và **trước mọi lượt chạy NB30** (chưa thấy kết quả nào). Chúng làm rõ những chỗ giao thức chưa nói; không đổi số worker, loại máy, cấu hình executor, số lần lặp, seed hay check nào đã ghi.

1. **Thành phần.** NB30 gồm ba phần.
   - `30a_dataproc_stage_inputs_cpu.ipynb` (Kaggle) kiểm hash các đầu vào, dựng tệp cấu hình của hai job và chép đầu vào lên `gs://<bucket>/nb30/inputs/`.
   - Thư mục `dataproc/` chứa hai job PySpark, script `gcloud` tạo/xóa cụm (`nb30_run_all.sh`) và `VERSION_DIFF.md`.
   - `30b_dataproc_scaling_analysis.ipynb` (Kaggle hoặc máy cá nhân) đọc kết quả, tính bảng, hình, check và câu kết luận.

   Tên lượt chạy:
   - lượt trên cụm: `V2_30_DATAPROC_<UTC>` (script đặt);
   - lượt chép đầu vào: `V2_30_STAGE_<UTC>`;
   - lượt phân tích: `V2_30_SCALING_<UTC>`.
2. **Mã job giữ nguyên NB25b / NB25.**
   - `nb30_etl_job.py` chứa nguyên văn `nb25b_etl_job.py` của run NB25b `V2_25B_ETL_20261112T082157Z` (sha256 được kiểm khi dựng). Phần NB30 chỉ bọc bên ngoài:
     - gắn job group cho từng bước, để đọc số liệu shuffle;
     - lọc công tơ cho weak scaling;
     - đối chiếu riêng cho tập con.
   - `nb30_j6_job.py` chứa nguyên văn `v2_harness.py` và `JOB_CODE` của NB25 (lấy từ builder đã commit). Chỉ có **một** thay đổi, ghi ở `VERSION_DIFF.md`: nối đường dẫn bằng chuỗi thay cho `pathlib.Path`, vì `Path('gs://…')` làm mất một dấu `/`.
3. **Mỗi lần chạy là một tiến trình riêng.**
   - **J1-ETL:** mỗi lần chạy (1 khởi động + 3 đo) là một job Dataproc, tức một tiến trình driver và một SparkSession riêng, như NB25b. Thời gian ETL là tổng ba bước E1, E2, E3 đo trong job. Đối chiếu sổ dòng và dấu vân tay chạy sau phần đo.
   - **J6:** mỗi số worker dùng một job, chạy `run_config` của NB25: 1 khởi động, 5–10 lần đo, dừng sớm khi CI95 theo hạng nằm trong ±5%, ngân sách 30 phút cho mỗi cấu hình.
4. **Đợi đủ executor.** Trước phần đo, job đợi cho tới khi đủ k executor đăng ký với driver (tối đa 10 phút). Số executor đăng ký được ghi lại và kiểm trong `CONFIG_AS_REGISTERED`.
5. **Cấu hình Spark.**
   - Theo đúng mục 3 của P2: 1 executor mỗi worker, `spark.executor.instances = k`, `spark.executor.cores = 4`, `spark.executor.memory = 10g`, `spark.dynamicAllocation.enabled = false`, `spark.sql.shuffle.partitions = 16·k`, `spark.sql.adaptive.coalescePartitions.enabled = false`.
   - NB25b đặt số phân vùng shuffle riêng cho E1 (96) và E2/E3 (64). Trên cụm, cả hai lấy giá trị 16·k của P2.
   - Driver nằm trên master, `spark.driver.memory = 10g`.
   - `spark.sql.ansi.enabled = true` được đặt cho cả hai job. Nhờ vậy image có Spark 3.5 chạy cùng ngữ nghĩa với mặc định của Spark 4.0 trên Kaggle.
6. **Lưu trữ.**
   - Đầu vào, mọi dữ liệu trung gian và đầu ra của job đều nằm trên GCS, dưới `gs://<bucket>/nb30/<run_id>/`. Thời gian đo vì vậy gồm cả chi phí ghi lên GCS.
   - Dữ liệu trung gian của mỗi lần chạy bị xóa sau khi đối chiếu, để giảm phí lưu trữ.
   - Event log ghi không nén, không cuộn, tại `…/eventlog/<tên lần chạy>/`.
7. **Weak scaling.**
   - Tập công tơ gồm các `meter_id` (LCLid đã trim) có `pmod(xxhash64(meter_id, 20131101), 4)` thuộc {0} (25%) hoặc {0, 1} (50%); 100% là tất cả. Hàm băm tính bằng Spark.
   - Bộ lọc áp lên các dòng CSV sau bước phân loại của NB01, và áp lên bảng hộ của E2/E3.
   - Điểm 8 worker × 100% chính là phép đo strong scaling ở 8 worker, nên không chạy lại.
   - Hiệu suất weak: E_w(k) = T(2, 25%) / T(k, phần dữ liệu của k).
8. **Check cho tập con.** `LEDGER_MATCH` chỉ áp dụng cho lượt 100%. Sổ dòng của tập con vẫn được ghi lại, nhưng không có giá trị chuẩn. `L4_FINGERPRINT_MATCH` áp dụng cho mọi lượt: với tập con, giá trị chuẩn là dấu vân tay của các chuỗi L4 thuộc tập đó trong DATA NB18, do 30a tính.
9. **J6_REPRODUCES_STORE.**
   - Ở mỗi số worker, trước phần đo, job chạy một lượt J6 tham chiếu và so với dự báo đã lưu cho origin 27/02/2014:
     - SN48, SN336 và SWA7 của NB19;
     - GBM_L4 và GBM_agg của NB21;
     - GBM_L4_kwh và GBM_L4_kwh_BU của NB21b;
     - `RB_SEL`/base và `RB_GBM`/MinT-shrink (L0–L3) của NB23.
   - Sai số cho phép như NB25(a): |a − b| ≤ 1e-4 · max(|b|, 1e-3).
   - 30a chỉ chép các phân vùng tháng 01–02/2014 của kho dự báo, vì đây là đủ phần mà J6 và phép so cần.
10. **Image.**
    - Script thử lần lượt các image trong `IMAGE_VERSIONS`; mặc định là `3.0-debian12` (Spark 4.0), rồi `2.3-debian12` (Spark 3.5). Image đầu tiên tạo được cụm sẽ được dùng cho cả lượt.
    - Bản image chính xác, phiên bản Spark và Python được ghi vào kết quả và vào bảng phiên bản của 30b.
    - Thư viện cài bằng `dataproc:pip.packages`, với phiên bản như NB25. Nếu không cài được, script thử bộ dự phòng chỉ ghim xgboost, và ghi lại.
11. **Thứ tự và ngân sách.**
    - Mặc định chạy 2 → 4 → 8 worker. Đặt `ORDER="2 4 8 8 4 2"` để chạy đủ thứ tự trung hòa của P2.
    - Ở mỗi cụm: ETL 100% (1 + 3), rồi J6, rồi ETL weak của số worker đó (chỉ ở lần đầu gặp số worker này, và không chạy cho 8 worker).
    - Nếu ngân sách không đủ cho 8 worker, đặt `ORDER="2 4"`. Kết quả 8 worker khi đó là SKIP, đúng câu ở mục 9 của P2.
12. **Ước tính chi phí** được in trước khi tạo cụm. Đơn giá là tham số của script; mặc định là giá theo giờ của `n2-standard-4` ở `us-central1`, cộng phí Dataproc 0,01 USD/vCPU/giờ và đĩa.
    - Chi phí ước tính của từng cụm = số giờ từ lúc tạo tới lúc xóa (script ghi) × số nút × đơn giá.
    - Chi phí thực tế lấy từ trang Billing; người chạy ghi vào `billing_actual.json`, và 30b đọc tệp này. Nếu thiếu tệp, mục chi phí thực tế là SKIP.
13. **Đại lượng.**
    - S(k) = T(2)/T(k) theo median các lần đo; hiệu suất = S(k)/(k/2).
    - Karp–Flatt dùng p = k/2. P2 cũng yêu cầu p tính theo lõi vật lý, k × 2 / 4; vì mỗi nút đều có 2 lõi vật lý, giá trị này cũng bằng k/2. Bảng vẫn có đủ hai cột và ghi rõ hai cột trùng nhau.
    - Cận Amdahl trên hình dùng e đo ở số worker lớn nhất đã chạy: S(p) = 1/(e + (1 − e)/p).
14. **Shuffle.**
    - Số liệu shuffle của bước ROLLUP (E3) lấy từ event log. Đó là mọi stage thuộc job group `…|E3_rollup_write` của lần chạy.
    - Các cột: số stage, số task, byte và số dòng shuffle đọc, thời gian chờ fetch, byte shuffle ghi, thời gian ghi, và tổng thời gian chạy của executor.
15. **Câu kết luận J6.** Câu "Đúng như dự đoán…" được chọn khi S(8) ≤ 2,8 (= 1/0,36, dự đoán của P2); nếu không, dùng câu "Trái với dự đoán…". "Dừng ở khoảng …" là S lớn nhất đo được. Tỷ trọng S5 tính ở 8 worker, theo median thời gian từng bước.
16. **Check.**
    - `CLUSTER_DELETED`: sau mỗi cụm, script ghi kết quả `gcloud dataproc clusters list` lọc theo tiền tố của lượt; check đạt khi không còn cụm nào.
    - `CONFIG_AS_REGISTERED`: đối chiếu số worker và loại máy (lấy từ `clusters describe`), số và cấu hình executor (lấy từ SparkConf mà job đọc lại), cùng số executor thực sự đăng ký.
    - Ngoài ra có `PROTOCOL_TAG`, `JOBS_MATCH_REPO` (sha256 của job đã chạy trùng bản trong repo) và `INPUTS_MANIFEST` (đầu vào trên GCS trùng manifest của 30a).
17. **Hạn quota.** Chạy 8 worker cần ít nhất 36 vCPU N2 trong region. Script kiểm quota trước khi chạy và dừng nếu không đủ cho số worker lớn nhất trong `ORDER`.
