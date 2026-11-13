# P2 — NB30: Đo khả năng mở rộng trên cụm Dataproc nhiều nút (quyết định D21)

## 1. Mục tiêu
Mọi số đo hiệu năng hiện có (NB25, NB25b) là Spark local trên một máy ảo 4 lõi logic / 2 lõi vật lý. NB30 chạy lại **cùng hai tác vụ** trên cụm Google Cloud Dataproc với số worker thay đổi, để đo strong scaling và weak scaling theo **số nút**, và kiểm tra bước điều hòa trên driver có trở thành nút thắt không.

Phần NB30 gồm: một thư mục `dataproc/` chứa job PySpark và script `gcloud`, cùng một notebook phân tích (chạy trên Kaggle hoặc máy cá nhân) đọc kết quả từ GCS.

## 2. Câu hỏi và dự đoán đăng ký trước
- **Q-C1 (strong scaling ETL):** Với dữ liệu cố định, ETL CSV → Silver → lưới L4 → ROLLUP tăng tốc thế nào khi số worker là 2 → 4 → 8? Dự đoán: S(8 worker so với 2) ≥ 2,5 vì các bước ETL song song theo phân vùng.
- **Q-C2 (strong scaling J6):** Tác vụ dự báo "ngày mai" cho 4.467 chuỗi có tăng tốc khi thêm nút không? Dự đoán từ Karp–Flatt của NB25 (e ≈ 0,36): S ≤ 1/e ≈ 2,8 dù thêm bao nhiêu nút; phần tuần tự nằm ở bước S5 (điều hòa trên driver).
- **Q-C3 (weak scaling ETL):** Khi dữ liệu và số worker cùng tăng (25% / 50% / 100% số công tơ với 2 / 4 / 8 worker), hiệu suất weak T(2, 25%) / T(k, dữ liệu tương ứng) ≥ 0,8.
- Không có ngưỡng "đạt/không đạt"; NB30 là phép đo. Kết quả được so với dự đoán trên và báo đúng như đo được.

## 3. Cấu hình cụm (chốt trước)
- Image Dataproc có Spark ≥ 3.5 (ưu tiên image có Spark 4.0 nếu có). Ghi chính xác image version vào `runs.parquet`. Nếu job cần sửa vì khác phiên bản Spark so với Kaggle (4.0.4), ghi từng thay đổi vào `dataproc/VERSION_DIFF.md`.
- Master: `n2-standard-4`. Worker: `n2-standard-4` (4 vCPU = 2 lõi vật lý, 16 GB). Số worker: **2, 4, 8**.
- Executor: 1 executor mỗi worker, `spark.executor.cores=4`, `spark.executor.memory=10g`, `spark.dynamicAllocation.enabled=false`, `spark.sql.shuffle.partitions = 4 × tổng số lõi executor`, `spark.sql.adaptive.coalescePartitions.enabled=false`.
- Dữ liệu: CSV gốc LCL và các bảng đầu vào của J6 chép lên một bucket GCS cùng region với cụm. Đầu ra ghi vào `gs://<bucket>/nb30/<run_id>/`.
- Thư viện cho J6 trên worker: xgboost, pandas, pyarrow, numpy, scipy với phiên bản như NB25 (cài bằng initialization action hoặc thuộc tính `dataproc:pip.packages`).
- **An toàn chi phí:** mọi cụm tạo với `--max-idle=30m --max-age=6h`; script luôn xóa cụm ở cuối (kể cả khi lỗi, dùng `trap`). Trước khi tạo cụm, in ước tính chi phí theo giờ của cấu hình và tổng số giờ dự kiến.

## 4. Tác vụ
- **J1-ETL:** đúng logic NB25b: làm sạch CSV → Silver (Parquet, phân vùng tháng × nhóm công tơ), Silver → lưới L4 (sequence + explode, nối trái, điền tiến ≤ 2 khe), ROLLUP L0–L3, ghi zstd. Đo riêng ba bước và tổng.
- **J6:** đúng định nghĩa NB25(a): origin D = 27/02/2014, năm bước S1–S5, 4.467 × 48 dự báo, dùng booster EVAL-refit đã lưu.
- **Weak scaling ETL:** chọn tập công tơ theo `xxhash64(LCLid, 20131101) mod 4`: 25% = {0}, 50% = {0,1}, 100% = tất cả; chạy với 2 / 4 / 8 worker tương ứng.

## 5. Lặp đo
- J1-ETL: 1 lượt khởi động (có thể là lượt kiểm tra sổ dòng) + **3 lần đo** mỗi cấu hình (giới hạn chi phí); báo min/median/max.
- J6: 1 lượt khởi động + 5–10 lần đo theo quy tắc NB25(d).
- Thứ tự cấu hình: 2 → 4 → 8 → 8 → 4 → 2 worker nếu ngân sách cho phép (trung hòa hiệu ứng làm ấm), nếu không thì 2 → 4 → 8.
- Cụm được tạo mới cho mỗi số worker; không thay đổi số worker của cụm đang chạy.

## 6. Đại lượng báo cáo
- Median wall time; thông lượng bản ghi nguồn/giây (ETL) và dự báo/giây (J6).
- `core_seconds_per_1000 = wall × (số worker × 4) / (n_forecasts / 1000)` cho J6.
- Tăng tốc S(k) = T(2 worker) / T(k worker); hiệu suất S(k) / (k/2).
- Karp–Flatt với p = k/2 (cơ sở 2 worker), và với p tính theo lõi vật lý (k × 2 / 4).
- Phân rã thời gian J6 theo S1–S5 ở mỗi cấu hình: tỷ trọng S5 phải được báo để trả lời Q-C2.
- Thời gian shuffle đọc/ghi và số task (từ Spark event log hoặc REST API) cho bước ROLLUP.
- Tổng chi phí thực tế (USD) của toàn bộ NB30 từ trang Billing.

## 7. Check
- `LEDGER_MATCH`: mỗi lần chạy ETL phải tái lập sổ dòng của NB25b: 167.932.474 bản ghi nguồn; 5.560 dòng Null; 115.453 dòng trùng; 167.811.461 dòng Silver; 127.236.912 dòng L4.
- `L4_FINGERPRINT_MATCH`: fingerprint xxhash64 của dữ liệu L4 bằng giá trị của NB25b.
- `J6_REPRODUCES_STORE`: lượt tham chiếu J6 tái lập dự báo đã lưu trong sai số NB25(a) (|a − b| ≤ 1e-4 · max(|b|, 1e-3)).
- `CLUSTER_DELETED`: sau mỗi cấu hình, `gcloud dataproc clusters list` không còn cụm của NB30.
- `CONFIG_AS_REGISTERED`: số worker, loại máy, executor cores khớp mục 3.

## 8. Đầu ra
`tables/NB30_etl_strong.csv`, `NB30_etl_weak.csv`, `NB30_j6_strong.csv`, `NB30_j6_stages.csv`, `NB30_shuffle.csv`, `NB30_cost.csv`; `figures/NB30_strong_scaling.png` (ETL và J6, kèm đường tuyến tính và cận Amdahl với e đo được), `NB30_j6_stage_share.png`, `NB30_weak_efficiency.png`; `dataproc/` (job, script tạo/xóa cụm, `VERSION_DIFF.md`).

## 9. Câu kết luận đã chốt
- Báo ETL: "Trên cụm Dataproc, ETL cho 167,9 triệu bản ghi giảm từ … phút với 2 worker xuống … phút với 8 worker (tăng tốc …, hiệu suất …)."
- Báo J6 theo một trong hai câu: "Đúng như dự đoán từ Karp–Flatt, tăng tốc của tác vụ dự báo toàn hệ thống dừng ở khoảng …; bước điều hòa trên driver chiếm …% thời gian ở 8 worker." hoặc "Trái với dự đoán, …".
- Nếu ngân sách không đủ cho 8 worker, báo kết quả 2 và 4 worker và ghi rõ cấu hình 8 worker không chạy (SKIP do ngân sách).
