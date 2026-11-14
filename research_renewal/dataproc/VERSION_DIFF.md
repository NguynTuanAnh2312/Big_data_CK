# NB30 — thay đổi của job so với lượt Kaggle (NB25 / NB25b)

Tệp này ghi **mọi** thay đổi giữa mã đã chạy trên Kaggle (Spark 4.0.4, Python 3.13, `local[k]`) và mã chạy trên Dataproc, theo mục 3 của P2. Phiên bản thực tế của image, Spark, Python và các thư viện được mỗi job ghi vào `results/*.json`; 30b tổng hợp chúng thành `tables/NB30_versions.csv`.

## Mã

| # | Tệp | Thay đổi | Lý do |
|---|---|---|---|
| 1 | `nb30_j6_job.py` | Trong `j6_full` và `j6_l4`, `w = lambda name: str(Path(work) / name)` được thay bằng `w = lambda name: _join(work, name)`, với `_join` nối chuỗi bằng `/`. | `pathlib.Path('gs://b/x')` thành `gs:/b/x`, nên đường dẫn GCS bị hỏng. Với đường dẫn cục bộ, kết quả không đổi. |
| 2 | `nb30_etl_job.py` | `stage()` của NB25b được bọc để gắn job group `<lần chạy>|<bước>` trước khi gọi bản gốc. | Để 30b tách được các stage của bước ROLLUP (E3) trong event log. Logic và phần đo giờ không đổi. |
| 3 | `nb30_etl_job.py` | `source_frame()` và `verify()` được bọc. Chúng chỉ đổi hành vi khi chạy tập con của weak scaling (lọc công tơ theo `xxhash64`; đối chiếu L4 với dấu vân tay của tập con). | P2 mục 4. Ở lượt 100%, hai hàm chạy đúng bản NB25b. |
| 4 | cả hai | Số phân vùng shuffle = 16·k cho mọi bước (NB25b: 96 cho E1, 64 cho E2/E3). `spark.sql.adaptive.coalescePartitions.enabled = false`. | P2 mục 3. |
| 5 | cả hai | `spark.sql.ansi.enabled = true`. | Spark 4.0 bật mặc định; nếu image dùng Spark 3.5 thì phải đặt rõ để giữ cùng ngữ nghĩa. |
| 6 | `nb30_j6_job.py` | `dims`, bảng hộ, bảng lựa chọn và booster được chép về đĩa của driver trước khi chạy. | `pd.read_parquet` và `load_booster` của NB25 đọc tệp cục bộ. |
| 7 | cả hai | Job đợi đủ k executor đăng ký rồi mới đo. | Trên YARN, executor khởi động bất đồng bộ. |

## Môi trường

- **Image.** Dùng image Spark 4.0 nếu tạo được cụm (`3.0-debian12`); nếu không, dùng `2.3-debian12` (Spark 3.5, Python 3.11). Bản dùng thực tế nằm trong `meta/run_meta.json` (`image_used`).
- **Thư viện.** Cài bằng `dataproc:pip.packages` với các phiên bản như NB25: xgboost 3.4.1, pandas 2.3.3, pyarrow 23.0.1, numpy 2.1.3, scipy 1.16.3, cùng gcsfs. Nếu cụm không tạo được với bộ này, script thử bộ dự phòng chỉ ghim xgboost, và ghi lại.
- **Lưu trữ.** Kaggle dùng đĩa cục bộ; Dataproc dùng GCS cho dữ liệu đầu vào, dữ liệu trung gian và đầu ra (cách hiểu 6).
