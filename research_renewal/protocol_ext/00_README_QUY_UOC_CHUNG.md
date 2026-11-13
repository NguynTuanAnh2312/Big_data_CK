# Bộ giao thức mở rộng V2-EXT (NB29–NB36)

Bộ này gồm 8 giao thức cho các thực nghiệm bổ sung của đồ án "Dự báo tiêu thụ điện năng ở quy mô lớn". Mỗi giao thức là một notebook Kaggle mới, đánh số tiếp theo NB28 (report pack). Mọi quy tắc trong các tệp này phải được **commit và gắn git tag trước khi chạy bất kỳ notebook nào trên dữ liệu thật**.

| Tệp | Notebook | Quyết định | Câu hỏi | Ưu tiên |
|---|---|---|---|---|
| P1_NB29_fold2_mua_dong_2012.md | NB29 | D20 | D18 có thắng D14g trên một fold độc lập không? | Cao |
| P2_NB30_dataproc_nhieu_nut.md | NB30 | D21 | ETL và dự báo toàn hệ thống mở rộng thế nào trên cụm nhiều nút? | Cao |
| P3_NB31_duong_cong_du_lieu_nhieu_seed.md | NB31 | D22 | "10% dữ liệu là đủ" có vững qua nhiều hạt giống không? | Trung bình, làm sớm |
| P4_NB32_h1_bootstrap_phu_thuoc.md | NB32 | D23 | Kết luận H1 có vững khi tính phụ thuộc giữa các nhóm và theo thời gian không? | Trung bình, làm sớm |
| P5_NB33_sieu_phan_luong.md | NB33 | D24 | Tăng tốc vượt số lõi vật lý có do siêu phân luồng không? | Thấp, rẻ |
| P6_NB34_co_lo_gia_lap.md | NB34 | D25 | Kết luận H3 có phụ thuộc cỡ lộ giả lập không? | Trung bình |
| P7_NB35_thoi_tiet.md | NB35 | D26 | Thời tiết hạ sàn sai số H1 được bao nhiêu? | Mở rộng |
| P8_NB36_ho_bi_loai.md | NB36 | D27 | Kết luận H2 có đúng với các hộ bị loại khỏi tập hộ cố định không? | Mở rộng |

Thứ tự chạy khuyến nghị: NB32, NB34, NB31, NB33 (rẻ, có kết quả chắc chắn) → NB29, NB30 (giá trị cao nhất) → NB35, NB36.

---

## 1. Quy ước chung (áp dụng cho mọi notebook NB29–NB36)

### 1.1. Khóa giao thức
1. Tạo thư mục `protocol_ext/` trong repo, chép 9 tệp này vào, commit, rồi gắn tag `v2-ext-protocol`. Ghi giờ UTC của tag vào `protocol_ext/TAG_TIME.txt`.
2. Mỗi notebook đọc biến `PROTOCOL_TAG = "v2-ext-protocol"` và ghi vào bảng `runs`. Notebook phải dừng (raise) nếu tag không tồn tại trong repo đính kèm.
3. Mọi thay đổi quy tắc sau khi gắn tag được ghi vào `protocol_ext/AMENDMENTS.md` với: thời điểm UTC, nội dung, lý do, và **đã thấy kết quả của notebook đó hay chưa**. Nếu đã thấy, phải báo kết quả theo cả quy tắc cũ và quy tắc mới.
4. Không tinh chỉnh bất kỳ tham số nào theo kết quả của cửa sổ đánh giá. Siêu tham số GBM giữ nguyên như NB21 (D11b): `n_estimators=300, max_depth=8, learning_rate=0.1, min_child_weight=100, subsample=0.8, colsample_bytree=0.8, max_bin=256, reg_lambda=1.0, tree_method="hist"`.

### 1.2. Tái sử dụng mã
- Dùng lại các hàm của `v2_harness.py` thay vì viết lại: `dayahead_features`, `dayahead_baselines`, `series_static`, `series_metrics`, `level_metrics`, `reconcile_origin`, `mint_general`, `shrink_lambda`, `top_down_fp`, `local_forecasts`. Nếu cần thêm tham số (ví dụ ngày cửa sổ), thêm tham số có giá trị mặc định bằng giá trị cũ, để các notebook cũ chạy lại không đổi kết quả.
- Đầu vào là các dataset Kaggle đã có: `DATA` (v2-hierarchy-data), `STORE19`, `STORE20`, `STORE21`, `STORE21b`, `STORE23`, `STORE23b`, `STORE24`, `STORE25`, `STORE25b`, cùng Silver. Mỗi notebook kiểm sha256 hoặc fingerprint của đầu vào trước khi chạy (giống NB20–NB26) và ghi vào `inputs.json`.
- Seed mặc định của dự án: `20131101`. Seed mới chỉ được dùng khi giao thức ghi rõ.

### 1.3. Mã lượt chạy và đầu ra
- `run_id = "V2_<số NB>_<TÊN>_<YYYYMMDDTHHMMSSZ>"`, ví dụ `V2_29_FOLD2_20261115T083000Z`.
- Mỗi lượt chạy ghi vào `/kaggle/working/<run_id>/`:
  - `runs.parquet`: run_id, notebook, protocol_tag, git commit, thời điểm bắt đầu/kết thúc, wall time, cấu hình (JSON), môi trường (python, pyspark, xgboost, pandas, numpy, scipy, java, cpu_model, cores_logical, cores_physical, ram_kb).
  - `checks.json`: danh sách check, mỗi check có `name`, `status` (PASS/FAIL/SKIP), `value`, `rule`.
  - `summary.json`: các con số kết luận chính.
  - `tables/*.csv`, `figures/*.png` (300 dpi, chữ đen, nền trắng, không in tiêu đề "G1 — ..." trong ảnh; tiêu đề để báo cáo tự đặt).
  - `README.md`: tóm tắt một đoạn kết quả, viết sau khi chạy.
- Một check FAIL không được tự sửa bằng cách đổi quy tắc. Ghi lại, giải thích trong README, và báo cáo như một độ lệch.

### 1.4. Đo thời gian
- Mọi phép đo hiệu năng theo NB25 (D16): mỗi cấu hình một tiến trình và một SparkSession riêng; `spark.sql.adaptive.coalescePartitions.enabled=false`; Arrow bật; `clearCache()` trước mỗi lần lặp; 1 lượt khởi động bị bỏ; 5–10 lần đo; dừng sớm khi CI95 theo hạng của median nằm trong ±5%; với n < 8 chỉ báo min/median/max.
- `core_seconds_per_1000 = wall × số_luồng_cấp_phát / (n_forecasts / 1000)`.
- Karp–Flatt `e = (1/S − 1/p) / (1 − 1/p)` báo với cả p = số lõi logic và p = số lõi vật lý. Khi `e < 0`, ghi rõ "tăng tốc vượt p; e không diễn giải được là phần tuần tự".

### 1.5. Thống kê
- Bootstrap: B = 2.000 cho chênh lệch độ đo, B = 1.000 cho fit đường cong; khoảng phân vị 2,5–97,5%; seed ghi rõ trong mỗi giao thức.
- Kiểm định phụ trong một họ được hiệu chỉnh bằng Holm.
- Mọi kết luận đều được báo, kể cả khi kết quả **không ủng hộ** giả thuyết. Mỗi giao thức có sẵn câu kết luận cho cả hai trường hợp.

---

## 2. Prompt mẫu cho agent VS Code

Dán khối sau cho agent, thay `<TỆP>` bằng tên giao thức:

```
Bạn là kỹ sư dữ liệu của dự án V2 (dự báo điện năng phân cấp trên Spark, dữ liệu Low Carbon London).
Đọc kỹ protocol_ext/00_README_QUY_UOC_CHUNG.md và protocol_ext/<TỆP>, cùng v2_harness.py và notebook gốc được nhắc tới.
Nhiệm vụ: sinh một notebook Kaggle (CPU, PySpark 4.0.x, Python 3.13) hiện thực ĐÚNG giao thức.
Ràng buộc:
- Không đổi bất kỳ tham số, ngưỡng, seed, cửa sổ thời gian nào đã ghi trong giao thức.
- Tái sử dụng hàm của v2_harness.py; nếu phải sửa, chỉ thêm tham số có giá trị mặc định giữ nguyên hành vi cũ.
- Hiện thực đủ mọi check trong mục "Check" của giao thức và ghi checks.json.
- Ghi đầu ra đúng tên tệp ở mục "Đầu ra".
- Có một ô "FIXTURE" chạy toàn bộ notebook trên dữ liệu thu nhỏ (ví dụ 50 hộ, 10 origin) để kiểm thử trước; ô này không được đọc cửa sổ đánh giá thật.
- Đầu notebook in cấu hình và môi trường; cuối notebook in bảng check và summary.json.
Trước khi viết mã, liệt kê các điểm trong giao thức mà bạn thấy mơ hồ và đề xuất cách hiểu; không tự ý chọn khi giao thức đã quy định.
```
