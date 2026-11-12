# Tái lập V2: nhà máy dự báo điện năng London

Tài liệu này hướng dẫn chạy lại toàn bộ V2, từ CSV gốc đến dashboard, và cho biết nên đối chiếu kết quả với gì. Hai tệp đi kèm:

- [`V2_EVIDENCE_INDEX.md`](V2_EVIDENCE_INDEX.md): mọi run đã commit, kèm số check, thời gian, trạng thái (dùng hay bị thay), các tệp hiệu chỉnh và danh sách deviation. Tệp này do [`build_evidence_index.py`](build_evidence_index.py) sinh ra; chạy lại script sau mỗi run mới.
- [`PROTOCOL_V2.md`](PROTOCOL_V2.md) / [`protocol_v2.json`](protocol_v2.json): thiết kế đã đăng ký và các deviation D1–D19.

## 1. Nguyên tắc

1. **Quy tắc có trước kết quả.** Mỗi notebook có một deviation trong protocol, ghi trước khi notebook chấm hay đo bất cứ gì. Những thay đổi có sau khi đã thấy kết quả (D3, D10, D18) đều tự ghi rõ điều đó. Tag `v2-protocol` khóa EVAL: notebook nào chấm EVAL mà không có commit của tag thì dừng (`assert_test_lock`).
2. **Chuỗi hash.** Mỗi notebook tìm input theo hash manifest, kiểm hash từng tệp, và đòi `checks.csv` của run nguồn PASS hết. Hash của mọi input được ghi vào manifest đầu ra. Đổi một run ở thượng nguồn thì phải cập nhật hash mong đợi ở hạ nguồn.
3. **Notebook sinh từ builder.** Mỗi `.ipynb` được sinh bằng một `build_*.py` (`python build_xxx.py`). Notebook mang commit của builder (`build_commit`), commit của tag protocol và hash của protocol cùng harness. Không sửa `.ipynb` bằng tay.
4. **Lỗi được sửa công khai.** Không ghi đè một run đã có. Lỗi phát hiện sau run được ghi trong `CORRECTION.md` của run đó, kèm script tính lại từ chính bằng chứng của run. Builder được sửa để các run sau đúng ngay từ đầu.

## 2. Môi trường

| Thành phần | Phiên bản (theo manifest các run trên Kaggle) |
|---|---|
| Máy | Kaggle CPU: Intel Xeon 2,20 GHz, 4 lõi logic / 2 lõi vật lý, khoảng 32 GB RAM |
| Python / Java | 3.13.18 / OpenJDK 21 |
| Spark | PySpark 4.0.4, `local[4]` (trừ phép đo scaling) |
| Thư viện | pandas 2.3.3, pyarrow 23.0.1, numpy 2.1.3, scipy 1.16.3, xgboost 3.4.1, statsforecast 2.1.1 |
| App | streamlit, duckdb, plotly (xem `v2_app/requirements.txt`) |

Ô đầu của mỗi notebook tự cài các gói còn thiếu. NB19–NB21b nên bật Internet trên Kaggle (NB20 bắt buộc) để cài `statsforecast`.

## 3. Thứ tự chạy

Tên dataset Kaggle là tên đã dùng trong dự án; khi chạy lại, gắn output của run trước bằng *Add Input → Notebook Output* hoặc tải lên thành dataset. Thời gian là thời gian đã đo của run được dùng (xem chỉ mục).

| Bước | Notebook | Builder | Input | Đầu ra (tiền tố run) | Thời gian |
|---|---|---|---|---|---|
| 0 | `01_official_london_source_rebuild_cpu.ipynb` (V1) | `build_notebook.py` | CSV chính thức `CC_LCL-FullData.csv` (8,54 GB) | `RENEWAL_01_…_DATA` (Silver, 167.811.461 dòng) | 44 phút |
| 1 | `17_audit_panel_protocol_cpu.ipynb` | `build_audit_v2_notebook.py` | Silver NB01 (167.811.461 dòng), thông tin hộ, ngày lễ, thời tiết, biểu giá | `V2_17_AUDIT_PANEL_` (panel 4.367 hộ, khe bị che) | 9 phút |
| 2 | `18_hierarchy_build_cpu.ipynb` | `build_hierarchy_notebook.py` | Silver NB01, output NB17 | `V2_18_HIERARCHY_` → dataset `v2-hierarchy-data` (DATA `196a0b01…`) | 21 phút |
| 3 | `19_backtest_harness_cpu.ipynb` | `build_backtest_notebook.py` | DATA | `V2_19_BACKTEST_` (baseline, eval) | 25–45 phút |
| 4 | `20_local_models_cpu.ipynb` | `build_local_models_notebook.py` | DATA, NB19 | `V2_20_LOCAL_` (AutoETS_ZZA, AutoTheta) | khoảng 1,8 giờ |
| 5 | `21_global_gbm_spark_cpu.ipynb` | `build_global_gbm_notebook.py` | DATA, NB19 (NB20 tùy chọn) | `V2_21_GBM_` (+ `models/`) | khoảng 4 giờ |
| 6 | `21b_gbm_intraday_kwh_cpu.ipynb` | `build_gbm_intraday_notebook.py` | DATA, NB19 (NB21 tùy chọn) | `V2_21B_GBMID_` (+ `models/`) | khoảng 4 giờ |
| 7 | `22_v1_intraday_component_cpu.ipynb` | `build_v1_intraday_notebook.py` | DATA, NB19, output NB10 của V1 (NB21b tùy chọn) | `V2_22_V1ID_` | dưới 10 phút |
| 8 | `23_select_reconcile_stats_cpu.ipynb` | `build_select_reconcile_notebook.py` | DATA, NB19, NB20 (run 2), NB21, NB21b (NB22 tùy chọn) | `V2_23_SELREC_` | khoảng 47 phút |
| 9 | `23b_final_system_intervals_cpu.ipynb` | `build_final_system_notebook.py` | DATA, NB19, NB21, NB21b, NB23 (cả thư mục run, có `STORE/forecasts`) | `V2_23B_FINAL_` (hệ thống cuối D18) | ước tính 20–40 phút |
| 10 | `24_aggregation_curve_cpu.ipynb` | `build_aggregation_curve_notebook.py` | DATA, NB19, NB21b | `V2_24_AGGCURVE_` | khoảng 6 phút |
| 11 | `25_scaling_throughput_cpu.ipynb` | `build_scaling_notebook.py` | DATA, NB19, NB21, NB21b (cả `models/`), NB23 | `V2_25_SCALING_` | khoảng 3 giờ |
| 12 | `25b_etl_throughput_cpu.ipynb` | `build_etl_throughput_notebook.py` | CSV chính thức, DATA | `V2_25B_ETL_` | ước tính 5–7 giờ |
| 13 | `26_serving_dashboard_cpu.ipynb` | `build_serving_notebook.py` | DATA, NB19, NB23, NB23b, NB24, NB25 (cả `STORE/` và `tables/`) | `V2_26_SERVE_` + `_APP.zip` | ước tính 10–20 phút |
| 14 | `27_api_streaming_cpu.ipynb` | `build_api_streaming_notebook.py` | output NB26 | `V2_27_APISTREAM_` | ước tính 10 phút |

Các bước 9–12 không phụ thuộc nhau, có thể chạy song song trong các phiên Kaggle khác nhau. NB26 cần NB23b. Mọi notebook chỉ cần CPU.

## 4. Seed

| Notebook | Seed | Dùng cho |
|---|---|---|
| NB18 | `20131101` (+1, +2) | Gán pseudo-feeder: `xxhash64(LCLid, seed)`; hai seed phụ cho độ vững L3 |
| NB19 | `20131101` | Chọn chuỗi cho phép kiểm chéo với cài đặt tham chiếu |
| NB20 | `20131101` | Mô hình local (statsforecast) |
| NB21, NB21b | `20131101` | `random_state` của XGBoost và lấy mẫu phân số dữ liệu train |
| NB23 | `23` | Bootstrap của các kiểm định |
| NB23b | `18` | Chọn 50 ô kiểm tra không nhìn trước |
| NB24 | `2024` (nhóm), `24` (bootstrap) | Lấy mẫu 950 nhóm hộ; bootstrap B = 1.000 |
| NB25 | `25` | Tập hộ con cho size-up và weak scaling |
| NB27 | `27` | 300 request ngẫu nhiên để đo độ trễ API |

## 5. Đối chiếu kết quả

- Mỗi run có `checks.csv`. Một run chỉ được dùng khi mọi check chặn đều PASS. Bảng [`V2_EVIDENCE_INDEX.md`](V2_EVIDENCE_INDEX.md) giải thích từng FAIL hay SKIP còn lại.
- Các phép tái tạo chéo đáng tin nhất:
  - NB22 tái tạo MAE của V1 đến 1e-14.
  - NB25 chạy lại "ngày mai" và khớp dự báo đã lưu của NB23: sai lệch 0 cho hệ thống cuối, 5,8e-8 cho MinT-shrink.
  - NB25b dựng lại từ CSV phải ra đúng sổ dòng của NB01 và đúng dấu vân tay DATA của NB18.
  - NB26 tính lại sai số từ bản trích bằng DuckDB, phải khớp `eval` của NB23b.
- **Tệp hiệu chỉnh** (chi tiết trong chỉ mục):
  - [`V2_22_V1ID_…/CORRECTION.md`](V2_22_V1ID_20261111T185419Z/CORRECTION.md): một dòng sign test.
  - [`V2_23_SELREC_…/CORRECTION.md`](V2_23_SELREC_20261111T195548Z/CORRECTION.md): các dòng `SEL_*` bị nhóm theo `run_id` nguồn.
  - [`V2_25_SCALING_…/CORRECTION.md`](V2_25_SCALING_20261112T041015Z/CORRECTION.md): đường Amdahl tính theo lõi logic.

## 6. Kiểm thử trên máy (fixture)

Trước mỗi lần chạy trên Kaggle, notebook được chạy toàn bộ trên một bộ dữ liệu thu nhỏ nhưng cùng dạng: 311 hộ, 328 chuỗi, 180 origin. Runner nằm trong `.local/nbXX_check/run_nbXX.py`. Thư mục `.local/` không được commit, vì chứa dữ liệu và đường dẫn của máy cá nhân. Runner chỉ thay vài khóa cấu hình (đường dẫn, hash DATA của fixture, kích thước, bộ nhớ driver) rồi `exec` từng ô code của notebook.

Bài học đã gặp: fixture tổng hợp từng che mất một lỗi đặc tả (AutoETS chọn mô hình không mùa vụ, D10). Vì vậy, kiểm tra độ hợp lý của mô hình được làm thêm trên một chuỗi tải thật ngoài LCL.

## 7. Triển khai app

1. Giải nén `<run_id>_APP.zip` của NB26 vào `research_renewal/v2_app/`, gồm cả `serve/`. Bản trích dưới 100 MB, chỉ có chuỗi L0–L3 với ít nhất 5 hộ.
2. `.gitignore` của `research_renewal/` đã có ngoại lệ cho `v2_app/serve/*.parquet`.
3. Chạy local: `cd research_renewal/v2_app && streamlit run streamlit_app.py`. API: `uvicorn api.main:app --port 8000`.
4. Streamlit Community Cloud: đẩy repo lên GitHub, chọn main file `research_renewal/v2_app/streamlit_app.py`. Ứng dụng đọc `serve/` qua DuckDB; hàm chặn riêng tư dừng app nếu bản trích có chuỗi L4 hoặc nút dưới 5 hộ.

## 8. Chạy ETL trên cụm (tùy chọn)

Output NB25b có `dataproc/nb25b_etl_job.py`: đúng mã đã đo, tự chứa, đọc và ghi qua Spark nên dùng được đường dẫn `gs://`. Kèm theo là `dataproc/cluster_config.example.json`. Các bước chạy trên Dataproc ghi ở mục 4 của notebook. Một lần chạy trên cụm chỉ được tính khi phần đối chiếu (`verify.ok`) đạt.
