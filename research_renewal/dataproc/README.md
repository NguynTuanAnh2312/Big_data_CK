# NB30 — đo khả năng mở rộng trên Dataproc (P2, D21)

Các bước theo thứ tự:

1. **30a (Kaggle).** Gắn các input của NB25b và NB25: CSV LCL, `v2-hierarchy-data`, cùng output NB19, NB21, NB21b, NB23 (kèm `models/`). Liên kết tài khoản Google Cloud qua *Add-ons → Google Cloud Services*, điền `gcp_project` và `bucket` trong `CONFIG`, rồi chạy. Notebook kiểm hash, dựng `etl_base.json` và `j6_base.json`, rồi chép đầu vào lên `gs://<bucket>/nb30/inputs/` cùng `inputs_manifest.json`.
2. **Trên máy có `gcloud` (Cloud Shell là đủ).**
   - Chép `nb30.env.example` thành `nb30.env` rồi điền giá trị; tệp này không commit.
   - Chạy thử `DRY_RUN=1 bash nb30_run_all.sh nb30.env` để xem các lệnh sẽ chạy.
   - Chạy thật bằng `bash nb30_run_all.sh nb30.env`.
   - Mỗi số worker dùng một cụm mới (`--max-idle=30m --max-age=6h`). Cụm bị xóa ngay sau khi xong, và bẫy `EXIT` cũng xóa cụm khi có lỗi.
   - Cần quota ≥ 36 vCPU N2 cho 8 worker; script kiểm quota trước khi chạy.
3. **Tải kết quả.** Chạy `gsutil -m cp -r gs://<bucket>/nb30/<run_id> .`. Ghi tổng chi phí thực tế lấy từ trang Billing vào `<run_id>/billing_actual.json`, dạng `{"usd": 12.34, "note": "Billing > Reports, lọc theo label/thời gian"}`.
4. **30b.** Đưa thư mục `<run_id>` lên Kaggle làm dataset, hoặc chạy trên máy cá nhân, rồi chạy `30b_dataproc_scaling_analysis.ipynb`. Notebook tính bảng, hình, check và câu kết luận.

Danh sách thay đổi so với mã đã chạy trên Kaggle nằm ở `VERSION_DIFF.md`.
