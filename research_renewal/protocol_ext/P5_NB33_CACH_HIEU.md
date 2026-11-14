# P5 — NB33: các cách hiểu đã chốt trước khi chạy

Các điểm dưới đây được nêu khi đọc `P5_NB33_sieu_phan_luong.md` và được commit sau tag `v2-ext-protocol`, **trước mọi lượt chạy NB33** (chưa thấy kết quả nào). Chúng chỉ làm rõ chỗ giao thức chưa nói; không tham số, ngưỡng, seed hay cấu hình nào bị đổi.

1. **Đầu vào.**
   - Silver NB01: DATA NB01, hash manifest `25bf7c8d…`, giống NB29a.
   - DATA NB18 (`v2-hierarchy-data`, `196a0b01…`): danh sách hộ, khoảng lịch sử, khe bị che, chuỗi tổng cho W2 và dấu vân tay tham chiếu.
2. **W1.** Là hàm `e2` (NB18 J1a) của job NB25b `V2_25B_ETL_20261112T082157Z`, chép nguyên văn.
   - Thư mục `silver` của job trỏ (symlink) tới Silver NB01, vì NB25b đọc Silver từ thư mục làm việc. Silver NB01 là nguồn mà NB18 đã dùng.
   - Tham số như NB25b: lịch sử theo manifest DATA, mặt nạ 19/01/2014, điền tối đa 2 khe, 64 phân vùng shuffle.
   - 25% công tơ là các công tơ có `xxhash64(meter_id, 20131101) mod 4 = 0`, tính bằng Spark. Phần dư bằng 0 như nhau với `%` và `pmod`, nên tập này trùng tập q25 của NB30.
   - Thời gian đo là thời gian của bước `E2_l4_grid_fill`.
3. **W2.** Là hàm `j2_local` của NB25, chép nguyên văn: AutoETS_ZZA cho 100 chuỗi L0–L3 tại D = 27/02/2014, lịch sử 57 ngày, 8 phân vùng shuffle như cấu hình `J2_k*_p8`. Thời gian đo là thời gian của bước `S_local_fit`.
4. **Cấu hình Spark.**
   - Mỗi tải dùng `SPARK_CONF` của job gốc (NB25b cho W1, `run_config` của NB25 cho W2).
   - Cộng thêm hai thiết lập của quy ước 1.4: `spark.sql.adaptive.coalescePartitions.enabled = false` và Arrow bật.
   - `OMP_NUM_THREADS`, `OPENBLAS_NUM_THREADS` và `MKL_NUM_THREADS` bằng 1 ở mọi cấu hình.
5. **Topo.** Đọc từ `thread_siblings_list`; `lscpu -e` được ghi kèm.
   - P0 là lõi vật lý chứa CPU logic có số nhỏ nhất, P1 là lõi còn lại.
   - A = {CPU nhỏ nhất của P0}.
   - B = {CPU nhỏ nhất của P0, CPU nhỏ nhất của P1}.
   - C = hai CPU anh em của P0.
   - D = cả bốn CPU.
6. **Một lần đo = một tiến trình mới.** Lệnh là `taskset -c <danh sách> python nb33_job.py <cấu hình>`, với một SparkSession riêng như NB25b.
   - Thời gian đo là wall time của bước tải bên trong tiến trình, không gồm khởi động Spark.
   - Lượt khởi động là tiến trình đầu tiên của mỗi (cấu hình, tải) và bị bỏ.
   - Thứ tự: W1 trước, rồi W2. Mỗi tải có một vòng khởi động A, B, C, D, rồi 5 vòng đo xen kẽ A–B–C–D và D–C–B–A, bắt đầu bằng A–B–C–D.
7. **AFFINITY_VERIFIED.** Mỗi giây, notebook đọc affinity (sched_getaffinity, giống `taskset -p`) của mọi tiến trình con cháu: JVM và Python worker. `taskset -p` của JVM được ghi thêm một lần.
   - PASS khi mọi tiến trình java/python quan sát được có affinity đúng bằng tập cho phép.
   - Mỗi lần đo phải thấy ít nhất một JVM. Ở W2 phải thấy thêm ít nhất một Python worker.
8. **Lấy mẫu mỗi giây.**
   - Tần số trung bình là `scaling_cur_freq` của các CPU được phép.
   - iowait là Δiowait / Δtổng trên các dòng `/proc/stat` của các CPU được phép.
   - RSS là RSS lớn nhất của JVM.
   - Mỗi đại lượng lấy trung bình (RSS lấy lớn nhất) trong khoảng thời gian của bước tải. Không đọc được tần số thì ghi SKIP.
9. **perf.** Thử `perf stat -e cache-misses,instructions` một lần. Nếu chạy được thì bọc mọi lần đo bằng perf, nếu không thì ghi SKIP.
10. **Tăng tốc và H-HT.**
    - T(X) là median của 5 lần đo; bảng ghi kèm min và max (n < 8 nên không có CI).
    - S(X) = T(A) / T(X).
    - Ba điều kiện của P5 mục 4 được xét trên median, đúng như viết.
    - Karp–Flatt được báo thêm cho B và D, với p = số CPU logic được phép và p = số lõi vật lý được phép (C chỉ có một lõi vật lý, nên không tính theo lõi vật lý).
11. **Xung nhịp.** Nếu f(A) / f(D) − 1 > 10% ở một tải, notebook báo xung nhịp có ảnh hưởng ở tải đó và tính thêm tăng tốc chuẩn hóa S_f(X) = T(A)·f(A) / (T(X)·f(X)).
12. **W1_OUTPUT_IDENTICAL.** Đầu ra E2 được đổi sang dạng chuỗi L4 như bước E3 của NB25b, rồi lấy dấu vân tay bằng hàm `fingerprint` của NB25b, ngoài phần đo giờ.
    - Số dòng và dấu vân tay phải giống nhau ở mọi lần chạy.
    - Check phụ `W1_MATCHES_NB18` (không chặn) so với dấu vân tay L4 của cùng tập hộ trong DATA NB18.
13. **W2_OUTPUT_IDENTICAL.** Dự báo được sắp theo (unique_id, ds); số dòng phải bằng 100 × 48, và |Δ| ≤ 1e-9 so với lần chạy đầu tiên ở mọi lần chạy.
14. **TOPOLOGY_2_PHYSICAL_4_LOGICAL** FAIL thì notebook dừng trước khi đo. Ghi topo vào bảng.
15. **Ngân sách.** Ước tính khoảng 2,5–3 giờ. Nếu thời gian từ đầu notebook vượt 11 giờ, các lần đo còn lại được ghi SKIP và kết luận dùng những gì đã có.
16. **FIXTURE.**
    - Silver và DATA giả, topo giả {P0: 0, 1; P1: 2, 3}, chạy không có `taskset`, mỗi cấu hình 2 lần đo.
    - `AFFINITY_VERIFIED`, `TOPOLOGY_2_PHYSICAL_4_LOGICAL` và perf được ghi SKIP. Đây là kiểm thử đường ống, không phải phép đo.
17. **Tệp check** `checks.json` theo quy ước, thêm `checks.csv` như NB29–NB32.
