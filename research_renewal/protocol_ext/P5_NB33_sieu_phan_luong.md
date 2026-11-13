# P5 — NB33: Kiểm tra giả thuyết siêu phân luồng (quyết định D24)

## 1. Mục tiêu
ETL tăng tốc 2,20 lần trên local[4] dù máy chỉ có 2 lõi vật lý, nên Karp–Flatt theo lõi vật lý âm. Báo cáo hiện nêu siêu phân luồng (hyper-threading) là giả thuyết, chưa loại trừ hiệu ứng bộ đệm hay xung nhịp tăng cường. NB33 ghim tiến trình Spark vào những CPU logic cụ thể để tách ảnh hưởng của luồng thứ hai trên cùng một lõi vật lý.

## 2. Cấu hình (ghim CPU bằng `taskset`)
Đọc topo từ `/sys/devices/system/cpu/cpu*/topology/thread_siblings_list` và `lscpu -e`. Ký hiệu hai lõi vật lý là P0, P1; mỗi lõi có hai CPU logic (anh em siêu phân luồng).

| Mã | Spark | CPU logic được phép | Ý nghĩa |
|---|---|---|---|
| A | local[1] | 1 CPU của P0 | Cơ sở một luồng |
| B | local[2] | 1 CPU của P0 + 1 CPU của P1 | Hai lõi vật lý riêng |
| C | local[2] | 2 CPU anh em của P0 | Hai luồng trên cùng một lõi vật lý |
| D | local[4] | cả 4 CPU | Như NB25b |

Spark được khởi chạy trong tiến trình con bằng `taskset -c <danh sách> python job.py`, để JVM và mọi Python worker kế thừa affinity. Kiểm tra affinity thật bằng `taskset -p` trên PID của JVM và của các Python worker trong lúc chạy.

## 3. Tải công việc
- **W1 (nặng vào ra):** bước Silver → lưới L4 của ETL (NB25b bước 2) trên **25% công tơ** (xxhash64(LCLid, 20131101) mod 4 = 0), để mỗi lần chạy khoảng 3–4 phút ở cấu hình A.
- **W2 (nặng tính toán):** J2 của NB25 (fit AutoETS_ZZA cho 100 chuỗi tổng hợp tại D = 27/02/2014).
- Lặp: 1 lượt khởi động + 5 lần đo mỗi cấu hình × tải; thứ tự cấu hình xoay vòng A, B, C, D, D, C, B, A, … để trung hòa trôi nhiệt.
- Trong mỗi lần đo, lấy mẫu mỗi giây: `scaling_cur_freq` của các CPU được phép (nếu đọc được), `/proc/stat` (tỷ lệ iowait), RSS của JVM. Nếu `perf stat` khả dụng, ghi thêm cache-misses và instructions; nếu không, ghi SKIP.

## 4. Dự đoán và tiêu chí đăng ký trước
- **H-HT (giả thuyết siêu phân luồng được ủng hộ)** khi cả ba điều sau đúng:
  1. Với W1: T(A) / T(C) ≥ 1,15 (luồng thứ hai trên cùng lõi vẫn giúp tải nặng vào ra ít nhất 15%).
  2. Với W2: T(A) / T(B) > T(A) / T(C) (hai lõi vật lý riêng tốt hơn hai luồng trên một lõi cho tải tính toán).
  3. Với W1: T(A) / T(D) > T(A) / T(B) (thêm luồng anh em vào hai lõi vật lý vẫn tăng tốc).
- **Xung nhịp tăng cường:** nếu tần số trung bình ở cấu hình A cao hơn ở D quá 10%, báo rằng xung nhịp có ảnh hưởng và tính thêm tăng tốc đã chuẩn hóa theo tần số.
- Nếu `scaling_cur_freq` không đọc được trên máy ảo Kaggle, ghi SKIP và nêu rõ không loại trừ được yếu tố xung nhịp.

## 5. Check
- `TOPOLOGY_2_PHYSICAL_4_LOGICAL`: máy có đúng 2 lõi vật lý, 4 CPU logic; nếu khác, dừng và ghi lại (cấu hình B/C phải định nghĩa lại theo topo thật, ghi vào AMENDMENTS.md trước khi đo).
- `AFFINITY_VERIFIED`: affinity thật của JVM và Python worker khớp cấu hình.
- `W1_OUTPUT_IDENTICAL`: số dòng và fingerprint đầu ra của W1 giống nhau ở mọi cấu hình.
- `W2_OUTPUT_IDENTICAL`: dự báo của W2 giống nhau ở mọi cấu hình (sai số 1e-9).

## 6. Đầu ra
`tables/NB33_topology.csv`, `NB33_timings.csv` (cấu hình, tải, lần, wall, tần số TB, iowait TB), `NB33_speedups.csv`; `figures/NB33_ht_speedups.png` (hai panel W1, W2; cột tăng tốc của B, C, D so với A).

## 7. Câu kết luận đã chốt
- **Nếu H-HT được ủng hộ:** "Khi ghim tiến trình, hai luồng trên cùng một lõi vật lý tăng tốc tải nặng vào ra … lần nhưng chỉ … lần với tải tính toán, trong khi hai lõi vật lý riêng tăng tốc … lần. Kết quả ủng hộ giải thích rằng tăng tốc vượt số lõi vật lý của ETL đến từ siêu phân luồng."
- **Nếu không:** "Phép ghim CPU không ủng hộ giải thích siêu phân luồng (…); nguyên nhân của tăng tốc vượt số lõi vật lý vẫn chưa được xác định." Báo cáo khi đó giữ nguyên cách viết thận trọng hiện tại.
