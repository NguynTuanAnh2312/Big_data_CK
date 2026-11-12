# Hiệu chỉnh hình của V2_25_SCALING_20261112T041015Z

Chỉ hai hình được sửa. Số đo, bảng, check (52/52 PASS) và STORE giữ nguyên như lúc chạy.

## G1: đường Amdahl

- **Lỗi:** bản gốc vẽ đường Amdahl S(k) = 1/(f + (1 − f)/k), với f = e(4) tính theo lõi logic (0,57). Máy Kaggle có 4 lõi logic nhưng chỉ 2 lõi vật lý. Vì vậy công thức coi hyper-thread là lõi thật, và đường Amdahl rơi xuống dưới chính điểm đo ở k = 2 (1,27 so với 1,47 đo được).
- **Sửa:** S(k) = 1/(f + (1 − f)/min(k, 2)), với f = Karp–Flatt tính theo p vật lý = 0,36. Đường mới đi qua cả hai điểm đo của J6.

## G2: chú thích thừa

Chú thích của G2 có mục `S_local_fit`, một bước chỉ có ở J2 và không có trong J6. Bản sửa bỏ mục này.

## Tệp

- `correction/redraw_figures.py`: vẽ lại hình từ `tables/` và `config.json` của lần chạy này, dùng đúng cell hình của notebook đã sửa. Không đo lại gì.
- `correction/G1_strong_scaling_corrected.png`, `correction/G2_j6_stages_corrected.png`.

Builder `build_scaling_notebook.py` đã được sửa theo. Các lần chạy NB25 sau sẽ cho ra thẳng hình đúng.
