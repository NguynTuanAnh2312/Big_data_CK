# V2_33_HTPIN_20261114T133358Z — NB33, kiểm tra siêu phân luồng bằng ghim CPU (P5, D24)

Phép ghim CPU không ủng hộ giải thích siêu phân luồng (W1: T(A)/T(C) = 1,08 < 1,15); nguyên nhân của tăng tốc vượt số lõi vật lý vẫn chưa được xác định.

Tăng tốc so với A (median của 5 lần đo, mỗi lần một tiến trình mới): W1: S(B) = 1,74, S(C) = 1,08, S(D) = 2,02. W2: S(B) = 1,87, S(C) = 0,96, S(D) = 1,79. Không đọc được scaling_cur_freq trên máy này, nên không loại trừ được yếu tố xung nhịp. Lõi vật lý: [[0, 2], [1, 3]]; tập CPU: {'A': [0], 'B': [0, 1], 'C': [0, 2], 'D': [0, 1, 2, 3]}. perf: không khả dụng. Check: {'PASS': 17, 'SKIP': 2}.

W1 là bước E2 của NB25b trên 1100 hộ (25%); W2 là J2 của NB25 (100 chuỗi tổng, AutoETS_ZZA, D = 2014-02-27). Mã đo chép nguyên văn từ NB25/NB25b.
