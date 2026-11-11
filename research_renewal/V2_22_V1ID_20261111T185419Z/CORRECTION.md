# Đính chính sau run (2026-11-12)

`tables/l4_h1_sign_tests.csv`, dòng `GBM_ID (eval_series, ...)`: cột `gate_worse_households` ghi 10 là sai. Code lấy nhầm biến `losses` của vòng lặp trước (`SN48`). Lỗi đã sửa ở build sau `08c8996`.

Giá trị đúng, suy từ chính dòng đó (4367 hộ, `d` không có NaN, `ties = 0`):

| gate tốt hơn | gate kém hơn | tỷ lệ | p (nhị thức hai phía) |
|---|---|---|---|
| 4065 | 302 | 0,931 | < 1e−300 |

Tính lại độc lập từ `STORE/eval_series.parquet` (gate V1 trên mọi khóa V1) và `eval_series` của NB21b cho 4070 / 297, cùng kết luận. Các bảng khác không bị ảnh hưởng.
