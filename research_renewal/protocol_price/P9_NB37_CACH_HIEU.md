# P9 — NB37: các cách hiểu đã chốt khi dựng notebook

Viết khi dựng `37_dtou_price_cpu.ipynb` (builder `build_dtou_price_notebook.py`), sau tag `v2-price-protocol` và **trước mọi lượt chạy trên dữ liệu thật**. Không điểm nào đổi tiêu chí, ngưỡng hay seed của P9; các điểm này chỉ làm rõ chỗ P9 chưa nói đủ chi tiết để viết mã.

1. **Tìm tệp giá.** Lấy `Tariffs.xlsx` trong input: ưu tiên `.xlsx`, rồi đường dẫn ngắn nhất. FIXTURE dùng `Tariffs.csv` giả. Tệp đọc bằng `pandas.read_excel` (openpyxl). Tên mức giá được bỏ khoảng trắng và viết hoa chữ đầu, như NB17.
2. **Mốc bắt đầu High.**
   - Trong `TARIFF_MATCHES_NB17`: dòng High mà dòng trước đó (xếp theo giờ địa phương) không phải High, đúng như NB17 đếm 69 mốc.
   - Trong `TARIFF_ALIGNMENT`: mốc tính trên lưới khe UTC, tức khe High mà khe UTC liền trước không High.
3. **Khoảng của tệp.** Khe có giờ địa phương nằm trong [dòng đầu, dòng cuối] của tệp. Khe ngoài khoảng có mức 0 và được coi là đã biết (không có tín hiệu nào để công bố).
4. **`PRICE_NONZERO_ONLY_2013`.**
   - `price_t` khác 0 chỉ ở khe có giờ địa phương trong năm 2013.
   - Hai cột cửa sổ (`price_lead3h`, `price_lag3h`) được phép khác 0 trong vòng 3 giờ quanh năm 2013, vì cửa sổ của khe đầu năm 2014 với tới các khe cuối năm 2013 (và ngược lại).
5. **`TARIFF_ALIGNMENT`.**
   - Mùa của mốc lấy theo độ lệch giờ địa phương − UTC tại mốc: 1 giờ là BST, 0 là GMT.
   - Tải chuẩn hóa dùng `norm` của `series_static` (tải trung bình 03–08/2013 của chuỗi).
   - Khe không có số đo bị bỏ qua khi lấy trung bình r(k).
6. **`TARIFF_DST_MAPPING`** chỉ xét các dòng giá nằm trong khoảng của lưới khe. Ở lượt thật lưới phủ cả năm 2013, nên kỳ vọng đúng là 2 dòng không dùng và 2 dòng dùng chung như P9. Hai danh sách này còn được đối chiếu với quy tắc múi giờ của pandas (giờ không tồn tại, giờ lặp).
7. **ΔMASE48 của chuỗi.**
   - Chỉ tính cho chuỗi `mase_eligible`.
   - "Đa số lộ tốt hơn" nghĩa là số lộ có ΔMASE48 < 0 lớn hơn số lộ có ΔMASE48 > 0.
8. **Bootstrap.**
   - E-P1 dùng đúng cách của `sign_boot` trong NB23/NB34: chỉ số lấy mẫu bằng `rng.integers`, khoảng bằng `np.percentile` 2,5 và 97,5.
   - Mỗi phép thử dùng một bộ sinh số mới với seed 20131101, nên kết quả không phụ thuộc thứ tự chạy.
9. **E-P2.**
   - Bootstrap lấy lại ngày sự kiện có hoàn lại, ghép cặp gốc và biến thể theo ngày, rồi tính lại tỷ số MAE gộp.
   - Với một chuỗi, tỷ số này bằng tỷ số MASE48, vì s48 triệt tiêu.
10. **Phân tầng theo khe** (High, Low, Normal): chỉ trên ngày sự kiện, chỉ các khe đã biết giá tại origin.
11. **Hình ví dụ:** ngày sự kiện EVAL có nhiều khe High nhất; nếu bằng nhau thì lấy ngày sớm nhất. Nếu EVAL không có ngày sự kiện thì lấy SEL theo cùng quy tắc.
12. **Chạy tiếp.**
    - Mỗi lần fit ghi `stages/` kèm sha256 của danh sách ngày sự kiện.
    - `EVENT_DAYS_BEFORE_SCORING` đòi danh sách được ghi trước lần chấm đầu tiên, và mọi lần chấm, kể cả lần dùng lại từ lượt dở, dùng đúng danh sách đó.
13. **`ALL_FITS_DONE` là check chặn.** NB35 để không chặn vì có ngân sách phiên cho các lần fit cấp hộ; NB37 chỉ có 6 lần fit `GBM_agg`, và các tiêu chí cần đủ cả 6.
14. **Lượt SEL** dùng mô hình của lượt SEL (train `ds` ≤ 01/09/2013). E-P1, E-P2 trên SEL chỉ báo kèm, như P9 mục 5.
