# Sửa đổi sau tag `v2-ext-protocol`

## A1 — NB29: nguồn lịch ngày lễ (14/11/2026, trước mọi lượt chạy NB29; chưa thấy kết quả nào)

- **Nội dung.** Cách hiểu số 4 của `P1_NB29_CACH_HIEU.md` (lấy lịch từ `calendar_holidays.csv` của NB17) được thay bằng danh sách ngày lễ England của gói `holidays` (`country_holidays('GB', subdiv='ENG')`, ngày thường, 01/11/2011–28/02/2014), ghi cố định trong cấu hình NB29:
  `2011-12-26, 2011-12-27, 2012-01-02, 2012-04-06, 2012-04-09, 2012-05-07, 2012-06-04, 2012-06-05, 2012-08-27, 2012-12-25, 2012-12-26, 2013-01-01, 2013-03-29, 2013-04-01, 2013-05-06, 2013-05-27, 2013-08-26, 2013-12-25, 2013-12-26, 2014-01-01`.
- **Lý do.** Tệp `calendar_holidays.csv` trong run NB17 `V2_17_AUDIT_PANEL_20261109T103746Z` là bản đọc từ tệp nguồn với ngày bị lệch (ví dụ 2012-06-04 ghi "Good Friday"); nhánh dùng gói holidays không chạy ở run đó. D4 của V2 đã chốt gói holidays là nguồn lịch, nên sửa đổi này giữ đúng D4.
- **Kiểm tra.** NB29 kiểm danh sách trên trùng `ENGLAND_BANK_HOLIDAYS` của `v2_harness.py` ở mọi ngày từ 27/08/2012 (đoạn hai nguồn cùng phủ).
- **Đã thấy kết quả của NB29 chưa:** chưa (NB29 chưa chạy lần nào).
