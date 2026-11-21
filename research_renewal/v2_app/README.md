# Dashboard V2: nhà máy dự báo điện năng phân cấp

Ứng dụng Streamlit trình bày toàn bộ dự án bằng **dữ liệu dự báo thật**. App đọc hai nguồn:

- `serve/*.parquet`: bản trích do NB26 dựng (100 chuỗi công khai L0–L3, mỗi chuỗi ≥ 5 hộ), truy vấn bằng DuckDB nhúng.
- `serve/facts.json`: các con số cấp dự án (ETL, kiểm định, độ vững NB29–NB36, V1), sao chép nguyên văn từ bằng chứng đã commit bởi `build_facts.py`.

## Chạy

**Yêu cầu:**
- Python 3.10 trở lên;
- khoảng 600 MB đĩa cho môi trường ảo;
- thư mục `serve/` (bản trích NB26) nằm trong `v2_app/`.

### Cách 1: Windows, nhấp đúp (dễ nhất)

Nhấp đúp `run_app.bat`.
- **Lần đầu:** script tự tạo môi trường ảo `.venv` và cài thư viện (vài phút).
- **Các lần sau:** app mở ngay; trình duyệt tự bật `http://localhost:8501`.
- **Dừng:** đóng cửa sổ đen hoặc nhấn `Ctrl+C`.

### Cách 2: PowerShell

```powershell
cd D:\Big_data_project\energy_forecasting\research_renewal\v2_app
.\run_app.ps1                 # mở ở cổng 8501
.\run_app.ps1 -Port 8600      # đổi cổng nếu 8501 đang bận
.\run_app.ps1 -NoBrowser      # không tự mở trình duyệt
.\run_app.ps1 -Reinstall      # xóa .venv và cài lại thư viện
```

### Cách 3: thủ công (mọi hệ điều hành)

```bash
cd research_renewal/v2_app
python -m venv .venv
.venv/Scripts/pip install -r requirements.txt          # Linux/macOS: .venv/bin/pip
.venv/Scripts/streamlit run streamlit_app.py           # Linux/macOS: .venv/bin/streamlit
```

### Cách 4: Docker

```bash
docker build -t v2-app .
docker run -p 8501:8501 v2-app
```

### Đưa lên Streamlit Community Cloud

1. Commit thư mục `serve/` cùng app (khoảng 80 MB).
2. Chọn repo, đặt main file là `research_renewal/v2_app/streamlit_app.py`.
3. Cloud tự cài theo `requirements.txt`.

DuckDB đã được giới hạn 1 GB RAM nên chạy được trong gói miễn phí.

### Xử lý sự cố

| Hiện tượng | Cách xử lý |
|---|---|
| `Port 8501 is already in use` | Chạy `.\run_app.ps1 -Port 8600`, hoặc tắt app cũ |
| `Allocation failure`, `OpenBLAS ... Memory allocation failed` | Máy thiếu RAM hoặc ổ C: đầy. Đóng bớt ứng dụng; script đã đặt `OPENBLAS_NUM_THREADS=1`. Có thể giảm thêm: `$env:V2_DUCKDB_MEMORY='512MB'` |
| `Missing serve/ extract` | Chép thư mục `serve/` của run NB26 vào `v2_app/serve/` |
| Thiếu `serve/facts.json` | Script tự dựng lại; hoặc chạy `python v2_app/build_facts.py` từ `research_renewal/` |
| `pip install` báo hết dung lượng | Ổ C: đầy. Đặt `$env:TMP='D:\tmp'; $env:TEMP='D:\tmp'` rồi chạy `.\run_app.ps1 -Reinstall` |
| Máy chậm, hoặc cần chụp màn hình tĩnh | Tắt công tắc **Hiệu ứng chuyển động** ở cuối thanh bên |
| `module 'ui' has no attribute ...` sau khi cập nhật code | Bản mới tự nạp lại `ui.py`/`lib.py` khi tệp đổi; chỉ cần tải lại trang. Đổi `.streamlit/config.toml` (font, theme) thì phải tắt và chạy lại app |
| Chữ hiện bằng font hệ thống, không phải Be Vietnam Pro | App chạy từ thư mục khác nên không đọc được `.streamlit/config.toml`. Chạy từ `v2_app/` (script đã làm sẵn) |

Giao diện có hai chế độ sáng và tối (menu ⋮ → Settings). DuckDB mặc định dùng 1 GB RAM và 2 luồng; có thể đổi bằng biến môi trường `V2_DUCKDB_MEMORY` và `V2_DUCKDB_THREADS`.

## Các trang

| Nhóm | Trang | Nội dung |
|---|---|---|
| Giới thiệu | Trang chủ | Khối mở đầu với đường tải thật của toàn hệ thống và 4 con số chính, 8 bước từ dữ liệu thô tới dự báo, phân cấp dạng sunburst bấm để đi sâu, kết quả chính, ba thông điệp, bảng khái niệm |
| | Thử thách: đoán đỉnh tải | Trò chơi trên dữ liệu thật: xem 3 ngày tải, đoán đỉnh ngày hôm sau, so với mô hình đề xuất; ba độ khó, bảng tỉ số trong phiên |
| Dự báo vận hành | Dự báo ngày mai | Dự báo 48 nửa giờ của một nhóm, khoảng 80%/95%, chế độ Vận hành/Đánh giá, nút **▶ Phát lại**, các nhóm con |
| | Khám phá theo cấp | Chọn biểu giá, nhóm dân cư, lộ; so các phương án, đo cộng khớp cha – con, bản đồ sai số các lộ |
| | Cảnh báo đỉnh tải | Lộ có mức cao P90 của đỉnh vượt ngưỡng 28 ngày; precision/recall trên cả giai đoạn đánh giá |
| | Bản đồ nhiệt | 48 nửa giờ × 119 ngày: tải, sai số, vượt cận trên |
| Đánh giá mô hình | Độ chính xác theo cấp | Hệ thống chính theo cấp, bảng xếp hạng đầy đủ, sai số 7 ngày, mô hình được chọn |
| | Cộng khớp giữa các cấp | Mức thay đổi sai số theo cách điều hòa × cấp; đo trực tiếp tính cộng khớp; MinT hoạt động thế nào |
| | Khoảng dự báo | Tỷ lệ phủ theo cấp, theo tháng, theo ngày; khoảng trượt so với khoảng tĩnh |
| | Gộp hộ và sàn sai số | Đường cong luật lũy thừa, sàn sai số, điểm cân bằng, nút **▶ Gộp dần hộ** (1 đến 4.000 hộ) |
| | Ba giả thuyết | Ba giả thuyết với tiêu chí khóa trước; hệ thống kiểm định và khám phá; so sánh mọi cách điều hòa |
| | Kiểm tra độ vững | Tám kiểm tra (mùa đông khác, chạy trên cụm, lượng dữ liệu, phụ thuộc thời gian, siêu phân luồng, cỡ lộ, thời tiết, hộ bị loại) |
| | Từ giai đoạn 1 đến 2 | 14 phương pháp của giai đoạn 1, lợi thế theo mức tải, bài học cho giai đoạn 2 |
| Hệ thống dữ liệu lớn | Pipeline Spark | Dung lượng từng tầng, thời gian từng bước ETL, tăng tốc, đối soát số dòng, kỹ thuật Spark |
| | Tốc độ và mở rộng | Job dự báo hằng ngày theo bước, strong scaling, Amdahl, size-up, weak scaling, số phân vùng |
| | API và streaming | Số đo API và streaming, xem thử phản hồi `/forecast` |
| Tổng kết | Kết luận và hướng phát triển | Đồ án làm được gì, hạn chế, hướng phát triển; mọi số lấy từ dữ liệu |
| | Minh bạch và tái lập | Nguồn dữ liệu, bảng đối chiếu tên gọi ↔ mã trong báo cáo, các lần chạy và hash, quy tắc riêng tư, tra cứu 158 con số có nguồn |

## Quy ước thiết kế

- **Màu:** bảng màu phân loại đã kiểm định cho người mù màu, cả chế độ sáng lẫn tối (`ui.py`). Mỗi thực thể giữ một màu trên mọi trang: hệ thống cuối D18 màu xanh dương, D14g màu cam, GBM gốc màu xanh lục, BU màu hồng; baseline màu xám. Tải và sai số dùng thang một sắc độ; chênh lệch dùng thang xanh – đỏ có điểm giữa xám.
- **Bảng số liệu:** mỗi biểu đồ có bảng số liệu đi kèm và nút tải CSV.
- **Số liệu:** số viết kiểu Việt Nam (1.234,5). Mỗi trang ghi nguồn (notebook, run, tệp).
- **Kiểm định và khám phá:** luôn tách bạch. "Chọn mô hình theo chuỗi" (D14g) là kết quả kiểm định; "mô hình đề xuất" (D18) là kết quả khám phá, và kiểm tra trên mùa đông 2012–2013 (NB29) không xác nhận được lợi thế của nó.
- **Ngôn ngữ:** trang web viết cho người chưa đọc notebook. Không dùng mã nội bộ (NB29, D18, SN48, EVAL, L0–L4, J6, RB_GBM…) trên các trang; mỗi mã có một tên dễ hiểu trong `ui.py` (`LEVEL_NAMES`, `VARIANT_SHORT`, `MODEL_NAMES`, `CONFIG_BASE`), bảng số liệu tự đổi tên cột và mã qua `ui.friendly()`, câu lấy từ dữ liệu đi qua `ui.plain()`. Chỉ trang "Minh bạch và tái lập" hiện mã, kèm bảng đối chiếu với báo cáo. `tests/test_pages.py` quét mọi chữ hiển thị (kể cả nhãn biểu đồ và ô bảng) và báo lỗi nếu còn sót mã.
- **Nhận diện:**
  - font Be Vietnam Pro (giấy phép SIL OFL 1.1, `static/fonts/OFL.txt`), lưu ngay trong app nên không cần mạng khi trình chiếu;
  - logo `assets/logo.svg`;
  - dòng nhãn trên tiêu đề cho biết nhóm và vị trí của trang;
  - vạch nhấn xanh dương sang xanh lục trên thẻ KPI và cạnh tiêu đề mục;
  - khối hero luôn nền tối ở cả hai chế độ.
- **Chuyển động** (`assets/app.css`, `assets/motion.js`, nạp bởi `ui.motion()`):
  - trang mới mở thì các khối trượt lên lần lượt;
  - biểu đồ chỉ vẽ khi cuộn tới: đường quét từ trái sang phải, cột mọc từ gốc, ô treemap và nút sơ đồ hiện dần;
  - số KPI đếm lên, và chạy từ giá trị cũ sang giá trị mới khi đổi bộ lọc; chữ cuối cùng luôn đúng nguyên văn số Streamlit gửi;
  - thẻ nổi lên khi rê chuột; đường dóng dọc theo con trỏ trên biểu đồ đường; thanh mảnh ở đỉnh trang khi app đang tính;
  - đường tải trong khối hero tự vẽ và đỉnh tối nhấp nháy; vòng sunburst nở dần; cạnh sơ đồ phục vụ có dòng dữ liệu chạy;
  - tắt được ở thanh bên, và tự tắt khi hệ điều hành đặt chế độ giảm chuyển động.

  Streamlit dựng lại biểu đồ mỗi khi dữ liệu đổi, nên hiệu ứng chuyển tiếp có sẵn của Plotly không chạy được; vì vậy chuyển động làm ở phía trình duyệt. Streamlit lọc script qua DOMPurify, mà DOMPurify bỏ cả script nếu gặp `<` đứng trước chữ cái, `/` hoặc `!`. `ui.motion_script()` sẽ báo lỗi nếu `motion.js` chứa chuỗi như vậy.
- **Riêng tư:** app tự kiểm lúc khởi động và dừng nếu bản trích có chuỗi dưới 5 hộ, có chuỗi hộ, hoặc `facts.json` chứa mã công tơ thô.

## Dựng lại số liệu và kiểm thử

```bash
cd research_renewal
python v2_app/build_facts.py          # dựng lại serve/facts.json từ report pack, NB10, NB25b
cd v2_app
python tests/test_pages.py            # chạy cả 18 trang, một ván Thử thách và chế độ tắt hiệu ứng; quét thuật ngữ nội bộ; không cần trình duyệt
```
