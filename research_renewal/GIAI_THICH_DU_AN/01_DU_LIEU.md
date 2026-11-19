# 01 — Dữ liệu nguồn

Ký hiệu nguồn `[R]`, `[RP1]`, `[RP2]`, `[P]`, `[PV2]`, `[H]` được giải thích ở `00_TONG_QUAN.md`.

## 1. Các tệp nguồn

### 1.1. Số đo công tơ (tệp chính)

- **Tên bộ dữ liệu:** "SmartMeter Energy Consumption Data in London Households", dự án Low Carbon London (LCL). UK Power Networks công bố trên London Datastore theo giấy phép **CC BY 4.0** [nguồn: báo cáo Word, mục 1.4.1, tài liệu [1]].
- **Kích thước:** 167.932.474 dòng [nguồn: R/01_source_20261104/row_ledger.json → raw_rows], tệp CSV nặng 8.542.818.238 byte, tức khoảng 8,5 GB [nguồn: RP1/01_PROTOCOL.md, D19(a)].
- **Cột nguồn và tên sau khi làm sạch** [nguồn: hàm `source_frame` trong `build_etl_throughput_notebook.py`, tức logic NB01]:

  | Cột nguồn | Tên ở Silver | Ý nghĩa |
  |---|---|---|
  | `LCLid` | `meter_id` | Mã công tơ, dạng MAC + 6 chữ số |
  | `stdorToU` | `tariff` | Biểu giá: `Std` (giá cố định) hoặc `ToU` (giá động theo thời điểm) |
  | cột thời điểm | `source_timestamp` | Nhãn thời gian của khe nửa giờ |
  | cột chứa chữ "kwh" | `energy_kwh` | Điện năng tiêu thụ trong nửa giờ đó |

- **Đơn vị là kWh trong một nửa giờ**, không phải kW. Ví dụ, tải trung bình của một hộ trong tập cố định là 0,1897 kWh mỗi nửa giờ, tức công suất trung bình khoảng 0,38 kW [nguồn: `V2_18_HIERARCHY_20261109T130633Z/DATA/dim_series.parquet`, cột `mean_load_scale`, cấp L4, trung bình tính trực tiếp trên tệp].
- **Khoảng thời gian:** dòng đầu là 2011-11-23 09:00:00, dòng cuối là 2014-02-28 00:00:00 [nguồn: R/01_source_20261104/row_ledger.json → first, last].
- **Ngày 28/02/2014** chỉ có nhãn 00:00. Đây là dấu hiệu nhãn đánh dấu **cuối** khoảng đo [nguồn: RP1/01_PROTOCOL.md, "Các câu hỏi đã có câu trả lời từ bằng chứng V1"].

### 1.2. Các tệp phụ

| Tệp | Nội dung | Con số | Vai trò |
|---|---|---|---|
| `informations_households.csv` | Mã hộ, biểu giá, mã ACORN | 5.566 ID. Silver có 5.561 công tơ; 5 hộ không có số đo hợp lệ nào | Dựng cấp L1, L2; đặc trưng tĩnh |
| `uk_bank_holidays.csv` | Ngày lễ | Ghi kiểu dd/mm/yyyy; lần chạy đầu đọc sai, nên nguồn lịch chuyển sang gói `holidays` (D4) | Đặc trưng `is_holiday` |
| `Tariffs.xlsx` | Giá động năm 2013 theo nửa giờ | 17.520 nửa giờ: Normal 15.072, Low 1.660, High 788; tệp ghi giờ địa phương London | Chỉ khảo sát, **không dùng** làm đặc trưng |
| `weather_hourly_darksky.csv` | Thời tiết theo giờ | 21.165 dòng, 01/11/2011–31/03/2014, thiếu 2 giờ, là giờ UTC | Chỉ dùng trong thí nghiệm NB35 |

[nguồn: RP1/01_PROTOCOL.md, "Kết quả NB17"; RP2/summaries/NB35_summary.json → weather_vars_used]

## 2. Thông tin hộ

### 2.1. Biểu giá Std và ToU

- **Std:** giá điện cố định.
- **ToU (dToU):** nhóm hộ tham gia thử nghiệm giá động trong năm 2013. Giá có ba mức High, Low, Normal và được báo trước một ngày [nguồn: PROTOCOL_V2.md, mục 4 "Luật tập thông tin": giá dToU báo lúc 08:00 D−1].

Trong tập 4.367 hộ có **Std 3.478** và **ToU 889** [nguồn: RP1/01_PROTOCOL.md, "Kết quả NB17", dòng "Phân cấp dự kiến"].

### 2.2. ACORN

ACORN là bảng phân loại khu dân cư theo đặc điểm kinh tế – xã hội của CACI. Mỗi hộ mang một mã từ `ACORN-A` đến `ACORN-Q`, hoặc `ACORN-U` (không phân loại được), hoặc `ACORN-` (để trống).

Dự án gom thành 4 nhóm [nguồn: PV2 → hierarchy.acorn_groups]:

| Nhóm | Mã | Toàn bộ 5.561 công tơ [RP1/01_PROTOCOL.md, NB17] | Trong tập cố định 4.367 hộ [dim_household + household_dims NB17] |
|---|---|---|---|
| Affluent (khá giả) | A–E | 2.192 | 1.683 |
| Comfortable (đủ sống) | F–J | 1.505 | 1.217 |
| Adversity (khó khăn) | K–Q | 1.813 | 1.431 |
| Other/U (còn lại) | `ACORN-U`, `ACORN-`, trống | 51 (49 ACORN-U, 2 ACORN-) | 36 |

**Chi tiết nhóm Other-U trong tập cố định:**

| Biểu giá | ACORN-U | ACORN- | Cộng |
|---|---|---|---|
| Std | 31 | 0 | 31 |
| ToU | 4 | 1 | 5 |

[nguồn: `V2_17_AUDIT_PANEL_20261109T103746Z/tables/household_dims.csv` ghép với `dim_household.parquet`]

**Quy tắc riêng tư k = 5:** ô biểu giá × ACORN nào dưới 5 hộ thì gộp vào Other/U. Trong tập cố định không ô nào bị gộp. Ô nhỏ nhất là ToU/Other-U với **đúng 5 hộ** [nguồn: RP1/01_PROTOCOL.md, "Kết quả NB17"].

## 3. Vấn đề chất lượng dữ liệu

| Vấn đề | Con số | Cách xử lý | Nguồn |
|---|---|---|---|
| Giá trị `Null` ở cột kWh | 5.560 dòng (0,0033%) | Loại, lưu riêng để đối soát (`quarantine_rows`) | R/01_source_20261104/row_conservation_table.csv |
| Dòng trùng hoàn toàn | 115.453 dòng (0,069%) | Gộp, giữ một dòng, ghi số lần lặp vào `raw_multiplicity` | như trên |
| Khóa xung đột (cùng công tơ, cùng giờ, khác giá trị) | 0 | Quy tắc là cách ly, nhưng không phát sinh | như trên |
| Nhãn lệch khỏi lưới nửa giờ | 0 dòng | — | RP1/01_PROTOCOL.md |
| Khoảng trống trong chuỗi từng hộ | 25.405 đoạn, 456.658 khe thiếu | Không điền khi tạo cửa sổ V1; V2 điền tiến tối đa 2 khe (chỉ 0,0099% số khe) | R/02_time_20261104/summary.json; RP1/01_PROTOCOL.md (NB17) |
| Sự cố toàn hệ thống 19/01/2014 | 48 khe, mỗi khe khoảng 11–12% số hộ cùng thiếu | Che khe đó ở mọi chuỗi (bậc F1, độ lệch D2); EVAL còn 118 ngày được chấm | RP1/01_PROTOCOL.md, D2 |
| Múi giờ không ghi rõ | — | Kiểm bằng thực nghiệm: GMT cố định, nhãn ở cuối khoảng (mục 4) | NB02, NB17 |
| Giá trị 0 | 2.001.552 dòng (1,19% của Silver) | **Giữ nguyên**, không coi là thiếu | R/01_source_20261104/row_ledger.json → zero_rows; feature_spec.json "Preserve zeros" |
| Hộ có s48 = 0 (tải 0 suốt tháng 3–8/2013) | 2 hộ (mã công tơ xem RP1/01_PROTOCOL.md, D7; không ghi ở đây vì quy tắc riêng tư) | Không tính vào trung bình MASE48 cấp L4 (D7), nhưng vẫn nằm trong nMAE và mọi chuỗi tổng hợp | RP1/01_PROTOCOL.md, D7 |

**Phương trình bảo toàn số dòng**, nên thuộc lòng:

167.932.474 dòng thô = 5.560 dòng loại + 115.453 dòng trùng đã gộp + 167.811.461 dòng Silver

[nguồn: R/01_source_20261104/row_conservation_table.csv]

## 4. Quy ước thời gian

Nhà phát hành không nói rõ nhãn thời gian là GMT hay giờ London, cũng không nói nhãn đánh dấu đầu hay cuối khoảng đo.

**Cách kiểm:** tại 4 ngày đổi giờ trong dữ liệu, nếu nhãn là giờ địa phương thì ngày sang giờ mùa hè (BST) sẽ chỉ có 46 khe, và ngày về giờ mùa đông (GMT) sẽ có 50 khe.

**Kết quả** [nguồn: RP1/01_PROTOCOL.md, "Phân tích đồng hồ"]:

- **A1:** chỉ 1 trên 17.313 ngày-công tơ có 46 khe; không ngày nào có 50 khe.
- **A2:** hồ sơ tải dịch +1,89 / −2,08 / +1,27 / −2,24 bước ở bốn lần đổi giờ. Các cặp đối chứng dịch không quá 0,17 bước. Tức thói quen sinh hoạt (theo giờ địa phương) "trượt" so với nhãn, đúng như khi nhãn là GMT cố định.
- **G:** trong mùa GMT, phản ứng với tín hiệu giá bắt đầu ở bước +1, phù hợp với nhãn ở cuối khoảng.
- **Kết luận:** nhãn là **GMT cố định, đánh dấu cuối khoảng đo**.

**Hệ quả:** các đặc trưng lịch (`slot_local`, `dow_local`, ngày lễ) được tính theo giờ London của **thời điểm bắt đầu** khoảng đo, tức `ds − 30 phút` đổi sang Europe/London [nguồn: H → dayahead_features, biến `local`].

**Lưu ý trung thực (độ lệch D3):** quy tắc kết luận bản 1 cho ra "LOCAL_CLOCK_SUPPORTED", vì nó dựa vào đúng một ngày-công tơ có 46 khe. Quy tắc được sửa thành bản 2 sau lần chạy đầu. Báo cáo phải nêu cả hai kết luận [nguồn: RP1/01_PROTOCOL.md, D3].

## 5. Thống kê mô tả

### 5.1. Tải của các hộ trong tập cố định

Số liệu tính trên cửa sổ thang đo 01/03–01/09/2013, từ `dim_series.parquet` cấp L4 (4.367 hộ). Các giá trị dưới đây được tính trực tiếp trên tệp đó.

| Đại lượng | Trung bình | Trung vị | Phân vị 10% | Phân vị 90% | Lớn nhất |
|---|---|---|---|---|---|
| Tải trung bình ν (kWh/nửa giờ) | 0,1897 | 0,1593 | 0,0693 | 0,3362 | 1,9416 |
| s48 (MAE của cách lặp ngày hôm trước, kWh) | 0,1102 | 0,0944 | 0,0405 | 0,1988 | 0,8197 |

**Chênh lệch giữa các hộ:**

- Hộ ở phân vị 90% tiêu thụ gấp khoảng 4,9 lần hộ ở phân vị 10%.
- Tải trung bình của hộ lớn nhất gấp hơn 10 lần hộ điển hình.

Đây là lý do mọi đặc trưng được chia cho ν (xem `03_V2_NB17_NB28.md`).

### 5.2. Tải của các chuỗi tổng hợp

| Chuỗi | Số hộ | ν (kWh/nửa giờ) | s48 |
|---|---|---|---|
| Total (L0) | 4.367 | 829,03 | 44,64 |
| Total/Std | 3.478 | 671,39 | 36,50 |
| Total/ToU | 889 | 157,63 | 10,65 |
| Total/ToU/Other-U | 5 | 0,669 | 0,287 |

[nguồn: dim_series.parquet, các dòng cấp 0–2]

Tỷ số s48/ν giảm mạnh khi gộp nhiều hộ:

- một hộ trung vị: khoảng 0,59 (0,0944/0,1593);
- tổng 4.367 hộ: khoảng 0,054 (44,64/829,03).

Đây là hiện tượng mà H1 lượng hóa.

### 5.3. Chu kỳ ngày, tuần, mùa và tự tương quan

Báo cáo Word (mục 1.4.1, Hình 1.3–1.5) nêu ba tính chất. Cả ba khớp với run NB11 `RENEWAL_11_EDA_20261107T173421Z`, tính trên toàn bộ 167.811.461 dòng Silver của 5.561 công tơ [nguồn: NB11 = `RENEWAL_11_EDA_20261107T173421Z/summary.json → key_numbers` và `tables/`]:

| Tính chất (báo cáo) | Số đo của NB11 | Tệp |
|---|---|---|
| Mùa đông cao nhất, mùa hè thấp nhất (Hình 1.3) | Tháng cao nhất 02/2012: 0,2807 kWh/nửa giờ; tháng thấp nhất 08/2013: 0,1641. Mùa đông 2013–2014: 0,2307–0,2441 | H4_monthly_mean.csv |
| Đáy rạng sáng, đỉnh khoảng 19:00 (Hình 1.4) | Đáy 04:00 (0,1129 ngày thường; 0,1141 cuối tuần). Đỉnh 19:30 ngày thường (0,3215), 19:00 cuối tuần (0,3214) | H2_profile_weekday_weekend.csv |
| Cuối tuần khác ngày thường (Hình 1.4) | Đỉnh tối gần như bằng nhau; khác ở buổi sáng và trưa: 07:00 cuối tuần thấp hơn (0,1589 so với 0,1952), 13:00 cuối tuần cao hơn (0,2458 so với 0,2034) | như trên |
| Đỉnh tự tương quan ở 1 ngày và 1 tuần (Hình 1.5) | Trung vị ACF của 100 công tơ mẫu, cửa sổ 01–08/2013: độ trễ 1 khe 0,609; 48 khe 0,319; 336 khe 0,311. Ở các độ trễ giữa (24 khe: 0,023; 168 khe: −0,002) gần bằng 0 | H5_acf_key_lags.csv |

- **Thêm từ NB11:**
  - Tải trung bình của TEST (0,2375) cao hơn TRAIN (0,2084) 14,0%; trên nhóm 5.191 công tơ có mặt ở cả ba tập, chênh 14,6% [T1_kwh_by_split.csv; T2_common_meter_cohort.csv].
  - Trung bình gấp 1,81 lần trung vị trên toàn Silver (phân phối lệch phải); 1,19% số dòng bằng 0 [key_numbers].
  - Tải trung bình theo công tơ: P95/P5 = 8,2 lần [H6_meter_mean_quantiles.csv].
- **Giới hạn ghi trong chính run NB11:** thống kê trên mọi dòng Silver theo nhãn giờ nguồn, chưa xác nhận UTC/BST; trung vị và phân vị dùng `percentile_approx` [summary.json → scope].
- **Riêng tư:** hai bảng `meter_level_summary.csv` và `H5_acf_sample_meters.csv` của run này chứa mã công tơ thô nên không được commit; chúng vẫn nằm trong tệp zip gốc.
- **Bằng chứng gián tiếp cho chu kỳ ngày và tuần, có trong repo:**
  - Độ quan trọng (gain) của GBM_L4: `sw_mean` (trung bình cùng khe 7 ngày) 41,9%; `lag1` (cùng khe hôm qua) 18,1%; `lag7` (cùng khe tuần trước) 7,6%.
  - Của GBM_agg: `sw_mean` 50,1%; `lag1` 26,6%; `lag7` 6,9%; `slot_local` 6,4%.

  [nguồn: RP1/tables/NB21_feature_importance_gain.csv]
- **Mùa đông khó dự báo hơn mùa hè.** Chính SN48 có MASE48 bằng 1,2755 ở L0 trên EVAL (mùa đông), tức sai số lớn hơn 27% so với sai số của chính nó trên mùa hè dùng làm thang đo [nguồn: RP1/03_NUMBERS.json → da.mase48.eval.SN48.L0].

### 5.4. Các đặc điểm dữ liệu dẫn tới lựa chọn thiết kế

| Đặc điểm | Lựa chọn |
|---|---|
| Chu kỳ 1 ngày và 1 tuần | Đặc trưng `lag1`…`lag7` cùng khe, `sw_mean`, `sw_std`; baseline SN48, SN336 |
| Thang tải chênh hàng nghìn lần giữa các cấp | Độ đo MASE48 (chia cho s48 của chính chuỗi); chuẩn hóa đặc trưng bằng ν |
| Nhiều giá trị 0 và tải nhỏ ở cấp hộ | Không dùng MAPE, chỉ dùng MAPE ở L0–L2 [PV2 → metrics.per_level] |
| Hành vi khác vào ngày lễ và Giáng sinh | Đặc trưng `is_holiday`, `is_xmas` |
| Khoảng trống và sự cố | Tập hộ cố định với mặt nạ chung; dự phòng R3 khi thiếu độ trễ |
