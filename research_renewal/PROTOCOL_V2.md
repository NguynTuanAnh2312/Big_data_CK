# Giao thức V2 — nhà máy dự báo (revision 2, đóng băng tại tag `v2-protocol`, 09/11/2026)

Tệp này đi kèm `Thiết kế hệ thống dự báo.md`, và bản máy đọc là `protocol_v2.json`. Giao thức được gắn **git tag `v2-protocol` trước khi chấm bất kỳ origin EVAL nào** (≥ 01/11/2013). Repo git được khởi tạo và tag được gắn ngày 09/11/2026, sau khi NB17 đã chạy trên Kaggle và panel 4.367 hộ đã được chấp nhận.

## 1. Quy tắc panel và số hộ

- **Cửa sổ:** `ts_end` ∈ (01/09/2013 00:00, 28/02/2014 00:00], gồm 8.640 khe.
- **F0 (quy tắc chính):** độ phủ ≥ 95%, và mọi đoạn thiếu dài ≤ 2 khe, có số đo đứng trước (forward-fill tối đa 2 khe).
- **Thang dự phòng**, áp khi panel < 4.500 hộ:
  - **F1:** những khe mà ≥ 10% số hộ cùng thiếu được bỏ khỏi *mọi* chuỗi. Vì là mặt nạ chung nên tổng các cấp vẫn khớp.
  - **F2:** như F1 và hạ độ phủ xuống 90%.

  Bậc nào được dùng thì ghi lại là một độ lệch khỏi giao thức.
- **Thiên lệch sống sót:** báo số hộ đạt quy tắc trên phần SEL nhưng bị loại vì cửa sổ EVAL.
- **Cảnh báo trước khi đếm:** bảng khoảng trống của NB02 cho thấy panel F0 nằm trong khoảng **1.985 đến 4.983 hộ**. Khoảng trống dài nhất ở trung vị của một hộ là 14 khe. Ràng buộc chặt là khoảng trống, không phải độ phủ. Vì vậy thang dự phòng của bản thiết kế, vốn chỉ nới độ phủ, đã được thay bằng F1/F2.

## 2. Phân cấp và seed

| Cấp | Nội dung |
|---|---|
| L0 | Tổng |
| L1 | Tariff |
| L2 | Tariff × nhóm ACORN: A–E Affluent, F–J Comfortable, K–Q Adversity; U, `ACORN-` và giá trị trống là Other/U |
| L3 | Pseudo-feeder, luôn dán nhãn **proxy, không phải feeder thật** |
| L4 | Hộ |

- **Chia pseudo-feeder:** `rn = row_number() over (partition by tariff, acorn_grp order by xxhash64(LCLid, 20131101))`, `feeder = floor((rn−1)/50)`.
  - Feeder cuối dưới 25 hộ được gộp vào feeder trước.
  - Ô L2 dưới 5 hộ được gộp vào ô Other/U cùng tariff.
- **Độ vững:** thêm 2 seed phụ.
- **Riêng tư:** công khai chỉ khi `level ≤ 3 AND n_households ≥ 5`.

## 3. Lịch origin

- **Day-ahead:** origin là D 00:00 UTC; mục tiêu từ D 00:30 đến D+1 00:00, h = 1…48.
- **Intraday:** origin mỗi nửa giờ, h = 1…4.
- **SEL:** 61 origin, 01/09–31/10/2013.
- **EVAL:** 119 origin, 01/11/2013–27/02/2014. Ngày 28/02/2014 bị bỏ vì không đủ dữ liệu.

## 4. Luật tập thông tin

- Mọi đặc trưng chỉ dùng dòng có `ts_end ≤ origin`.
- Lịch, ngày lễ và mức giá dToU (báo lúc 08:00 D−1) là thông tin biết trước.
- Thời tiết của giờ mục tiêu chỉ xuất hiện trong ablation A2, có nhãn "oracle weather".
- Thời tiết được nối as-of lùi, không nội suy, không forward-fill.

## 5. Chỉ số

- **Chính:** MASE48 theo cấp và nMAE gộp, cho day-ahead.
- **Phụ:** MAE, RMSE, CV(RMSE), RMSSE48, skill so với SN48. MAPE chỉ dùng ở L0–L2.
- **Xác suất:** coverage 80/95, Winkler/s48, pinball/s48.
- **Phân tầng:** ngày thường/cuối tuần, ngày lễ, 24/12–01/01, ngày sự kiện dToU, nhóm h, tháng.

## 6. Cửa sổ thang đo

s48 và q48 được tính trên `ts_end` ∈ (01/03/2013, 01/09/2013], nằm trước cả SEL lẫn EVAL.

## 7. Giả thuyết

- **H1:** cận trên khoảng tin cậy của p < 1, và √α₁ của day-ahead > 0.
- **H2:** GBM global có MASE48 thấp hơn SN48 ở L4 (sign test trên các hộ).
- **H3:** MinT-wls_struct ≤ base ở L3.

## 8. Kiểm định

- **L0–L2:** DM-HLN trên chênh lệch tổn thất theo ngày, HAC lag 7, so với t(n−1).
- **L3/L4:** sign test, cộng paired bootstrap trên chuỗi với B = 2.000. L4 thêm block bootstrap theo tuần.
- **Đa phép thử:** H1–H3 kiểm ở α = 0,05; các họ phép thử thứ cấp hiệu chỉnh bằng Holm.

## 9. Chọn mô hình

Áp năm quy tắc theo thứ tự:

1. **R1:** chọn SN48, trừ khi ứng viên tốt nhất thắng nó ≥ 1% trên SEL.
2. **R2:** hai ứng viên cách nhau < 0,5% thì chọn mô hình rẻ hơn.
3. **R3:** fit lỗi thì dùng SN48; thiếu lag 48 thì dùng SN336; thiếu cả hai thì dùng SWA7.
4. **R4:** gắn cờ review khi MAE 7 ngày của mô hình được chọn vượt SN48; không tự đổi mô hình.
5. **R5:** biến thể "sel-online" là thứ cấp.

## 10. Khoảng dự báo

- **statsforecast:** khoảng giải tích.
- **GBM và các bản reconciled:** quantile thực nghiệm của e/s48 trên SEL, gom theo (cấp × nhóm h × mô hình).
- Không tuyên bố coverage bảo đảm; coverage được báo theo từng tháng.

## 11. Benchmark

- Đo các job J1–J6, mỗi job ≥ 5 lần. Báo median kèm CI95 trong ±5%, hoặc min/median/max.
- Strong scaling `local[1/2/4]`, weak scaling và size-up.
- Karp–Flatt với **p = 4 và p = 2**. Từ speedup V1 khoảng 2,1×: e ≈ 0,30 khi p = 4, và e ≈ −0,05 (tức gần 0) khi p = 2. Như vậy V1 chạm trần 2 lõi vật lý, không phải giới hạn của Spark.

## 12. Độ lệch và khóa test

- Hàm metrics từ chối origin ≥ 2013-11-01, trừ khi `PROTOCOL_TAG` trỏ tới một tag có thật. Bảng `runs` ghi lại tag đó.
- Mọi thay đổi sau khi gắn tag được ghi kèm lý do, và kết quả được báo theo cả hai cấu hình.

## Các câu hỏi đã có câu trả lời từ bằng chứng V1

| Câu hỏi | Câu trả lời | Nguồn |
|---|---|---|
| 'Null', header lặp, timestamp lệch lưới | 5.560 dòng kWh `Null` bị loại; 0 dòng lỗi timestamp (header lặp sẽ rơi vào nhóm này); 0 dòng lệch lưới | `results/01_source_20261104/row_quality.json` |
| 121.013 dòng từ CSV sang Silver | 5.560 `Null` cộng 115.453 dòng trùng hoàn toàn đã gộp; không có khóa xung đột | `row_conservation_table.csv` |
| Ngày đổi giờ | Không thiếu và không gấp đôi khe 01:00–02:00 ở cả 4 ngày, phù hợp với GMT. NB17 A2 kiểm thêm bằng hành vi | `results/02_time_20261104/transition_neighbourhood_slots.csv` |
| Ngày 28/02/2014 | Chỉ có nhãn 00:00, phù hợp với quy ước nhãn cuối khoảng | NB01 `summary.json` |
| Scaler có rò rỉ không | Không: đặc trưng là trượt nhân quả, scaler fit trên TRAIN | `causal_features.py`, `candidate_development.py` |
| **Checklist #17:** tuyến cũ có chạm mùa đông 2012–13 không | **Có.** Fold winter của V1 dùng 01/2013 (dừng sớm) và 02/2013 (chọn mô hình). Cửa sổ thứ cấp tùy chọn 12/2012–02/2013 **không sạch** và không được dùng như holdout. Các tháng V1 chưa dùng: trước 2013, 03–04/2013, 07–08/2013 | `results/03_splits_20261104/split_intervals.csv` |

## Kết quả NB17 (lượt `V2_17_AUDIT_PANEL_20261109T103746Z`)

| Câu hỏi | Kết quả |
|---|---|
| Đồng hồ | **GMT cố định, nhãn ở cuối khoảng.** Xem phân tích chi tiết ngay dưới bảng |
| Tariffs.xlsx | 17.520 nửa giờ năm 2013: Normal 15.072, Low 1.660, High 788 (69 mốc bắt đầu High). **Tệp ghi giờ địa phương London**: phản ứng bắt đầu ở bước −1 trong mùa BST, so với +1 trong mùa GMT. Phải chuyển từ Europe/London sang UTC trước khi nối |
| ID | `informations_households` có 5.566 ID, Silver có 5.561. Năm hộ không có số đo hợp lệ nào: MAC001150, MAC005556, MAC005559, MAC005560, MAC005563. Con số 5.567 là số mô tả của nhà phát hành, chưa có giải thích |
| ACORN | Affluent 2.192, Comfortable 1.505, Adversity 1.813, Other/U 51 (gồm 49 ACORN-U và 2 `ACORN-`). Nhãn tariff khớp với Silver ở mọi hộ |
| Panel | F0 = 3.931 → F1 = 4.367 → F2 = 4.367. **Panel là 4.367 hộ**, dưới mục tiêu 4.500. Có 568 hộ bị loại chỉ vì cửa sổ EVAL. Chỉ 0,0099% số khe phải forward-fill |
| Sự cố toàn hệ thống | Đúng một ngày, **19/01/2014**: 48 khe, mỗi khe khoảng 11–12% hộ cùng thiếu |
| Phân cấp dự kiến | L1: Std 3.478, ToU 889. L2 có 8 ô; ô nhỏ nhất là ToU/Other-U với **đúng 5 hộ**, vẫn đạt ngưỡng k = 5. Khoảng 89 pseudo-feeder, tổng **khoảng 4.467 chuỗi** |
| Ngày lễ | Tệp ghi kiểu dd/mm/yyyy và bắt đầu từ 2012. Đọc đúng thì khớp hoàn toàn với gói `holidays`. Hai ngày 26–27/12/2011 lấy từ gói |
| DarkSky | 21.165 dòng theo giờ, từ 01/11/2011 đến 31/03/2014. Thiếu 2 giờ, không giờ nào rơi vào ngày đổi giờ, nên là UTC. **Phủ đủ cửa sổ EVAL**; bản thiết kế nói dữ liệu dừng giữa tháng 2 là không đúng |

**Phân tích đồng hồ:**

- **A1:** trong ngày đổi giờ, chỉ 1/17.313 ngày-công tơ có 46 khe và không ngày nào có 50 khe.
- **A2:** hồ sơ tải dịch +1,89; −2,08; +1,27; −2,24 bước ở bốn lần đổi giờ. Các cặp đối chứng dịch không quá 0,17 bước.
- **A3:** ngày 28/02/2014 chỉ có nhãn 00:00.
- **G:** trong mùa GMT, phản ứng bắt đầu ở bước +1, đúng như quy ước nhãn cuối khoảng.

## Độ lệch giao thức

1. **D1, panel dưới mục tiêu.** Thang dự phòng dừng ở 4.367 hộ. Không còn bậc nào tiếp theo, nên khoản thiếu được khai báo chứ không sửa.
2. **D2, mặt nạ ngày 19/01/2014.** Origin EVAL ngày 19/01/2014 không còn khe nào để chấm, nên thực tế còn 118 origin. Các lag day-ahead rơi vào ngày bị che, tức của các origin từ 20 đến 26/01/2014, được coi là thiếu và không bao giờ điền.
3. **D3, quy tắc kết luận đồng hồ được sửa sau lần chạy đầu.** Quy tắc bản 1 coi chỉ một ngày-công tơ 46 khe là đủ để kết luận "giờ địa phương", và lần chạy in ra `LOCAL_CLOCK_SUPPORTED`. Ngày-công tơ đó lại nằm đúng ngày *về* GMT, ngày mà giờ địa phương phải cho 50 khe chứ không phải 46. Các ngày lân cận cũng có 1–7 ngày-công tơ 46 khe, nên đây là dữ liệu thiếu. Quy tắc bản 2 yêu cầu: tỉ lệ ngày 46/50 khe dưới 1%, độ dịch đúng dấu và ≥ 1 bước, và các cặp đối chứng phẳng. Theo bản 2, cùng các con số trên cho kết luận GMT. Báo cáo phải nêu cả hai kết luận.
4. **D4, ngày lễ.** Lần chạy đầu đọc tệp theo kiểu tháng trước (sai). Nguồn lịch chuyển sang gói `holidays` (England), còn tệp chỉ dùng để đối chiếu.
5. **D5, cỡ phân cấp.** Hệ thống có khoảng 4.467 chuỗi và 89 pseudo-feeder, thay vì khoảng 5.680 chuỗi và khoảng 110 feeder như bản thiết kế. Mỗi mô hình day-ahead sinh khoảng 25,5 triệu dòng dự báo, thay vì 32,4 triệu.
6. **D6, mẫu số s48 của chuỗi tổng hợp.** Ở lượt NB18 đầu tiên, s48 chỉ dùng các cặp khe đầy đủ. Trong cửa sổ thang đo, Total chỉ đầy đủ ở 7% số khe, và kết quả lệch: s48 của Total/Std là 22,55, lớn hơn của Total là 16,67. Cách tính sửa lại như sau: với khe có ≥95% số hộ có mặt, s48 = n_expected · trung bình |ȳ_t − ȳ_{t−48}|, trong đó ȳ = y/n_meters. Thay đổi này chỉ áp cho mẫu số, chuỗi y và tính nhất quán giữa các cấp không đổi. Nó được đưa ra trước khi chấm bất kỳ mô hình nào.
7. **D7, hộ có s48 = 0.** Hai hộ MAC003627 và MAC004067 có tải bằng 0 suốt tháng 3–8/2013. Hai hộ này có `mase_eligible = false`: bị loại khỏi trung bình MASE48 cấp L4, nhưng vẫn nằm trong nMAE gộp và trong mọi chuỗi tổng hợp.
8. **D8, quy tắc của harness NB19** (chốt trước khi chấm bất kỳ mô hình nào).
   - (a) Trước cửa sổ panel, chuỗi tổng hợp có thể thiếu vài hộ. Khi đó mô hình đọc giá trị đầu vào `y · n_expected / n_meters` nếu có ≥ 95% hộ (cùng quy tắc D6), ngược lại là null; cờ `inputs_rescaled` ghi lại. Chuỗi `y` không đổi. Chỉ ảnh hưởng các origin SEL đến 08/09/2013; mọi đầu vào của EVAL đều đầy đủ.
   - (b) Baseline không bao giờ điền lag thiếu, mà đổi mô hình theo R3: SN48 → SN336 → SWA7, SN336 → SN48 → SWA7, Persistence → SN48 → SN336. Cột `status` ghi lại; SWA7 lấy trung bình các lag có sẵn (`partial_kof7`).
   - (c) Dự báo intraday của baseline không được ghi thành bảng (≈ 150 triệu dòng tầm thường); chỉ tổng đủ được ghi vào `eval`, mỗi dòng một chuỗi × ngày origin × h.
   - (d) Schema bổ sung: `forecasts.info_max_ds`, `forecasts.inputs_rescaled`; `eval.window`, `n_missing_fc`, `n_not_ok`, `sape`, `n_ape`, `n_int`. Dự báo thiếu ở khe có `y` được đếm, không bị bỏ qua.
9. **D9, quy tắc của NB20** (chốt trước khi chấm mô hình local nào).
   - (a) Mô hình trạng thái cần đầu vào liền mạch. Khe thiếu trong cửa sổ 8 tuần (ngày bị che 19/01/2014; khe tổng hợp < 95% hộ trước cửa sổ panel) được điền nhân quả bằng cùng khe tuần trước, nếu không có thì hôm trước. Chỉ áp cho đầu vào của mô hình; `status = imputed_inputs` (các origin EVAL từ 20/01/2014).
   - (b) Ngày refit là origin đầu, mỗi 7 ngày sau đó, và 01/11/2013; các ngày khác gọi `forward()` trên 8 tuần kết thúc tại origin.
   - (c) Hai quy tắc pilot của bản thiết kế được áp tự động từ chi phí đo được: MSTL > 2× core-giây của AutoETS thì bỏ MSTL; AutoETS ở L4 chỉ chạy nếu thời gian ngoại suy trên `local[4]` ≤ 6 giờ.
   - (d) `forecasts` có thêm `cost_s` (core-giây mỗi dòng, đo trong hàm dự báo) cho quy tắc hòa R2; dòng dự phòng ghi lý do lỗi trong `interval_method`.
10. **D10, đặc tả AutoETS đổi SAU lượt NB20 đầu** (`V2_20_LOCAL_20261110T170212Z`, đã chấm cả SEL và EVAL). Với `season_length=48`, AutoETS của statsforecast 2.1.1 chọn mô hình **không mùa vụ** (`ETS(A,N,N)`, `ETS(M,A,N)`), nên nMAE ở L0 là 0,40 so với 0,055 của SN48. Đây là lỗi đặc tả, nhận ra được chỉ từ mô hình được chọn. Cách sửa được chọn trên một chuỗi tải thật **ngoài LCL** (`MT_062`, 21 origin): `model='ZZA'` (bắt buộc mùa vụ cộng; sai số và xu hướng vẫn chọn theo AICc) cho nMAE 0,082, đặc tả gốc 0,264, SN48 0,090. Tên mới là `AutoETS_ZZA`. Kết quả của lượt đầu được giữ và báo cáo như kết quả của đặc tả thiết kế. Kiểm tra `SEASONAL_COMPONENT` bắt buộc mọi lần fit ETS có thành phần mùa vụ; `forecasts` có thêm `fitted_spec`. Quy tắc chi phí MSTL và L4 được tính lại so với `AutoETS_ZZA`.
11. **D11, quy tắc của NB21** (chốt trước khi chấm GBM nào).
   - (a) Mục tiêu và mọi đặc trưng tải được chia cho tải trung bình của chuỗi (`norm`, cửa sổ 03–08/2013); bản thiết kế dùng y/n_hộ cho GBM-agg. Mô hình MAE có trọng số `norm/s48`, nên hàm mất mát bằng |y − ŷ|/s48, tức tử số MASE48. Dự báo = max(0, ŷ) · norm. Phương án chia cho s48 bị loại ở bước chạy thử: các chuỗi tổng hợp khi đó nằm xa các hộ trong không gian đặc trưng.
   - (b) Siêu tham số cố định, không tune: 300 cây, sâu 8, eta 0,1, `min_child_weight` 100, subsample/colsample 0,8, `max_bin` 256.
   - (c) `num_workers` chọn bằng pilot 4 → 2 → 1 có giới hạn thời gian. Đường cong dữ liệu 10/30/100% chạy trên fit chọn mô hình (SEL); mức lớn nhất train được dùng cho dự báo SEL và refit EVAL.
   - (d) Đặc trưng thiếu giữ NaN (XGBoost tự xử lý), không điền.
   - (e) Hoãn sang notebook sau: đặc trưng giá dToU (chưa có bảng Tariffs sạch; EVAL chỉ có dToU ở tháng 11–12/2013), ablation thời tiết A1/A2, GBM intraday (NB21b).
   - (f) Ngày lễ England được cố định trong mã và đối chiếu với gói `holidays`.
   - (g) Mô hình MAE dự báo trung vị; cộng 4.367 trung vị của các hộ lệch phải thì ra tổng thấp có hệ thống (fixture: sai số trung bình +4,5%). Vì vậy L4 có hai mô hình: GBM_L4 (MAE, cho chính cấp hộ) và GBM_L4_mean (bình phương, không trọng số), và BU của GBM_L4_mean là GBM_L4_BU. BU của mô hình trung vị được giữ dưới tên GBM_L4_BU_med để minh họa độ lệch.
   - (h) SparkXGB hỏng hai lần thì fit chuyển sang XGBoost một máy (`QuantileDMatrix` đọc Parquet), theo dự phòng ở mục 9 của thiết kế. Dự báo vẫn chạy trên Spark; đường train được ghi lại và kiểm tra `DISTRIBUTED_TRAINING` báo rõ.
   - (i) Kỹ thuật, sau lần chạy Kaggle 1 (JVM bị OOM killer giết khi refit EVAL): worker Python của Spark được đặt `oom_score_adj` 1000 để worker hết RAM tự chết một mình; lỗi hết RAM hoặc treo không thử lại SparkXGB mà chuyển thẳng sang XGBoost một máy; RAM driver 10g → 8g.
12. **D12, quy tắc của NB21b** (chốt trước khi chấm mô hình NB21b nào).
   - Công bố: lỗi của `GBM_L4_mean` ở NB21 được phát hiện **sau khi** NB21 đã chấm cả SEL lẫn EVAL (`V2_21_GBM_20261111T075233Z`). Chỉ riêng SEL đã cho thấy lỗi: BU dự báo cao 5,9%, MASE48 ở L0 là 1,54 so với 1,10 của SN48.
   - (a) `GBM_L4_kwh`: mất mát bình phương trên y/norm với trọng số norm² (tức sai số bình phương theo kWh), chia cho trung bình trên các hộ; 30% số dòng L4 (đường cong NB21 phẳng: 10% = 100%). `GBM_L4_kwh_BU` là bottom-up của nó. `GBM_L4_mean` và `GBM_L4_BU` của NB21 vẫn giữ trong hồ sơ.
   - (b) Quy tắc chọn đăng ký trước cho NB23: mô hình trung bình nào có BU với MASE48 ở L0 thấp hơn **trên SEL** (`GBM_L4_BU` hay `GBM_L4_kwh_BU`) làm nền cho BU và reconciliation.
   - (c) GBM intraday (thiết kế 3.4): origin mỗi nửa giờ o, h = 1..4; đặc trưng x(o), x(o−1..o−3), trung bình 4 và 48 khe gần nhất, độ lệch so với hôm qua x(o) − x(o−48) và trung bình 4 khe trừ cùng trung bình đó của hôm qua; với t = o + h: x(t−48), x(t−336), trung bình và độ lệch chuẩn của x(t−48k), k = 1..7; lịch của t; tĩnh; chia cho norm. Ba mô hình: `GBM_ID` (L4, MAE, trọng số norm/s48), `GBM_ID_kwh` (L4, bình phương theo kWh; BU thành `GBM_ID_kwh_BU`), `GBM_ID_agg` (100 chuỗi L0–L3, MAE; thêm vào thiết kế vì GBM_agg thắng BU ở NB21).
   - (d) Đường cong intraday L4: 3% → 10% số origin trên SEL; mức lớn nhất train được dùng cho mọi fit intraday L4. `GBM_ID_agg` dùng 100%.
   - (e) Siêu tham số giống D11(b).
   - (f) Dự báo intraday cấp hộ được chấm nhưng không ghi vào kho (như D8(c)), trừ `GBM_ID` ở h = 1 (để NB22 so cặp với V1); dự báo intraday L0–L3 được ghi, với origin = o.
   - (g) Khóa origin của `eval` intraday là ngày origin, như NB19.
13. **D13, quy tắc của NB22** (thành phần intraday V1; chốt trước khi chấm dự báo V1 nào trong harness V2).
   - (a) Đầu vào: keys/predictions/target TEST của NB10 theo tháng, kiểm sha256. MAE/RMSE của cả 14 mô hình V1 phải tái tạo `test_metrics.csv` sai lệch < 1e−6 (gate 0,07395329).
   - (b) Khóa = (số MAC << 32) | giây của nhãn nguồn. Nhãn nguồn = `ts_end` = `ds` của V2 (NB17). Kiểm chứng: `target` V1 = `y` V2 tại `ds` ở ≥ 99% số khóa và cao hơn hẳn khi dịch ±30 phút; Persistence V1 = x(ds−1) của V2.
   - (c) Chỉ giữ hộ trong panel V2. V1 chỉ có EVAL, nên mô hình V1 không tham gia chọn mô hình theo SEL (NB23); chúng được báo như thành phần so sánh.
   - (d) So ở cấp hộ, h = 1, trên tập khóa chung (V1 có, `y` có, mọi mô hình so sánh có): gate/LSTM/LightGBM của V1 so với Persistence, SN48 của V2 và `GBM_ID` của NB21b; sign test theo hộ.
   - (d′) Nếu kho NB21b được gắn không có dự báo `GBM_ID` cấp hộ (run `V2_21B_GBMID_20261111T133333Z` dùng build `9a761ed`, trước `2b143f5`): `GBM_ID` chỉ vào qua `eval_series`, tức MAE theo hộ ở EVAL, h = 1 trên mọi khóa EVAL, so với MAE của gate V1 trên khóa V1; sign test ghi rõ “khóa không chung”. Bảng tập chung khi đó không có cột `GBM_ID`.
   - (e) BU lên L0–L3: dự báo V1, nếu không có thì Persistence, SN48, SN336 (R3). Hộ con không có giá trị nào thì cấp cha để trống, không cộng thiếu; tỷ lệ dự phòng được báo theo cấp.
   - (f) Các kiểm tra chỉ mô tả cách train của notebook trước (`DISTRIBUTED_TRAINING`, `PILOT_NUM_WORKERS`, `OOM_SHIELD`, `*_FRACTION_TRAINED`) không chặn đầu vào; SKIP được tính là đạt.
14. **D14, quy tắc của NB23** (chọn mô hình, reconciliation, khoảng dự báo, kiểm định; chốt trước khi NB23 chấm bất kỳ thứ gì).
   - (a) Đầu vào: DATA, STORE19, STORE20 run 2 (`AutoETS_ZZA`, `AutoTheta`; `AutoETS` của run 1 bị loại theo D10), STORE21, STORE21b, STORE22 (chỉ `eval`, để báo cáo).
   - (b) Ứng viên.
     - Day-ahead L0–L3: SN48, SN336, SWA7, `AutoETS_ZZA`, `AutoTheta`, `GBM_agg` và bản BU được D12(b) chọn (`GBM_L4_kwh_BU`).
     - Day-ahead L4: SN48, SN336, SWA7, `GBM_L4`, `GBM_L4_kwh`.
     - Bị loại theo D12(b): `GBM_L4_mean`, `GBM_L4_BU`, `GBM_L4_BU_med`.
     - Intraday L0–L3: Persistence, SN48, `GBM_ID_agg`, `GBM_ID_kwh_BU`. Intraday L4: Persistence, SN48, `GBM_ID`, `GBM_ID_kwh`. V1 bị loại theo D13(c).
     - Một ứng viên chỉ hợp lệ cho một chuỗi khi số điểm được chấm trên SEL đạt ≥ 99% của SN48.
   - (c) Điểm = MAE theo chuỗi trên SEL, gộp qua mọi origin, `h_bucket = 'all'` (trong một chuỗi, xếp hạng theo MAE trùng với xếp hạng theo MASE48).
     - R1: giữ SN48 trừ khi ứng viên tốt nhất thắng SN48 ít nhất 1%.
     - R2: trong các ứng viên cách ứng viên tốt nhất dưới 0,5%, chọn cái rẻ nhất theo bậc chi phí: SN48 < Persistence < SN336 < SWA7 < GBM global (một mô hình dùng chung cho mọi chuỗi) < `AutoTheta` < `AutoETS_ZZA` (fit riêng từng chuỗi, theo các run NB20).
     - Điểm của bản chọn lấy từ các dòng `eval` của ứng viên được chọn (`SEL_DA`, `SEL_ID`). Thứ cấp: `SEL_level`, cùng quy tắc nhưng áp trên MASE48 trung bình của cả cấp.
   - (d) R4: trong EVAL, một chuỗi bị gắn cờ ở ngày D khi MAE của mô hình được chọn trên các origin D−7..D−1 vượt MAE của SN48. Cờ chỉ được báo, không kích hoạt việc đổi mô hình.
   - (e) R5 `sel-online` (thứ cấp): tại origin D, mỗi chuỗi dùng ứng viên có MAE thấp nhất trên các origin D−7..D−1; hòa thì xét bậc chi phí. Nếu có ít hơn 7 origin trước đó thì dùng lựa chọn R1/R2.
   - (f) Reconciliation day-ahead trên hai nền.
     - Hai nền: `RB_GBM` = `GBM_agg` (L0–L3) + `GBM_L4_kwh` (L4); `RB_SEL` = lựa chọn theo chuỗi của R1/R2. Chỗ trống trong nền được lấp theo R3: SN48, rồi SN336, rồi SWA7.
     - Phương pháp: BU; TD (forecast proportions, từng cấp); MinT-ols; MinT-wls (W = `n_households`); MinT-wlsvar; MinT-shrink (Schäfer–Strimmer, không trừ trung bình).
     - Cách tính, cho từng origin: b = ŷ_b − (JWU)(U′WU)⁻¹(ŷ_a − Cŷ_b), với U′ = [I | −C]. U′WU chỉ có cỡ n_agg × n_agg, nên MinT-shrink không bao giờ phải dựng ma trận n × n. Vì thế MinT-shrink đủ rẻ để chạy trên mọi origin, thay cho pilot 20 origin.
     - Residual = y − ŷ của chính nền đó trên 28 origin trước; bỏ các khe có `y` thiếu ở bất kỳ chuỗi nào. Nếu có ít hơn 7 origin residual, MinT-wlsvar và MinT-shrink dùng MinT-wls (`status = fallback_wls_struct`).
     - Không cắt giá trị âm, để coherence giữ chính xác; tỷ lệ giá trị âm được báo.
     - Chạy bằng `groupBy(khối origin).applyInPandas`. Dự báo L0–L3 được ghi vào kho; L4 được chấm ngay trong UDF và không ghi, như D8(c).
   - (g) Hệ thống day-ahead cuối cùng: cặp (nền, reconciler), kể cả bản gốc chưa reconcile, có trung bình đều qua L0–L4 của MASE48 cấp **trên SEL** thấp nhất.
   - (h) Khoảng dự báo cho dự báo L0–L3 đã ghi: quantile thực nghiệm 0,025/0,1/0,9/0,975 của (y − ŷ)/s48 trên SEL theo (cấp, `h_bucket`, mô hình, reconciler), nhân với s48 của chuỗi; cận dưới cắt tại 0. Coverage được báo theo tháng.
   - (i) Kiểm định trên EVAL.
     - H2: `GBM_L4` so với SN48 ở L4. Gồm sign test theo hộ, paired bootstrap theo hộ (B = 2.000) và block bootstrap theo tuần trên các ngày (B = 2.000) cho chênh lệch MASE48 trung bình. H2 được ủng hộ khi A thắng ở đa số hộ với p < 0,05 và cả hai cận trên 95% < 0.
     - H3: MinT-wls của `RB_GBM` so với bản gốc của `RB_GBM` ở L3. Gồm sign test và paired bootstrap theo feeder. H3 được ủng hộ khi cận trên 95% của chênh lệch MASE48 trung bình < 0.
     - Thứ cấp, Holm trong từng họ:
       - (F1) mọi reconciler so với bản gốc, sign test ở L3 và L4, cho từng nền;
       - (F2) DM-HLN (mất mát tuyệt đối trung bình theo ngày, Newey–West lag 7, nhân √((n−1)/n), so với t(n−1)) trên 11 chuỗi L0–L2, mọi reconciler so với bản gốc, cho từng nền;
       - (F3) hệ thống cuối so với SN48 và so với `GBM_agg`, DM-HLN ở L0–L2.
   - (j) Intraday được chọn mô hình theo (c)–(e) nhưng không reconcile.
15. **D15, quy tắc của NB24** (đường cong tổng hợp, H1; chốt trước khi NB24 chấm bất kỳ thứ gì).
   - (a) Pool là 4.367 hộ của panel. Lưới 19 cỡ N theo log: 1, 2, 3, 5, 7, 10, 20, 30, 50, 70, 100, 200, 300, 500, 700, 1.000, 2.000, 3.000, 4.000 (cỡ 5.000 của thiết kế vượt pool nên thay bằng 4.000). R = 50 nhóm mỗi cỡ, tổng 950 nhóm.
     - Trong một nhóm lấy không hoàn lại; các nhóm lấy độc lập, bằng `numpy default_rng(2024)` theo thứ tự lưới; không phân tầng theo tariff hay ACORN.
     - Bảng thành viên được lưu. Chuỗi tải của nhóm không bao giờ được lưu hay công bố (riêng tư, mục 5 của thiết kế).
   - (b) Cộng nhóm: mỗi ngày một tác vụ `groupBy(ngày).applyInPandas` nhân ma trận thành viên thưa với ma trận hộ. Kết quả theo đúng lược đồ và quy tắc `series_all_levels` của NB18: `y` là tổng các hộ có mặt, `n_meters`, `n_expected = N`, `is_masked` nếu có hộ bị mặt nạ, `is_complete = (n_meters = N và không bị mặt nạ)`.
     - 100 nút của phân cấp đi qua cùng đường này làm đối chứng, và phải tái tạo `y` đã lưu, s48, cùng các tổng `eval` đã lưu của SN48 và BU.
     - Một phép `explode`–`join`–`groupBy(nhóm, ds).sum` nguyên văn bằng Spark trên hai ngày phải cho kết quả bằng đường ma trận.
   - (c) Mô hình: SN48 (`dayahead_baselines` của harness, có fallback R3) và `GBM_L4_kwh_BU`, tức tổng dự báo `GBM_L4_kwh` cấp hộ của NB21b trên các thành viên. Đây là họ BU được D12(b) chọn và được NB23 chọn ở L0, L1 và phần lớn L3. Một khe BU chỉ được tính khi mọi thành viên đều có dự báo.
   - (d) Chỉ số theo nhóm, gộp qua 119 origin EVAL: CV(RMSE) = √(sse/n)/(sy/n), nMAE, MASE48 (s48 theo quy tắc NB18 trên cửa sổ thang đo). W = tải trung bình của nhóm trên EVAL, đơn vị kWh mỗi nửa giờ (×2 thành kWh/h khi chồng lên đường Sevlian). Nhóm có W ≤ 0 bị loại và được đếm. SEL được tính và báo, không kiểm định.
   - (e) Fit CV(W) = √(α₀/W^p + α₁) bằng bình phương tối thiểu trên log CV (`scipy least_squares`, ràng buộc p ∈ [0,01; 3], α₀, α₁ ≥ 0, lấy kết quả tốt nhất từ một lưới điểm khởi đầu nhỏ). Bootstrap B = 1.000: lấy lại nhóm có hoàn lại trong từng N rồi fit lại; CI phân vị 95% cho p, √α₁ và W* = (α₀/α₁)^{1/p} (W* = ∞ khi α₁ = 0).
   - (f) H1 (chính: `GBM_L4_kwh_BU`, EVAL, CV(RMSE)) được ủng hộ khi cận 97,5% của p < 1 và cận 2,5% của √α₁ > 0. Chỉ báo, không kiểm định: fit của SN48, fit theo nMAE, MASE48 theo N, mức lợi của mô hình so với SN48 theo N.
   - (g) Độ vững (mục 4 của thiết kế, kiểm tra b): CV của mỗi pseudo-feeder L3 được xếp hạng so với các nhóm ngẫu nhiên ở cỡ N gần nhất trong lưới; báo tỷ lệ feeder nằm trong dải 5–95%. Hình có cảnh báo chồng lấn (các nhóm N ≥ 1.000 chồng lấn rất nhiều).
   - **Bổ sung ngày 12/11/2026, sau khi chạy fixture và trước mọi lần chạy dữ liệu thật:** α₁ fit được nhỏ hơn 1e−10 (√α₁ < 0,001% CV) là số 0 về mặt số học và được đặt bằng 0. Nhờ vậy một fit nằm trên biên α₁ = 0 không thể qua điều kiện √α₁ > 0.
16. **D16, quy tắc của NB25** (throughput và scaling; chốt trước khi NB25 đo bất kỳ thứ gì).
   - (a) **J6 "ngày mai"** = một origin D = 27/02/2014 (origin EVAL cuối), toàn bộ 4.467 chuỗi. Gồm năm bước được đo giờ, mỗi bước ghi kết quả xuống đĩa:
     - S1: đặc trưng day-ahead (`dayahead_features`);
     - S2: chấm GBM bằng các booster refit EVAL đã lưu (`GBM_agg` ở L0–L3; `GBM_L4` và `GBM_L4_kwh` ở L4), qua `mapInPandas`;
     - S3: SN48, SN336, SWA7;
     - S4: bottom-up của `GBM_L4_kwh` và lắp hệ thống cuối (lựa chọn theo chuỗi của NB23, `RB_SEL`/base, D14g), cùng bản gốc `RB_GBM`;
     - S5: reconcile `RB_GBM` cho D, với residual của 28 origin trước đọc từ kho NB21/NB21b. Tính cả sáu reconciler; ghi MinT-shrink làm phương án coherent.
     - Số dự báo = 4.467 × 48. J4 = S1 + S2; J5 = S5.
     - Một lượt tham chiếu ngay trong notebook phải tái tạo các dự báo đã lưu cho D, với sai lệch |a − b| ≤ 1e−4 · max(|b|, 1e−3). Các dự báo được so gồm: baseline của NB19; GBM và BU của NB21/NB21b; `RB_SEL`/base và `RB_GBM`/MinT-shrink của NB23 ở L0–L3.
   - (b) **J2 local** = `AutoETS_ZZA` fit mới tại D cho 100 chuỗi tổng (cửa sổ 8 tuần), qua `groupBy(chuỗi).applyInPandas`.
     - Baseline phụ là một vòng lặp pandas thuần trên driver, 1 lõi, không có Spark (quy tắc 1 của Hoefler).
     - J1 và J3 không chạy lại. Số đo đơn lẻ của chúng được gom từ bảng `runs` của các kho được gắn (T9).
   - (c) **Cấu hình**, theo thứ tự ưu tiên:
     1. J6 strong scaling trên `local[1/2/4]`, 8 shuffle partition;
     2. J2 strong scaling trên `local[1/2/4]`, cộng bản pandas;
     3. size-up của pipeline hộ J6_L4 (S1 + S2, chỉ `GBM_L4`, chỉ hộ) với n = 500, 1.000, 2.500, 4.367 trên `local[4]`, fit T = a + b·n;
     4. weak scaling của J6_L4 với n = 1.092 / 2.184 / 4.367 trên `local[1/2/4]` (pool là 4.367 hộ, không phải 5.561);
     5. quét partition của J6 trên `local[4]` với 4, 16, 32 partition.
     - Mỗi cấu hình chạy trong một tiến trình Python và một SparkSession riêng, driver memory 10g. Thiết lập: shuffle partitions = P, tắt gộp partition của AQE, bật Arrow, bật tái dùng Python worker, `clearCache` trước mỗi lần lặp.
     - SparkSession của chính notebook được dừng trong lúc đo.
   - (d) **Lặp**, theo Hoefler & Belli:
     - 1 lần khởi động bị bỏ (lần cold: JVM, Python worker, numba), rồi 5 đến 10 lần đo. Dừng sớm khi CI95 hạng của median nằm trong ±5% của median.
     - Cận dưới của CI là hạng ⌊(n − 1,96√n)/2⌋, cận trên là hạng ⌈1 + (n + 1,96√n)/2⌉. CI chỉ xác định từ n = 8, khi hạng dưới ≥ 1. Dưới mức đó chỉ báo min/median/max và đánh dấu "không có CI".
     - Mỗi cấu hình có ngân sách 30 phút; hết ngân sách thì ngừng lặp nếu đã đủ 5 lần. Tổng ngân sách 7 giờ; khi vượt, các cấu hình ưu tiên thấp còn lại bị bỏ và báo SKIP.
   - (e) **Các đại lượng báo cáo:**
     - wall time trung vị; series/s và forecasts/s (tổng công việc chia tổng thời gian); core-giây cho 1.000 dự báo = wall × k / (số dự báo / 1.000);
     - speedup S(k) = T(1)/T(k), hiệu suất, Karp–Flatt e = (1/S − 1/p)/(1 − 1/p) với p = k (lõi logic) và p = min(k, số lõi vật lý đọc từ `/proc/cpuinfo`); cận Amdahl với f = e(4);
     - hiệu suất weak scaling T(1, n₁)/T(k, n_k); a và b của size-up.
     - Mục tiêu thiết kế (không phải phép kiểm định): trung vị J6 < 60 phút trên `local[4]`.
17. **D17, quy tắc của NB26/NB27** (phục vụ; chốt trước khi chạy trên output thật).
   - (a) `serve/` chỉ chứa chuỗi L0–L3 có `n_households` ≥ 5.
     - Bảng theo chuỗi phủ 119 origin EVAL; số thực có thêm 29 ngày trước EVAL để tính ngưỡng cảnh báo.
     - Năm phương án dự báo: hệ thống cuối của NB23 (D14g), `RB_GBM`/MinT-shrink (phương án coherent), `RB_GBM`/base, `RB_GBM`/BU và SN48. Đi kèm khoảng thực nghiệm của NB23.
     - Được phép đưa thống kê theo cấp, kể cả L4 gộp trên mọi hộ. Không bao giờ đưa chuỗi của từng hộ hay chuỗi tải của nhóm ngẫu nhiên.
   - (b) `eval_level` trong `serve/` được tính lại từ `eval_series` của NB23, gộp lại theo chuỗi mà bỏ qua `run_id` (theo `CORRECTION.md` của NB23).
   - (c) Kiểm tra:
     - hàm chặn riêng tư của chính app phải qua trên bản trích, và phải chặn được hai bản sao bị cài lỗi (một dòng L4; một nút 3 hộ);
     - DuckDB tính lại tổng |y − ŷ| của hệ thống cuối từ bản trích, kết quả phải bằng `eval` của NB23;
     - bản trích nhỏ hơn 100 MB;
     - cả 8 trang chạy được dưới `streamlit.testing` mà không có exception; báo thời gian tải lần đầu và lần sau, cùng RSS của tiến trình.
   - (d) Cảnh báo đỉnh (trong app): một pseudo-feeder bị cảnh báo khi P90 (`hi80`) của hệ thống cuối ở bất kỳ nửa giờ nào của ngày D vượt quantile q (mặc định 0,95) của số thực 28 ngày trước D. Ngưỡng được tính tại chỗ bằng DuckDB.
   - (e) NB27:
     - Các endpoint FastAPI không bao giờ liệt kê hay trả chuỗi L4 (trả 403/404). Độ trễ p50/p95 đo trong tiến trình trên 300 request ngẫu nhiên.
     - Streaming replay 7 ngày EVAL đầu: mỗi ngày một tệp Parquet, `maxFilesPerTrigger` = 1, `availableNow`, `foreachBatch`. Dừng sau 4 ngày rồi chạy tiếp trên cùng checkpoint.
     - Tổng theo ngày của từng chuỗi phải bằng `eval` của NB23, mỗi ngày đúng một lần (không trùng, không sót). Số lần vượt P90 phải bằng số đếm batch.
   - **Bổ sung ngày 12/11/2026, sau khi đã dựng bản trích thật của NB26 (có EVAL):** quy tắc (d) so P90 đỉnh ngày mai với quantile q của mọi nửa giờ trong 28 ngày trước, và trên EVAL đã cảnh báo 98,3% số feeder-ngày (q = 0,95), tức không mang thông tin.
     - Quy tắc (d) mới: cảnh báo khi P90 của nửa giờ cao nhất ngày mai (hệ thống cuối) vượt quantile q của 28 **đỉnh ngày** trước đó của feeder (mặc định q = 0,95).
     - Trên EVAL: 8,2% feeder-ngày bị cảnh báo, tỷ lệ sự kiện thật 10,4%, precision 0,32, recall 0,25. Trang Cảnh báo tự báo các số này theo q đang chọn.
     - Chỉ đổi app; không đổi dự báo, chỉ số hay kiểm định nào.
18. **D18, hệ thống cuối hai sản phẩm và khoảng dự báo trượt (NB23b)** (chốt trước khi NB23b chạy).
   - **Công bố:** đề xuất này có sau khi NB23 đã chấm EVAL (`V2_23_SELREC_20261111T195548Z`). Lựa chọn D14g vẫn nằm trong hồ sơ và trong app.
   - (a) Hệ thống day-ahead cuối gồm **hai sản phẩm**:
     - **A (chuỗi tổng hợp, L0–L3)** = `RB_GBM`/MinT-shrink, coherent trên L0–L3.
     - **B (hộ, L4)** = lựa chọn theo từng hộ của NB23 (`RB_SEL`/base ở L4; 97% là `GBM_L4`, mô hình MAE, tức dự báo kiểu trung vị). B không dùng để cộng lại; mọi chuỗi tổng hợp lấy từ A.
     - **Lý do:** D14g chỉ so các hệ thống trọn gói. `RB_SEL`/base lệch coherent 15,1% vì mô hình MAE cấp hộ dự báo trung vị.
     - **Bằng chứng chỉ từ SEL đã đủ:** A tốt hơn `RB_SEL`/base ở mọi cấp L0–L3 trên SEL (MASE48 L0 0,647 so với 0,689; L3 0,724 so với 0,730). Trung bình đều L0–L4 trên SEL là 0,6925 so với 0,7126.
   - (b) **Khoảng dự báo theo quantile thực nghiệm trượt** (online):
     - Với origin D, chuỗi s, nhóm h b: lấy z = (y − ŷ)/s48 trên các origin D−28..D−1 (mục tiêu của chúng kết thúc trước 00:00 ngày D, lúc phát hành).
     - Quantile 0,025/0,1/0,9/0,975 (numpy, nội suy tuyến tính); lo/hi = max(0, ŷ + q·s48).
     - Cần ít nhất 168 giá trị z hữu hạn. Thiếu thì dùng quantile gộp theo (cấp, b) của cùng cửa sổ (R28-level); thiếu nữa thì dùng quantile tĩnh của SEL.
     - Phương pháp chính là R28-series, chốt từ bây giờ. R28-level và quantile tĩnh (SEL của NB23 cho A; SEL gộp theo cấp × nhóm h cho B) chỉ để so sánh, không chọn giữa chúng.
   - (c) **Chấm:**
     - Trên EVAL (119 origin) và SEL-late (các origin SEL có đủ 28 origin trước, 29/09–31/10/2013; ở đây quantile tĩnh là in-sample).
     - Chỉ số: coverage80/95 theo cấp × tháng; trung bình |coverage80 − 0,80| và |coverage95 − 0,95| trên (cấp, tháng EVAL); Winkler80/s48 và pinball/s48 theo cấp.
     - Không đặt ngưỡng đạt/không đạt cho độ hiệu chỉnh.
   - (d) **Kiểm tra:**
     - dự báo điểm của A và B tái tạo tổng `eval` của NB23 (`RB_GBM`/MinT-shrink L0–L3, `RB_SEL`/base L4), sai lệch tương đối ≤ 1e-6;
     - A coherent trên L0–L3;
     - quantile trượt chỉ dùng origin < D (tính lại 50 ô (chuỗi, origin, nhóm h) ngẫu nhiên bằng lọc trực tiếp);
     - mọi dòng EVAL đều có khoảng.
   - (e) **Kho:** forecasts của `FINAL` (reconciler `two_product`, `interval_method` theo từng dòng) cho cả 180 origin; eval cho `FINAL` (chính), `FINAL_static` và `FINAL_r28level` (L0–L3). NB26 phục vụ `FINAL` dưới tên `final` và giữ `RB_SEL`/base dưới tên `d14g`; NB27 so streaming với `FINAL`.
19. **D19, thông lượng ETL đầu-cuối (NB25b)** (chốt trước khi NB25b đo).
   - (a) **Các bước**, mỗi bước được đo giờ và ghi ra đĩa:
     - **E1** = logic Silver của NB01, bỏ phần chẩn đoán: phân loại dòng, khóa chuẩn ghi ra scratch, khóa hợp lệ → Silver phân vùng `year_month` × `meter_bucket` (96 tệp), cùng dòng bị loại và khóa xung đột.
     - **E2** = NB18 J1a: lưới khe × hộ panel, left join Silver, điền tối đa 2 khe, áp mặt nạ.
     - **E3** = NB18 J1c: `ROLLUP` lên L0–L3, union với L4, `partitionBy(level)`, zstd.
     - Đầu vào: CSV chính thức (8.542.818.238 byte, CRC32 2906900970) và DATA của NB18 (hộ, khe bị che, khoảng lịch sử).
   - (b) **Cấu hình:** `local[1]`, `local[2]`, `local[4]`, mỗi cấu hình 2 lần theo thứ tự 4, 2, 1, 1, 2, 4. Mỗi lần chạy là một tiến trình và một SparkSession riêng; driver 10g; shuffle partitions 96 ở E1 (như NB01) và 64 ở E2–E3 (như NB18) với mọi k; bật ANSI và AQE.
   - (c) **Đối chiếu ở mọi lần chạy**, ngoài phần đo giờ:
     - sổ dòng phải bằng NB01: thô 167.932.474; loại 5.560; dòng xung đột 0; dòng trùng gộp 115.453; Silver 167.811.461;
     - L4 có đúng dấu vân tay của DATA NB18 (số dòng và tổng decimal của `xxhash64` trên `unique_id, ds, y, n_meters, is_masked, is_complete`);
     - L0–L3 join với DATA NB18: max |Δy| ≤ 1e-6 và các cột số nguyên bằng nhau.
   - (d) **Báo cáo** theo bước và tổng: median, min, max qua các lần lặp (n = 2 nên không có CI); dòng/giây và MB CSV/giây; speedup và Karp–Flatt với p logic và p vật lý. Các số đo đơn lẻ trước đó (NB01 2.664 giây gồm chẩn đoán; NB18 J1a/J1c; scaling quét của NB06) được liệt kê riêng kèm phạm vi, không bao giờ cộng với NB25b.
   - (e) **Ngân sách** tổng 9 giờ; cấu hình nào bắt đầu sau mốc đó bị bỏ (SKIP).
   - (f) **Tệp job tự chứa**, để chạy nguyên trên cụm (master yarn, số executor là cấu hình); kết quả cụm, nếu có, là một bảng riêng.
