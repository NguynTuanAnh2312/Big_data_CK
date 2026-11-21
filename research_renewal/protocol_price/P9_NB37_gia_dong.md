# P9 — NB37: Đặc trưng giá điện động dToU (quyết định D28)

Giao thức này dùng mọi quy ước chung ở mục 1 của `protocol_ext/00_README_QUY_UOC_CHUNG.md` (khóa giao thức, tái sử dụng mã, mã lượt chạy, đầu ra, thống kê). Khác biệt duy nhất là tag riêng: `v2-price-protocol`, ghi giờ ở `protocol_price/TAG_TIME.txt`; mọi sửa đổi sau tag ghi ở `protocol_price/AMENDMENTS.md`.

## 1. Mục tiêu và vì sao đây là kiểm định

- Bản thiết kế V2 (`Thiết kế hệ thống dự báo.md`, bảng đặc trưng, dòng "Tariff/ToU"), có trước tag `v2-protocol`, đã đặc tả đặc trưng này: `price_level` của khe mục tiêu (High/Normal/Low) cho hộ ToU năm 2013, 0 cho các trường hợp khác, báo trước lúc 08:00 D−1.
- Giao thức V2 (mục 4) xếp mức giá dToU vào thông tin biết trước. Quyết định D11e hoãn đặc trưng này vì chưa có bảng giá sạch.
- NB37 hiện thực đúng đặc tả đó (biến thể P1) và kiểm định một câu hỏi: **thêm mức giá có làm dự báo của nhóm giá theo giờ tốt hơn trong những ngày có sự kiện giá không?**
- Tiêu chí, ngưỡng, seed và câu kết luận dưới đây được commit và gắn tag trước khi chạy NB37. Chưa có mô hình nào dùng giá được chấm.

**Khai báo.**
- (a) Cửa sổ SEL và EVAL đã được thấy với các mô hình khác. Đây là tái dùng ở cấp thiết kế, như mọi giao thức V2-EXT.
- (b) NB17 đã đo hình dạng phản ứng giá trên dữ liệu 2013 (`G_tariff_response`): tải nhóm ToU giảm khi giá High và tăng nhẹ trong vài giờ trước đó. Biến thể P2 (ngữ cảnh trước và sau khe) được gợi ý một phần từ đo đạc này, nên P2 là biến thể phụ; kết luận chính dựa trên P1.
- (c) Theo thiết kế ("hiệu ứng ToU chỉ được phân tích ở cấp nhóm"), NB37 chỉ huấn luyện và chấm `GBM_agg` ở L0–L3, không chấm cấp hộ.

## 2. Dữ liệu giá và luật tập thông tin

- **Nguồn:** `Tariffs.xlsx` (dataset Kaggle `lcl-tariffs-2013`, cùng tệp NB17 đã kiểm). Tệp phải khớp NB17:
  - 17.520 nửa giờ, từ 2013-01-01 00:00 đến 2013-12-31 23:30, bước 30 phút;
  - Normal 15.072, Low 1.660, High 788;
  - 69 mốc bắt đầu High.
- **Giờ của tệp:** `TariffDateTime` là **giờ địa phương London, thời điểm bắt đầu** nửa giờ. NB17 thấy phản ứng lệch −1 bước trong mùa BST và +1 bước trong mùa GMT so với nhãn cuối khoảng (GMT) của Silver.
- **Ánh xạ:** với mỗi khe có nhãn cuối `ds` (UTC), giờ bắt đầu địa phương là `local = Europe/London(ds − 30 phút)`. Mức giá của khe là dòng có `TariffDateTime = local`.
  - Ngày 31/03/2013: hai dòng 01:00 và 01:30 không ứng với khe nào.
  - Ngày 27/10/2013: hai cặp khe UTC cùng ứng với một giờ địa phương (01:00, 01:30) và dùng chung dòng giá đó.
  - Khe có giờ địa phương ngoài năm 2013 có mức Normal (không có tín hiệu).
- **Mã hóa:** High = +1, Normal = 0, Low = −1.
- **Thời điểm công bố:** giá của ngày địa phương L công bố lúc 08:00 giờ London ngày L−1.
  - Giá của một khe **biết được tại origin** D 00:00 UTC khi thời điểm công bố ≤ origin.
  - Khe chưa biết giá thì đặc trưng giá là NaN (XGBoost tự xử lý, D11d).
  - Trong mùa GMT, mọi khe của ngày D đều biết giá. Trong mùa BST, hai khe cuối của ngày D (UTC) thuộc ngày địa phương D+1 nên chưa biết giá.
- **Mức tiếp xúc:** `tou_share` của chuỗi là tỷ lệ hộ ToU trong chuỗi (chuỗi ToU: 1; chuỗi Std: 0; toàn hệ thống: số hộ ToU / 4.367).
  - Mọi đặc trưng giá được nhân với `tou_share`.
  - Chuỗi có `tou_share = 0` có đặc trưng giá bằng 0 ở mọi dòng.

## 3. Biến thể và mô hình

- **`base`:** 23 đặc trưng của NB21, huấn luyện lại trong notebook.
- **`P1` (chính, đúng đặc tả thiết kế):** base + `price_t` = mức giá của khe mục tiêu × `tou_share`.
- **`P2` (phụ):** P1 + hai cột:
  - `price_lead3h`: trung bình mức giá của 6 khe ngay sau khe mục tiêu, chỉ tính các khe đã biết giá tại origin (NaN nếu không khe nào biết), × `tou_share`;
  - `price_lag3h`: trung bình mức giá của 6 khe ngay trước khe mục tiêu, × `tou_share`.
- **Mô hình:** `GBM_agg`, công thức NB21:
  - dòng L0–L3, 100%, trọng số `weight`, `reg:absoluteerror`;
  - siêu tham số D11b, `random_state = 20131101`, cùng chuẩn hóa;
  - chỉ thêm cột giá vào danh sách đặc trưng.
- **Lịch huấn luyện:** như NB21 và NB35, dòng train từ 01/07/2012.
  - Lượt SEL: train `ds` ≤ 01/09/2013.
  - Lượt EVAL: train `ds` ≤ 01/11/2013.
  - Tổng 6 lần fit (3 biến thể × 2 lượt).
- Không tune; không đổi tham số theo kết quả.

## 4. Ngày sự kiện và cách chấm

- **Ngày sự kiện:** origin D có ít nhất một trong 48 khe mục tiêu mang giá High hoặc Low đã biết tại origin.
  - Danh sách chỉ tính từ tệp giá, trước mọi bước chấm, và ghi ra `NB37_event_days.csv`.
- **Chuỗi ToU:** các chuỗi L1–L3 có tariff ToU (Total/ToU, 4 chuỗi ToU × ACORN, 19 lộ ToU).
- **Chuỗi Std:** các chuỗi L1–L3 còn lại. L0 báo riêng.
- **Chỉ số:**
  - MASE48 của chuỗi trên một tập origin = (Σsae/Σn)/s48, cộng dồn từ `aggregate_eval` của harness.
  - ΔMASE48 = MASE48(biến thể) − MASE48(base), cùng chuỗi, cùng tập origin.
  - ΔMASE48 (%) = 100 × (MASE48(biến thể)/MASE48(base) − 1).

## 5. Tiêu chí (chốt trước khi chạy)

**E-P1 (chính):** cửa sổ EVAL, ngày sự kiện, các lộ ToU (L3).
- Kiểm định dấu hai phía trên số lộ có ΔMASE48 < 0 so với > 0 (bỏ lộ bằng 0).
- Bootstrap theo lộ, B = 2.000, seed 20131101: khoảng phân vị 2,5–97,5% của ΔMASE48 trung bình.
- Holm cho p của kiểm định dấu trên hai biến thể (P1, P2).
- **"Giá giúp" (biến thể v):** p Holm < 0,05, đa số lộ tốt hơn, **và** cận trên 97,5% của ΔMASE48 trung bình < 0. Kết luận chính dựa trên P1.
- **Số ngày tối thiểu:** nếu EVAL có ít hơn 5 ngày sự kiện, E-P1 không kết luận (nhánh "không đủ dữ liệu").

**E-P2 (phụ):** cấp biểu giá giá theo giờ (Total/ToU), ngày sự kiện EVAL.
- ΔMASE48 (%) và khoảng tin cậy 95% bằng bootstrap theo ngày sự kiện (lấy lại ngày có hoàn lại, B = 2.000, seed 20131101).
- **"Giúp ở cấp biểu giá":** ΔMASE48 ≤ −2% **và** cận trên < 0.

**E-P3 (an toàn, chỉ báo, không có tiêu chí):**
- ΔMASE48 (%) ở L0 trên toàn EVAL;
- trung bình ΔMASE48 (%) của các chuỗi Std trên toàn EVAL;
- ΔMASE48 (%) của các chuỗi ToU trên các ngày không có sự kiện.

**Lặp lại trên SEL:** E-P1 và E-P2 tính lại trên SEL (61 origin, mô hình lượt SEL) và báo kèm. Kết quả SEL không đổi kết luận của EVAL.

**Phân tầng mô tả:** MASE48 trên riêng các khe High, Low, Normal của ngày sự kiện, ở Total/ToU và trung bình các lộ ToU.

## 6. Check

- `TARIFF_MATCHES_NB17`: số dòng, khoảng thời gian, bước, đếm mức giá, 69 mốc High.
- `TARIFF_DST_MAPPING`: đúng 2 dòng giá không ứng với khe nào (31/03/2013 01:00, 01:30) và đúng 2 cặp khe dùng chung một dòng (27/10/2013); mọi khe khác của năm 2013 ứng với đúng một dòng.
- `TARIFF_ALIGNMENT`: chỉ dùng dữ liệu có `ds` ≤ 01/09/2013 (không chạm SEL, EVAL).
  - Với mỗi mốc bắt đầu High đã ánh xạ, tính r(k) = tải chuẩn hóa của Total/ToU − tải chuẩn hóa của Total/Std tại bước k so với mốc (tải chia `norm` của chuỗi).
  - Bước giảm mạnh nhất của trung bình r(k) − r(k−1), k ∈ {−1, 0, 1, 2}, phải là k = 0, ở cả mùa BST và mùa GMT (mỗi mùa ít nhất 5 mốc).
- `PRICE_NO_FUTURE`: 50 bộ (chuỗi ToU, origin) ngẫu nhiên (seed 20131101) trong khoảng train và chấm. Mọi giá trị giá khác NaN phải đến từ khe có thời điểm công bố ≤ origin.
- `PRICE_ZERO_STD`: mọi chuỗi có `tou_share = 0` có đặc trưng giá bằng 0 ở mọi dòng.
- `PRICE_NONZERO_ONLY_2013`: đặc trưng giá khác 0 chỉ xuất hiện ở khe có giờ địa phương thuộc năm 2013.
- `SAME_FEATURES`, `FEATURE_ROWS`, `FEATURES_MATCH_REFERENCE`, `TRAIN_BEFORE_SCORE`, `NO_SCORE_WINDOW_IN_TRAIN`, `FORECASTS_COMPLETE`: như NB35, cho L0–L3.
- `EVENT_DAYS_BEFORE_SCORING`: danh sách ngày sự kiện được ghi ra đĩa trước lần chấm đầu tiên.
- `BASE_REPRO` (không chặn): như NB35, MASE48 L0 SEL của `GBM_agg` chạy lại bằng NB21 trong sai số 1e-3. Mọi so sánh dùng bản gốc chạy lại trong notebook.

## 7. Đầu ra

- `tables/`:
  - `NB37_tariff_profile.csv`, `NB37_event_days.csv`, `NB37_alignment.csv`;
  - `NB37_mase48_by_level.csv` (cấp × cửa sổ × biến thể × tầng ngày: mọi ngày, ngày sự kiện, ngày không sự kiện);
  - `NB37_tou_series.csv` (ΔMASE48 từng chuỗi ToU);
  - `NB37_tests.csv` (E-P1, E-P2 trên EVAL và SEL);
  - `NB37_price_slots.csv`, `NB37_cost.csv`.
- `figures/`:
  - `NB37_event_day_example.png`: một ngày sự kiện ở Total/ToU, gồm thực tế, base, P1 và vùng giá High/Low;
  - `NB37_gain_tou.png`: ΔMASE48 của từng lộ ToU với P1 và P2.

## 8. Câu kết luận đã chốt

- **E-P1 đạt (P1):** "Thêm mức giá điện động biết trước một ngày làm sai số dự báo của các lộ giá theo giờ trong ngày có sự kiện giá giảm (ΔMASE trung bình …, khoảng tin cậy 95% […; …]; …/… lộ tốt hơn). Kết quả đạt tiêu chí đặt trước."
- **E-P1 không đạt:** "Thêm mức giá điện động biết trước một ngày không cải thiện có ý nghĩa sai số dự báo của các lộ giá theo giờ trong ngày có sự kiện giá (ΔMASE trung bình …, khoảng tin cậy 95% […; …]; …/… lộ tốt hơn)."
- **Không đủ dữ liệu:** "Giai đoạn đánh giá chỉ có … ngày có sự kiện giá, dưới mức tối thiểu 5 ngày đã đặt trước; không kết luận về tác dụng của giá."
- **E-P2:** "Ở nhóm giá theo giờ (cấp biểu giá), MASE thay đổi …% trong ngày sự kiện với P1 (khoảng tin cậy 95% […; …]) và …% với P2."
- **E-P3:** "Ở toàn hệ thống, MASE thay đổi …% với P1; ở các chuỗi giá cố định, trung bình …%."
