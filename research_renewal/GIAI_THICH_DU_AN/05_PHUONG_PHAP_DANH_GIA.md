# 05 — Phương pháp đánh giá: độ đo và kiểm định

Mọi công thức dưới đây theo mã trong `v2_harness.py` (`series_metrics`, `level_metrics`, `aggregate_eval`) và `PROTOCOL_V2.md`.

**Ký hiệu chung:**

- y_t: giá trị thực.
- ŷ_t: dự báo.
- e_t = y_t − ŷ_t: sai số.
- n: số khe được chấm.

## 1. Các độ đo

### 1.1. MAE và RMSE

- **Công thức:**
  - MAE = (1/n) Σ |e_t|
  - RMSE = √[(1/n) Σ e_t²]
- **Ví dụ tính tay.** Ba khe với y = (0,30; 0,10; 0,50) và ŷ = (0,25; 0,20; 0,40), nên |e| = (0,05; 0,10; 0,10).
  - MAE = 0,25/3 = 0,0833 kWh.
  - RMSE = √[(0,0025 + 0,01 + 0,01)/3] = √0,0075 = 0,0866 kWh.
- **Vì sao dùng:** cùng đơn vị kWh, dễ hiểu. V1 dùng MAE làm độ đo chính. Ví dụ, bộ phối hợp có MAE 0,073953 kWh trên TEST.
- **Nhược điểm:** phụ thuộc thang tải, nên không so được giữa hộ (0,2 kWh) và tổng (829 kWh). RMSE phạt nặng các sai số lớn.

### 1.2. MASE48 (độ đo chính của V2)

- **Công thức:** MASE48 = MAE_mô hình / s48.
  - s48 = (1/m) Σ |y_t − y_{t−48}|, tính trên **cửa sổ thang đo** (01/03–01/09/2013).
  - Tức s48 là MAE của cách "lặp lại hôm qua" trên mùa hè 2013.
  - Với chuỗi tổng hợp, s48 tính trên các khe có ≥ 95% số hộ, theo trung bình mỗi hộ nhân với số hộ (độ lệch D6).
- **MASE48 của một cấp** là **trung bình đều** MASE48 của các chuỗi trong cấp [hàm `level_metrics`].
- **Ví dụ.**
  - Hộ trung vị có s48 = 0,0944 kWh. Nếu MAE của GBM trên EVAL là 0,0883 thì MASE48 = 0,935.
  - Đọc là: "sai số bằng 93,5% sai số của cách lặp hôm qua tính trên mùa hè".
  - Con số 0,9355 thực tế là trung bình của 4.365 hộ [RP1/03_NUMBERS.json → da.mase48.eval.GBM_L4.L4].
- **Vì sao dùng:**
  - Không phụ thuộc thang tải.
  - Ổn định khi tải gần 0 (khác MAPE).
  - Mẫu số là một "đối thủ" có ý nghĩa vận hành.
- **Vì sao độ trễ 48 thay vì 1** như M5: bài toán ngày hôm sau không thể dùng giá trị 30 phút trước.
- **Nhược điểm:**
  - Mẫu số lấy từ mùa hè nên trên mùa đông chính SN48 có MASE48 khoảng 1,24–1,28. Vì vậy chỉ so **giữa các mô hình trên cùng cửa sổ**, không so tuyệt đối với 1.
  - Không so được giữa hai fold có cửa sổ thang đo khác nhau (NB29).

### 1.3. nMAE

- **Công thức:** nMAE = Σ |e_t| / Σ |y_t|, gộp trên mọi khe và mọi chuỗi của cấp.
- **Ví dụ tính tay** (cùng ba khe ở mục 1.1): 0,25/0,90 = 27,8%.
- **Số thực tế trên EVAL:**
  - D18: 3,05% ở L0, 42,57% ở L4.
  - SN48: 56,94% ở L4.
  - [RP1/tables/NB23_dayahead_nmae_eval.csv]
- **Vì sao dùng:** người vận hành hiểu ngay "sai bao nhiêu phần trăm tải".
- **Nhược điểm:** bị chi phối bởi các chuỗi tải lớn, vì tổng có trọng số theo tải.

### 1.4. CV(RMSE)

- **Công thức:** CV(RMSE) = RMSE / ȳ = √(sse/n) / (sy/n).
- **Dùng ở đâu:** đường cong H1 (NB24). Ví dụ CV(RMSE) trung vị của một hộ là 75,0%, của nhóm 50 hộ là 13,4%.
- **Vì sao dùng:** đây là đại lượng mà luật lũy thừa của Sevlian–Rajagopal mô tả.
- **Nhược điểm:** không xác định khi tải trung bình bằng 0. NB24 loại những nhóm có W ≤ 0.

### 1.5. Coverage

- **Định nghĩa:** tỷ lệ khe có y nằm trong khoảng [lo, hi].
- **Ví dụ.** Khoảng 80% trong 10 khe, có 8 khe y nằm trong, thì coverage = 0,80.
  - Thực tế: khoảng trượt FINAL đạt 0,7876 ở L0 trên EVAL; khoảng tĩnh chỉ 0,7189.
- **Vì sao dùng:** kiểm tra khoảng "80%" có đúng chứa 80% không.
- **Nhược điểm:** khoảng rất rộng cũng đạt coverage cao, nên phải đọc cùng điểm Winkler.

### 1.6. Điểm Winkler (khoảng 80%, α = 0,2)

- **Công thức:** WS = (u − l) + (2/α)(l − y)·1{y < l} + (2/α)(y − u)·1{y > u}. Dự án chia thêm cho s48 [hàm `aggregate_eval`].
- **Ví dụ.** Khoảng [0,20; 0,40] có độ rộng 0,20.
  - Nếu y = 0,30 (nằm trong): WS = 0,20.
  - Nếu y = 0,45 (vượt trên 0,05): WS = 0,20 + 10 × 0,05 = 0,70.
- **Vì sao dùng:** phạt cả khoảng quá rộng lẫn việc y rơi ra ngoài. Nhỏ hơn là tốt hơn.
  - Ví dụ L0: FINAL 3,457 so với tĩnh 3,729.

## 2. Hai quy ước cần nhớ

- **4.365 hộ, không phải 4.367.** Hai hộ (mã công tơ ghi trong RP1/01_PROTOCOL.md, D7) có tải 0 suốt tháng 3–8/2013, nên s48 = 0 và MASE48 không xác định (chia cho 0). Chúng có `mase_eligible = false`: không vào trung bình MASE48 L4, nhưng vẫn vào nMAE và mọi chuỗi tổng hợp (D7). Vì vậy H2 ghi "4.339/4.365 hộ".
- **118 ngày EVAL hiệu lực, không phải 119.** Ngày 19/01/2014 bị che ở mọi chuỗi, nên origin đó không còn khe nào để chấm. Các độ trễ rơi vào ngày bị che (origin 20–26/01) được coi là thiếu và không bao giờ điền (D2).

## 3. Các kiểm định thống kê

### 3.1. Diebold–Mariano với hiệu chỉnh HLN và HAC độ trễ 7

- **H0:** hai mô hình có cùng độ chính xác kỳ vọng.
- **Cách tính:**
  - d_D = MAE ngày D của A − MAE ngày D của B, với n ≈ 118 ngày.
  - Thống kê: DM = d̄ / √(V/n), với V là phương sai HAC Newey–West, độ trễ 7 (trọng số giảm tuyến tính) để tính tự tương quan giữa các ngày trong tuần.
  - Hiệu chỉnh mẫu nhỏ HLN: nhân với √((n−1)/n), so với phân phối t(n−1).
  - [hàm `dm_hln` trong build_select_reconcile_notebook.py]
- **Dùng khi nào:** ở L0–L2, nơi chỉ có 11 chuỗi; so theo **thời gian** trên từng chuỗi.
- **Đọc kết quả:** p nhỏ và d̄ < 0 nghĩa là A tốt hơn có ý nghĩa.
- **Ví dụ:**
  - Hệ thống D14g tốt hơn SN48 có ý nghĩa ở **11/11** chuỗi L0–L2 [RP1/03_NUMBERS.json → test.dm.final_vs_sn48].
  - NB35: A2 so với gốc ở L0 có p = 0,043, nhưng p sau Holm = 0,347, nên không có ý nghĩa.

### 3.2. Sign test (kiểm định dấu)

- **H0:** P(A tốt hơn B ở một chuỗi) = 0,5.
- **Cách tính:** đếm số chuỗi A thắng; kiểm định nhị thức hai phía.
- **Dùng khi nào:** ở L3 (89 lộ) và L4 (4.365 hộ), nơi có nhiều chuỗi.
- **Ví dụ:** H2 với 4.339/4.365 hộ có p ≈ 0. NB36: 805/824 hộ, p = 3,1·10⁻²¹⁰.
- **Nhược điểm:** chỉ biết **chiều**, không biết **độ lớn**.

### 3.3. Paired bootstrap trên chuỗi (B = 2.000)

- **Cách làm:**
  - Lấy chênh lệch d_i = MASE48_A,i − MASE48_B,i của từng chuỗi.
  - Rút lại 4.365 hộ (hoặc 89 lộ) có hoàn lại 2.000 lần, tính trung bình mỗi lần.
  - Khoảng tin cậy 95% là phân vị 2,5% và 97,5% của 2.000 giá trị đó.
- **Đọc kết quả:** cận trên < 0 nghĩa là A tốt hơn với độ chắc chắn 95%.
- **Ví dụ:**
  - H3: [−0,0154; −0,0079], ủng hộ.
  - NB36: [−0,310; +0,029] chứa 0, nên không xác nhận dù 97,7% hộ thắng. Lý do: vài hộ sai số rất lớn kéo rộng khoảng.
- **Giả định:** các chuỗi độc lập. Các lộ cùng chịu tác động theo ngày, nên độ chắc chắn thực có thể thấp hơn (báo cáo, mục 1.5).

### 3.4. Block bootstrap theo tuần

- **Cách làm:**
  - Chia EVAL thành 17 khối 7 ngày.
  - Rút lại các khối có hoàn lại, và áp **cùng** các tuần đó cho mọi hộ.
  - Tính lại chênh lệch.
- **Vì sao cần:** giữ được tự tương quan trong tuần và các cú sốc chung mà mọi hộ cùng chịu (thời tiết, ngày lễ). Bootstrap theo hộ bỏ qua các yếu tố này.
- **Ví dụ:**
  - H2 theo tuần: [−0,3146; −0,3004].
  - NB32 (B1): kết hợp tuần và nhóm làm khoảng tin cậy của √α₁ rộng ra, từ [4,04%; 4,24%] thành [3,51%; 4,86%], nhưng vẫn > 0.
- **Giới hạn:** không bảo toàn phụ thuộc kéo dài qua nhiều tuần.

### 3.5. Hiệu chỉnh Holm

- **Vấn đề:** làm 11 phép thử ở mức 0,05 thì xác suất ít nhất một phép "có ý nghĩa giả" khoảng 1 − 0,95¹¹ ≈ 43%.
- **Thủ tục Holm:**
  - Sắp p tăng dần.
  - Nhân p thứ k với (m − k + 1).
  - Lấy giá trị lớn dần (running max), chặn tại 1.
- **Ví dụ:** NB29 (b) có p = 3,59·10⁻⁷, sau Holm còn 4,31·10⁻⁶, vẫn có ý nghĩa.
- **Dùng khi nào:** cho các **họ kiểm định phụ**. H1–H3 mỗi giả thuyết kiểm ở α = 0,05 riêng.

## 4. Đăng ký trước và gắn thẻ Git

- **Đăng ký trước** (pre-registration): viết ra câu hỏi, tiêu chí, tham số, thậm chí **câu kết luận cho cả hai trường hợp**, **trước khi** nhìn kết quả.
- **Gắn thẻ Git:** "đóng dấu thời gian" một phiên bản giao thức. Thẻ không sửa được mà không để lại dấu vết.
  - `v2-protocol` (09/11/2026), cho V2.
  - `v2-ext-protocol` (2026-11-13T18:03:06Z), cho NB29–NB36.
- **Cơ chế khóa trong mã:**
  - Hàm `assert_test_lock` từ chối tính chỉ số trên EVAL nếu thẻ không trỏ tới một commit có thật.
  - NB29b khóa lựa chọn vào `sel2_frozen.json` (có sha256) trước khi chấm EVAL₂.
- **Vì sao làm kết quả đáng tin:**
  - Ngăn "thử nhiều cách rồi chọn cách đẹp" (p-hacking).
  - Người đọc kiểm được rằng tiêu chí có trước kết quả.
  - Các quyết định đưa ra **sau khi** đã thấy kết quả (D3, D10, D12, D17 bổ sung, D18) được liệt kê công khai [RP1/01_PROTOCOL.md, mục B].
  - Nhờ vậy dự án phân biệt rõ kết quả **xác nhận** (D14g) và **khám phá** (D18).
