# P1 — NB29: Fold thứ hai mùa đông 2012–2013 (quyết định D20)

## 1. Mục tiêu
Hệ thống hai sản phẩm D18 được đề xuất sau khi NB23 đã chấm EVAL 2013–2014, nên hiện chỉ là **kết quả khám phá**. NB29 chạy lại toàn bộ chuỗi chọn mô hình, điều hòa và lắp hệ thống trên một fold khác, mùa đông 2012–2013, với các quy tắc D14g và D18 **đã chốt, không sửa**. Nếu D18 vẫn tốt hơn D14g trên fold này, D18 trở thành kết quả xác nhận.

Fold này là kiểm định ngược thời gian: mọi mô hình chỉ học từ dữ liệu trước cửa sổ chọn. Không quyết định nào của V2 từng dựa trên hiệu năng trong mùa đông 2012–2013. Thành phần V1 bị loại khỏi fold này, vì V1 đã dùng 01–02/2013 để dừng sớm và chọn mô hình (checklist #17 của giao thức V2).

## 2. Giả thuyết đăng ký trước
- **H-F2 (chính):** Trên EVAL₂, hệ thống D18 có MASE48 trung bình đều năm cấp thấp hơn hệ thống do quy tắc D14g chọn trên SEL₂.
  - **Tiêu chí ủng hộ:** cận trên khoảng tin cậy 95% của chênh lệch (D18 − D14g₂), tính bằng block bootstrap theo tuần trên các origin EVAL₂ (B = 2.000, seed 20121101), nhỏ hơn 0.
- **Phụ (báo cáo, Holm trong họ):** (a) A = RB_GBM/MinT-shrink so với hệ thống D14g₂ ở từng cấp L0–L2 bằng DM-HLN (HAC lag 7); (b) ở L3 bằng sign test + paired bootstrap trên lộ (B = 2.000); (c) tái lập H2 trên fold 2 (GBM_L4 vs SN48 ở L4, sign test + hai loại bootstrap như NB23); (d) tái lập H3 (RB_GBM MinT-wls vs base ở L3).
- **Trường hợp đặc biệt đã chốt:** nếu D14g trên SEL₂ chọn đúng RB_GBM/MinT-shrink, thì D18 và D14g₂ trùng nhau ở L0–L3. Khi đó H-F2 chỉ so sản phẩm B với lựa chọn L4 của D14g₂, và báo cáo ghi "D14g₂ trùng D18 ở các cấp tổng hợp" — đây cũng là một kết quả ủng hộ thiết kế A.

## 3. Cửa sổ thời gian (dịch đúng 1 năm so với V2)
| Cửa sổ | V2 gốc | Fold 2 |
|---|---|---|
| Lịch sử huấn luyện GBM | từ 01/07/2012 | từ dòng đầu tiên của Silver (23/11/2011) |
| Thang đo s48, ν | (01/03/2013, 01/09/2013] | (01/03/2012, 01/09/2012] |
| Cửa sổ chọn hộ | (01/09/2013, 28/02/2014] | (01/09/2012, 28/02/2013] |
| SEL | 01/09–31/10/2013, 61 origin | SEL₂: 01/09–31/10/2012, 61 origin |
| EVAL | 01/11/2013–27/02/2014, 119 origin | EVAL₂: 01/11/2012–27/02/2013, 119 origin |
| Huấn luyện lại trước EVAL | dữ liệu tới 31/10/2013 | dữ liệu tới 31/10/2012 |

Khóa dữ liệu: hàm chấm từ chối mọi origin ≥ 01/11/2012 cho tới khi các bảng lựa chọn trên SEL₂ (bước 5) đã được ghi và băm sha256 vào `sel2_frozen.json`.

## 4. Quy trình
1. **Tập hộ cố định fold 2.** Áp đúng quy tắc NB17 trên cửa sổ chọn hộ mới: F0 (độ phủ ≥ 95%, đoạn thiếu ≤ 2 khe), nếu < 4.500 hộ thì F1 (che các khe mà ≥ 10% hộ cùng thiếu, ở mọi chuỗi), rồi F2 (độ phủ ≥ 90%). Ghi bậc được dùng và bảng lý do loại như NB17.
   - Ngưỡng dừng đã chốt: nếu tập hộ < 1.000 hộ, dừng notebook và báo "fold 2 không khả thi". Nếu 1.000–2.000 hộ, chạy tiếp và ghi độ lệch.
   - Báo thêm: số hộ chung giữa tập hộ fold 2 và tập 4.367 hộ của V2.
2. **Phân cấp fold 2.** Chạy logic NB18 trên tập hộ mới: cùng quy tắc ACORN, lộ giả lập 50 hộ (tối thiểu 25), seed 20131101, ô L2 < 5 hộ gộp vào Other/U. s48 theo quy tắc D6 trên thang đo mới; hộ có s48 = 0 thì `mase_eligible = false` (D7). Check nhất quán cha–con < 1e-6.
3. **Baseline và mô hình local.** SN48, SN336, SWA7 (NB19, D8) cho mọi chuỗi và mọi origin của SEL₂ ∪ EVAL₂. AutoETS_ZZA và AutoTheta cho L0–L3 (NB20, D9), cửa sổ 8 tuần, fit lại hằng tuần, điền đầu vào theo D9(a).
4. **GBM.** GBM_agg (L0–L3, mất mát tuyệt đối, trọng số ν/s48), GBM_L4 (mất mát tuyệt đối) và GBM_L4_kwh (bình phương theo kWh, 30% dòng L4, D12) với siêu tham số cố định. Mô hình cho SEL₂ học từ dữ liệu trước 01/09/2012; mô hình cho EVAL₂ học lại với dữ liệu tới 31/10/2012. Dùng 100% dòng cho GBM_agg và GBM_L4 nếu bộ nhớ cho phép, nếu không thì theo thứ tự 30% → 10% và ghi lại. GBM_L4_kwh_BU = tổng dự báo GBM_L4_kwh trên các hộ con.
5. **Chọn mô hình trên SEL₂** theo đúng NB23 (c)–(e): ứng viên như NB23(b) trừ V1; R1, R2 (bậc chi phí như NB23), R3; ứng viên chỉ hợp lệ khi số khe được chấm ≥ 99% của SN48. Ghi `selection_sel2.parquet`, băm vào `sel2_frozen.json`.
6. **Điều hòa** trên hai nền RB_GBM (GBM_agg + GBM_L4_kwh) và RB_SEL (lựa chọn bước 5), sáu phương pháp BU, TD, MinT-ols, MinT-wls, MinT-wlsvar, MinT-shrink, phần dư 28 origin trước (tối thiểu 7, thiếu thì MinT-wls cấu trúc), theo `reconcile_origin`.
7. **Hệ thống D14g₂:** cặp (nền, phương pháp) có MASE48 trung bình đều năm cấp thấp nhất trên SEL₂. Ghi lại cặp được chọn **trước khi** mở khóa EVAL₂.
8. **Hệ thống D18** (quy tắc NB23b(a) nguyên văn): A = RB_GBM/MinT-shrink cho L0–L3; B = lựa chọn theo hộ của bước 5 cho L4.
9. **Mở khóa EVAL₂** và chấm: MASE48, nMAE, RMSSE48 theo cấp cho D14g₂, D18, SN48, GBM_agg/GBM_L4, RB_GBM/base. Chạy H-F2 và các kiểm định phụ ở mục 2.
10. **So sánh hai fold:** bảng đặt cạnh nhau kết quả fold 1 (đọc từ STORE23/23b) và fold 2 cho: MASE48 theo cấp của SN48, GBM, D14g, D18; ΔMASE48 của MinT-shrink so với base; kết luận H2, H3.

## 5. Check
- `PANEL_SIZE_REPORTED`, `PANEL_AT_LEAST_1000` (FAIL thì dừng).
- `COHERENT_HIERARCHY` (sai lệch cha–con < 1e-6 ở mọi khe).
- `NO_INFO_AFTER_ORIGIN`: với 50 bộ (chuỗi, origin) ngẫu nhiên, max(ts_end của mọi dòng dùng làm đặc trưng) ≤ origin.
- `GBM_TRAIN_BEFORE_SEL2`: max ts_end của dữ liệu huấn luyện cho SEL₂ ≤ 01/09/2012 00:00; cho EVAL₂ ≤ 01/11/2012 00:00.
- `SEL2_FROZEN_BEFORE_EVAL2`: thời điểm ghi `sel2_frozen.json` sớm hơn lần đọc đầu tiên một origin EVAL₂.
- `D14G2_CHOSEN_ON_SEL2_ONLY`.
- `V1_EXCLUDED`.
- `A_COHERENT_L0_L3` (< 1e-6).
- `REPRO_FOLD1_SN48`: chạy bước 3 cho SN48 trên fold 1 (EVAL 2013–2014) và tái lập MASE48 L0 = 1,2755 trong sai số 1e-4 (kiểm tra đường mã).

## 6. Đầu ra
`tables/NB29_panel_ladder.csv`, `NB29_panel_exclusion_reasons.csv`, `NB29_hierarchy_counts.csv`, `NB29_mase48_by_level.csv`, `NB29_nmae_by_level.csv`, `NB29_d14g2_choice.csv`, `NB29_hf2_test.csv`, `NB29_secondary_tests.csv`, `NB29_fold_comparison.csv`; `figures/NB29_fold_comparison_mase.png` (hai panel: fold 1 và fold 2, các phương pháp theo cấp), `NB29_reconciliation_delta.png`.

## 7. Câu kết luận đã chốt
- **Nếu H-F2 được ủng hộ:** "Trên fold độc lập mùa đông 2012–2013, với quy tắc chốt trước, hệ thống hai sản phẩm có MASE48 trung bình năm cấp thấp hơn hệ thống do D14g chọn (chênh lệch …, khoảng tin cậy 95% […; …]). D18 được nâng từ kết quả khám phá thành kết quả xác nhận."
- **Nếu không:** "Trên fold mùa đông 2012–2013, lợi thế của hệ thống hai sản phẩm không được xác nhận (chênh lệch …, khoảng tin cậy 95% chứa 0). D18 giữ vai trò kết quả khám phá; kết luận chính của đồ án dựa trên D14g."
- **Ngân sách:** NB29 nặng (tương đương NB18 + NB19 + NB20 + NB21 + NB21b + NB23 + NB23b). Cho phép tách thành NB29a (bước 1–4) và NB29b (bước 5–10), mỗi phần một phiên Kaggle; run_id hai phần cùng tiền tố.
