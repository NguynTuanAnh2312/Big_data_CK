# P6 — NB34: Độ vững của kết luận điều hòa theo cỡ và cách chia lộ giả lập (quyết định D25)

## 1. Mục tiêu
Cấp L3 là lộ giả lập khoảng 50 hộ, chia ngẫu nhiên tất định với seed 20131101. H3 (MinT-wls cải thiện L3 so với dự báo gốc) và lợi ích của MinT-shrink có thể phụ thuộc vào cách chia này. NB34 chạy lại phép điều hòa với ba cỡ lộ và ba seed chia lộ.

## 2. Biến thể (chốt trước)
| Mã | Cỡ lộ (feeder_size) | feeder_min | Seed chia |
|---|---|---|---|
| S25 | 25 | 13 | 20131101 |
| S50 | 50 | 25 | 20131101 (đối chứng, phải tái lập 89 lộ của NB18) |
| S100 | 100 | 50 | 20131101 |
| S50-r1 | 50 | 25 | 20131102 |
| S50-r2 | 50 | 25 | 20131103 |

Quy tắc chia giữ nguyên NB18: `rn = row_number() over (partition by tariff, acorn_grp order by xxhash64(LCLid, seed))`, `feeder = floor((rn−1)/feeder_size)`, lộ cuối dưới feeder_min gộp vào lộ trước. Các cấp L0, L1, L2, L4 không đổi.

## 3. Quy trình cho mỗi biến thể
1. Dựng lại L3 và ma trận tổng hợp S (L0–L2 giữ nguyên chuỗi đã có; chuỗi L3 mới = tổng hộ thành viên). Tính s48 và ν cho chuỗi L3 mới theo quy tắc D6 trên cửa sổ thang đo.
2. **Dự báo cơ sở của chuỗi L3 mới:** chấm GBM_agg bằng booster đã lưu, với đặc trưng đúng như NB21 (`level=3`, `log_n_households`, `mean_rel` của chuỗi mới).
   - Nếu có booster của lượt SEL: dùng booster SEL cho origin SEL và booster EVAL-refit cho origin EVAL, như NB21.
   - Nếu chỉ có booster EVAL-refit: chỉ chấm các origin EVAL; phần dư của 28 origin đầu EVAL lấy từ các origin EVAL trước đó, 7 origin đầu dùng MinT-wls cấu trúc theo quy tắc dự phòng. **Khi đó S50 cũng được chạy lại theo đúng đường này** để so sánh công bằng, và kết quả S50 mới được so với NB23 như một check phụ (không bắt buộc khớp).
   - Ghi đường đã dùng vào `summary.json` (`base_path = "sel+eval"` hoặc `"eval_only"`).
3. Nền RB_GBM = GBM_agg (L0–L3) + GBM_L4_kwh (L4). Chạy `reconcile_origin` cho sáu phương pháp trên mọi origin được chấm.
4. Chấm trên EVAL: ΔMASE48 (%) theo cấp của từng phương pháp so với base; kiểm định H3: MinT-wls vs base ở L3 bằng sign test và paired bootstrap trên lộ (B = 2.000, seed 20131101); thêm MinT-shrink vs base ở L3 (Holm trong họ gồm 5 biến thể × 2 phương pháp).

## 4. Tiêu chí đăng ký trước
- **H3 vững theo cỡ và cách chia** nếu ở **cả năm biến thể**, cận trên khoảng tin cậy 95% của chênh lệch MASE48 (MinT-wls − base) ở L3 nhỏ hơn 0.
- **Dự đoán thêm (không phải tiêu chí):** cải thiện tương đối của MinT-shrink ở L3 giảm khi lộ nhỏ đi (S25 < S50 < S100), phù hợp với đường cong H1. Báo đúng như đo được.

## 5. Check
- `S50_REPRODUCES_NB18`: S50 cho đúng 89 lộ với cùng membership như NB18.
- `COHERENT_ALL_VARIANTS` (< 1e-6 ở mọi khe).
- `L3_SIZES_WITHIN_RULE`: mọi lộ có cỡ trong [feeder_min, 2 × feeder_size).
- `GBM_FEATURES_MATCH_NB21`.
- `NO_TUNING`: không tham số nào của GBM hay MinT khác NB21/NB23.

## 6. Đầu ra
`tables/NB34_feeder_counts.csv` (biến thể, số lộ, cỡ min/median/max), `NB34_recon_delta_by_level.csv`, `NB34_h3_tests.csv`; `figures/NB34_l3_gain_by_variant.png` (ΔMASE48 % ở L3 của MinT-wls và MinT-shrink theo biến thể, kèm khoảng tin cậy).

## 7. Câu kết luận đã chốt
- **Nếu vững:** "Với lộ giả lập 25, 50 và 100 hộ và ba cách chia ngẫu nhiên, MinT-wls đều cải thiện cấp L3 có ý nghĩa (cận trên khoảng tin cậy từ … đến …, đều dưới 0). Kết luận H3 không phụ thuộc vào cỡ hay cách chia lộ giả lập."
- **Nếu không:** "Ở biến thể …, khoảng tin cậy chứa 0; vì vậy lợi ích của điều hòa ở cấp lộ phụ thuộc vào cỡ lộ …"
