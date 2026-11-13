# P4 — NB32: Độ vững của H1 khi tính phụ thuộc giữa các nhóm và theo thời gian (quyết định D23)

## 1. Mục tiêu
NB24 kiểm định H1 bằng bootstrap lấy lại **các nhóm** trong từng cỡ N, coi các nhóm là độc lập. Có hai nguồn phụ thuộc bị bỏ qua: (i) ở N lớn, các nhóm cùng cỡ chia nhau rất nhiều hộ; (ii) sai số theo ngày có tự tương quan và có các ngày mà mọi hộ cùng bị ảnh hưởng. NB32 kiểm định lại H1 bằng hai thiết kế có tính đến các phụ thuộc này.

## 2. Giả thuyết và tiêu chí (giữ nguyên H1)
- **H1:** cận trên 97,5% của p < 1 **và** cận dưới 2,5% của √α₁ > 0 (đường cong CV(RMSE) của GBM_L4_kwh_BU trên EVAL, luật CV(W) = √(α₀/W^p + α₁)).
- **Tiêu chí độ vững:** H1 được coi là "vững" nếu thỏa ở **cả hai** thiết kế B1 và B2 dưới đây. Nếu chỉ thỏa ở một thiết kế, báo "H1 vững một phần" và nêu thiết kế nào không thỏa.

## 3. Thiết kế B1 — bootstrap hai chiều (nhóm × khối tuần)
- Dùng lại 950 nhóm của NB24 (bảng membership đã lưu, seed 2024).
- Với mỗi nhóm g, tính tổng đủ **theo từng ngày** d của EVAL: `sse[g,d]`, `sy[g,d]`, `n[g,d]` (số khe được chấm). Dùng đúng đường tổng hợp ma trận thưa của NB24 (b); nhóm chỉ tính khe khi mọi thành viên có dự báo.
- Chia 119 ngày EVAL thành 17 khối 7 ngày liên tiếp (khối cuối đủ 7 ngày; ngày 19/01/2014 bị che vẫn giữ vị trí trong khối).
- Mỗi lần lặp b (B = 1.000, seed 20231101): (1) lấy lại 17 khối tuần có hoàn lại; (2) trong mỗi cỡ N, lấy lại 50 nhóm có hoàn lại; (3) với mỗi nhóm được chọn, CV = √(Σsse / Σn) / (Σsy / Σn) trên các ngày của các khối được chọn, W = Σsy / Σn; (4) fit lại luật lũy thừa đúng như NB24 (e) (least_squares trên log CV, cùng ràng buộc và lưới điểm khởi đầu; α₁ < 1e-10 coi là 0).
- Khoảng tin cậy 95% theo phân vị cho p, √α₁, W*.

## 4. Thiết kế B2 — nhóm không chồng lấn
- Trong mỗi cỡ N, rút các nhóm **rời nhau** từ 4.367 hộ: số nhóm R(N) = min(50, ⌊4.367 / N⌋). Như vậy N ≤ 87 có 50 nhóm; N = 100 có 43; 200 có 21; 300 có 14; 500 có 8; 700 có 6; 1.000 có 4; 2.000 có 2; 3.000 và 4.000 có 1.
- Cách rút: hoán vị ngẫu nhiên 4.367 hộ (numpy `default_rng(20241101)`, một hoán vị riêng cho mỗi N), cắt thành các đoạn liên tiếp N hộ, lấy R(N) đoạn đầu.
- Tổng hợp, tính CV và W đúng như NB24 (b)–(d). Không lưu chuỗi tải của nhóm (quy tắc riêng tư).
- Fit luật lũy thừa trên toàn bộ nhóm của B2. Bootstrap B = 1.000 (seed 20241102): lấy lại nhóm có hoàn lại **trong từng N**; với N chỉ có 1 nhóm, giữ nguyên nhóm đó. Trong B2, các nhóm cùng cỡ không chung hộ nên giả định độc lập giữa các nhóm hợp lý hơn NB24.
- Báo thêm phân tích độ nhạy: fit B2 chỉ trên N ≤ 500 (để xem các cỡ chỉ có 1–4 nhóm có chi phối kết quả không).

## 5. Check
- `REPRO_NB24_POINT`: fit trên 950 nhóm gốc với tổng đủ theo ngày (gộp lại toàn kỳ) tái lập p = 0,884 và √α₁ = 4,14% của NB24 trong sai số 1e-3.
- `DAILY_SUMS_ADD_UP`: với mỗi nhóm, Σ_d sse[g,d] bằng sse toàn kỳ của NB24 (sai số tương đối 1e-9).
- `B2_DISJOINT`: trong mỗi N, giao của hai nhóm bất kỳ là rỗng.
- `PRIVACY_NO_GROUP_SERIES`: không ghi chuỗi tải của nhóm ra đĩa.
- `NO_SEL_USED`: chỉ dùng EVAL, như NB24.

## 6. Đầu ra
`tables/NB32_group_daily_sums.parquet` (chỉ tổng đủ, không có chuỗi theo khe), `NB32_h1_fits.csv` (cột: design ∈ {NB24, B1, B2, B2_N≤500}, p, lo, hi, sqrt_alpha1, lo, hi, W*, lo, hi, h1_supported), `NB32_b2_groups_per_N.csv`; `figures/NB32_ci_comparison.png` (khoảng tin cậy của p và √α₁ theo bốn thiết kế, đường tham chiếu p = 1 và √α₁ = 0).

## 7. Câu kết luận đã chốt
- **Nếu vững:** "Khi tính phụ thuộc theo thời gian (bootstrap khối tuần) và loại bỏ chồng lấn giữa các nhóm, khoảng tin cậy của p là […] và […], đều dưới 1; sàn √α₁ là […] và […], đều lớn hơn 0. Kết luận H1 vững với các nguồn phụ thuộc này."
- **Nếu vững một phần / không vững:** "Với thiết kế …, cận trên của p là … ≥ 1 (hoặc cận dưới của sàn ≤ 0); vì vậy kết luận H1 phụ thuộc vào giả định độc lập giữa các nhóm/ngày, và được báo cáo với mức chắc chắn thấp hơn."
