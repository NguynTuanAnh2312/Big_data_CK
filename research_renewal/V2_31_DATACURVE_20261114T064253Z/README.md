# V2_31_DATACURVE_20261114T064253Z — NB31, đường cong dữ liệu GBM_L4 qua ba hạt giống (P3, D22)

Qua ba hạt giống, MASE48 cấp hộ khi huấn luyện trên 10% dữ liệu chỉ chênh tối đa -0,0002 so với 100% dữ liệu (âm: mẫu 10% tốt hơn), trong khi thời gian huấn luyện thấp hơn khoảng 9,4 lần. Kết luận '10% dữ liệu đã đủ cho cấu hình này' vững qua các hạt giống.

MASE48 cấp hộ trên SEL (61 origin), trung bình qua các seed: 10% 0,7573, 100% 0,7580. Thời gian huấn luyện theo số dòng: T ≈ 28 s + 41,3 s mỗi triệu dòng (đường train spark_xgb_nw4). Lượt s = 20131101 KHÔNG tái lập NB21 trong sai số 1e-4 (0.1: 0,757356 so với 0,757370; 1.0: 0,758382 so với 0,758199); so sánh với NB21 là "không cùng môi trường" (NB21: {'python': '3.13.18', 'spark': '4.0.4', 'pandas': '2.3.3', 'xgboost': '3.4.1'}; lượt này: {'python': '3.13.18', 'spark': '4.0.4', 'pandas': '2.3.3', 'xgboost': '3.4.1'}). Đường train: {'spark_xgb_nw4': 9}. Check: {'PASS': 14, 'FAIL': 1}.

Lấy mẫu dùng hàm băm của NB21 với seed s (sửa đổi A2). Notebook chỉ đọc dữ liệu tới 01/11/2013 00:00 và không chấm EVAL.

## Ghi chú sau khi chạy (14/11/2026)

- Check `REPRO_NB21_SEED` FAIL (không chặn). Môi trường giống hệt NB21 (python 3.13.18, Spark 4.0.4, pandas 2.3.3, xgboost 3.4.1), nên nhãn "không cùng môi trường" do quy tắc P3 §4 in ra không phản ánh nguyên nhân thật. Mức 10% tái lập trong 1,4e-5. Mức 100% lệch 1,8e-4, vượt sai số 1e-4. Nguyên nhân khả dĩ là huấn luyện phân tán bằng SparkXGBRegressor với 4 worker không tất định theo thứ tự phân vùng. Giả thuyết này chưa được kiểm.
- Độ lệch này nhỏ hơn độ dao động giữa các seed ở mức 100% (độ lệch chuẩn 4,3e-4; khoảng 0,7575–0,7584). H-DC vẫn thỏa với biên rộng: chênh 10% − 100% từ −0,0010 đến −0,0002, so với ngưỡng +0,005. Vì vậy kết luận không phụ thuộc vào check này.
- Theo P3 §6, D22 được chốt: "10% dữ liệu đã đủ" vững qua ba hạt giống; thời gian huấn luyện giảm khoảng 9,4 lần.
