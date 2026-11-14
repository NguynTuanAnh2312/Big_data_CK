# V2_34_FEEDERSIZE_20261114T133419Z — NB34, độ vững của điều hòa theo cỡ và cách chia lộ giả lập (P6, D25)

Với lộ giả lập 25, 50 và 100 hộ và ba cách chia ngẫu nhiên, MinT-wls đều cải thiện cấp L3 có ý nghĩa (cận trên khoảng tin cậy từ -0,0437 đến -0,0080, đều dưới 0). Kết luận H3 không phụ thuộc vào cỡ hay cách chia lộ giả lập.

ΔMASE48 của MinT-shrink ở L3: S25 -6,00%, S50 -1,69%, S100 -2,43%, S50-r1 -2,05%, S50-r2 -2,09%. Dự đoán "cải thiện giảm khi lộ nhỏ đi (S25 < S50 < S100)" không đúng như đo được. Số lộ: {'S25': 175, 'S50': 89, 'S100': 46, 'S50-r1': 89, 'S50-r2': 89}. Đường dự báo cơ sở: `eval_only` (NB21 chỉ lưu booster EVAL-refit), nên chỉ chấm 119 origin EVAL; MinT-wlsvar/MinT-shrink dùng phần dư của tối đa 28 origin EVAL trước đó, và 7 origin đầu dùng MinT-wls cấu trúc. Check: {'PASS': 28}.

Chuỗi L3 mới không được ghi ra đĩa; đầu ra chỉ có tổng đủ theo chuỗi và chỉ số.
