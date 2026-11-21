import json

import pandas as pd
import streamlit as st

import lib
import ui
from ui import vn

L = lib.lineage()
ui.header('Phục vụ: dashboard, API và streaming',
          lead='Kết quả dự báo được phục vụ theo ba cách, cùng đọc một **bản trích công khai** (`serve/`, chỉ chuỗi L0–L3 có ít nhất 5 hộ): '
               'dashboard này (DuckDB nhúng), một **API FastAPI**, và một **monitor Spark Structured Streaming** chấm số thực theo từng ngày.')
k = st.columns(4)
ui.kpi(k[0], 'Độ trễ API (trung vị)', f"{vn(lib.fact('api.p50_ms'), 1)} ms", help=f"p95: {vn(lib.fact('api.p95_ms'), 1)} ms; {vn(lib.fact('api.requests'), 0)} request đo trong tiến trình (NB27).")
ui.kpi(k[1], 'Bản trích serve/', f"{vn(lib.fact('serve.mb'), 1)} MB", help=f"{vn(lib.fact('serve.public'), 0)} chuỗi công khai. DuckDB tính lại sai số khớp NB23b tới {ui.sci(lib.fact('serve.recompute_rel'))}.")
ui.kpi(k[2], 'Streaming so với batch', ui.sci(lib.fact('stream.match_rel')), help=f"Sai lệch tương đối lớn nhất trên {vn(lib.fact('stream.rows'), 0)} cặp chuỗi × ngày.")
ui.kpi(k[3], 'Trùng khi khởi động lại', f"{vn(lib.fact('stream.duplicates'), 0)} dòng",
       help=f"Checkpoint giúp query tiếp tục đúng chỗ; {vn(lib.fact('stream.alerts'), 0)} lần vượt P90 được ghi, bằng đúng bản batch.")

ui.flow([('store', 'Kết quả NB23/NB23b\\n(Spark, Parquet)'), ('serve', 'Bản trích serve/\\nkiểm tra riêng tư k ≥ 5', True),
         ('duck', 'DuckDB nhúng'), ('app', 'Dashboard Streamlit\\n17 trang'), ('api', 'FastAPI\\n/health · /series · /forecast'),
         ('files', 'Số thực từng ngày\\n(1 tệp Parquet / ngày)'), ('ss', 'Spark Structured Streaming\\nforeachBatch + checkpoint'),
         ('mon', 'monitor/\\nsai số ngày · cảnh báo · nMAE 7 ngày')],
        [('store', 'serve'), ('serve', 'duck'), ('duck', 'app'), ('serve', 'api'), ('files', 'ss'), ('serve', 'ss', 'dự báo'), ('ss', 'mon')],
        flowing=True)

st.subheader('API')
st.markdown("""
| Endpoint | Tham số | Trả về |
|---|---|---|
| `GET /health` | — | trạng thái, run của bản trích, mô tả hệ thống cuối |
| `GET /series` | `level` (0–3) | danh sách chuỗi công khai; `level=4` bị từ chối (403) |
| `GET /forecast` | `series`, `origin`, `variant`, `quantiles` | 48 nửa giờ: P50 và khoảng 80%/95% |
""")
st.markdown('**Xem thử phản hồi** (dựng từ cùng truy vấn với API, trên bản trích đang mở):')
ps = lib.public_series()
c1, c2, c3 = st.columns(3, vertical_alignment='bottom')
uid = c1.selectbox('series', ps['unique_id'].tolist(), index=0)
origin = ui.origin_picker(c2, label='origin')
variant = c3.selectbox('variant', list(L['variants']), format_func=lambda v: f'{v} · {ui.VARIANT_SHORT.get(v, v)}')
fc = lib.forecast(uid, origin, [variant]).drop(columns=['variant'])
fc['ds'] = fc['ds'].astype(str)
fc = fc.astype(object).where(fc.notna(), None)
resp = {'series': uid, 'origin': f'{pd.Timestamp(origin):%Y-%m-%d}', 'variant': variant, 'unit': 'kWh per half hour',
        'issued': f'{pd.Timestamp(origin):%Y-%m-%d} 00:00 UTC, data up to the previous day', 'rows': fc.to_dict('records')}
tab1, tab2, tab3 = st.tabs(['Phản hồi JSON', 'curl', 'Python'])
with tab1:
    preview = dict(resp, rows=resp['rows'][:4] + ([f'… còn {len(resp["rows"]) - 4} nửa giờ'] if len(resp['rows']) > 4 else []))
    st.json(preview, expanded=2)
    st.download_button('Tải toàn bộ JSON', json.dumps(resp, ensure_ascii=False, indent=1, default=float).encode('utf-8'),
                       file_name=f"forecast_{uid.replace('/', '_')}_{pd.Timestamp(origin):%Y%m%d}.json", mime='application/json', icon=':material/download:')
with tab2:
    st.code(f'cd v2_app && uvicorn api.main:app --port 8000\n'
            f'curl "http://localhost:8000/forecast?series={uid}&origin={pd.Timestamp(origin):%Y-%m-%d}&variant={variant}"', language='bash')
with tab3:
    st.code('import requests\n'
            f"r = requests.get('http://localhost:8000/forecast', params={{'series': '{uid}', 'origin': '{pd.Timestamp(origin):%Y-%m-%d}', 'variant': '{variant}'}})\n"
            "rows = r.json()['rows']   # 48 dict: ds, h, yhat, lo80, hi80, lo95, hi95", language='python')

st.subheader('Streaming')
st.markdown("""
- **Nguồn:** mỗi ngày số thực được ghi thành **một tệp Parquet** (ghi ra tệp tạm rồi đổi tên, nên query không bao giờ đọc tệp ghi dở).
- **Query:** `readStream.parquet` với `maxFilesPerTrigger = 1`; mỗi micro-batch được chấm trong `foreachBatch` so với dự báo ngày tới của bản trích.
- **Đầu ra:** sai số theo chuỗi × ngày, các nửa giờ vượt P90 (cảnh báo), nMAE trượt 7 ngày.
- **Chịu lỗi:** dừng query giữa chừng rồi chạy lại từ checkpoint: không mất ngày nào, không trùng dòng nào, kết quả khớp bản batch.
""")
ui.source('NB27 (api.*, stream.*), NB26 (serve.*); RP1/03_NUMBERS.json. Mã: v2_app/api/main.py, v2_app/stream/monitor.py, v2_app/stream/replay.py.')
