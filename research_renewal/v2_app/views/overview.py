import pandas as pd
import streamlit as st

from lib import (default_origin, eval_origins, forecast_figure, has, lineage, origin_caption, q)

L = lineage()
st.title('Tổng quan vận hành')
st.caption(f"Hệ thống cuối: **{L['variants']['final']['label']}** (D18: chuỗi tổng hợp từ MinT-shrink coherent, khoảng dự báo trượt 28 ngày). Mọi số trên trang truy về run "
           f"`{L['runs'].get('NB23b', L['runs'].get('NB23', '?'))}`.")

origins = eval_origins()
d0 = default_origin()
c1, c2, c3 = st.columns([2, 2, 1])
origin = c1.selectbox('Ngày origin', origins, index=origins.index(d0) if d0 in origins else 0, format_func=lambda o: f'{o:%d/%m/%Y}')
mode = c2.radio('Chế độ', ['Vận hành', 'Đánh giá'], horizontal=True,
                help='Vận hành: chỉ hiện dữ liệu đã biết lúc phát hành. Đánh giá: hiện thêm số thực của ngày được dự báo.')
show_sn = c3.toggle('Baseline SN48', value=False)
evaluation = mode == 'Đánh giá'


def trailing_nmae(level, days=7):
    d = q("SELECT sum(sae) / nullif(sum(say), 0) AS nmae FROM eval_daily_level WHERE model = ? AND reconciler = ? AND level = ? "
          "AND horizon_type = 'dayahead' AND origin < ? AND origin >= ?",
          [L['variants']['final']['model'], L['variants']['final']['reconciler'], level, origin, origin - pd.Timedelta(days=days)])
    return float(d['nmae'].iloc[0]) if len(d) and pd.notna(d['nmae'].iloc[0]) else None


k1, k2, k3, k4, k5 = st.columns(5)
k1.metric('Chuỗi được dự báo mỗi ngày', f"{L['n_series_total']:,}".replace(',', '.'),
          help=f"Trong đó {L['n_series_public']} chuỗi công khai (L0–L3, ≥ 5 hộ) hiện trên app.")
if has('scaling_summary'):
    j6 = q("SELECT median_s FROM scaling_summary WHERE job = 'J6' ORDER BY k DESC, abs(partitions - 8) LIMIT 1")
    k2.metric('Dự báo cả hệ thống (J6)', f"{float(j6['median_s'].iloc[0]) / 60:.1f} phút" if len(j6) else '—',
              help='Median wall-clock của job "ngày mai" trên local[4] (NB25).')
else:
    k2.metric('Dự báo cả hệ thống (J6)', '—', help='Chưa có kết quả NB25.')
for col, lvl, name in ((k3, 0, 'nMAE 7 ngày, Total'), (k4, 3, 'nMAE 7 ngày, L3')):
    v = trailing_nmae(lvl)
    col.metric(name, f'{100 * v:.1f}%' if v is not None else '—', help='Gộp 7 origin trước ngày phát hành (đã biết số thực).')
flags = q('SELECT count(*) AS n FROM selection_public WHERE flag_review')
k5.metric('Chuỗi bị gắn cờ review (R4)', int(flags['n'].iloc[0]))

variants = ['final'] + (['sn48'] if show_sn else [])
st.plotly_chart(forecast_figure('Total', origin, variants, evaluation, title='Day-ahead cho Total'), width='stretch')
st.caption(origin_caption(origin) + (' Chế độ đánh giá: đường thực tế sau vạch đứt là số thực của ngày được dự báo.' if evaluation else
                                      ' Chế độ vận hành: không hiện số thực sau thời điểm phát hành.'))
