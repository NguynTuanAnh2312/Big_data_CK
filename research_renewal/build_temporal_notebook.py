"""Generate NB03 with real accepted upstream metadata and visible, auditable source."""
from pathlib import Path
import ast,hashlib,json,pprint
B=Path(__file__).resolve().parent;D=B/'results/02_time_20261104'
pins=json.loads((D/'accepted01_pins.json').read_text(encoding='utf-8'))
pins['accepted02_zip_sha256']='b47f6152b1b4d2c43c50badc8deacb1740f2d63dec6036924e12e0d5fad5494b'
pins['source_time_review']=json.loads((D/'independent_acceptance.json').read_text(encoding='utf-8'))['source_review']
protocol=json.loads((B/'protocol.json').read_text(encoding='utf-8'))
pins['protocol_canonical_sha256']=hashlib.sha256(json.dumps(protocol,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()).hexdigest()
config={'input_root':'/kaggle/input','data_root':'','output_root':'/kaggle/working','spark_master':'local[4]','shuffle_partitions':96}
def md(s):return {'cell_type':'markdown','metadata':{},'source':s.splitlines(True)}
def code(s):return {'cell_type':'code','metadata':{},'execution_count':None,'outputs':[],'source':s.splitlines(True)}
cells=[md('''# 03 — TRAIN–VALIDATION–TEST theo thời gian và kiểm độ phủ

**CPU; GPU None.** Nối tiếp NB01/02. Bước này kiểm tra các mốc thời gian đã đề xuất bằng dữ liệu thật và xuất hợp đồng chia tập có thể tái lập. Ánh xạ báo cáo: **1.4.4**, hỗ trợ1.3và1.4.1.

## Đầu vào

Add Input dataset/Notebook Output chứa **DATA của NB01**: `RENEWAL_01_20261104T105259_961086Z_DATA`, với `DATA_MANIFEST.json`, `silver/`, `quarantine_rows/`, `quarantine_keys/`.
Metadata đã nghiệm thu của NB01 và kết luận NB02 được nhúng, vì vậy không bắt buộc gắn ZIP EVIDENCE01/02. `data_root=''` tự tìm đúng nguồn bằng hash; nhiều bản sao phải chọn rõ thư mục chứa DATA_MANIFEST.json. Internet chỉ cần nếu môi trường thiếu thư viện.

## Vai trò TRAIN–VALIDATION–TEST

- TRAIN: nơi học trọng số và fit mọi phép biến đổi có tham số ở các notebook sau.
- VALIDATION: có hai đoạn liên tiếp ở development: STOP để chọn epoch/vòng; SELECT để chọn cấu hình. Cả hai thuộc validation. Các mô hình không dừng sớm vẫn chấm cùng SELECT.
- TEST cuối: chỉ đánh giá phương án đã khóa. NB03 chỉ đếm thời gian/công tơ, không đọc cột điện năng để tính lỗi hoặc chọn mô hình.
- Có3fold development với TRAIN mở rộng. Việc một bản ghi thuộc TRAIN của nhiều fold là chủ đích; trong từng fold các khoảng phải rời nhau.
- VALIDATION cuối có thể trùng giai đoạn validation development; TEST cuối phải nằm sau mọi vùng development. Không gọi các fold development là TEST độc lập.

## Các khoảng đề xuất, đều là [bắt đầu, kết thúc)

|Fold|TRAIN|VALIDATION dừng sớm|VALIDATION chọn ứng viên|
|---|---|---|---|
|winter|2011-11-01→2013-01-01|2013-01-01→2013-02-01|2013-02-01→2013-03-01|
|summer|2011-11-01→2013-05-01|2013-05-01→2013-06-01|2013-06-01→2013-07-01|
|autumn|2011-11-01→2013-09-01|2013-09-01→2013-10-01|2013-10-01→2013-11-01|

Lượt cuối: TRAIN `[2011-11-01,2013-10-01)`; VALIDATION `[2013-10-01,2013-11-01)`; TEST `[2013-11-01,2014-03-01)`.

Nguồn thực tế bắt đầu23/11/2011và kết thúc28/02/2014lúc00:00. Không bổ sung giả các đoạn thiếu trước/sau nguồn. Mốc đề xuất được giữ để đo và công bố độ phủ, không tự dịch mốc theo sai số mô hình.

## Các phép kiểm và phương pháp Big Data

1. SHA256 đủ513file Parquet và định danh nguồn khớp phiên đã nghiệm thu.
2. Spark chỉ chiếu `meter_id,source_timestamp`; không đưa toàn bộ nguồn vào pandas.
3. Broadcast bảng12khoảng nhỏ, lọc `start <= timestamp < end`, tổng hợp theo fold/role/công tơ. TRAIN dùng lại giữa các fold là đúng thiết kế.
4. Tính độ phủ cho mọi công tơ ở mọi khoảng, kể cả công tơ không có bản ghi trong khoảng đó.
5. Kiểm bảo toàn dòng trong từng fold; xuất số dòng ngoài phạm vi development. Lượt cuối phải bao phủ toàn bộ nguồn đã chấp thuận ở cấp tọa độ.
6. Kiểm quy tắc nửa mở tại mọi ranh giới và kiểm development không vượt đầu TEST cuối.
7. Báo công tơ có quan sát validation/test nhưng không có dòng trong TRAIN tương ứng; không tự loại theo mô hình.
8. Lưu physical query plan, Spark conf, bảng/hình, hợp đồng chia tập và hash. Chi phí lượt này là mô tả công việc kiểm toán, không thay benchmark kiểm soát ở NB06.

## Định nghĩa độ phủ

- `observed_rows`: số bản ghi Silver thuộc khoảng; **chưa phải số cửa sổ hợp lệ**.
- `in_span_coordinate_slots`: tổng slot trong giao giữa khoảng split và `[first_meter,last_meter+30 phút)`; chỉ dùng span quan sát, không coi là ngày đăng ký/rời chương trình.
- `in_span_coverage_percent = 100 × observed_rows / in_span_coordinate_slots`.
- `full_panel_slots`: số công tơ nguồn × toàn bộ slot danh nghĩa của khoảng; bao gồm cả trước khi công tơ xuất hiện và sau khi ngừng quan sát.
- `full_panel_coverage_percent = 100 × observed_rows / full_panel_slots`.

Hai mẫu số khác nhau phải được diễn giải riêng. Các slot vẫn theo tọa độ nguồn; chưa xác nhận là khoảng thời gian vật lý có DST.

## Phạm vi khoa học hiện tại

NB02 đạt kiểm kỹ thuật, nhưng chưa xác minh clock/đầu–cuối khoảng đo cho toàn bộ CSV. NB03 được phép kiểm cấu hình lịch và độ phủ theo tọa độ, **không tự phê duyệt ngữ nghĩa thời gian**. Kết quả bình thường là `COLLECTED_03_SPLIT_COVERAGE_COMPLETE_TIME_REVIEW_PENDING`.

Giao thức chỉ đủ điều kiện tạo cửa sổ sau review chính sách thời gian; common target keys còn được xây và kiểm ở NB04. Nếu cách hiểu thời gian làm đổi tọa độ chia tập, phải ghi phiên bản và kiểm lại cấu hình bị ảnh hưởng, không thay pin để ép PASS.

## Đầu ra và cách dùng

- `split_intervals.csv`: quy tắc lọc của từng fold/role.
- `split_coverage_summary.csv`: số dòng/công tơ, hai mẫu số coverage, đầu/cuối quan sát và mức hiện diện trong TRAIN.
- `coverage_by_meter_and_split.csv`: bảng đầy đủ cho mọi công tơ×khoảng.
- `fold_row_conservation.csv`, `boundary_rule_checks.csv`: phép kiểm chia tập.
- `SPLIT_CONTRACT.json`: cấu hình, nguồn, chính sách, giới hạn và điều kiện chuyển NB04.
- Bốn hình trực tiếp: timeline, số dòng, hai định nghĩa coverage và công tơ chưa xuất hiện trong TRAIN.

ZIP EVIDENCE chứa toàn bộ các bảng/hình/mã/manifest trên. Silver không bị sửa hoặc sao chép thành12bộ; các bước sau lọc nguồn bằng hợp đồng đã định danh. Giữ DATA NB01 và tải bản notebook đã chạy để lưu Git.

Tài liệu phương pháp: [Time series cross-validation](https://otexts.com/fpp3/toolbox.html#time-series-cross-validation), [scikit-learn model evaluation](https://scikit-learn.org/stable/modules/cross_validation.html).
'''),code('''import importlib.util,subprocess,sys
if importlib.util.find_spec('pyspark') is None:subprocess.check_call([sys.executable,'-m','pip','install','pyspark==4.0.4'])
for package in ['pandas','matplotlib','IPython']:
    if importlib.util.find_spec(package) is None:subprocess.check_call([sys.executable,'-m','pip','install',package])
print('Python',sys.version)
'''),code('CONFIG = '+pprint.pformat(config,sort_dicts=False)+'\nPINS = '+pprint.pformat(pins,sort_dicts=False,width=110)+'\nPROTOCOL = '+pprint.pformat(protocol,sort_dicts=False,width=110)+'\n')]
for name in ['time_data_audit.py','temporal_protocol.py','temporal_protocol_results.py']:
    body=(B/name).read_text(encoding='utf-8');ast.parse(body);assert "'''" not in body
    cells.extend([md('## Mã nguồn '+name),code('from pathlib import Path\nWORKER_DIR=Path(CONFIG["output_root"])/"renewal03_workers"\nWORKER_DIR.mkdir(parents=True,exist_ok=True)\n'+"worker_source=r'''"+body+"'''\n"+f'(WORKER_DIR/{name!r}).write_text(worker_source,encoding="utf-8")\n')])
cells.append(code('''import json,os,sys,subprocess,hashlib,importlib
pointer=WORKER_DIR/'latest_result.json';pointer.unlink(missing_ok=True)
CONFIG['result_pointer_path']=str(pointer)
for name,value in [('config.json',CONFIG),('pins.json',PINS),('protocol.json',PROTOCOL)]:
    (WORKER_DIR/name).write_text(json.dumps(value,indent=2),encoding='utf-8')
for name in ['time_data_audit.py','temporal_protocol.py','temporal_protocol_results.py']:
    print(name,hashlib.sha256((WORKER_DIR/name).read_bytes()).hexdigest())
env=os.environ.copy();env['PYSPARK_PYTHON']=sys.executable;env['PYSPARK_DRIVER_PYTHON']=sys.executable
process=subprocess.Popen([sys.executable,'-u',str(WORKER_DIR/'temporal_protocol.py'),str(WORKER_DIR/'config.json'),str(WORKER_DIR/'pins.json'),str(WORKER_DIR/'protocol.json')],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,env=env)
for line in process.stdout:print(line,end='')
rc=process.wait()
if not pointer.is_file():raise RuntimeError('NB03 chưa ghi kết quả; xem log, không dùng lượt cũ.')
RESULT=json.loads(pointer.read_text(encoding='utf-8'))
if str(WORKER_DIR) not in sys.path:sys.path.insert(0,str(WORKER_DIR))
import temporal_protocol_results
importlib.reload(temporal_protocol_results)
temporal_protocol_results.show(RESULT['evidence_directory'])
from IPython.display import display,FileLink
display(FileLink(RESULT['evidence_zip']))
if rc:raise RuntimeError('NB03 BLOCKED kỹ thuật: gửi ZIP/log; không đổi pin để ép PASS.')
print('Gửi ZIP NB03 để đối chiếu cấu hình và độ phủ. Giữ Silver NB01; chưa tạo cửa sổ khi time gate chưa được chấp thuận.')
'''))
for i,c in enumerate(cells):
    c['id']=f'renewal03-{i:02d}'
    if c['cell_type']=='code':ast.parse(''.join(c['source']))
nb={'nbformat':4,'nbformat_minor':5,'metadata':{'kernelspec':{'display_name':'Python 3','language':'python','name':'python3'}},'cells':cells}
p=B/'03_chronological_train_validation_test.ipynb';p.write_text(json.dumps(nb,ensure_ascii=False,indent=1)+'\n',encoding='utf-8');assert p.stat().st_size<1000000
print(p,p.stat().st_size,hashlib.sha256(p.read_bytes()).hexdigest())
