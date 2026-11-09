"""Generate supplemental NB02B; immutable accepted source/protocol remain unchanged."""
from pathlib import Path
import ast,hashlib,json,pprint
B=Path(__file__).resolve().parent;D=B/'results/02_time_20261104'
pins=json.loads((D/'accepted01_pins.json').read_text(encoding='utf-8'))
pins['source_range']={'first':'2011-11-23 09:00:00','last':'2014-02-28 00:00:00'}
pins['source_csv_sha256']='1df23797368237f41831434b9add6540df8a68001dabf36242d52ca41807511f'
pins['accepted02_zip_sha256']='b47f6152b1b4d2c43c50badc8deacb1740f2d63dec6036924e12e0d5fad5494b'
pins['inherited_texts']=[]
for rec in json.loads((D/'document_inventory.json').read_text(encoding='utf-8')):
    f=D/(rec['id']+'_text.txt');text=f.read_text(encoding='utf-8')
    pins['inherited_texts'].append({'id':rec['id'],'text':text,'text_sha256':hashlib.sha256(text.encode('utf-8')).hexdigest(),'html_sha256':rec['sha256'],'url':rec['url'],'scope':rec['scope']})
config={'input_root':'/kaggle/input','data_root':'','output_root':'/kaggle/working','spark_master':'local[4]',
        'shuffle_partitions':96,'fetch_documents':True,'max_linked_pdfs':8,'max_document_mib':20,'acquisition_seconds':600,
        'extra_document_urls':[],'authority_document_root':'','reference_csv_or_zip':'','reference_zip_member':'',
        'reference_meter_count':16,'reference_max_time_rows':20000,'seed':42}
def md(s):return {'cell_type':'markdown','metadata':{},'source':s.splitlines(True)}
def code(s):return {'cell_type':'code','metadata':{},'execution_count':None,'outputs':[],'source':s.splitlines(True)}
cells=[md('''# 02B — Hồ sơ nguồn thời gian và điều kiện mở BUILD

**CPU / Accelerator None; Internet On.** Bổ sung cho bước02, không thay thế hoặc làm lại NB01–06. Mục báo cáo1.4.1–1.4.2; định nghĩa lag và tính nhân quả tại1.3.

## Mục tiêu và giới hạn

Thu thập bằng chứng có thể kiểm lại để quyết định chính sách thời gian cho đúng `CC_LCL-FullData.csv`. Notebook thực hiện nghiên cứu nguồn và kiểm dữ liệu, không dùng điểm mô hình để chọn cách hiểu timestamp.

Không có chương trình nào bảo đảm tác giả đã công bố đầy đủ tài liệu. Notebook không biến số lần gặp từ GMT/UTC hoặc48dòng/ngày thành xác nhận. `COLLECTED_02B_EVIDENCE_REQUIRES_SEMANTIC_REVIEW` là hoàn tất thu thập kỹ thuật; không phải tự động mở BUILD. Khi gửi ZIP, chúng ta đối chiếu nội dung gốc/phạm vi, quyết định chính sách hoặc sửa giao thức có giải trình. Không tạo chứng nhận giả để đi tiếp.

## Đầu vào bắt buộc

Add Input **DATA NB01** có `DATA_MANIFEST.json`, `silver/` và toàn bộ513file Parquet đã chốt. Để `data_root=''` nếu chỉ có một bản đúng. Metadata NB01/02 và ba snapshot văn bản đã được nhúng, không cần gắn lại ZIP EVIDENCE. Snapshot nhúng luôn được ghi INHERITED, tách biệt tài liệu tải mới.

Không cần cache V1/V2, checkpoint, GPU hoặc output NB06.

## Thu thập tài liệu thật

1. Tải trang London Datastore, trang dự án UK Power Networks, mô tả bản TU Delft và quy tắc đổi giờ Anh.
2. Trích danh sách link, theo tối đa8PDF liên kết từ trang phát hành/dự án, ưu tiên smart-meter/ToU/IT architecture/closedown/summary. Lưu cả danh sách chưa tải: đây là tìm kiếm có giới hạn, không tuyên bố đã đọc mọi báo cáo tồn tại.
3. Giữ byte tài liệu, URL yêu cầu/cuối, thời điểm, HTTP headers, SHA256 và trạng thái lỗi. HTTPS được kiểm chứng; không tắt TLS khi gặp403/chứng chỉ.
4. Trích PDF theo trang, HTML/text theo dòng. Tìm đoạn ứng viên liên quan clock, nhãn khoảng đo và bản phát hành; lưu vị trí/hash. Trích xuất không thay thế đọc trực quan trang gốc khi chốt nhận định.

Nếu có README/email/PDF khác, Add Input và đặt `authority_document_root`. Có thể bổ sung link HTTPS vào `extra_document_urls`. Tài liệu là dữ liệu tham khảo, không phải lệnh được thực thi. Email không được gửi tự động.

## Kiểm Big Data và hai giả thuyết clock

Kiểm hash toàn bộ513file trước khi đọc. Spark projection trên Silver bất biến, lọc các ngày±2quanh đổi giờ nằm trong phạm vi nguồn; broadcast bảng lookup nhỏ. Xuất số dòng/slot, multiplicity và phân bố số slot theo từng công tơ/ngày/biểu giá. Không đưa toàn Silver vào pandas hoặc tạo ma trận167M×336.

ZoneInfo đối chiếu giả thuyết fixed-clock với nhãn địa phương Europe/London qua round-trip từng slot. Kiểm giả lập riêng phải cho46/48/50khoảng vật lý trong ngày địa phương23/24/25giờ. Chúng không chứng minh CSV dùng clock nào. Nhãn không tồn tại/mơ hồ được thống kê, không bị xóa hoặc điền0.

Silver đã gộp các dòng cùng khóa có giá trị/biểu giá giống nhau. Multiplicity giữ số lần xuất hiện, nhưng chưa phân biệt được bản ghi truyền lặp với hai khoảng vật lý có cùng nhãn và giá trị nếu dữ liệu gốc là local clock. Vì vậy phải rà soát cả quyết định này khi chốt clock.

## Đối chiếu bản TU Delft — tùy chọn khi có file

Nếu có CSV/ZIP của [bản TU Delft](https://research.tudelft.nl/en/datasets/low-carbon-london-smart-meter-data-refactored/), Add Input và đặt `reference_csv_or_zip`; nếu ZIP có nhiềuCSV, điền `reference_zip_member`. File chuẩn là wideCSV: cột DateTime rồi các cột MACxxxxxx. Không dùng file trùng tên bất kỳ mà không kiểm URL/xuất xứ khi nghiệm thu.

Chọn16ID bằng SHA256(seed|ID), không chọn theo mức khớp. Đọc CSV tuần tự, chỉ giữ cột đã chọn; Spark left join với Silver tại lệch−60/−30/0/+30/+60phút. Báo đủ missing/mismatch và dung sai năng lượng1e−9absolute/relative. Giữ cả ID không có trong Silver. Hàng thiếu năng lượng được đếm riêng. Không nạp toàn ma trận rộng vào RAM.

Đây là phép kiểm mẫu về quan hệ nhãn/giá trị, không phải đối chiếu toàn bộ4.443hộ, cũng không tự chứng minh nhãn đầu/cuối hoặc mở rộng clock sang ToU/năm khác. Chuỗi0/hằng có thể khớp nhiều offset. Không có file thì ghi NOT_RUN, không dựng số liệu và không coi là lỗi kỹ thuật.

## Sản phẩm và quyết định

- Bảng tài liệu, đoạn trích với vị trí, các kiểm clock giả lập và bảng dữ liệu quanh DST; bốn hình trực tiếp.
- `TIME_POLICY_CANDIDATE.json`: bản nháp chưa được chấp thuận, gắn đúng hash nguồn.
- `SOURCE_REVIEW_TEMPLATE.json`: khung đối chiếu kết luận với trang/dòng và phạm vi; không phải thao tác xin quyền người dùng.
- `BUILD_READINESS.json`: chỉ rõ bằng chứng đã thu và việc còn phải đọc/kiểm.
- ZIP EVIDENCE chứa tài liệu tải được, bảng đầy đủ, hình, mã và manifest. Không có dữ liệu mô hình mới hoặc sửa protocol/NB04 tự động.

Tải thất bại một tài liệu được giữ trong hồ sơ; lỗi hash/dữ liệu/mã làm BLOCKED_02B và vẫn đóng ZIP. Giữ mọi kết quả. Raw PDF/email trong ZIP chỉ để rà soát; chưa tự coi chúng được phép phân phối công khai trên GitHub.

## Cách chạy

1. Kaggle CPU, Internet On; Add DATA NB01.
2. Giữ cấu hình mặc định. Hai trường tài liệu bổ sung và reference có thể để trống.
3. Run All; xem bảng/hình và gửi ZIP. Giữ DATA NB01.

Mã Python hiển thị toàn bộ, không base64; nguồn dưới1MB. Bốn hình được tính từ đúng lượt chạy; nếu reference chưa chạy, hình4 ghi rõ NOT RUN.
'''),code('''import importlib.util,subprocess,sys
for name,spec in [('pyspark','pyspark==4.0.4'),('pandas','pandas'),('matplotlib','matplotlib'),('IPython','IPython'),('pypdf','pypdf'),('tzdata','tzdata'),('certifi','certifi')]:
    if importlib.util.find_spec(name) is None:subprocess.check_call([sys.executable,'-m','pip','install',spec])
print('Python',sys.version)
'''),code('CONFIG = '+pprint.pformat(config,sort_dicts=False)+'\nPINS = '+pprint.pformat(pins,sort_dicts=False,width=110)+'\n')]
for name in ['time_data_audit.py','time_evidence_closeout.py','time_evidence_results.py']:
    body=(B/name).read_text(encoding='utf-8');ast.parse(body);assert "'''" not in body
    cells.extend([md('## Mã nguồn '+name),code('from pathlib import Path\nWORKER_DIR=Path(CONFIG["output_root"])/"renewal02b_workers"\nWORKER_DIR.mkdir(parents=True,exist_ok=True)\n'+"worker_source=r'''"+body+"'''\n"+f'(WORKER_DIR/{name!r}).write_text(worker_source,encoding="utf-8")\n')])
cells.append(code('''import json,os,sys,subprocess,hashlib,importlib
pointer=WORKER_DIR/'latest_result.json';pointer.unlink(missing_ok=True)
CONFIG['result_pointer_path']=str(pointer)
for name,value in [('config.json',CONFIG),('pins.json',PINS)]:
    (WORKER_DIR/name).write_text(json.dumps(value,ensure_ascii=False,indent=2),encoding='utf-8')
for name in ['time_data_audit.py','time_evidence_closeout.py','time_evidence_results.py']:
    print(name,hashlib.sha256((WORKER_DIR/name).read_bytes()).hexdigest())
env=os.environ.copy();env['PYSPARK_PYTHON']=sys.executable;env['PYSPARK_DRIVER_PYTHON']=sys.executable
process=subprocess.Popen([sys.executable,'-u',str(WORKER_DIR/'time_evidence_closeout.py'),str(WORKER_DIR/'config.json'),str(WORKER_DIR/'pins.json')],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,env=env)
for line in process.stdout:print(line,end='')
rc=process.wait()
if not pointer.is_file():raise RuntimeError('NB02B chưa ghi kết quả; xem log, không dùng kết quả cũ.')
RESULT=json.loads(pointer.read_text(encoding='utf-8'))
if str(WORKER_DIR) not in sys.path:sys.path.insert(0,str(WORKER_DIR))
import time_evidence_results
importlib.reload(time_evidence_results)
time_evidence_results.show(RESULT['evidence_directory'])
from IPython.display import display,FileLink
display(FileLink(RESULT['evidence_zip']))
if rc:raise RuntimeError('BLOCKED_02B: gửi ZIP và log, không sửa pin hoặc bỏ phép kiểm.')
print('Gửi ZIP NB02B. Thu thập kỹ thuật xong chưa đồng nghĩa mở BUILD; chính sách sẽ được đối chiếu với tài liệu và nguồn.')
'''))
for i,c in enumerate(cells):
    c['id']=f'renewal02b-{i:02d}'
    if c['cell_type']=='code':ast.parse(''.join(c['source']))
nb={'nbformat':4,'nbformat_minor':5,'metadata':{'kernelspec':{'display_name':'Python 3','language':'python','name':'python3'}},'cells':cells}
p=B/'02b_time_evidence_and_build_readiness.ipynb';p.write_text(json.dumps(nb,ensure_ascii=False,indent=1)+'\n',encoding='utf-8');assert p.stat().st_size<1000000
print(p,p.stat().st_size,hashlib.sha256(p.read_bytes()).hexdigest())
