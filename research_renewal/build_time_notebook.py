"""Build NB02 with accepted NB01 metadata, explicit Python and visible outputs."""
from pathlib import Path
import ast,hashlib,json,pprint
B=Path(__file__).resolve().parent
D=B/'results/01_source_20261104'
sha=lambda p:hashlib.sha256(p.read_bytes()).hexdigest()
ledger=json.loads((D/'row_ledger.json').read_text())
pins={'accepted01_zip_sha256':'43c8665ef74d86f19ff5c07fa94130157f8d171344cdd6311a29c68d0ca1cd3f',
 'data_files_manifest_sha256':sha(D/'data_files.json'),'source_manifest_sha256':sha(D/'source_manifest.json'),
 'data_files':json.loads((D/'data_files.json').read_text()),
 'expected':{'rows':ledger['silver_rows'],'meters':ledger['meters'],'zero_rows':ledger['zero_rows'],
 'collapsed_duplicate_rows':ledger['collapsed_duplicate_rows'],'candidate_source_rows':ledger['key_groups']['accepted']['rows'],'missing_coordinate_slots':456658},
 'inherited_facts':{'raw_rows':ledger['raw_rows'],'raw_ids':5566,'invalid_energy_rows':5560,'conflict_rows':0,
 'note':'Accepted01 evidence, not a new RAW scan in02'},
 'protocol_sha256':sha(B/'protocol.json')}
config={'input_root':'/kaggle/input','data_root':'','output_root':'/kaggle/working','spark_master':'local[4]',
 'shuffle_partitions':96,'fetch_documents':True,'authority_document_root':''}
def md(s):return {'cell_type':'markdown','metadata':{},'source':s.splitlines(True)}
def code(s):return {'cell_type':'code','metadata':{},'execution_count':None,'outputs':[],'source':s.splitlines(True)}
cells=[md('''# 02 — Kiểm toán thời gian và nghiệm thu dữ liệu London

**CPU / GPU None.** Bước này nối tiếp NB01 và chuẩn bị điều kiện cho chia TRAIN–VALIDATION–TEST ở NB03. Không huấn luyện hoặc tạo cửa sổ.

## Đầu vào — chỉ cần dữ liệu thật của NB01

Add Input dataset/Notebook Output chứa thư mục **RENEWAL_01_20261104T105259_961086Z_DATA**, có `DATA_MANIFEST.json`, `silver/`, `quarantine_rows/`, `quarantine_keys/`. Chỉ ZIP EVIDENCE là chưa đủ. Các hash Parquet và metadata đã nghiệm thu được nhúng vào notebook nên không bắt buộc gắn thêm ZIP EVIDENCE. Nếu chỉ gắn DATA đúng phiên, để `data_root=''` cho tự tìm. Nếu có nhiều bản sao, điền đường dẫn thư mục chứa DATA_MANIFEST.json.

Bật Internet để cài thư viện còn thiếu và thu thập tài liệu công bố. Tài liệu không tải được sẽ được ghi rõ; không được tự xác nhận ngữ nghĩa thời gian. Có thể gắn thêm tài liệu chính thức và đặt `authority_document_root`.

## Những phép kiểm sẽ chạy

1. Kiểm đúng bộ513file Parquet bằng SHA256 và đúng marker của NB01.
2. Đọc lại Silver thật bằng Spark: schema NTZ, giá trị không âm/hữu hạn, số dòng/công tơ/số0 và multiplicity khớp NB01.
3. Sắp theo công tơ–tọa độ thời gian: kiểm khóa duy nhất, khoảng cách dương, số khoảng trống; đối chiếu khoảng min/max độc lập.
4. Thống kê độ phủ mỗi ngày, biểu giá; vị trí và phân bố bản trùng. Xuất40khóa trùng làm mẫu.
5. Phân tích48slot quanh ngày đổi giờ theo giả thuyết Europe/London, có chia biểu giá. **Các ngày này là giả thuyết đối chiếu, chưa phải múi giờ đã xác nhận của CSV.**
6. Thu thập trang nguồn, mô tả bản liên quan và quy tắc đổi giờ; lưu snapshot/hash cùng phạm vi áp dụng. Keyword chỉ giúp tìm tài liệu, không tự chứng minh claim.
7. Hiển thị bảng, bốn hình và đường dẫn CSV đầy đủ; đóng ZIP EVIDENCE.

## Giới hạn và tiêu chí nghiệm thu

- `COLLECTED_02_DATA_CHECKS_PASS_TIME_REVIEW_REQUIRED`: các phép kiểm kỹ thuật hoàn tất, tài liệu/chính sách thời gian cần review. Đây không phải lỗi Spark, cũng không phải quyền tạo cửa sổ.
- `BLOCKED_02_TECHNICAL_CHECK`: thiếu input, sai hash/schema hoặc sai đối soát; cần gửi ZIP và log để giải quyết.
- Chỉ sau review nguồn áp dụng đúng CSV và chốt clock, đầu/cuối khoảng đo, bản trùng, thời điểm thiếu/lặp cùng lag mới được nghiệm thu data gate.
- Bản TU Delft liên quan chỉ mô tả nhóm Standard năm2013. Không tự mở rộng kết luận cho mọi công tơ/biểu giá/năm.
- Đếm48slot/ngày không đủ chứng minh GMT, UTC hoặc BST; không tự `tz_localize`, sửa giờ hoặc lấp khoảng trống.
- Dữ liệu nguồn là read-only. Số khoảng trống nằm trong min/max mỗi công tơ là độ phủ tọa độ nguồn, chưa phải số cửa sổ dự báo bị mất.
- Các thống kê toàn nguồn phục vụ kiểm toán chất lượng. Không dùng chúng làm scaler hoặc ngưỡng học từ tương lai.

## Output cần giữ

ZIP NB02 gồm bảng, hình, tài liệu, manifest, mã/config/pins và phạm vi kết luận. Không sao chép lại Silver vào ZIP. Giữ DATA của NB01 để chạy NB03 sau khi được nghiệm thu. Nguồn notebook nhẹ này dùng upload Kaggle; tải thêm bản đã thực thi có output để lưu minh chứng Git.
'''),code('''import importlib.util, subprocess, sys
if importlib.util.find_spec('pyspark') is None:
    subprocess.check_call([sys.executable,'-m','pip','install','pyspark==4.0.4'])
for package in ['pandas','matplotlib','IPython']:
    if importlib.util.find_spec(package) is None:
        subprocess.check_call([sys.executable,'-m','pip','install',package])
print('Python:',sys.version)
'''),code('CONFIG = '+pprint.pformat(config,sort_dicts=False)+'\nPINS = '+pprint.pformat(pins,sort_dicts=False,width=110)+'\n')]
for name in ['time_data_audit.py','time_audit_results.py']:
    body=(B/name).read_text(encoding='utf-8');ast.parse(body);assert "'''" not in body
    cells.extend([md('## Mã nguồn '+name),code('from pathlib import Path\nWORKER_DIR=Path(CONFIG["output_root"])/"renewal02_workers"\nWORKER_DIR.mkdir(parents=True,exist_ok=True)\n'+"worker_source = r'''"+body+"'''\n"+f'(WORKER_DIR/{name!r}).write_text(worker_source,encoding="utf-8")\n')])
cells.append(code('''import json,os,subprocess,sys,hashlib,importlib
pointer=WORKER_DIR/'latest_result.json'
pointer.unlink(missing_ok=True)
CONFIG['result_pointer_path']=str(pointer)
for name in ['time_data_audit.py','time_audit_results.py']:
    print(name,hashlib.sha256((WORKER_DIR/name).read_bytes()).hexdigest())
(WORKER_DIR/'config.json').write_text(json.dumps(CONFIG,indent=2),encoding='utf-8')
(WORKER_DIR/'pins.json').write_text(json.dumps(PINS,indent=2),encoding='utf-8')
env=os.environ.copy();env['PYSPARK_PYTHON']=sys.executable;env['PYSPARK_DRIVER_PYTHON']=sys.executable
process=subprocess.Popen([sys.executable,'-u',str(WORKER_DIR/'time_data_audit.py'),str(WORKER_DIR/'config.json'),str(WORKER_DIR/'pins.json')],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,env=env)
for line in process.stdout:print(line,end='')
rc=process.wait()
if not pointer.is_file():raise RuntimeError('Worker chưa ghi kết quả. Xem log; không dùng output lượt cũ.')
RESULT=json.loads(pointer.read_text(encoding='utf-8'))
if str(WORKER_DIR) not in sys.path:sys.path.insert(0,str(WORKER_DIR))
import time_audit_results
importlib.reload(time_audit_results)
time_audit_results.show(RESULT['evidence_directory'])
from IPython.display import display,FileLink
display(FileLink(RESULT['evidence_zip']))
if rc:raise RuntimeError('NB02 BLOCKED kỹ thuật: gửi ZIP và log; không đổi pin để ép PASS.')
print('Gửi ZIP NB02 để chốt review thời gian. Giữ DATA NB01. Chưa tạo cửa sổ hoặc train.')
'''))
for i,c in enumerate(cells):
    c['id']=f'renewal02-{i:02d}'
    if c['cell_type']=='code':ast.parse(''.join(c['source']))
nb={'nbformat':4,'nbformat_minor':5,'metadata':{'kernelspec':{'display_name':'Python 3','language':'python','name':'python3'}},'cells':cells}
p=B/'02_time_semantics_and_data_acceptance.ipynb';p.write_text(json.dumps(nb,ensure_ascii=False,indent=1)+'\n',encoding='utf-8')
assert p.stat().st_size<1000000
print(p,p.stat().st_size,sha(p))
if __name__=='__main__':pass
