"""Generate a readable Kaggle notebook; all worker Python is visible, not base64."""
from pathlib import Path
import ast, hashlib, json, pprint

HERE=Path(__file__).resolve().parent
protocol=json.loads((HERE/'protocol.json').read_text(encoding='utf-8'))

config={'input_root':'/kaggle/input','source_path':'','download_official_if_missing':True,'output_root':'/kaggle/working',
        'sevenzip_path':'','spark_master':'local[4]','driver_memory':'6g','shuffle_partitions':96,'output_partitions':96,'minimum_free_gib':6}
def md(text):return {'cell_type':'markdown','metadata':{},'source':text.splitlines(True)}
def code(text):return {'cell_type':'code','metadata':{},'execution_count':None,'outputs':[],'source':text.splitlines(True)}
cells=[md('''# 01 — Dựng lại dữ liệu London chính thức cho nghiên cứu mới

**CPU, không cần GPU.** Đây là lượt dựng dữ liệu thật cho nhánh huấn luyện mới, không dùng cache hoặc checkpoint cũ.

## Input cần gắn
Ưu tiên gắn dataset/Notebook Output chứa **LCL-FullData.zip** của lượt02E, hoặc CSV đã giải nén **CC_LCL-FullData.csv**. EVIDENCE ZIP không chứa dữ liệu gốc. Notebook kiểm archive SHA256 hoặc CSV size+CRC và ghi thêm SHA256 của CSV. Nếu tìm thấy nhiều bản, điền `source_path` rõ ràng. Nếu không gắn dữ liệu, mặc định notebook tải archive từ URL London Datastore đã biết và chỉ chấp nhận đúng SHA256 đã đo; tải mới bị thay phiên bản hoặc lỗi mạng sẽ báo BLOCKED.

Bật Internet để cài PySpark, lấy bộ giải nén7-Zip đã khóa hash hoặc tải nguồn khi thiếu Input. Muốn chỉ dùng Input, đặt `download_official_if_missing=False`. Dữ liệu lớn được xử lý bằng Spark; không đưa toàn bộ CSV vào pandas/RAM.

## Sản phẩm và giới hạn
- **Bản có kết quả trực quan:** sau worker, notebook hiển thị nguồn, bảng bảo toàn dòng, chất lượng, toàn bộ các tháng, mẫu bản ghi và5biểu đồ. Bảng đầy đủ ở CSV; hình PNG cũng có trong EVIDENCE. Không in toàn bộ hàng triệu bản ghi ra màn hình.
- `time_gate.json` luôn yêu cầu xét ngữ nghĩa nguồn trước khi tạo cửa sổ hoặc huấn luyện.
- `..._EVIDENCE.zip`: gửi lại để đối chiếu ledger và độ phủ.
- `row_quality_by_meter.csv`, `key_quality_by_meter.csv`, `source_coordinate_coverage_by_meter.csv`: kiểm các công tơ bị ảnh hưởng khác nhau. Công tơ không còn khóa hợp lệ vẫn có trong bảng chất lượng.
- `..._DATA/silver`: bảng sạch mới; `quarantine_rows`, `quarantine_keys`: dữ liệu cần kiểm tra; `DATA_MANIFEST.json`: định danh artifact.
- CSV gốc có thể cần giải nén tạm khoảng8,54GB. Dung lượng thực tế được kiểm trước tác vụ; thiếu đĩa phải dùng CSV đã giải nén trong Input hoặc thêm tài nguyên, không bỏ kiểm tra.
- Timestamp giữ tọa độ nguồn bằng TIMESTAMP_NTZ; không tự kết luận UTC/BST. Bản ghi xung đột được giữ riêng, không lấy trung bình tùy tiện. Bản trùng bằng giá trị có lưu multiplicity và cần xem xét ngữ nghĩa trước tạo cửa sổ.
- Không huấn luyện, không lựa chọn mô hình, không tạo một TEST độc lập mới. Các giai đoạn London đã từng được khai thác.
- **Sau PASS, tạo dataset từ thư mục DATA thực tế. ZIP evidence không thay thế Silver.**
'''), code('''import importlib.util, subprocess, sys
if importlib.util.find_spec('pyspark') is None:
    subprocess.check_call([sys.executable, '-m', 'pip', 'install', 'pyspark==4.0.4'])
for package in ['pandas','matplotlib','IPython']:
    if importlib.util.find_spec(package) is None:
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', package])
import pyspark
print('Python:', sys.version, '\\nPySpark:', pyspark.__version__)
'''),code('CONFIG = '+pprint.pformat(config,sort_dicts=False,width=100)+'\nPROTOCOL = '+pprint.pformat(protocol,sort_dicts=False,width=100)+'\n')]
for name in ['zip_stream.py','notebook_results.py','source_rebuild.py']:
    body=(HERE/name).read_text(encoding='utf-8')
    ast.parse(body)
    cells.append(md('### Mã nguồn '+name+'\nMã Python hiển thị trực tiếp; cell sau ghi đúng mã này vào worker.'))
    require_delimiter="'''"
    assert require_delimiter not in body
    cells.append(code('from pathlib import Path\nWORKER_DIR = Path(CONFIG["output_root"]) / "renewal01_workers"\nWORKER_DIR.mkdir(parents=True, exist_ok=True)\n'+f"worker_source = r'''{body}'''\n"+f'(WORKER_DIR / {name!r}).write_text(worker_source, encoding="utf-8")\n'))
cells.append(code('''import json, os, subprocess, sys, hashlib
for filename in ['source_rebuild.py', 'zip_stream.py','notebook_results.py']:
    print(filename, hashlib.sha256((WORKER_DIR / filename).read_bytes()).hexdigest())
pointer = WORKER_DIR/'latest_result.json'
pointer.unlink(missing_ok=True)
CONFIG['result_pointer_path'] = str(pointer)
(WORKER_DIR/'config.json').write_text(json.dumps(CONFIG, indent=2), encoding='utf-8')
(WORKER_DIR/'protocol.json').write_text(json.dumps(PROTOCOL, indent=2), encoding='utf-8')
env = os.environ.copy()
env['PYSPARK_PYTHON'] = sys.executable
env['PYSPARK_DRIVER_PYTHON'] = sys.executable
process = subprocess.Popen([sys.executable, '-u', str(WORKER_DIR/'source_rebuild.py'), str(WORKER_DIR/'config.json'), str(WORKER_DIR/'protocol.json')], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env)
for line in process.stdout:
    print(line, end='')
returncode = process.wait()
if pointer.exists():
    RESULT = json.loads(pointer.read_text(encoding='utf-8'))
    if str(WORKER_DIR) not in sys.path:
        sys.path.insert(0, str(WORKER_DIR))
    import importlib
    import notebook_results
    importlib.reload(notebook_results)
    notebook_results.show_outputs(RESULT['evidence_directory'])
    from IPython.display import display, FileLink
    print('ZIP gửi đối chiếu:');display(FileLink(RESULT['evidence_zip']))
    print('Giữ dữ liệu thật:', RESULT['data_directory'])
else:
    raise RuntimeError('Worker kết thúc trước khi ghi con trỏ kết quả; xem log phía trên. Không dùng kết quả từ lượt cũ.')
if returncode:
    raise RuntimeError('R01 BLOCKED: gửi ZIP EVIDENCE và log. Không sửa pin hoặc coi dữ liệu chưa hoàn tất là PASS.')
'''))
notebook={'nbformat':4,'nbformat_minor':5,'metadata':{'kernelspec':{'display_name':'Python 3','language':'python','name':'python3'},'language_info':{'name':'python'}},'cells':cells}
for i,c in enumerate(cells):
    c['id']=f'renewal01-{i:02d}'
    if c['cell_type']=='code':ast.parse(''.join(c['source']))
out=HERE/'01_official_london_source_rebuild_cpu.ipynb'
out.write_text(json.dumps(notebook,ensure_ascii=False,indent=1)+'\n',encoding='utf-8')
assert out.stat().st_size<1000000
print(out, out.stat().st_size, hashlib.sha256(out.read_bytes()).hexdigest())
