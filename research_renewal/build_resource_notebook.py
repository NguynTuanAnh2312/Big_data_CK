"""Generate NB05 with honest real-source versus synthetic-kernel scope."""
from pathlib import Path
import ast,json,hashlib,pprint,csv
B=Path(__file__).resolve().parent;D=B/'results/04_readiness_20261104'
pins=json.loads((D/'input_pins.json').read_text(encoding='utf-8'))
rows=list(csv.DictReader((D/'coordinate_readiness_by_split.csv').open(encoding='utf-8-sig')))
winter=next(x for x in rows if x['fold']=='winter' and x['role']=='TRAIN')
pins.update(accepted04_zip_sha256='c1d125a78e3d743f0c2ad30528393c0815f55cedd768cf27376e791effe2779d',winter_train_interval={'start':winter['start'],'end':winter['end']},winter_train_source_rows=int(winter['source_rows']),winter_train_coordinate_candidates=int(winter['eligible336']))
config={'input_root':'/kaggle/input','data_root':'','output_root':'/kaggle/working','spark_master':'local[4]','shuffle_partitions':96,
 'io_repeats':5,'device':'auto','cpu_threads':4,'seed':42,'neural_kernels':['LSTM48_reference','MLP_shared_reference'],
 'lstm_hidden':64,'batch_sizes':[256,512,1024],'warmup_steps':3,'compute_repeats':5,'steps_per_repeat':10,
 'tree_rows':[20000,100000],'tree_features':[66,354],'tree_rounds':50,'planning_rows':[200000,500000,1000000,2000000,5000000,10000000,20000000]}
def md(s):return {'cell_type':'markdown','metadata':{},'source':s.splitlines(True)}
def code(s):return {'cell_type':'code','metadata':{},'execution_count':None,'outputs':[],'source':s.splitlines(True)}
cells=[md('''# 05 — Pilot tài nguyên và kế hoạch ngân sách thực nghiệm

**Khuyến nghị bật GPU T4** để đo kernel neural trên phần cứng dự kiến dùng huấn luyện. Spark và LightGBM vẫn chạy CPU. `device='auto'` dùng một GPU cuda:0nếu có, nếu không thì đo CPU và ghi đúng thiết bị. CPU run không phải phép đo T4; không gộp nhiều GPU/tài khoản.

## Tình trạng đầu vào và phạm vi khoa học

NB04 đã kiểm đủ513file nguồn và đo ứng viên theo tọa độ. Nó chưa tạo dữ liệu mô hình, time policy chưa được chấp thuận. Vì vậy NB05 hiện thực **resource calibration**, không huấn luyện London hoặc khóa ngân sách fit cuối cùng.

Hai loại bằng chứng được ghi rõ:
1. **Dữ liệu thật:** đọc chiếu ID/timestamp của TRAIN mùa đông `[2011-11-01,2013-01-01)`, kiểm số dòng đã nghiệm thu. Không tạo cửa sổ, không fit scaler, không tính lỗi trên validation/test.
2. **Workload giả lập:** đo kernel neural/LightGBM với kích thước công bố. Cập nhật trọng số trên tensor giả lập chỉ là phép đo tính toán, không phải mô hình nghiên cứu được huấn luyện trên London. Không có MAE/RMSE nghiên cứu, checkpoint ứng viên hay so sánh độ chính xác.

Không được dùng số liệu kernel giả lập như thời gian fit đầy đủ London. Notebook xuất kịch bản số học có nhãn và ngân sách **chưa khóa**, thay vì bịa chi phí còn chưa đo.

## Input

Add Input **DATA thật của NB01**: thư mục chứa DATA_MANIFEST.json, silver và hai thư mục quarantine. Hash513file và metadata nghiệm thu NB01–04đã nhúng; không cần gắn thêm các ZIP EVIDENCE hoặc `_SCRATCH` của NB04.

Bật Internet nếu cần cài thư viện thiếu. Để `data_root=''` tự tìm; có nhiều bản sao thì điền đường dẫn DATA chính xác. Không cần gắn cache/checkpoint cũ.

## Thiết kế phép đo

|Nhánh|Phép đo|Phạm vi|
|---|---|---|
|Hardware|CPU, RAM, disk, GPU, thư viện|Cấu hình thực tế của lượt chạy|
|Spark TRAIN IO|5lượt count/ID-length/min/max timestamp|Projected scan thực; hash preflight làm ấm cache; không phải cold IO/ETL|
|LSTM reference|48bước,1input,H64,6aux,head32,float32,Adam,L1|Tensor giả lập; chỉ hiệu chuẩn kernel|
|MLP reference|678input=336history+336mask+scale+5calendar;head128/64|Hình dạng shared MLP A–D; tensor ngẫu nhiên không mô phỏng phân phối London|
|Neural batches|256/512/1024;3warm-up;5lượt×10optimizer steps|Đồng bộ CUDA trước/sau timer; không tính sinh tensor vào step timer|
|LightGBM|20k/100k hàng×66/354features;50rounds,L1,31leaves|Synthetic Gaussian inputs/lognormal labels; thời gian dataset+fit, không early stopping|
|Storage|N×L×4byte cho float32|Số học dung lượng mảng; không phải RAM peak hoặc Parquet size|

Tất cả trial lỗi/OOM được giữ. Summary không chọn những lượt may mắn bên trong điều kiện lỗi để công bố như điều kiện đã hoàn tất. Neural dùng lại một batch trong RAM/VRAM, vì vậy không bao gồm chi phí loader thực tế. Thay đổi kiến trúc, precision hoặc loader sau này cần đo lại phần liên quan.

## Tính kịch bản tài nguyên

`dense_history_bytes = N × lookback × 4`.

`synthetic_compute_component_seconds_per_epoch = ceil(N/batch) × median_measured_seconds_per_step`.

Công thức thứ hai chỉ là kịch bản thành phần tính toán từ kernel giả lập, không có real loader, validation, checkpoint và thời gian hội tụ. Không cộng thành thời gian hoàn tất dự án hoặc tuyên bố GPU-hours thực nghiệm khi chưa đo. Những cỡ N vượt số ứng viên TRAIN mùa đông được đánh dấu, không tự lấy mẫu từ tương lai.

## Bộ nhớ và tính công bằng

RSS được lấy mẫu100mscho Python và tiến trình con; có thể bỏ lỡ peak và đếm lặp shared pages. Nhánh tree bắt đầu đo sau khi sinh mảng nên không nắm đủ peak tạm khi sinh dữ liệu. CUDA allocated/reserved là bộ đếm PyTorch, không phải toàn bộ bộ nhớ GPU. Không lấy tỷ số kernel khác nhau làm bằng chứng mô hình nào tốt hơn.

Ngân sách tìm kiếm cuối phải chốt sau: chính sách thời gian, cửa sổ/khóa thật đã nghiệm thu, pilot data loader và mô hình thật trên TRAIN. Scaler được fit trên mẫu TRAIN thực sự chọn; tuyệt đối không fit trên toàn nguồn hoặc validation/test. Chưa ấn định10Mdo lịch sử cũ.

## Output và bước tiếp theo

Notebook hiển thị hardware, trial thô, mean/sampleSD/median, bốn hình và các kịch bản. ZIP EVIDENCE lưu bảng, query plan, config/mã/hash và BUDGET_PROPOSAL.json. Không có DATA hoặc model nghiên cứu mới.

Trạng thái bình thường: `COLLECTED_05_RESOURCE_PROFILE_TIME_AND_REAL_DATA_PILOT_PENDING`. Nếu có trial lỗi, `COLLECTED_05_PARTIAL_RESOURCE_PROFILE` giữ chi tiết lỗi; không coi là hoàn tất mọi nhánh. BLOCKED_05 là lỗi không hoàn tất quá trình kỹ thuật.

Gửi ZIP để đối chiếu tài nguyên. Việc khép time policy và BUILD NB04 thật vẫn là điều kiện trước pilot huấn luyện London và khóa ngân sách. Không đánh dấu pilot gate hoàn tất chỉ từ kernel giả lập. Giữ Silver NB01 và tải notebook có output để lưu bằng chứng Git.
'''),code('''import importlib.util,subprocess,sys
for name,spec in [('pyspark','pyspark==4.0.4'),('pandas','pandas'),('matplotlib','matplotlib'),('IPython','IPython'),('psutil','psutil'),('lightgbm','lightgbm')]:
    if importlib.util.find_spec(name) is None:subprocess.check_call([sys.executable,'-m','pip','install',spec])
if importlib.util.find_spec('torch') is None:raise RuntimeError('Cần môi trường PyTorch phù hợp CPU/T4. Không tự cài wheel CUDA khác cấu hình Kaggle.')
print('Python:',sys.version)
'''),code('CONFIG = '+pprint.pformat(config,sort_dicts=False)+'\nPINS = '+pprint.pformat(pins,sort_dicts=False,width=110)+'\n')]
for name in ['time_data_audit.py','resource_pilot.py','resource_pilot_results.py']:
    body=(B/name).read_text(encoding='utf-8');ast.parse(body);assert "'''" not in body
    cells.extend([md('## Mã nguồn '+name),code('from pathlib import Path\nWORKER_DIR=Path(CONFIG["output_root"])/"renewal05_workers"\nWORKER_DIR.mkdir(parents=True,exist_ok=True)\n'+"worker_source=r'''"+body+"'''\n"+f'(WORKER_DIR/{name!r}).write_text(worker_source,encoding="utf-8")\n')])
cells.append(code('''import json,os,sys,subprocess,hashlib,importlib
pointer=WORKER_DIR/'latest_result.json';pointer.unlink(missing_ok=True)
CONFIG['result_pointer_path']=str(pointer)
for name,value in [('config.json',CONFIG),('pins.json',PINS)]:
    (WORKER_DIR/name).write_text(json.dumps(value,indent=2),encoding='utf-8')
for name in ['time_data_audit.py','resource_pilot.py','resource_pilot_results.py']:
    print(name,hashlib.sha256((WORKER_DIR/name).read_bytes()).hexdigest())
env=os.environ.copy();env['PYSPARK_PYTHON']=sys.executable;env['PYSPARK_DRIVER_PYTHON']=sys.executable
process=subprocess.Popen([sys.executable,'-u',str(WORKER_DIR/'resource_pilot.py'),str(WORKER_DIR/'config.json'),str(WORKER_DIR/'pins.json')],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,env=env)
for line in process.stdout:print(line,end='')
rc=process.wait()
if not pointer.is_file():raise RuntimeError('NB05 chưa ghi kết quả; xem log. Không dùng output cũ.')
RESULT=json.loads(pointer.read_text(encoding='utf-8'))
if str(WORKER_DIR) not in sys.path:sys.path.insert(0,str(WORKER_DIR))
import resource_pilot_results
importlib.reload(resource_pilot_results)
resource_pilot_results.show(RESULT['evidence_directory'])
from IPython.display import display,FileLink
display(FileLink(RESULT['evidence_zip']))
if rc:raise RuntimeError('NB05 BLOCKED: gửi ZIP/log; không ép PASS hoặc gọi phép đo giả lập là kết quả London.')
print('Gửi ZIP NB05. Đây là resource profile; còn time policy và pilot dữ liệu/mô hình thật trước khi khóa budget.')
'''))
for i,c in enumerate(cells):
    c['id']=f'renewal05-{i:02d}'
    if c['cell_type']=='code':ast.parse(''.join(c['source']))
nb={'nbformat':4,'nbformat_minor':5,'metadata':{'kernelspec':{'display_name':'Python 3','language':'python','name':'python3'}},'cells':cells}
p=B/'05_resource_pilot_and_budget_lock.ipynb';p.write_text(json.dumps(nb,ensure_ascii=False,indent=1)+'\n',encoding='utf-8');assert p.stat().st_size<1000000
print(p,p.stat().st_size,hashlib.sha256(p.read_bytes()).hexdigest())
