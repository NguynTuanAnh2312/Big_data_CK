"""Replace05 calibration notebook with actual pilot; archive prior source once."""
from pathlib import Path
import ast,hashlib,json,pprint
B=Path(__file__).resolve().parent;old=B/'05_resource_pilot_and_budget_lock.ipynb';backup=B/'design_history/05_resource_calibration_accepted_20261104.ipynb'
if not backup.exists():backup.write_bytes(old.read_bytes())
source=(B/'causal_features.py').read_text(encoding='utf-8');tree=ast.parse(source);pieces=[]
for node in tree.body:
    if (isinstance(node,ast.Assign) and isinstance(node.targets[0],ast.Name) and node.targets[0].id=='FEATURE_SPEC') or (isinstance(node,ast.FunctionDef) and node.name=='reference_features'):pieces.append(ast.get_source_segment(source,node))
assert len(pieces)==2
(B/'pilot_feature_reference.py').write_text('"""Reviewed formula reference extracted from causal_features.py; no Spark dependency."""\nfrom datetime import datetime\nimport math\nfrom time_data_audit import check\n\n'+'\n\n'.join(pieces)+'\n',encoding='utf-8')
runtime=(B/'resource_pilot.py').read_text(encoding='utf-8');parts=[]
for node in ast.parse(runtime).body:
    if isinstance(node,(ast.ClassDef,ast.FunctionDef)) and node.name in ['Memory','hardware','make_kernel']:parts.append(ast.get_source_segment(runtime,node))
assert len(parts)==3
(B/'pilot_runtime.py').write_text('"""Runtime measurement and model architectures only; no synthetic data generation."""\nfrom pathlib import Path\nimport platform,sys,threading\nfrom time_data_audit import check\n\n'+'\n\n'.join(parts)+'\n',encoding='utf-8')
pins=json.loads((B/'results/04_features_20261105/PILOT_INPUT_CONTRACT.json').read_text(encoding='utf-8'))
pins['input_contract_source_sha256']=hashlib.sha256((B/'results/04_features_20261105/PILOT_INPUT_CONTRACT.json').read_bytes()).hexdigest()
pins['status']='PINNED_INPUTS_FOR_IMPLEMENTED_REAL_PILOT;FULL_LONDON_RUN_PENDING'
config={'input_root':'/kaggle/input','silver_root':'','feature_root':'','output_root':'/kaggle/working','device':'cuda',
    'sample_sizes':[100000,500000,1000000],'batch_sizes':[256,512],'pilot_epochs':2,'tree_rounds':50,'lstm_hidden':64,
    'cpu_threads':4,'seed':42,'arrow_batch_rows':65536,'history_write_rows':2048,'parity_windows':1024,
    'loader_probe_batches':32,'minimum_free_gib':8}
def md(s):return {'cell_type':'markdown','metadata':{},'source':s.splitlines(True)}
def code(s):return {'cell_type':'code','metadata':{},'execution_count':None,'outputs':[],'source':s.splitlines(True)}
cells=[md('''# 05 — Pilot thực trên TRAIN: loader, scaler, mô hình và ngân sách

**KaggleGPU T4, Internet khi thiếu thư viện.** Bản này thay phần thực thi05calibration đã hoàn tất. Mã calibration và EVIDENCE cũ giữ nguyên trong lịch sử. Không cần chạy lại01–04hoặc06.

## Hai input bắt buộc — gắn cả hai

1. **NB01DATA**: DATA_MANIFEST.json và đầy đủ Silver/quarantine đã chốt.
2. **NB04DATA** của `RENEWAL_04_20261105T030910_710705Z`: common_features, FEATURE_DATA_MANIFEST.json, output_data_files.json, time_policy.json, _PIPELINE_SUCCESS.json. ZIP EVIDENCE đơn lẻ không đủ.

Để silver_root/feature_root rỗng nếu chỉ có một bản đúng. Nếu có nhiều bản sao, chỉ định hai thư mục tương ứng. Notebook nhận diện bằng manifest/hash, không chọn tùy tiện thư mục đầu tiên. Không cần cacheV1/V2 hoặc checkpoint cũ.

## Mục đích và dữ liệu được sử dụng

Đây là pilot tài nguyên và tính đúng của đường dữ liệu, không phải bảng chọn mô hình. Chỉ dùng **winterTRAIN [2011-11-01,2013-01-01)**, có55.924.289khóa common336. Không chấmVALIDATION hoặcTEST, không dùng TRAINloss để chọn phương pháp thắng.

Giữ chính sách source-gridrevision4: clock/DST và đầu-cuối khoảng đo chưa xác minh. Không chuyển timezone hay giả vờ đây là dữ liệu London chưa từng được quan sát.

## Luồng Big Data

1. Kiểm CUDA trước tác vụ IO lớn; kiểm marker và hash toàn bộ513fileNB01 +257fileNB04. Input read-only.
2. Arrow scanner đọc projection và lọc TRAIN. Chọn globaltop1Mtheo priority bijectiveSplitMix64 của meter+timestamp+seed, không dùng độ lớn nhãn. Các prefix100k/500k/1M lồng nhau, lưu hash khóa và seed.
3. Đọc lại featureParquet theo batch để lấy đúng hàng được chọn. Dựng lịch sử từ Silver theo bucket vật lý; giữ cả lịch sử trước đầuTRAIN nếu có. Kiểm vị trí trong công tơ, target và tính liên tục trên toàn bộ cửa sổ chọn.
4. Lưu cache pilot bằng NumPymemory mapping: history336float32; target/featuresfloat64. Chỉ1M×336, không158M×336. Ghi sai số lượng tử hóa float32 thực đo; tính lại18đặc trưng bằng công thức độc lập trên1024cửa sổ chọn xác định, dung saiatol1e-9/rtol1e-8.
5. Fit thử thực sự, đo loader/CPU/RAM/VRAM/epoch, giữ mọi cấu hình và kết quảOOM. Các checkpoint là prototype pilot, không phải model chốt của báo cáo.

Arrow filtering có thể đọc row-group vật lý chứa các thời điểm khác; chỉ hàng TRAIN được đưa ra cho chọn mẫu/fit/scaler. Không có chỉ số hay lựa chọn dựa trên nhãn validation/test.

## Các cấu hình thử được chốt trước khi chạy

|Thành phần|Cấu hình|
|---|---|
|TRAINwindows|100.000/500.000/1.000.000, cùng prefix theo priority|
|ResidualLSTM|48history,1layerH64,6aux,head32ReLU→1; scaler mu/std trên48giá trị lịch sử của đúng mẫuTRAINmỗi cỡ|
|ResidualMLP referenceD|336history/causalscale +336maskones +logscale và5calendar;678→128→64→1|
|Residual neural|lastknownkWh+network_output; rawkWhL1,Adam0.001,gradientnormclip1.0; không scale mục tiêu|
|Batch neural|256và512; mỗi tổ hợp2epoch; tổng12trial|
|LightGBMCPU|336rawhistory+18causalfeatures;L1,31lá,learningrate0.05,cap50round,4thread;3fit|
|Seed|42; xác nhận đa seed thuộc giai đoạn development sau|

Ba prototype có biểu diễn/độ dài lịch sử khác nhau; thời gian mô tả đúng chúng, không phải so sánh độ chính xác công bằng. Không thay lựa chọn kiến trúc chính từ TRAINloss của pilot. MLP là ứng viên nghiên cứu, không tự nhận tái lập nguyên bản một bài báo hay thuật toán mới.

## Phạm vi đo

- Thời gian xác minh hash và dựng cache được tách khỏi epoch.
- Loaderprobe là gather+biến đổi NumPy từ cache đã làm ấm; không phải coldIOhoặcRAW→forecast.
- Epoch gồm shuffleindex, gather/biến đổi thật, chuyển GPU, forward/backward/optimizer và kiểm loss. CUDA synchronize tại ranh giới đo; giữ cả epoch đầu.
- RSS lấy mẫu100ms, gồm tiến trình con, không phải peaktoàn hệ thống. PeakCUDAallocated/reserved của trial gồm fit và save/loadparity; không suyVRAMtăng tuyến tính với tổngN.
- Ghi thời gian/bytecheckpoint và kiểm dự báo trước-sau nạp lại trên cùng128TRAINwindows.

Giữ mọi trialOOM và chỉ coi stage có tính khả thi nếu mỗi neural prototype có ít nhất một fit thành công. Lỗi dữ liệu,nonfinite,paritykhông được bỏ qua. Có nhiều GPU chỉ dùngcuda:0, không tự gộpT4.

## Output và bước sau

Bảng/hình trực tiếp, năm hình, contract đầu vào/mô hình, sampling/scaler, kiểm loader/parity, toàn bộ timing/checkpoint và ZIP EVIDENCE. Cache thật nằm riêng trong `_DATA/pilot_cache` khoảng1,5GBtheo cấu hình; giữ nếu cần tái lập. Không nhét cache lớn vào ZIP.

Thành công: **PASS_05_REAL_TRAIN_PILOT_BUDGET_REVIEW_REQUIRED**. Gửi ZIP để đối chiếu và chọn ngân sách chính trướcNB07. Hai epoch không chứng minh hội tụ; chưa có accuracyvalidation/test hay ngân sách final tự động. Định nghĩa ngân sách dựa trên phép đo này, không mặc định10Mvì lịch sử cũ.

Thư việnTorchGPU dùng bản môi trường Kaggle; notebook không tự cài đèTorchCPU. NếuCUDAkhông có, dừng sớm và giữZIPchẩn đoán. BậtT4trướcRunAll.

Tài liệu API: [ArrowScanner](https://arrow.apache.org/docs/python/generated/pyarrow.dataset.Scanner.html), [PyTorchCUDA](https://docs.pytorch.org/docs/stable/notes/cuda.html).
'''),code('''import importlib.util,subprocess,sys
for name in ['numpy','pyarrow','pandas','matplotlib','IPython','psutil','lightgbm']:
    if importlib.util.find_spec(name) is None:subprocess.check_call([sys.executable,'-m','pip','install',name])
if importlib.util.find_spec('torch') is None:raise RuntimeError('ThiếuTorch: chọn KaggleGPUenvironment, không càiTorchCPU để ép chạy.')
print('Python',sys.version)
'''),code('CONFIG = '+pprint.pformat(config,sort_dicts=False)+'\nPINS = '+pprint.pformat(pins,sort_dicts=False,width=110)+'\n')]
for name in ['time_data_audit.py','pilot_runtime.py','pilot_feature_reference.py','real_window_loader.py','real_model_pilot.py','real_pilot_results.py']:
    body=(B/name).read_text(encoding='utf-8');ast.parse(body);assert "'''" not in body
    cells.extend([md('## Mã nguồn '+name),code('from pathlib import Path\nWORKER_DIR=Path(CONFIG["output_root"])/"renewal05_real_workers"\nWORKER_DIR.mkdir(parents=True,exist_ok=True)\n'+"worker_source=r'''"+body+"'''\n"+f'(WORKER_DIR/{name!r}).write_text(worker_source,encoding="utf-8")\n')])
cells.append(code('''import json,os,sys,subprocess,hashlib,importlib
pointer=WORKER_DIR/'latest_result.json';pointer.unlink(missing_ok=True)
CONFIG['result_pointer_path']=str(pointer)
for name,value in [('config.json',CONFIG),('pins.json',PINS)]:
    (WORKER_DIR/name).write_text(json.dumps(value,ensure_ascii=False,indent=2),encoding='utf-8')
for p in sorted(WORKER_DIR.glob('*.py')):print(p.name,hashlib.sha256(p.read_bytes()).hexdigest())
env=os.environ.copy();env['PYTHONUNBUFFERED']='1'
process=subprocess.Popen([sys.executable,'-u',str(WORKER_DIR/'real_model_pilot.py'),str(WORKER_DIR/'config.json'),str(WORKER_DIR/'pins.json')],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,env=env)
for line in process.stdout:print(line,end='')
rc=process.wait()
if not pointer.is_file():raise RuntimeError('NB05chưa ghi kết quả; xem log, không dùng lượt cũ.')
RESULT=json.loads(pointer.read_text(encoding='utf-8'))
if str(WORKER_DIR) not in sys.path:sys.path.insert(0,str(WORKER_DIR))
import real_pilot_results
importlib.reload(real_pilot_results)
real_pilot_results.show(RESULT['evidence_directory'])
from IPython.display import display,FileLink
display(FileLink(RESULT['evidence_zip']))
if rc:raise RuntimeError('BLOCKED_05_REAL: gửi ZIP/log; không bỏ kiểm hoặc sửa pin.')
print('Gửi ZIP NB05realpilot; giữ DATApilot và hai input01/04. Chưa dùng các số TRAINloss làm kết quả validation/test.')
'''))
for i,c in enumerate(cells):
    c['id']=f'renewal05real-{i:02d}'
    if c['cell_type']=='code':ast.parse(''.join(c['source']))
nb={'nbformat':4,'nbformat_minor':5,'metadata':{'kernelspec':{'display_name':'Python 3','language':'python','name':'python3'}},'cells':cells}
old.write_text(json.dumps(nb,ensure_ascii=False,indent=1)+'\n',encoding='utf-8');assert old.stat().st_size<1000000
print(old,old.stat().st_size,hashlib.sha256(old.read_bytes()).hexdigest())
