"""Generate NB06 with explicit experiment matrix, source provenance and visible outputs."""
from pathlib import Path
import ast,hashlib,json,pprint
B=Path(__file__).resolve().parent;D=B/'results/05_resources_20261104'
pins=json.loads((D/'input_pins.json').read_text(encoding='utf-8'));pins['accepted05_zip_sha256']='db0348659854ca0b680c64174c4363a959ab695de0350f495378978f62f4e860'
lineage=[('01','01_source_20261104','seconds','43c8665ef74d86f19ff5c07fa94130157f8d171344cdd6311a29c68d0ca1cd3f','Full official source rebuild with checks/hashes/figures; not pure ETL'),('02','02_time_20261104','elapsed_seconds_before_packaging','b47f6152b1b4d2c43c50badc8deacb1740f2d63dec6036924e12e0d5fad5494b','Silver time/data audit plus document acquisition'),('03','03_splits_20261104','elapsed_seconds_before_packaging','6f576a16b293a22cb66bbf14a44648f66d5d12d0e5103432d02dc310709cdd6f','Coordinate split coverage audit'),('04','04_readiness_20261104','elapsed_seconds_before_packaging','c1d125a78e3d743f0c2ad30528393c0815f55cedd768cf27376e791effe2779d','Coordinate continuity/readiness audit; no model DATA'),('05','05_resources_20261104','elapsed_seconds_before_packaging','db0348659854ca0b680c64174c4363a959ab695de0350f495378978f62f4e860','TRAIN source IO and synthetic CPU compute calibration')]
pins['inherited_stage_timings']=[{'notebook':n,'seconds':json.loads((B/'results'/folder/'summary.json').read_text(encoding='utf-8'))[key],'source_zip_sha256':digest,'scope':scope,'pooling_rule':'Different allocations/scopes; do not sum as end-to-end measurement'} for n,folder,key,digest,scope in lineage]
config={'input_root':'/kaggle/input','data_root':'','output_root':'/kaggle/working','seed':42,'cores':[1,2,4],
 'core_target_rows':[1000000,10000000,50000000],'format_target_rows':10000000,'repeats':5,'export_cores':4,
 'shuffle_partitions':96,'format_partitions':16,'many_files':32,'compact_files':2,'filter_month':'',
 'minimum_free_gib':8,'keep_generated_workloads':False}
def md(s):return {'cell_type':'markdown','metadata':{},'source':s.splitlines(True)}
def code(s):return {'cell_type':'code','metadata':{},'execution_count':None,'outputs':[],'source':s.splitlines(True)}
cells=[md('''# 06 — Benchmark Big Data: Spark, CSV–Parquet và compaction

**CPU / GPU None.** Bước này đo hệ thống trên source TRAIN đã kiểm toán, độc lập với việc huấn luyện mô hình. Ánh xạ báo cáo:1.4.3và1.5. Không tạo cửa sổ, không phê duyệt time policy, không đo accuracy.

## Input và dung lượng

Add Input **DATA NB01** gồm DATA_MANIFEST.json, silver và hai thư mục quarantine. Metadata nghiệm thu NB01–05đã nhúng; không cần cache, model, ZIP EVIDENCE hoặc scratch các notebook trước. `data_root=''` tự tìm đúng nguồn. Internet chỉ cần cài thư viện thiếu.

Cần ít nhất8GiBtrống cho bản sao benchmark và Spark scratch. Chỉ tạo bản sao cohort khoảng10M, không tạo bản CSV50M. Mọi input là read-only. Sau PASS mặc định xóa đúng thư mục bản sao do lượt này tạo, giữ hash/kích thước/số file và mọi bằng chứng. Khi lỗi, giữ thư mục để điều tra. Có thể đặt keep_generated_workloads=True nếu chủ đích muốn giữ bản sao.

## Thiết kế cohort — cùng dữ liệu trong từng đối chiếu

Nguồn là những file Silver thuộc tháng TRAIN mùa đông `[2011-11-01,2013-01-01)`. Đọc footer Parquet, kiểm tổng60.762.455dòng với NB03. Sắp file theo SHA256(seed|relative_path), lấy prefix đủ cỡ yêu cầu. Các cohort lồng nhau; số dòng thực tế có thể vượt1M/10M/50Mvì lấy nguyên file. Công bố file/row/hash cụ thể; đây không phải mẫu đại diện để đánh giá dự báo.

## Ma trận mặc định — 85lượt query

|Nhánh|Điều kiện|Lượt|
|---|---|---:|
|Spark core|local[1/2/4] ×3cỡ cohort ×5repeat|45|
|Định dạng|CSV/Parquet ×all/month-filter ×5repeat|20|
|Bố trí file|many/compacted ×all/month-filter ×5repeat|20|

Mỗi core có SparkContext/master được kiểm riêng. Randomize thứ tự block core và điều kiện trong mỗi repeat theo seed; ghi thứ tự thực tế. Cùng shuffle partitions96và AQEfalse để giữ cấu hình so sánh rõ ràng. Một phiên máy, không phải5máy hay cluster; hiệu ứng session/JIT chưa được loại bỏ hoàn toàn.

## Query và tham chiếu độc lập

Query đọc meter_id,energy_kwh,source_timestamp, groupBymeter để lấy count,sumenergy,min/max timestamp rồi collect bảng công tơ nhỏ. Query lọc tháng dùng một tháng có thật được chọn xác định trong cohort; tháng và số dòng được công bố.

PyArrow đọc source theo batch131.072dòng, tổng hợp độc lập và merge bảng nhỏ theo công tơ. Mỗi lượt Spark phải khớp số dòng, khóa và timestamp tuyệt đối; tổng số thực dùng rtol10⁻¹⁰,atol10⁻⁸kWhđể xử lý thứ tự cộng floating point. Lưu cả aggregate từng trial và reference để kiểm lại; không chỉ ghi một dòng PASS.

## CSV–Parquet công bằng về nội dung

Cùng6trường logic: meter_id,source_timestamp(NTZ),energy_kwh(double),tariff,raw_multiplicity(long),year_month. Cả hai có cùng phân vùng month và số partition xuất đề xuất. CSV có header, không nén, schema cung cấp rõ ràng, timestampNTZFormat cố định; Parquet dùng Snappy. Sau ghi, kiểm **exceptAll hai chiều trên mọi trường**, không chỉ count/sum.

Đây là so sánh cấu hình lưu trữ thực dụng; codec cũng khác, nên không gán toàn bộ lợi ích chỉ cho định dạng. Cả hai được phép month partition pruning; lưu query plan để chứng minh phạm vi đọc.

## Compaction có kiểm soát

Tạo bản Parquet nhiều file(config32), đọc và gộp xuống số file nhỏ(config2). Cả hai bố trí flat, giữ cùng6trường; kiểm multiset với source. Công bố số file **thực tế**, payload bytes và chi phí tạo/gộp một lần. Đây là thí nghiệm bản sao kiểm soát, không mặc định nguồn gốc bị phân mảnh. Thay đổi clustering/row-group cũng có thể tác động, không kết luận file count là nguyên nhân duy nhất.

## Phạm vi thời gian và bộ nhớ

Timer query gồm dựng DataFrame, aggregate và collect; không gồm startup, warm-up giả lập, SHA, Arrow reference, parity, ghi export/compaction hay lưu plan. Hash/reference/parity làm ấm OS/file cache; không gọi cold IO. Không persist dữ liệu timed workloads trong Spark. RSS lấy mẫu100mscho Python/JVM/tiến trình con, không phải system peak và có thể đếm lặp shared pages.

Lưu từng trial và mean±sampleSD,median,min/max. Throughput tổng hợp được tính `actual_rows / mean_seconds`, không nhầm với trung bình throughput từng trial. Giữ mọi lượt kể cả lượt đầu chậm; không loại theo kết quả thuận lợi.

## ETL và giới hạn còn mở

Các write/export/compaction tại đây được đo riêng. Thời gian source rebuild NB01 được dẫn lại với đúng phạm vi gồm kiểm tra/hash/trình bày; không gọi là pure ETL mới. Các wall time của NB01–05khác phiên không được cộng thành một phép đo end-to-end.

Phép đo RAW→feature hoàn chỉnh còn cần time policy và BUILD NB04thật. NB06không đánh dấu mục đó đã xong hoặc làm mô hình tốt hơn. Kết quả Big Data đang là bằng chứng hệ thống một máy trên dữ liệu nguồn thật.

## Output

Bảng trial thô, mean/SD/median, storage/preparation, parity, file inventory, cohort hash, reference và aggregate/plan của từng trial;5hình trực tiếp; mã/config/manifest và ZIP EVIDENCE. Toàn bộ CSV được lưu, notebook chỉ preview có giới hạn. Tải notebook có output để lưu Git và gửi ZIP để đối chiếu.

Trạng thái bình thường: PASS_06_MATCHED_TRAIN_SOURCE_BENCHMARKS. BLOCKED_06là lỗi kỹ thuật hoặc lệch dữ liệu/kết quả; không đổi pin/tolerance để ép PASS.

Tài liệu API: [Spark CSV](https://spark.apache.org/docs/4.0.0/sql-data-sources-csv.html), [Spark Parquet](https://spark.apache.org/docs/4.0.0/sql-data-sources-parquet.html).
'''),code('''import importlib.util,subprocess,sys
for name,spec in [('pyspark','pyspark==4.0.4'),('pyarrow','pyarrow'),('pandas','pandas'),('matplotlib','matplotlib'),('IPython','IPython'),('psutil','psutil')]:
    if importlib.util.find_spec(name) is None:subprocess.check_call([sys.executable,'-m','pip','install',spec])
print('Python',sys.version)
'''),code('CONFIG = '+pprint.pformat(config,sort_dicts=False)+'\nPINS = '+pprint.pformat(pins,sort_dicts=False,width=110)+'\n')]
for name in ['time_data_audit.py','resource_pilot.py','system_benchmarks.py','system_benchmark_results.py']:
    body=(B/name).read_text(encoding='utf-8');ast.parse(body);assert "'''" not in body
    cells.extend([md('## Mã nguồn '+name),code('from pathlib import Path\nWORKER_DIR=Path(CONFIG["output_root"])/"renewal06_workers"\nWORKER_DIR.mkdir(parents=True,exist_ok=True)\n'+"worker_source=r'''"+body+"'''\n"+f'(WORKER_DIR/{name!r}).write_text(worker_source,encoding="utf-8")\n')])
cells.append(code('''import json,os,sys,subprocess,hashlib,importlib
pointer=WORKER_DIR/'latest_result.json';pointer.unlink(missing_ok=True)
CONFIG['result_pointer_path']=str(pointer)
for name,value in [('config.json',CONFIG),('pins.json',PINS)]:
    (WORKER_DIR/name).write_text(json.dumps(value,indent=2),encoding='utf-8')
for name in ['time_data_audit.py','resource_pilot.py','system_benchmarks.py','system_benchmark_results.py']:
    print(name,hashlib.sha256((WORKER_DIR/name).read_bytes()).hexdigest())
env=os.environ.copy();env['PYSPARK_PYTHON']=sys.executable;env['PYSPARK_DRIVER_PYTHON']=sys.executable
process=subprocess.Popen([sys.executable,'-u',str(WORKER_DIR/'system_benchmarks.py'),str(WORKER_DIR/'config.json'),str(WORKER_DIR/'pins.json')],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,env=env)
for line in process.stdout:print(line,end='')
rc=process.wait()
if not pointer.is_file():raise RuntimeError('NB06 chưa ghi kết quả; xem log, không dùng lượt cũ.')
RESULT=json.loads(pointer.read_text(encoding='utf-8'))
if str(WORKER_DIR) not in sys.path:sys.path.insert(0,str(WORKER_DIR))
import system_benchmark_results
importlib.reload(system_benchmark_results)
system_benchmark_results.show(RESULT['evidence_directory'])
from IPython.display import display,FileLink
display(FileLink(RESULT['evidence_zip']))
if rc:raise RuntimeError('NB06 BLOCKED: gửi ZIP/log; không đổi dữ liệu/tolerance hoặc bỏ phép kiểm để ép PASS.')
print('Gửi ZIP NB06; giữ DATA NB01. Kết quả là benchmark nguồn TRAIN một máy; time/model gates vẫn theo hồ sơ riêng.')
'''))
for i,c in enumerate(cells):
    c['id']=f'renewal06-{i:02d}'
    if c['cell_type']=='code':ast.parse(''.join(c['source']))
nb={'nbformat':4,'nbformat_minor':5,'metadata':{'kernelspec':{'display_name':'Python 3','language':'python','name':'python3'}},'cells':cells}
p=B/'06_big_data_system_benchmarks.ipynb';p.write_text(json.dumps(nb,ensure_ascii=False,indent=1)+'\n',encoding='utf-8');assert p.stat().st_size<1000000
print(p,p.stat().st_size,hashlib.sha256(p.read_bytes()).hexdigest())
