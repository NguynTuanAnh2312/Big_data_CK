"""Runtime measurement and model architectures only; no synthetic data generation."""
from pathlib import Path
import platform,sys,threading
from time_data_audit import check

class Memory:
    def __init__(self):self.peak=0;self.stop=threading.Event();self.thread=None
    def sample(self):
        import psutil
        process=psutil.Process()
        while not self.stop.is_set():
            total=0
            for p in [process]+process.children(recursive=True):
                try:total+=p.memory_info().rss
                except (psutil.NoSuchProcess,psutil.AccessDenied):pass
            self.peak=max(self.peak,total);self.stop.wait(.1)
    def __enter__(self):
        import psutil
        self.peak=psutil.Process().memory_info().rss
        self.thread=threading.Thread(target=self.sample,daemon=True);self.thread.start();return self
    def __exit__(self,*args):self.stop.set();self.thread.join()

def hardware():
    import psutil,shutil,importlib.metadata
    d={'python':sys.version,'platform':platform.platform(),'logical_cpus':psutil.cpu_count(),'physical_cpus':psutil.cpu_count(logical=False),
       'ram_bytes':psutil.virtual_memory().total,'free_disk_bytes':shutil.disk_usage(Path.cwd()).free,'libraries':{}}
    for name in ['numpy','pandas','matplotlib','psutil','pyspark','torch','lightgbm']:
        try:d['libraries'][name]=importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:d['libraries'][name]='NOT_INSTALLED'
    try:
        import torch
        d['cuda_available']=torch.cuda.is_available();d['gpus']=[{'index':i,'name':torch.cuda.get_device_name(i),'total_memory_bytes':torch.cuda.get_device_properties(i).total_memory} for i in range(torch.cuda.device_count())]
    except Exception as e:d['cuda_probe_error']=repr(e)
    return d

def make_kernel(torch,name,hidden):
    nn=torch.nn
    if name=='LSTM48_reference':
        class LSTM(nn.Module):
            def __init__(self):
                super().__init__();self.recurrent=nn.LSTM(1,hidden,batch_first=True);self.head=nn.Sequential(nn.Linear(hidden+6,32),nn.ReLU(),nn.Linear(32,1))
            def forward(self,x,aux,base):
                _,(h,_)=self.recurrent(x);return base+self.head(torch.cat([h[-1],aux],1)).squeeze(1)
        return LSTM()
    check(name=='MLP_shared_reference','Unknown kernel')
    class MLP(nn.Module):
        def __init__(self):super().__init__();self.head=nn.Sequential(nn.Linear(678,128),nn.ReLU(),nn.Linear(128,64),nn.ReLU(),nn.Linear(64,1))
        def forward(self,x,aux,base):return base+self.head(x).squeeze(1)
    return MLP()
