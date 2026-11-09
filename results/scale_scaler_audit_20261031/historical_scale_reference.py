"""Frozen functions extracted verbatim from historical delivered training notebooks. No training entry point."""
import numpy as np

def original_prepare_inputs(history,features,scaler,scaled):
    h=np.asarray(history,dtype=np.float32);f=np.asarray(features,dtype=np.float32)
    if h.ndim!=2 or f.ndim!=2 or h.shape[1]!=48 or f.shape[1]!=14 or len(h)!=len(f):raise ValueError('Expected history[N,48] / features[N,14]')
    if not np.isfinite(h).all() or not np.isfinite(f).all() or (h<0).any() or (f[:,:7]<0).any():raise ValueError('Invalid history/features')
    if not (np.allclose(h[:,-1],f[:,0],atol=1e-4,rtol=1e-4) and np.allclose(h[:,-2],f[:,1],atol=1e-4,rtol=1e-4) and np.allclose(h[:,0],f[:,2],atol=1e-4,rtol=1e-4)):raise ValueError('History/lag mismatch')
    if not (scaler['floor_kwh']>0 and scaler['sd']>1e-8):raise ValueError('Invalid scaler')
    sc=np.maximum(h.mean(axis=1,dtype=np.float64),float(scaler['floor_kwh'])).astype(np.float32) if scaled else np.ones(len(h),dtype=np.float32)
    seq=((np.log1p(h/sc[:,None])-scaler['mu'])/scaler['sd']).astype(np.float32)
    aux=f[:,2:].copy()
    if scaled:aux[:,:5]/=sc[:,None]
    else:aux[:,:5]=np.log1p(np.maximum(aux[:,:5],0))
    base=h[:,-1].copy()/sc
    if not np.isfinite(seq).all() or not np.isfinite(aux).all():raise ValueError('Nonfinite normalized input')
    return np.ascontiguousarray(seq[:,:,None]),np.ascontiguousarray(aux),base.astype(np.float32),sc

def ablation_prepare_inputs(history,features,scaler,scaled):
    h=np.asarray(history,dtype=np.float32);f=np.asarray(features,dtype=np.float32)
    if h.ndim!=2 or f.ndim!=2 or h.shape[1]!=48 or f.shape[1]!=14 or len(h)!=len(f):raise ValueError('Expected history[N,48] / features[N,14]')
    if not np.isfinite(h).all() or not np.isfinite(f).all() or (h<0).any() or (f[:,:7]<0).any():raise ValueError('Invalid history/features')
    if not (np.allclose(h[:,-1],f[:,0],atol=1e-4,rtol=1e-4) and np.allclose(h[:,-2],f[:,1],atol=1e-4,rtol=1e-4) and np.allclose(h[:,0],f[:,2],atol=1e-4,rtol=1e-4)):raise ValueError('History/lag mismatch')
    if not (scaler['floor_kwh']>0 and scaler['sd']>1e-8):raise ValueError('Invalid scaler')
    sc=np.maximum(h.mean(axis=1,dtype=np.float64),float(scaler['floor_kwh'])).astype(np.float32) if scaled else np.ones(len(h),dtype=np.float32)
    seq=((np.log1p(h/sc[:,None])-scaler['mu'])/scaler['sd']).astype(np.float32)
    aux=f[:,2:].copy()
    if scaled:aux[:,:5]/=sc[:,None]
    else:aux[:,:5]=np.log1p(np.maximum(aux[:,:5],0))
    target_scaled=bool(scaler.get('target_scaled',scaled))
    target_sc=sc if target_scaled==scaled else (np.maximum(h.mean(axis=1,dtype=np.float64),float(scaler['floor_kwh'])).astype(np.float32) if target_scaled else np.ones(len(h),dtype=np.float32))
    base=h[:,-1].copy()/target_sc
    if not np.isfinite(seq).all() or not np.isfinite(aux).all():raise ValueError('Nonfinite normalized input')
    return np.ascontiguousarray(seq[:,:,None]),np.ascontiguousarray(aux),base.astype(np.float32),target_sc

def inverse(prediction,scale):
    return (np.maximum(np.asarray(prediction,dtype=np.float32),0)*np.asarray(scale,dtype=np.float32)).astype(np.float32)

def make_model(hidden_size):
    import torch
    from torch import nn
    class ResidualLSTM(nn.Module):
        def __init__(self):
            super().__init__()
            self.lstm=nn.LSTM(1,hidden_size,batch_first=True,num_layers=1)
            self.head=nn.Sequential(nn.Linear(hidden_size+12,32),nn.ReLU(),nn.Dropout(.10),nn.Linear(32,1))
            nn.init.zeros_(self.head[-1].weight);nn.init.zeros_(self.head[-1].bias)
        def forward(self,seq,aux,base):
            _,(h,_)=self.lstm(seq)
            return base+self.head(torch.cat((h[-1],aux),dim=1)).squeeze(-1)
    return ResidualLSTM()

def original_predict(model,history,features,scaler,scaled,device,batch=2048):
    import torch
    model.eval();pred=np.empty(len(history),dtype=np.float32)
    with torch.inference_mode():
        for i in range(0,len(history),batch):
            seq,aux,base,sc=original_prepare_inputs(history[i:i+batch],features[i:i+batch],scaler,scaled)
            output=model(torch.from_numpy(seq).to(device),torch.from_numpy(aux).to(device),torch.from_numpy(base).to(device)).cpu().numpy()
            pred[i:i+len(sc)]=inverse(output,sc)
    return pred

def ablation_predict(model,history,features,scaler,scaled,device,batch=2048):
    import torch
    model.eval();pred=np.empty(len(history),dtype=np.float32)
    with torch.inference_mode():
        for i in range(0,len(history),batch):
            seq,aux,base,sc=ablation_prepare_inputs(history[i:i+batch],features[i:i+batch],scaler,scaled)
            output=model(torch.from_numpy(seq).to(device),torch.from_numpy(aux).to(device),torch.from_numpy(base).to(device)).cpu().numpy()
            pred[i:i+len(sc)]=inverse(output,sc)
    return pred

