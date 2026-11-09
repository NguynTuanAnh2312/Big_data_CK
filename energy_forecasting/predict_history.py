"""Standalone CPU prediction from336past observations; SN seed42 development demo."""
import argparse,json
from pathlib import Path
import torch
from history_features import parse_request,features_from_history
from inference_benchmark import file_sha,make_model,predict_numpy

def main():
    ap=argparse.ArgumentParser();ap.add_argument('--input',required=True);args=ap.parse_args()
    root=Path(__file__).resolve().parent
    spec=json.loads((root/'bundle.json').read_text(encoding='utf-8'))
    if file_sha(root/'model.pt')!=spec['model_sha256']:raise ValueError('Model hash mismatch')
    history,seconds,stamp=parse_request(args.input)
    h,f=features_from_history(history,seconds)
    state=torch.load(root/'model.pt',map_location='cpu',weights_only=True)
    if state['variant']!='SN' or state['seed']!=42 or state['hidden_size']!=64:raise ValueError('Model identity')
    model=make_model(64);model.load_state_dict(state['model_state'],strict=True)
    prediction=predict_numpy(model,h,f,state['scaler'],True,'cpu',batch=128)
    print(json.dumps({'target_timestamp':stamp,'prediction_kwh_per_30_min':float(prediction[0]),'configuration':spec['configuration'],'scope':'Development model demonstration; UTC convention inherited'}))

if __name__=='__main__':main()
