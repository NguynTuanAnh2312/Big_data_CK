"""Audit archived factorial runs without executing archived code or requiring torch.

Run from the project directory: python -m energy_forecasting.ablation_audit --archives PATH
Outputs are development evidence, never a new test evaluation or retraining.
"""
import argparse
import collections
import csv
import hashlib
import io
import json
import pickle
import zipfile
from pathlib import Path

import numpy as np

WORKER_SHA = '76e62c06d14c3c0a1f102edfb35ed6f52acefd0b00bf7fcf6ad20ce88b1bca5d'
NEW_FILES = [
    'ECFS_09_InputOnly_H64_S42_20261027T162726_945590Z_EVIDENCE.zip',
    'ECFS_09_InputOnly_H64_S142_20261027T170358_798427Z_EVIDENCE.zip',
    'ECFS_09_InputOnly_H64_S242_20261027T231536_766029Z_EVIDENCE.zip',
    'ECFS_09_TargetOnly_H64_S42_20261027T163607_638518Z_EVIDENCE.zip',
    'ECFS_09_TargetOnly_H64_S142_20261027T163616_986399Z_EVIDENCE.zip',
    'ECFS_09_TargetOnly_H64_S242_20261027T231457_662298Z_EVIDENCE.zip',
]


def sha(data):
    return hashlib.sha256(data).hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def npz(data):
    with np.load(io.BytesIO(data), allow_pickle=False) as f:
        return {k: f[k] for k in f.files}


def rows(data):
    return list(csv.DictReader(io.StringIO(data.decode('utf-8-sig'))))


def verified_zip(path):
    with zipfile.ZipFile(path) as z:
        require(z.testzip() is None, f'CRC: {path}')
        names = z.namelist()
        require(len(names) == len(set(names)), 'Duplicate ZIP names')
        manifests = [n for n in names if n.endswith('/MANIFEST.json')]
        require(len(manifests) == 1, 'Expected one manifest')
        prefix = manifests[0][:-len('MANIFEST.json')]
        manifest = json.loads(z.read(manifests[0]))
        require(len({x['path'] for x in manifest['files']}) == len(manifest['files']), 'Duplicate manifest paths')
        data = {}
        for record in manifest['files']:
            b = z.read(prefix + record['path'])
            require(len(b) == record['bytes'] and sha(b) == record['sha256'], record['path'])
            data[record['path']] = b
        require(set(names) == {prefix+k for k in data} | {manifests[0]}, 'Unlisted payload')
    return data, manifest


def load_float_checkpoint(blob):
    """Restricted decoder for this project's float32 tensor-only model weights.

    No arbitrary pickle globals are imported. CUDA storages are read as NumPy arrays.
    """
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        name = next(n for n in z.namelist() if n.endswith('/data.pkl'))
        prefix = name[:-len('data.pkl')]
        require(z.read(prefix+'byteorder') == b'little', 'Checkpoint byte order')

        def rebuild(storage, offset, shape, stride, *unused):
            indexes = np.full(shape, offset, dtype=np.int64)
            for axis, (size, step) in enumerate(zip(shape, stride)):
                view = [1]*len(shape)
                view[axis] = size
                indexes += np.arange(size).reshape(view)*step
            require(indexes.min() >= 0 and indexes.max() < len(storage), 'Storage bounds')
            return storage[indexes].copy()

        class Reader(pickle.Unpickler):
            def find_class(self, module, name):
                allowed = {('collections', 'OrderedDict'): collections.OrderedDict,
                           ('torch._utils', '_rebuild_tensor_v2'): rebuild,
                           ('torch', 'FloatStorage'): 'float32'}
                require((module, name) in allowed, f'Unexpected pickle global: {module}.{name}')
                return allowed[(module, name)]

            def persistent_load(self, pid):
                require(len(pid) == 5 and pid[0] == 'storage' and pid[1] == 'float32', 'Storage type')
                data = np.frombuffer(z.read(prefix+'data/'+pid[2]), dtype='<f4')
                require(len(data) == pid[4], 'Storage size')
                return data

        return Reader(io.BytesIO(z.read(name))).load()


def replay_numpy(state, fixture):
    """Independent float32 LSTM equations and historical input/target transforms."""
    w = state['model_state']
    scaler = state['scaler']
    h = fixture['history'].astype(np.float32)
    f = fixture['features'].astype(np.float32)
    scale = np.maximum(h.mean(axis=1, dtype=np.float64), scaler['floor_kwh']).astype(np.float32)
    input_scale = scale if scaler['scaled'] else np.ones(len(h), np.float32)
    target_scale = scale if scaler.get('target_scaled', scaler['scaled']) else np.ones(len(h), np.float32)
    seq = ((np.log1p(h/input_scale[:, None])-scaler['mu'])/scaler['sd']).astype(np.float32)
    aux = f[:, 2:].copy()
    if scaler['scaled']:
        aux[:, :5] /= scale[:, None]
    else:
        aux[:, :5] = np.log1p(np.maximum(aux[:, :5], 0))
    hidden = np.zeros((len(h), 64), np.float32)
    cell = np.zeros_like(hidden)
    sigmoid = lambda x: 1/(1+np.exp(-np.clip(x, -80, 80)))
    for t in range(48):
        gates = seq[:, t:t+1]@w['lstm.weight_ih_l0'].T + w['lstm.bias_ih_l0']
        gates += hidden@w['lstm.weight_hh_l0'].T + w['lstm.bias_hh_l0']
        i, forget, g, o = np.split(gates, 4, axis=1)
        cell = sigmoid(forget)*cell + sigmoid(i)*np.tanh(g)
        hidden = sigmoid(o)*np.tanh(cell)
    head = np.maximum(np.concatenate([hidden, aux], axis=1)@w['head.0.weight'].T+w['head.0.bias'], 0)
    out = (head@w['head.3.weight'].T+w['head.3.bias']).reshape(-1)+h[:, -1]/target_scale
    return np.maximum(out, 0)*target_scale


def metrics(a):
    y, p = a['actual'].astype(np.float64), a['prediction'].astype(np.float64)
    require(y.shape == p.shape == (683726,), 'Validation shape')
    require(np.isfinite(y).all() and np.isfinite(p).all() and (p >= 0).all(), 'Nonfinite/negative predictions')
    e = p-y
    return {'MAE': float(abs(e).mean()), 'RMSE': float(np.sqrt((e*e).mean())),
            'WAPE_percent': float(100*abs(e).sum()/abs(y).sum()), 'bias_pred_minus_actual': float(e.mean())}


def audit(archives, project):
    registry = json.loads((project/'registry/result_evidence.json').read_text(encoding='utf-8'))
    old = [x for x in registry['run_records'] if x['model_family'] == 'LSTM' and x['variant'] in ['Original', 'SN']]
    require(len(old) == 6, 'Expected six diagonal references')
    all_records, new_records = [], []
    ref = None
    pinned_arrays = None
    for original in old + [{'source_zip': name} for name in NEW_FILES]:
        path = archives/original['source_zip']
        digest = sha(path.read_bytes())
        if 'source_zip_sha256' in original:
            require(digest == original['source_zip_sha256'], 'Historical archive changed')
        d, manifest = verified_zip(path)
        summary = json.loads(d['summary.json'])
        variant, seed = summary['variant'], summary.get('seed', original.get('seed'))
        contract = json.loads(d['experiment_contract.json'])
        scaler = json.loads(d['train_only_scaler.json'])
        require(contract['seed'] == seed and contract['variant'] == variant, 'Run identity')
        a = npz(d['validation_predictions.npz'])
        key_arrays = [a[k] for k in ['rank', 'timestamp_ns', 'actual']]
        if ref is None:
            ref = key_arrays
            keys = np.rec.fromarrays(key_arrays[:2], names='rank,time')
            require(len(np.unique(keys)) == len(keys), 'Duplicate validation keys')
            pinned_arrays = {x['name']: (x['sha256'], int(x['bytes'])) for x in rows(d['cache_fingerprints.csv'])}
        require(all(np.array_equal(x, y) for x, y in zip(ref, key_arrays)), 'Validation mismatch')
        require(pinned_arrays == {x['name']: (x['sha256'], int(x['bytes'])) for x in rows(d['cache_fingerprints.csv'])}, 'Cache fingerprints changed')
        m = metrics(a)
        require(all(np.isclose(m[k], summary['selected_metrics'][k], atol=1e-14, rtol=1e-12) for k in m), 'Metric mismatch')
        checks = rows(d['checklist.csv'])
        require(all(x['status'] == 'PASS' for x in checks), 'Source check failed')
        hist = rows(d['training_history.csv'])
        best, best_epoch, bad = float('inf'), 0, 0
        for index, row in enumerate(hist, 1):
            require(int(row['epoch']) == index and int(row['train_rows']) == 10000000, 'Epoch ledger')
            improved = float(row['MAE']) < best-1e-8
            if improved:
                best, best_epoch, bad = float(row['MAE']), index, 0
            else:
                bad += 1
            require((row['improved_by_min_delta'] == 'True') == improved and int(row['bad_epochs']) == bad, 'Early stopping ledger')
            require(bad < 6 or index == len(hist), 'Continued past early stop')
        require(best_epoch == summary['best_epoch'] and len(hist) == summary['epochs_completed'], 'Selected epoch')
        require(all(np.isclose(float(hist[best_epoch-1][k]), m[k], atol=1e-14, rtol=1e-12) for k in m), 'Selected history metrics')
        require(np.isclose(sum(float(x['epoch_seconds_with_validation']) for x in hist), summary['summed_complete_epoch_seconds']), 'Timing sum')
        if summary['stop_reason'] == 'EARLY_STOP':
            require(bad == 6, 'Invalid early stopping')
        else:
            require(summary['stop_reason'] == 'MAX_EPOCHS' and len(hist) == 35, 'Unexpected stop reason')
        for k, v in {'max_epochs':35,'patience':6,'hidden_size':64,'train_rows':10000000,'validation_rows':683726,
                     'batch_rows':512,'eval_batch_rows':2048,'learning_rate':.001,'weight_decay':.01,'dropout':.1}.items():
            require(contract[k] == v, f'Contract {k}')
        fixture = npz(d['replay_fixture.npz'])
        ix = fixture['validation_row']
        require(np.array_equal(fixture['actual'], a['actual'][ix]), 'Fixture targets')
        require(np.array_equal(fixture['gpu_prediction'], a['prediction'][ix]), 'Fixture predictions')
        state = load_float_checkpoint(d['best_model.pt'])
        require(state['scaler'] == scaler and state['epoch'] == best_epoch, 'Checkpoint metadata')
        require(state['seed'] == seed and state['variant'] == variant and state['hidden_size'] == 64, 'Checkpoint identity')
        require(sha(d['best_model.pt']) == summary['checkpoint_sha256'], 'Selected checkpoint hash')
        require(all(np.isclose(state['metrics'][k], m[k], atol=1e-14, rtol=1e-12) for k in m), 'Checkpoint metrics')
        require(sum(v.size for v in state['model_state'].values()) == 19649, 'Parameter count')
        replay = replay_numpy(state, fixture)
        require(np.allclose(replay, fixture['cpu_prediction'], atol=1e-5, rtol=1e-4), 'Independent checkpoint replay')
        require(np.allclose(replay, fixture['gpu_prediction'], atol=1e-5, rtol=1e-4), 'Independent GPU fixture replay')
        record = dict(model_family='LSTM', variant=variant, seed=seed, hidden_size=64,
                      source_zip=path.name, source_zip_sha256=digest, payload_files_verified=len(d),
                      train_rows=10000000, validation_rows=683726,
                      validation_key_sha256=summary['validation_key_sha256'], selected_metrics=m,
                      best_epoch=best_epoch, epochs_completed=len(hist), stop_reason=summary['stop_reason'],
                      source_checks=summary['checks'], bundle_files_present=True,
                      numpy_replay_rows=len(replay), numpy_cpu_max_abs_error=float(abs(replay-fixture['cpu_prediction']).max()),
                      checkpoint_sha256=sha(d['best_model.pt']), artifacts={x['path']: x for x in manifest['files']})
        if variant in ['InputOnly', 'TargetOnly']:
            require(sha(d['ecfs09_worker.py']) == WORKER_SHA, 'Changed ablation worker')
            require(summary['status'] == 'PASS_09_LSTM_FACTORIAL_CELL' and summary['test_or_portugal_read'] is False, 'Status/scope')
            require(len(checks) == summary['checks']['PASS'] and summary['checks']['FAIL'] == 0, 'Check counts')
            require(scaler['scaled'] == (variant == 'InputOnly') and scaler['target_scaled'] == (variant == 'TargetOnly'), 'Factor flags')
            expected_moments = (.6198195666016235,.3504144789367098) if variant == 'InputOnly' else (.17374163944995089,.18779283785934098)
            require(scaler['floor_kwh'] == .0018791666829711179 and np.allclose([scaler['mu'],scaler['sd']],expected_moments,atol=1e-10,rtol=1e-9), 'TRAIN scaler parity')
            c = dict(contract)
            h = c.pop('contract_sha256')
            require(sha(json.dumps(c,sort_keys=True,separators=(',',':')).encode()) == h, 'Contract hash')
            require(state['contract_sha256'] == h, 'Checkpoint contract')
            complete = json.loads(d['cache_complete.json'])
            require(complete['source_03b_run_id'] == 'PIPELINE_03B_SILVER_GOLD_20261027T111831_399846Z', 'Expected rebuilt 05C source')
            record['cache_source'] = json.loads(d['config.json'])['config']['cache_root']
            new_records.append(record)
        all_records.append(record)
        print('VERIFIED', variant, seed, m['MAE'], 'replay max abs', record['numpy_cpu_max_abs_error'], flush=True)
    by = {(x['variant'],x['seed']): x['selected_metrics'] for x in all_records}
    require(set(by) == {(v,s) for v in ['Original','InputOnly','TargetOnly','SN'] for s in [42,142,242]}, 'Factorial coverage')
    aggregate = []
    for variant in ['Original','InputOnly','TargetOnly','SN']:
        row = {'variant':variant,'seeds':[42,142,242]}
        for metric in ['MAE','RMSE','WAPE_percent','bias_pred_minus_actual']:
            values = [by[variant,s][metric] for s in [42,142,242]]
            row[metric+'_mean'] = float(np.mean(values))
            row[metric+'_sample_sd'] = float(np.std(values,ddof=1))
        aggregate.append(row)
    effects=[]
    definitions={'input_given_raw_target':{'InputOnly':1,'Original':-1},
                 'input_given_scaled_target':{'SN':1,'TargetOnly':-1},
                 'target_given_original_input':{'TargetOnly':1,'Original':-1},
                 'target_given_SN_input':{'SN':1,'InputOnly':-1},
                 'interaction':{'SN':1,'InputOnly':-1,'TargetOnly':-1,'Original':1}}
    for name, weights in definitions.items():
        for metric in ['MAE','RMSE','WAPE_percent']:
            values=[sum(w*by[v,s][metric] for v,w in weights.items()) for s in [42,142,242]]
            effects.append({'contrast':name,'metric':metric,'by_seed':dict(zip(map(str,[42,142,242]),values)),
                            'mean':float(np.mean(values)),'sample_sd':float(np.std(values,ddof=1))})
    return {'status':'ACCEPTED_07B_FACTORIAL_DEVELOPMENT','audit_date':'2026-10-28',
            'scientific_worker_sha256':WORKER_SHA,'new_results_received':6,'new_runs':new_records,
            'reused_diagonal_runs':6,'all_cell_runs':all_records,'aggregate':aggregate,'conditional_effects':effects,
            'checks':{'new_payloads_verified':sum(x['payload_files_verified'] for x in new_records),
                      'source_pass':sum(x['source_checks']['PASS'] for x in new_records),'source_fail':0,
                      'independent_numpy_checkpoint_replays':12,'rows_per_replay':1024},
            'limits':['Development validation selected epochs/configurations; no untouched test claim.',
                      'Input factor includes auxiliary log-versus-ratio transforms, not division alone.',
                      'Target factor jointly changes units, residual base, inversion and effective L1 weights.',
                      'Three-seed descriptive contrasts; no confirmatory significance test or new bootstrap CI.',
                      'Original S142 and TargetOnly S242 reached 35 epochs; equal cap does not imply convergence.',
                      'NumPy checkpoint replay is independent forward inference, not native Torch retraining.',
                      'UTC/source timezone and original-source coverage remain separate unresolved audits.']}


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--archives',type=Path,required=True)
    parser.add_argument('--output',type=Path,default=Path('.local/07b_acceptance.json'))
    args=parser.parse_args()
    result=audit(args.archives,Path(__file__).resolve().parents[1])
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps(result,ensure_ascii=False,indent=2,allow_nan=False),encoding='utf-8')
    print(json.dumps(result['aggregate'],indent=2))


if __name__=='__main__':
    main()
