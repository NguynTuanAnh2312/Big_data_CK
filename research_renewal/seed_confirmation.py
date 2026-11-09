"""09A: selected08 configurations, fixed sampler42, paired new training seeds142/242."""
from pathlib import Path
import json,math,time
from time_data_audit import check,dump,rows_csv
from candidate_development import fit_neural,fit_trees

def fit_confirmations(train,stop,config,pins,search,plan,out,device,deadline):
    family=config['family'];fold=config['fold'];setting=plan['selected_hyperparameters'][family]
    models=[];curves=[]
    for seed in plan['new_training_seeds']:
        check(time.perf_counter()<deadline,'Wall budget reached before confirmation seed')
        child=out/('seed_'+str(seed));child.mkdir();(child/'models').mkdir()
        trial_config={**config,'seed':seed};trial_search=dict(search)
        if family=='LightGBM':trial_search['tree_num_leaves']=[setting['num_leaves']]
        else:trial_search['neural_learning_rates']=[setting['learning_rate']]
        dump(child/'confirmation_contract.json',{'family':family,'fold':fold,'training_seed':seed,'sampling_seed':config['seed'],'hyperparameters':setting,'training_keys_fixed_to08':True,'stopping_rule_unchanged_from08':True})
        dump(out/'active_trial.json',{'candidate':family+'_S'+str(seed),'family':family,'training_seed':seed,'status':'RUNNING'})
        fitted=fit_trees(train,stop,trial_config,trial_search,child,deadline) if family=='LightGBM' else fit_neural(train,stop,trial_config,trial_search,child,device,deadline)
        check(len(fitted)==1,'Confirmation must fit exactly one selected configuration per seed')
        rec=fitted[0];base_id=rec['id'];rec={**rec,'id':base_id+'_S'+str(seed),'base_candidate':base_id,'training_seed':seed,'sampling_seed':config['seed']}
        check(base_id==setting['candidate'],'Confirmed configuration differs from selected08')
        models.append(rec)
        import csv
        with (child/'stopping_curves.csv').open(encoding='utf-8-sig',newline='') as stream:
            for row in csv.DictReader(stream):curves.append({**row,'candidate':rec['id'],'training_seed':seed})
        rows_csv(out/'stopping_curves.csv',curves,list(curves[0]));dump(out/'trial_ledger.json',models)
        dump(out/'active_trial.json',{'candidate':rec['id'],'status':'PASS'})
        if family!='LightGBM':
            current=json.loads((child/'train_scaler.json').read_text(encoding='utf-8'));reference=pins['accepted08'][family][fold]['scaler']
            check(all(math.isclose(current[k],reference[k],rel_tol=1e-9,abs_tol=1e-10) for k in ['mu','sd','raw_sd']),'TRAIN scaler changed across confirmation runs')
            check(current['history_values']==reference['history_values'] and current['train_rows']==reference['train_rows'],'Different TRAIN scaler sample size')
            dump(child/'scaler_parity.json',{'matches_accepted08_within_tolerance':True,'rtol':1e-9,'atol':1e-10})
    if family!='LightGBM':
        dump(out/'train_scaler.json',json.loads((out/('seed_'+str(plan['new_training_seeds'][0]))/'train_scaler.json').read_text(encoding='utf-8')))
    else:
        dump(out/'tree_dataset_preparation.json',{'scope':'Native binned Dataset rebuilt separately for each training/data_random seed; input key sample fixed42','per_seed':[{'training_seed':seed,**json.loads((out/('seed_'+str(seed))/'tree_dataset_preparation.json').read_text(encoding='utf-8'))} for seed in plan['new_training_seeds']]})
    return models
