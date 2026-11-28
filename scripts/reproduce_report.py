#!/usr/bin/env python3
"""Recompute report tables from archived JSON and SQL-mapped stage summaries; stdlib only."""
import argparse, csv, json, statistics, zipfile
from collections import defaultdict, Counter
from pathlib import PurePosixPath

def workload(d):
    m=d['data_manifest']
    return tuple(m.get(k) for k in ('fact_rows','distinct_keys','requested_hot_fraction','hot_key','fact_payload_bytes','dimension_payload_bytes'))

def main():
    p=argparse.ArgumentParser(); p.add_argument('--evidence',default='skewshield_final_evidence.zip'); a=p.parse_args()
    with zipfile.ZipFile(a.evidence) as z:
        assert z.testzip() is None
        runs={}
        for name in sorted(z.namelist()):
            if name.endswith('.json'):
                d=json.loads(z.read(name))
                if 'run' in d and 'elapsed_ms' in d:
                    if d['run'] in runs:
                        assert d==runs[d['run']][1], f'Conflicting duplicate {name}'
                        continue
                    runs[d['run']]=(name,d)
        def rows(n): return list(csv.DictReader(z.read('results/final/'+n).decode().splitlines()))
        events=rows('event_stages.csv'); sql=rows('sql_execution_mapping.csv'); mapping=rows('run_app_mapping.csv')
    group=defaultdict(list)
    for name,d in runs.values():group[workload(d)].append(d)
    assert all(len({json.dumps(d['signature'],sort_keys=True) for d in g})==1 for g in group.values())
    for g in group.values():
        for d in g:
            ref=d['data_manifest'].get('reference_signature')
            if ref is not None: assert d['signature']==ref
            assert d['signature']['output_rows']==d['data_manifest']['fact_rows']
    print('unique runs:',len(runs),'workloads:',len(group),'signature groups: PASS')
    print('plans:',Counter((d['plan_audit']['join_strategy'],d['plan_audit']['final_plan_confirmed']) for _,d in runs.values()))
    print('mapped applications:',len({r['spark_app_id'] for r in mapping}))
    print('workload (rows,dimension keys,requested fraction,hot key,fact bytes,dim bytes), count')
    for k,g in sorted(group.items(),key=lambda kv:str(kv[0])): print(k,len(g))
    def peak(d):
        app=d['spark_app_id']; executions=[r for r in sql if r['spark_app_id']==app]
        if not executions:return None
        last=max(executions,key=lambda r:int(r['sql_execution_id']))
        stages=set(last['stage_ids'].split(';'))
        values=[int(r['task_max_ms']) for r in events if app in PurePosixPath(r['eventlog']).name and r['stage_id'] in stages]
        return max(values) if values else None
    def summary(label, selector):
        ds=[d for n,d in runs.values() if selector(n,d)]
        if not ds:raise ValueError(label)
        t=[d['elapsed_ms'] for d in ds]; peaks=[peak(d) for d in ds]
        result={'n':len(ds),'median_ms':statistics.median(t),'range_ms':[min(t),max(t)],'median_profile_ms':statistics.median(d['profile_ms'] for d in ds),'median_peak_task_ms':statistics.median(peaks) if all(v is not None for v in peaks) else None}
        print(label,json.dumps(result));return result
    def path(part):return lambda n,d: '/'+part+'/' in '/'+n
    for label,base in [('development','phase4/aqe_off_cached/validation'),('holdout','phase4/holdout_final')]:
        x=summary(label+' native',path(base+'/aqe')); y=summary(label+' cached',path(base+'/skewshield'))
        print('runtime reduction %:',100*(1-y['median_ms']/x['median_ms']),'peak reduction %:',100*(1-y['median_peak_task_ms']/x['median_peak_task_ms']))
    for x in ['on_aqe','on_static','off_aqe','off_static']:summary('ablation '+x,path('phase4/ablation_interleaved/'+x))
    for x in ['aqe','static_f4','refined_v2','guarded_v4']:summary('Amazon '+x,path('phase5/amazon_final/'+x))
    for skew in ['10','40','70']:
        sub='phase3/scale_5m_skew'+skew
        for method in ['aqe','skewshield']:
            summary('5M skew '+skew+' '+method,lambda n,d: path(sub)(n,d) and d['method']==method and (method!='skewshield' or d.get('policy_mode')=='refined'))
    for sub in ['phase3/scale_3m_skew40','phase3/scale_5m_skew40']:
        for method,policy in [('aqe',None),('skewshield','legacy'),('skewshield','refined')]:
            summary(sub+' '+method+' '+str(policy),lambda n,d:path(sub)(n,d) and d['method']==method and d.get('policy_mode')==policy)
        for f in [4,8,16]:
            summary(sub+' static f='+str(f),lambda n,d:path(sub)(n,d) and d['method']=='static' and d.get('hot_fanouts',{}).get('0')==f)
    for sub in ['phase3/profile_cache_study','phase3/scale_5m_skew10_cache','phase3/scale_5m_skew70_cache']:
        for status in ['miss_created','hit']:summary(sub+' '+status,lambda n,d:path(sub)(n,d) and d.get('profile_cache',{}).get('status')==status)
    for x in ['workload_a','workload_b']:
        for status in ['miss_created','hit']:summary('drift '+x+' '+status,lambda n,d:path('phase5/drift/'+x)(n,d) and d.get('profile_cache',{}).get('status')==status)
    summary('drift B native',path('phase5/drift/workload_b_baseline'))
if __name__=='__main__':main()
