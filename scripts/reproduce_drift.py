"""Reconstruct A/B drift experiment from a newly generated holdout. Requires Spark."""
import argparse,json,os,shutil,subprocess,sys
from pathlib import Path

def main():
    p=argparse.ArgumentParser();p.add_argument('--source',required=True);p.add_argument('--output',required=True);p.add_argument('--results',required=True);a=p.parse_args()
    src,out,res=map(Path,(a.source,a.output,a.results))
    if out.exists() or res.exists():raise SystemExit('Use fresh output and results paths')
    manifest=json.loads((src/'manifest.json').read_text())
    if (manifest['fact_rows'],manifest['distinct_keys'],manifest['requested_hot_fraction'],manifest['hot_key'])!=(3000000,2000000,.5,0):raise SystemExit('Expected 3M/2M/50% holdout A')
    out.mkdir(parents=True);res.mkdir(parents=True)
    current=out/'current';shutil.copytree(src,current)
    env=dict(os.environ,SKEWSHIELD_AQE_SKEW_ENABLED='false')
    def run(method,folder,cache=None,trial=1,expect_stale=False):
        cmd=[sys.executable,'-m','skewshield.run','run','--data',str(current),'--results',str(res/folder),'--method',method,'--profile','tuned_aggressive','--strategy-mode','unrestricted','--partitions','64','--trial',str(trial)]
        if method=='skewshield':cmd+=['--policy','refined','--broadcast-aware','--aqe-aware','--profile-cache',str(cache)]
        if expect_stale:
            r=subprocess.run(cmd,env=env,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
            (res/'stale_cache_test.log').write_text(r.stdout)
            if r.returncode==0 or 'does not match the current inputs/settings' not in r.stdout:raise RuntimeError('Expected specific stale cache failure')
        else:subprocess.run(cmd,env=env,check=True)
    cache=res/'stats_a.json';run('skewshield','workload_a',cache);run('skewshield','workload_a',cache,2)
    from pyspark.sql import SparkSession,functions as F
    spark=SparkSession.builder.master('local[4]').appName('DriftReproduction').getOrCreate()
    try:
        left=spark.read.parquet(str(current/'reviews'))
        left.withColumn('key',F.when(F.col('key')==0,F.lit(1)).when(F.col('key')==1,F.lit(0)).otherwise(F.col('key'))).write.mode('error').parquet(str(out/'next_reviews'))
    finally:spark.stop()
    (current/'reviews').rename(out/'reviews_a');(out/'next_reviews').rename(current/'reviews')
    manifest.update(hot_key=1,dataset_type='Synthetic workload drift: fact keys 0 and 1 exchanged');(current/'manifest.json').write_text(json.dumps(manifest,indent=2))
    run('skewshield','stale',cache,expect_stale=True)
    cache_b=res/'stats_b.json';run('skewshield','workload_b',cache_b);run('skewshield','workload_b',cache_b,2);run('aqe','workload_b_baseline')
if __name__=='__main__':main()
