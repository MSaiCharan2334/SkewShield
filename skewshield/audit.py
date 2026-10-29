"""Non-timed synthetic dataset audit: actual top-key fraction and key-count imbalance."""
import argparse
import json
from pathlib import Path
from pyspark.sql import SparkSession, functions as F


def main():
    p=argparse.ArgumentParser(description="Inspect materialized synthetic key distribution")
    p.add_argument("--data", default="data/pilot")
    p.add_argument("--master",default="local[4]")
    args=p.parse_args()
    data=Path(args.data)
    spark=(SparkSession.builder.appName("SkewShield-DatasetAudit").master(args.master).getOrCreate())
    try:
        freqs=(spark.read.parquet(str(data / 'reviews')).groupBy('key').count())
        stats=freqs.agg(F.sum('count').alias('total'),F.max('count').alias('max_count'),
                        F.avg('count').alias('mean_count'),F.stddev_pop('count').alias('stdev_count'),
                        F.count('*').alias('distinct_keys')).first().asDict()
        top=freqs.orderBy(F.desc('count')).limit(10).collect()
        output={"total":int(stats['total']), "distinct_keys":int(stats['distinct_keys']),
                "largest_key_count":int(stats['max_count']),
                "largest_key_fraction":round(stats['max_count']/stats['total'],6),
                "top_10_fraction":round(sum(int(r['count']) for r in top)/stats['total'],6),
                "count_coefficient_of_variation": round(stats['stdev_count']/stats['mean_count'],4) if stats['mean_count'] else None,
                "top_10_keys":[{'key':int(r['key']),'count':int(r['count'])} for r in top]}
        (data/'audit.json').write_text(json.dumps(output,indent=2))
        print(json.dumps(output,indent=2))
    finally:
        spark.stop()

if __name__=="__main__":main()
