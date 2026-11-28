"""Prepare natural Amazon All Beauty joins for the frozen SkewShield runner.
Run from repository root. Never overwrite an existing prepared dataset.
"""
import json
import math
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

raw = Path('data/amazon/raw')
out = Path('data/amazon/all_beauty_prepared')
if out.exists():
    raise SystemExit(f'{out} already exists; refusing to overwrite.')
for name in ('reviews.parquet', 'products.parquet'):
    if not (raw / name).is_file():
        raise SystemExit(f'Missing {raw / name}')

spark = (SparkSession.builder.master('local[4]')
         .appName('SkewShield-Amazon-Prepare')
         .config('spark.ui.enabled', 'false')
         .config('spark.sql.shuffle.partitions', '64').getOrCreate())
spark.sparkContext.setLogLevel('WARN')
try:
    reviews = spark.read.parquet(str(raw / 'reviews.parquet'))
    products = spark.read.parquet(str(raw / 'products.parquet'))
    for df in (reviews, products):
        if df.filter(F.col('parent_asin').isNull() | ~F.col('parent_asin').rlike('^[A-Z0-9]{10}$')).limit(1).count():
            raise ValueError('Unexpected ASIN format; numeric encoding needs review.')
    def key():
        return F.conv(F.col('parent_asin'), 36, 10).cast('long')

    # Stable fingerprint used as the salting input; retain every source review,
    # including duplicates. A hash is not guaranteed to be a unique review ID.
    left = reviews.select(
        key().alias('key'),
        F.xxhash64('parent_asin', 'asin', 'user_id', 'timestamp', 'rating', 'title', 'text').alias('review_id'),
        F.coalesce(F.col('text'), F.lit('')).alias('fact_payload'))
    right = products.select(
        key().alias('key'),
        F.coalesce(F.col('title'), F.lit('')).alias('product_name'),
        F.to_json(F.struct('description', 'features', 'details')).alias('dim_payload'))

    nr, np = left.count(), right.count()
    if (nr, np) != (701528, 112590):
        raise ValueError(f'Unexpected source counts: {nr}, {np}')
    if right.select('key').distinct().count() != np:
        raise ValueError('Encoded metadata keys are not unique.')
    if left.select('key').distinct().count() != 112565:
        raise ValueError('Encoded review key count differs from source audit.')
    top = left.groupBy('key').count().orderBy(F.desc('count'), F.asc('key')).first()
    if top['count'] != 1962:
        raise ValueError('Hot-key frequency changed during preparation.')
    def avg_bytes(df, col):
        value = df.agg(F.avg(F.length(F.encode(F.col(col), 'UTF-8')))).first()[0]
        return max(1, math.ceil(value))
    manifest = {
        'dataset_type': 'real Amazon Reviews 2023 All Beauty; projected review and product fields; original key frequencies preserved',
        'source': 'McAuley-Lab/Amazon-Reviews-2023',
        'source_revision': 'cc1738074a1806e611755be24d10d9a7ee0926c4',
        'fact_rows': nr, 'distinct_keys': np,
        'distinct_reviewed_keys': 112565,
        'requested_hot_fraction': None,
        'observed_hot_fraction': top['count'] / nr,
        'hot_key': int(top['key']), 'hot_key_source_asin': 'B085BB7B1M',
        'hot_key_count': int(top['count']),
        'fact_payload_bytes': avg_bytes(left, 'fact_payload'),
        'dimension_payload_bytes': avg_bytes(right, 'dim_payload'),
        'notice': 'Payload byte proxies are rounded-up mean UTF-8 field lengths, not full row or shuffle sizes. Join signature uses character lengths. ASINs encoded exactly as base-36 integers; review_id is a deterministic hash, not a guaranteed unique identifier.'
    }
    out.mkdir(parents=True, exist_ok=False)
    left.write.mode('errorifexists').parquet(str(out / 'reviews'))
    right.write.mode('errorifexists').parquet(str(out / 'products'))
    # Independent reference signature over the materialized inputs.
    l = spark.read.parquet(str(out / 'reviews'))
    r = spark.read.parquet(str(out / 'products'))
    expected = l.join(r, 'key', 'inner').agg(
        F.count('*').alias('output_rows'),
        F.sum(F.pmod(F.xxhash64('review_id', 'product_name'), F.lit(1000003))).alias('checksum'),
        F.sum(F.length('fact_payload') + F.length('dim_payload')).alias('payload_length_sum')).first().asDict()
    if expected['output_rows'] != nr:
        raise ValueError('Prepared join did not preserve all source review matches.')
    manifest['reference_signature'] = expected
    (out / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    print(json.dumps(manifest, indent=2))
    print('AMAZON PREPARATION PASS')
finally:
    spark.stop()
