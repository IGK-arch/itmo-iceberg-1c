"""Storage and catalog operations shared by ingestion, processing and inspection."""
import csv
import hashlib
import json
import os
from itertools import islice
from pathlib import Path

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.config import Config
from botocore.exceptions import ClientError
from pyiceberg.catalog import load_catalog

ROOT = Path(__file__).resolve().parent
TABLES = {'bronze': 'bronze.vacancies', 'silver': 'silver.vacancies_1c', 'gold': 'gold.skill_salary'}
RUN_LOG = ROOT / 'evidence'


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


class Warehouse:
    def __init__(self, state, bucket, prefix):
        state.mkdir(parents=True, exist_ok=True)
        endpoint = os.environ.get('S3_ENDPOINT', 'http://127.0.0.1:19060')
        access = os.environ['RUSTFS_ACCESS_KEY']
        secret = os.environ['RUSTFS_SECRET_KEY']
        self.bucket = bucket
        self.prefix = prefix
        self.s3 = boto3.client('s3', endpoint_url=endpoint, aws_access_key_id=access,
                              aws_secret_access_key=secret, region_name='us-east-1',
                              config=Config(s3={'addressing_style': 'path'},
                                            request_checksum_calculation='when_required',
                                            response_checksum_validation='when_required'))
        self.catalog = load_catalog(
            'lakehouse', type='sql', uri=f'sqlite:///{state / "catalog.sqlite"}',
            warehouse=f's3://{bucket}/{prefix}', **{
                's3.endpoint': endpoint,
                's3.access-key-id': access,
                's3.secret-access-key': secret,
                's3.region': 'us-east-1',
                's3.force-virtual-addressing': 'false',
            })

    def prepare(self):
        try:
            self.s3.head_bucket(Bucket=self.bucket)
        except ClientError as error:
            if error.response['ResponseMetadata']['HTTPStatusCode'] != 404:
                raise
            self.s3.create_bucket(Bucket=self.bucket)
        for layer in TABLES:
            self.catalog.create_namespace_if_not_exists(layer)

    def create(self, layer, schema, **options):
        return self.catalog.create_table(TABLES[layer], schema, **options,
                                         properties={'write.parquet.compression-codec': 'zstd'})

    def load(self, layer):
        return self.catalog.load_table(TABLES[layer])

    def inventory(self):
        pages = self.s3.get_paginator('list_objects_v2').paginate(Bucket=self.bucket, Prefix=self.prefix + '/')
        rows = [dict(key=obj['Key'], bytes=obj['Size']) for page in pages for obj in page.get('Contents', [])]
        write_json(RUN_LOG / 's3-objects.json', rows)
        return rows


def bronze(store, path):
    with path.open('rb') as raw:
        sha = sha256(raw)
    csv.field_size_limit(16 * 1024 * 1024)
    count = 0
    with path.open(encoding='utf-8-sig', newline='') as stream:
        reader = csv.reader(stream, strict=True)
        names = next(reader)
        schema = pa.schema([(name, pa.string()) for name in names])
        table = store.create('bronze', schema)
        while batch := list(islice(reader, 8000)):
            if any(len(row) != len(names) for row in batch):
                raise ValueError(f'Malformed CSV record after row {count}')
            table.append(pa.Table.from_arrays([pa.array(col, type=pa.string()) for col in zip(*batch)], schema=schema))
            count += len(batch)
            print(f'bronze: {count} rows written', flush=True)
    return {'rows': count, 'columns': names, 'sha256': sha, 'bytes': path.stat().st_size,
            'rows_in_iceberg': table.scan().count(), 'snapshot': table.current_snapshot().snapshot_id}


def sha256(stream):
    hasher = hashlib.sha256()
    for data in iter(lambda: stream.read(1024 * 1024), b''):
        hasher.update(data)
    return hasher.hexdigest()


def spark_read(table, spark, path, columns=None, snapshot_id=None):
    # PyIceberg selects the snapshot and projects its columns. Spark reads a temporary copy.
    parameters = {'snapshot_id': snapshot_id}
    if columns:
        parameters['selected_fields'] = tuple(columns)
    arrow = table.scan(**parameters).to_arrow_batch_reader()
    with pq.ParquetWriter(path, arrow.schema, compression='zstd') as parquet:
        for batch in arrow:
            parquet.write_batch(batch)
    return spark.read.parquet(str(path))


def spark_result(frame, path):
    # Only the compact transformed data cross from Spark back into PyIceberg.
    frame.write.mode('overwrite').parquet(str(path))
    return pq.read_table(path)
