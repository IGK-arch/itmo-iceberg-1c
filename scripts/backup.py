"""Export the Silver and Gold catalog and objects, or restore them into RustFS."""
import argparse
import hashlib
import io
import json
import sqlite3
import sys
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZipFile

from botocore.exceptions import ClientError
from pyiceberg.expressions import NotNull

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from warehouse import TABLES, Warehouse

LAYERS = ('silver', 'gold')


def export(store, directory, archive):
    tables = [store.load(layer) for layer in LAYERS]
    with TemporaryDirectory(dir=directory) as work:
        catalog = Path(work) / 'catalog.sqlite'
        with closing(sqlite3.connect(directory / 'catalog.sqlite')) as source, closing(sqlite3.connect(catalog)) as copy:
            source.backup(copy)
            with copy:
                copy.execute('DELETE FROM iceberg_tables WHERE table_namespace NOT IN (?, ?)', LAYERS)
        manifest = {'bucket': store.bucket, 'prefix': store.prefix, 'objects': {}}
        archive.parent.mkdir(parents=True, exist_ok=True)
        with ZipFile(archive, 'w', compression=ZIP_DEFLATED) as out:
            out.write(catalog, 'catalog.sqlite')
            for table in tables:
                prefix = table.location().split('/', 3)[-1] + '/'
                pages = store.s3.get_paginator('list_objects_v2').paginate(Bucket=store.bucket, Prefix=prefix)
                for page in pages:
                    for entry in page.get('Contents', []):
                        key = entry['Key']
                        with store.s3.get_object(Bucket=store.bucket, Key=key)['Body'] as body:
                            data = body.read()
                        assert len(data) == entry['Size']
                        out.writestr('objects/' + key, data)
                        manifest['objects'][key] = hashlib.sha256(data).hexdigest()
            out.writestr('manifest.json', json.dumps(manifest, indent=2) + '\n')
        print(f'Archived {len(manifest["objects"])} objects plus the Silver and Gold SQLite catalog.')


def restore(archive, state):
    state.mkdir(parents=True, exist_ok=True)
    target = state / 'catalog.sqlite'
    if target.exists():
        raise FileExistsError(target)
    # Warehouse needs only the target S3 endpoint and credentials. Its staging catalog is disposable.
    with ZipFile(archive) as source, TemporaryDirectory(dir=state) as work:
        manifest = json.loads(source.read('manifest.json'))
        bucket, prefix = manifest['bucket'], manifest['prefix']
        store = Warehouse(Path(work), bucket, prefix)
        store.prepare()
        for key, digest in manifest['objects'].items():
            if not any(key.startswith(f'{prefix}/{layer}/{TABLES[layer].split(".")[1]}/') for layer in LAYERS):
                raise ValueError(f'Unexpected object key: {key}')
            data = source.read('objects/' + key)
            assert hashlib.sha256(data).hexdigest() == digest
            try:
                with store.s3.get_object(Bucket=bucket, Key=key)['Body'] as body:
                    if body.read() != data:
                        raise FileExistsError(f's3://{bucket}/{key}')
            except ClientError as error:
                if error.response['ResponseMetadata']['HTTPStatusCode'] != 404:
                    raise
                store.s3.put_object(Bucket=bucket, Key=key, Body=io.BytesIO(data), IfNoneMatch='*')
        with target.open('xb') as f:
            f.write(source.read('catalog.sqlite'))


def check(store):
    silver, gold = store.load('silver'), store.load('gold')
    print(f'Silver: {silver.scan().count():,} rows in {len(silver.inspect.partitions())} month partitions.')
    old = gold.snapshot_by_name('hw3').snapshot_id
    for label, snapshot in [('hw3', old), ('main', gold.current_snapshot().snapshot_id)]:
        rows = gold.scan(snapshot_id=snapshot).count()
        medians = gold.scan(snapshot_id=snapshot, row_filter=NotNull('median_salary')).count()
        print(f'Gold {label}: {rows:,} stacks, {medians:,} with salary median.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('export', 'restore', 'check'))
    parser.add_argument('archive', type=Path)
    parser.add_argument('--state', type=Path, default=ROOT / 'tmp')
    parser.add_argument('--bucket', default='itmo-j3312-lakehouse')
    parser.add_argument('--prefix', default='lab6')
    args = parser.parse_args()
    if args.action == 'export':
        export(Warehouse(args.state.resolve(), args.bucket, args.prefix), args.state, args.archive)
    elif args.action == 'restore':
        restore(args.archive, args.state.resolve())
    else:
        with ZipFile(args.archive) as source:
            manifest = json.loads(source.read('manifest.json'))
        check(Warehouse(args.state.resolve(), manifest['bucket'], manifest['prefix']))


if __name__ == '__main__':
    main()
