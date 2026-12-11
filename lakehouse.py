"""Run the Iceberg lakehouse for variant 1 and verify the two Gold snapshots."""
import argparse
import csv
import hashlib
import io
import json
import os
import sqlite3
from datetime import date, datetime, timezone
from pathlib import Path

import pyiceberg
from pyiceberg.transforms import MonthTransform
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from transforms import COLUMNS, KEYS, cleaned, stack_stats, with_threshold
from warehouse import ROOT, RUN_LOG, TABLES, Warehouse, bronze, spark_read, spark_result, write_json

REF = ROOT / 'reference'
RESULTS = ROOT / 'results'
QA = ['qa_missing_key', 'qa_date', 'qa_snapshot_date', 'qa_skills', 'qa_duplicate', 'qa_bad_bounds']
FATAL_QA = ('qa_missing_key', 'qa_date', 'qa_skills', 'qa_duplicate')


def silver(store, spark, work, as_of):
    source = spark_read(store.load('bronze'), spark, work / 'bronze_projection.parquet', COLUMNS)
    frame = cleaned(source, spark, REF / 'cbr_rates.csv', as_of).cache()
    summary = frame.agg(F.count('*').alias('rows'),
                        *[F.sum(F.col(check).cast('int')).alias(check) for check in QA]).first().asDict()
    if any(summary[check] for check in FATAL_QA):
        write_json(RUN_LOG / 'silver-qa-failed.json', summary)
        raise ValueError(f'Structural quality check failed: {summary}')
    summary['salary_status'] = {row.salary_status: row['count'] for row in frame.groupBy('salary_status').count().collect()}
    summary['empty_skills'] = frame.where(F.size('skills') == 0).count()
    summary['salary_accepted'] = [row.asDict() for row in frame.where('salary_net_rub is not null').groupBy(
        'currency', 'gross').agg(F.count('*').alias('rows')).orderBy('currency', 'gross').collect()]
    ids = frame.select(F.concat_ws(':', 'source', 'vacancy_id').alias('id')).orderBy('id').collect()
    summary['ids_sha256'] = hashlib.sha256('\n'.join(r.id for r in ids).encode()).hexdigest()
    summary['as_of'] = as_of.isoformat()
    payload = spark_result(frame.withColumn('snapshot_date', F.when(
        ~F.col('qa_snapshot_date'), F.col('snapshot_date'))).withColumn(
        'invalid_snapshot_date', F.col('qa_snapshot_date')).drop(*QA), work / 'silver_payload')
    if store.catalog.table_exists(TABLES['silver']):
        table = store.load('silver')
    else:
        table = store.create('silver', payload.schema)
    if table.current_snapshot() is not None:
        # If a previous run stopped after commit, verify the existing snapshot before reusing it.
        order = [('source', 'ascending'), ('vacancy_id', 'ascending')]
        saved = table.scan().to_arrow().cast(payload.schema).sort_by(order)
        if not saved.equals(payload.sort_by(order)):
            raise ValueError('Silver differs from the computed rows. Use a new state directory and warehouse prefix.')
    else:
        # Use the Iceberg-assigned source field ID after table creation, before writing any rows.
        if not table.spec().fields:
            with table.update_spec() as update:
                update.add_field('published_at', MonthTransform(), 'published_month')
        table.append(payload)
    fields = table.spec().fields
    assert len(fields) == 1 and fields[0].source_id == table.schema().find_field('published_at').field_id
    assert fields[0].transform == MonthTransform()
    summary['partition_spec'] = str(table.spec())
    summary['rows_in_iceberg'] = table.scan().count()
    partitions = table.inspect.partitions().select(['partition', 'record_count', 'file_count'])
    summary['partitions'] = partitions.to_pylist()
    write_json(RUN_LOG / 'silver.json', summary)
    print('silver:', summary['rows'], 'rows,', len(summary['partitions']), 'month partitions', flush=True)


def reconcile(stats):
    ref = json.loads((REF / 'hw3.json').read_text(encoding='utf-8'))
    rank_window = Window.partitionBy('stack_size').orderBy(F.desc('vacancies'), 'skill_1', 'skill_2', 'skill_3')
    leaders = stats.withColumn('rank', F.row_number().over(rank_window)).where('rank <= 10')
    leaders = {(r.stack_size, r.rank): r for r in leaders.collect()}
    results = []
    for old in ref['top10']:
        row = leaders[old['size'], old['rank']]
        assert [row[f'skill_{i}'] for i in range(1, old['size'] + 1)] == old['skills']
        assert row.vacancies == old['vacancies']
        assert row.salary_vacancies_hw3 == old['salary_vacancies'] and row.median_hw3 == old['median_salary']
        results.append({**old, 'spark_hw3_vacancies': row.salary_vacancies_hw3,
                        'spark_hw3_median': row.median_hw3, 'new_salary_vacancies': row.salary_vacancies,
                        'median_at_30': row.median_net if row.salary_vacancies >= 30 else None,
                        'median_at_10': row.median_net if row.salary_vacancies >= 10 else None})
    write_json(RESULTS / 'top30.json', results)
    with (RESULTS / 'top30.csv').open('w', encoding='utf-8', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(results[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows({**row, 'skills': ' | '.join(row['skills'])} for row in results)

    hashes = {i: hashlib.sha256() for i in (1, 2, 3)}
    grouped = {i: {'stacks': 0, 'occurrences': 0} for i in hashes}
    line = io.StringIO(newline='')
    writer = csv.writer(line, lineterminator='\n')

    def update(size, values):
        writer.writerow(values)
        hashes[size].update(line.getvalue().encode())
        line.seek(0)
        line.truncate()

    for i in hashes:
        update(i, [*[f'skill_{j}' for j in range(1, i + 1)], 'count'])
    for row in stats.select(*KEYS, 'vacancies').orderBy(*KEYS).toLocalIterator():
        size = row.stack_size
        grouped[size]['stacks'] += 1
        grouped[size]['occurrences'] += row.vacancies
        update(size, [*[row[f'skill_{i}'] for i in range(1, size + 1)], row.vacancies])
    for size, summary in grouped.items():
        summary['sha256'] = hashes[size].hexdigest()
        assert summary['sha256'] == ref['result_sha256'][str(size)]
        assert summary['occurrences'] == ref['emitted_by_stack_size'][str(size)]
    write_json(RUN_LOG / 'hw3-match.json', grouped)
    print('hw3 control: 30/30 frequencies and salary statistics; 3/3 whole frequency CSV hashes', flush=True)


def gold(store, spark, work):
    source = spark_read(store.load('silver'), spark, work / 'silver_source.parquet').repartition(4)
    stats = stack_stats(source).persist()
    reconcile(stats)
    old = spark_result(with_threshold(stats, 30), work / 'gold_30')
    table = store.create('gold', old.schema)
    table.append(old, snapshot_properties={'min-salary-observations': '30'})
    table.manage_snapshots().create_tag(table.current_snapshot().snapshot_id, 'hw3').commit()
    new = spark_result(with_threshold(stats, 10), work / 'gold_10')
    table.overwrite(new, snapshot_properties={'min-salary-observations': '10'})
    stats.unpersist()
    print('gold: threshold 30 tagged hw3, current threshold 10', flush=True)


def query_snapshots(store, spark, work):
    table = store.load('gold')
    tagged = table.snapshot_by_name('hw3').snapshot_id
    current = table.current_snapshot().snapshot_id
    assert tagged != current
    snapshots = [{**row, 'committed_at': row['committed_at'].isoformat()}
                 for row in table.inspect.snapshots().to_pylist()]
    history = [{**row, 'made_current_at': row['made_current_at'].isoformat()}
               for row in table.inspect.history().to_pylist()]
    write_json(RUN_LOG / 'snapshots.json', dict(tag='hw3', tagged=tagged, current=current,
                                              snapshots=snapshots, history=history))
    old = spark_read(table, spark, work / 'query_hw3.parquet', snapshot_id=tagged)
    new = spark_read(table, spark, work / 'query_current.parquet')
    actual = [[int(r[i]) for i in range(1, 5)] for r in old.groupBy('stack_size').agg(
        F.count('*'), F.countDistinct(F.struct(*KEYS)), F.count('median_salary'),
        F.sum('vacancies')).orderBy('stack_size').collect()]
    assert all(r[0] == r[1] for r in actual)
    assert old.select(*KEYS, 'vacancies', 'salary_vacancies').exceptAll(
        new.select(*KEYS, 'vacancies', 'salary_vacancies')).count() == 0
    assert old.count() == new.count()
    a, b = old.alias('a'), new.alias('b')
    same = a.stack_size == b.stack_size
    for key in KEYS[1:]:
        same = same & a[key].eqNullSafe(b[key])
    joined = a.join(b, same).select(
        *[a[key] for key in KEYS], a.vacancies, a.salary_vacancies,
        a.median_salary.alias('hw3'), b.median_salary.alias('current'))
    assert joined.count() == old.count()
    invalid = joined.where(
        (F.col('hw3').isNotNull() != (F.col('salary_vacancies') >= 30)) |
        (F.col('current').isNotNull() != (F.col('salary_vacancies') >= 10)) |
        (F.col('hw3').isNotNull() & ~F.col('hw3').eqNullSafe(F.col('current'))))
    assert invalid.count() == 0
    added = joined.where('hw3 is null and current is not null')
    groups = [row.asDict() for row in joined.groupBy('stack_size').agg(
        F.count('*').alias('stacks'), F.count('hw3').alias('with_median_hw3'),
        F.count('current').alias('with_median_now')).orderBy('stack_size').collect()]
    window = Window.partitionBy('stack_size').orderBy(F.desc('vacancies'), *KEYS[1:])
    examples = [row.asDict() for row in added.withColumn('rank', F.row_number().over(window))
                .where('rank <= 3').orderBy('stack_size', 'rank').collect()]
    assert all(g['with_median_now'] > g['with_median_hw3'] for g in groups)
    write_json(RESULTS / 'snapshot-comparison.json', dict(groups=groups, examples=examples, changed_old_medians=0,
                                                         count_changes=0, keys_changed=0))
    for row in groups:
        print(row, flush=True)


def inventory(store, state):
    rows = store.inventory()
    layers = {}
    for layer, name in TABLES.items():
        table = store.load(layer)
        prefix = table.location().split('/', 3)[-1] + '/'
        files = [r for r in rows if r['key'].startswith(prefix)]
        layers[layer] = {'name': name, 'location': table.location(), 'rows': table.scan().count(),
                         'files': len(files), 'bytes': sum(f['bytes'] for f in files),
                         'parquets': sum(f['key'].endswith('.parquet') for f in files),
                         'metadata': table.metadata_location,
                         'schema': {field.name: str(field.field_type) for field in table.schema().fields}}
        assert layers[layer]['parquets'] > 0 and table.metadata_location.split('/', 3)[-1] in {r['key'] for r in files}
    write_json(RUN_LOG / 'tables.json', layers)
    with sqlite3.connect(state / 'catalog.sqlite') as db:
        rows = db.execute(
            'SELECT table_namespace, table_name, metadata_location FROM iceberg_tables ORDER BY table_namespace'
        ).fetchall()
    assert {f'{namespace}.{name}': location for namespace, name, location in rows} == {
        row['name']: row['metadata'] for row in layers.values()}
    write_json(RUN_LOG / 'catalog.json', [
        {'namespace': namespace, 'table': name, 'metadata': location} for namespace, name, location in rows])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--csv', type=Path, default=ROOT.parent / 'lab3-mapreduce/data/it_vacancies_2024.csv')
    parser.add_argument('--state', type=Path, default=ROOT / 'tmp')
    parser.add_argument('--work', type=Path, default=ROOT / 'tmp/work')
    parser.add_argument('--bucket', default='itmo-j3312-lakehouse')
    parser.add_argument('--prefix', default='lab6')
    parser.add_argument('--as-of', type=date.fromisoformat, default=datetime.now(timezone.utc).date())
    parser.add_argument('--stage', choices=['all', 'bronze', 'process', 'silver', 'gold', 'verify'], default='all',
                        help='process continues from an existing Bronze through Silver, Gold and verification')
    args = parser.parse_args()
    args.work.mkdir(parents=True, exist_ok=True)
    RUN_LOG.mkdir(exist_ok=True)
    RESULTS.mkdir(exist_ok=True)
    store = Warehouse(args.state.resolve(), args.bucket, args.prefix)
    ref = json.loads((REF / 'hw3.json').read_text(encoding='utf-8'))
    if args.stage in ('all', 'bronze'):
        store.prepare()
        summary = bronze(store, args.csv)
        assert summary['rows'] == summary['rows_in_iceberg'] == ref['rows_read']
        assert summary['sha256'] == ref['input_sha256']
        write_json(RUN_LOG / 'bronze.json', summary)
    if args.stage == 'bronze':
        return
    os.environ.setdefault('SPARK_LOCAL_IP', '127.0.0.1')
    spark = (SparkSession.builder.master('local[4]').appName('ITMO J3312 1C Lakehouse')
             .config('spark.driver.memory', '3g')
             .config('spark.local.dir', str(args.work.resolve()))
             .config('spark.ui.enabled', 'false')
             .config('spark.ui.showConsoleProgress', 'false')
             .config('spark.sql.shuffle.partitions', 12)
             .config('spark.sql.session.timeZone', 'UTC').getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    try:
        print(f'PySpark {spark.version} {spark.sparkContext.master}; PyIceberg {pyiceberg.__version__}', flush=True)
        if args.stage in ('all', 'process', 'silver'):
            silver(store, spark, args.work, args.as_of)
            summary = json.loads((RUN_LOG / 'silver.json').read_text(encoding='utf-8'))
            assert summary['rows'] == summary['rows_in_iceberg'] == ref['selected_vacancies']
            assert summary['ids_sha256'] == ref['selected_ids_sha256']
        if args.stage in ('all', 'process', 'gold'):
            gold(store, spark, args.work)
        if args.stage in ('all', 'process', 'verify'):
            query_snapshots(store, spark, args.work)
            inventory(store, args.state)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
