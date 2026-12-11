"""Print short excerpts from the saved evidence for terminal review."""
import argparse
import json
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def load(name):
    return json.loads((ROOT / name).read_text(encoding='utf-8'))


def layers():
    bronze = load('evidence/bronze.json')
    tables = load('evidence/tables.json')
    print(f'CSV bytes: {bronze["bytes"]:,}')
    print(f'Bronze Iceberg rows: {tables["bronze"]["rows"]:,}')
    print('Columns:', len(tables['bronze']['schema']),
          '| types:', ', '.join(sorted(set(tables['bronze']['schema'].values()))))
    print('Input SHA-256:', bronze['sha256'])
    silver = load('evidence/silver.json')
    print('Silver rows:', f'{silver["rows_in_iceberg"]:,}')
    print('Silver partition spec:', silver['partition_spec'].replace('\n', ' '))
    for row in sorted(silver['partitions'], key=lambda row: row['partition']['published_month']):
        months = row['partition']['published_month']
        print(f'{1970 + months//12:04d}-{months%12+1:02d}: {row["record_count"]:5,} rows')


def quality():
    s = load('evidence/silver.json')
    for key in ('qa_missing_key', 'qa_date', 'qa_snapshot_date', 'qa_skills', 'qa_duplicate', 'qa_bad_bounds', 'empty_skills'):
        print(f'{key:<21} {s[key]:>6,}')
    print()
    print('Silver salary status')
    for key, count in sorted(s['salary_status'].items()):
        print(f'{key:<21} {count:>6,}')


def compare():
    match = load('evidence/hw3-match.json')
    top = load('results/top30.json')
    print('size   distinct stacks    stack occurrences   HW3 SHA-256 match')
    for size, summary in match.items():
        equals = summary['sha256'] == load('reference/hw3.json')['result_sha256'][size]
        print(f'{size:>4} {summary["stacks"]:>16,} {summary["occurrences"]:>20,}   {equals}')
    print()
    print('Top-10 frequency and control median, each stack size')
    for size in (1, 2, 3):
        matching = [r for r in top if r['size'] == size and r['median_salary'] == r['spark_hw3_median']]
        print(f'k={size}: {len(matching)}/10')


def snapshots():
    hist = load('evidence/snapshots.json')
    results = load('results/snapshot-comparison.json')
    print('ICEBERG HISTORY / gold.skill_salary')
    print('UTC timestamp              snapshot id         parent id            operation     ref')
    for s in hist['snapshots']:
        label = 'hw3' if s['snapshot_id'] == hist['tagged'] else ('main' if s['snapshot_id'] == hist['current'] else '')
        parent = s['parent_id'] or '-'
        print(f'{s["committed_at"][:19]:25}  {s["snapshot_id"]:19} {parent!s:>20} '
              f'{s["operation"]:>12}     {label}')
    print()
    print('Gold query           distinct stacks     median >=30       median >=10')
    for g in results['groups']:
        print(f'k={g["stack_size"]} {g["stacks"]:31,} {g["with_median_hw3"]:15,} {g["with_median_now"]:17,}')
    print('Changed historical medians:', results['changed_old_medians'], '| Changed counts:', results['count_changes'])


def objects():
    tables = load('evidence/tables.json')
    inventory = load('evidence/s3-objects.json')
    print('Objects returned by S3 ListObjectsV2')
    for layer, tab in tables.items():
        prefix = tab['location'].split('/', 3)[-1] + '/'
        files = [Path(row['key']) for row in inventory if row['key'].startswith(prefix)]
        counts = Counter(f.suffix for f in files)
        print(tab['location'])
        print('  ', ', '.join(f'{counts[ext]} {ext}' for ext in ('.parquet', '.avro', '.json')))
        for suffix in ('.parquet', '.avro', '.json'):
            print('  ', next(p.as_posix()[len(prefix):] for p in files if p.suffix == suffix))


if __name__ == '__main__':
    commands = {f.__name__: f for f in (layers, quality, compare, snapshots, objects)}
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('section', choices=commands)
    commands[cli.parse_args().section]()
