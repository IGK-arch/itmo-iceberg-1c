"""Recompute the evidence in standard Python from the original CSV and CBR rates."""
import argparse
import bisect
import csv
import json
import re
import statistics
from collections import Counter, defaultdict
from decimal import Decimal, ROUND_HALF_UP
from itertools import combinations
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def load(name):
    return json.loads((ROOT / name).read_text(encoding='utf-8'))


def rates():
    out = defaultdict(list)
    with (ROOT / 'reference/cbr_rates.csv').open(encoding='utf-8', newline='') as stream:
        for r in csv.DictReader(stream):
            out[r['currency']].append((r['date'], Decimal(r['rub_per_unit'])))
    return {c: sorted(values) for c, values in out.items()}


def net(row, exchange):
    a = Decimal(row['salary_from']) if row['salary_from'] else None
    b = Decimal(row['salary_to']) if row['salary_to'] else None
    values = [v for v in (a, b) if v is not None]
    if not values:
        return 'missing', None
    if min(values) <= 0 or (a is not None and b is not None and a > b):
        return 'invalid_bounds', None
    if row['gross'] not in ('true', 'false'):
        return 'unknown_gross', None
    rub = sum(values) / len(values)
    currency = {'BYR': 'BYN'}.get(row['currency'], row['currency'])
    if currency not in ('RUR', 'RUB'):
        series = exchange.get(currency, [])
        position = bisect.bisect_right(series, (row['published_at'], Decimal('Infinity')))
        if not position:
            return 'unknown_currency', None
        rub *= series[position - 1][1]
    if row['gross'] == 'true':
        annual = rub * 12
        threshold = Decimal(5_000_000)
        tax = Decimal('0.13') * min(annual, threshold) + Decimal('0.15') * max(0, annual-threshold)
        rub -= tax / 12
    rub = rub.quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)
    if not 10_000 <= rub <= 2_000_000:
        return 'outside_range', None
    return 'ok', rub


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('csv', type=Path)
    cli.add_argument('--profile-only', action='store_true')
    args = cli.parse_args()
    fx = rates()
    regex = re.compile(r'программист|разработчик|developer|programmer', re.I)
    one_c = re.compile(r'1[сc]', re.I)
    excluded = re.compile(r'битрикс|bitrix|java[\s-]+developer', re.I)
    counts, statuses, months = Counter(), Counter(), Counter()
    salaries = defaultdict(list)
    invalid_snapshot = selected = rows = 0
    csv.field_size_limit(16 * 1024 * 1024)
    with args.csv.open(encoding='utf-8-sig', newline='') as stream:
        for row in csv.DictReader(stream, strict=True):
            rows += 1
            title = row['name']
            if not (row['role'] == 'Программист, разработчик' and one_c.search(title) and regex.search(title)
                    and not excluded.search(title)):
                continue
            selected += 1
            months[row['published_at'][:7]] += 1
            invalid_snapshot += not row['snapshot_date'] or row['snapshot_date'] < row['published_at']
            status, salary = net(row, fx)
            statuses[status] += 1
            skills = sorted({s.strip().lower() for s in row['key_skills'].split(';') if s.strip()})
            for size in (1, 2, 3):
                for stack in combinations(skills, size):
                    counts[stack] += 1
                    if salary is not None:
                        salaries[stack].append(salary)
    print('Bronze rows:', rows, '| Silver rows:', selected, '| distinct stacks:', len(counts))
    print('Salary status:', dict(statuses), '| earlier snapshot dates:', invalid_snapshot, '| months:', len(months))
    for size in (1, 2, 3):
        support = [len(salaries.get(stack, [])) for stack in counts if len(stack) == size]
        print(f'Size {size}: {sum(n >= 30 for n in support):,} medians at 30, {sum(n >= 10 for n in support):,} at 10')
    if args.profile_only:
        return
    bronze, silver = load('evidence/bronze.json'), load('evidence/silver.json')
    assert bronze['rows'] == bronze['rows_in_iceberg'] == rows
    assert silver['rows'] == silver['rows_in_iceberg'] == selected and silver['salary_status'] == statuses
    assert silver['qa_snapshot_date'] == invalid_snapshot
    for row in silver['partitions']:
        month = row['partition']['published_month']
        assert row['record_count'] == months[f'{1970 + month//12:04d}-{month%12+1:02d}']
    matched = load('results/snapshot-comparison.json')
    for row in matched['groups']:
        stacks = [stack for stack in counts if len(stack) == row['stack_size']]
        assert len(stacks) == row['stacks']
        assert sum(len(salaries.get(stack, [])) >= 30 for stack in stacks) == row['with_median_hw3']
        assert sum(len(salaries.get(stack, [])) >= 10 for stack in stacks) == row['with_median_now']
    for row in matched['examples']:
        stack = tuple(row[f'skill_{i}'] for i in range(1, row['stack_size'] + 1))
        assert len(salaries[stack]) == row['salary_vacancies'] and counts[stack] == row['vacancies']
        assert abs(float(statistics.median(salaries[stack])) - row['current']) < 1e-8
    for row in load('results/top30.json'):
        stack = tuple(row['skills'])
        assert counts[stack] == row['vacancies'] and len(salaries[stack]) == row['new_salary_vacancies']
        if len(salaries[stack]) >= 30:
            assert abs(float(statistics.median(salaries[stack])) - row['median_at_30']) < 1e-8
    print('Independent recomputation matched monthly partitions, salary coverage, all 30 leaders and both snapshot summaries.')


if __name__ == '__main__':
    main()
