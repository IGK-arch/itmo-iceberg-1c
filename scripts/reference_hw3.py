"""Extract frequency leaders and their original salary statistics from lab 3."""
import argparse
import csv
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('lab3', type=Path)
    args = parser.parse_args()
    result = args.lab3 / 'results/optimized-1'
    metadata = json.loads((result / 'metadata.json').read_text(encoding='utf-8'))
    top = {}
    hashes = {}
    for size in (1, 2, 3):
        path = result / f'skills_{size}.csv'
        with path.open(encoding='utf-8', newline='') as stream:
            data = [(tuple(row[f'skill_{i}'] for i in range(1, size + 1)), int(row['count']))
                    for row in csv.DictReader(stream)]
        top.update({(size, *stack): {'skills': list(stack), 'size': size, 'vacancies': count, 'rank': rank}
                    for rank, (stack, count) in enumerate(sorted(data, key=lambda a: (-a[1], a[0]))[:10], 1)})
        hashes[str(size)] = hashlib.sha256(path.read_bytes()).hexdigest()
    with (args.lab3 / 'results/salary-combinations.csv').open(encoding='utf-8', newline='') as stream:
        for row in csv.DictReader(stream):
            size = int(row['stack_size'])
            key = (size, *(row[f'skill_{i}'] for i in range(1, size + 1)))
            if key in top:
                assert top[key]['vacancies'] == int(row['vacancies'])
                top[key].update(salary_vacancies=int(row['salary_vacancies']),
                                median_salary=float(row['median_salary']) if row['median_salary'] else None)
    assert len(top) == 30 and all('salary_vacancies' in row for row in top.values())
    keys = ['input_sha256', 'rows_read', 'selected_vacancies', 'selected_ids_sha256', 'emitted_by_stack_size']
    reference = {key: metadata[key] for key in keys}
    reference.update(result_sha256=hashes, top10=list(top.values()))
    (ROOT / 'reference/hw3.json').write_text(json.dumps(reference, ensure_ascii=False, indent=2) + '\n',
                                           encoding='utf-8')
    print('30 original stacks, 3 full CSV hashes, original salary coverage and median')


if __name__ == '__main__':
    main()
