"""Build the dated RUB-per-unit reference series from CBR's XML_dynamic API."""
import argparse
import csv
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime
from decimal import Decimal
from pathlib import Path

CURRENCIES = {'BYN': 'R01090B', 'KZT': 'R01335', 'USD': 'R01235'}
BASE = 'https://www.cbr.ru/scripts/XML_dynamic.asp'
ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--xml-dir', type=Path, help='Use previously downloaded XML files')
    args = parser.parse_args()
    with (ROOT / 'reference/cbr_rates.csv').open('w', encoding='utf-8', newline='') as stream:
        writer = csv.writer(stream, lineterminator='\n')
        writer.writerow(['date', 'currency', 'rub_per_unit'])
        for currency, code in CURRENCIES.items():
            path = f'{code}.xml'
            if args.xml_dir:
                root = ET.parse(args.xml_dir / path).getroot()
            else:
                url = f'{BASE}?date_req1=01/12/2023&date_req2=30/09/2024&VAL_NM_RQ={code}'
                with urllib.request.urlopen(url, timeout=30) as response:
                    root = ET.parse(response).getroot()
            entries = root.findall('Record')
            if root.attrib.get('ID') != code or not entries:
                raise ValueError(f'No CBR rates for {currency}')
            for entry in entries:
                date = datetime.strptime(entry.attrib['Date'], '%d.%m.%Y').date()
                nominal = Decimal(entry.findtext('Nominal'))
                amount = Decimal(entry.findtext('Value').replace(',', '.'))
                writer.writerow([date.isoformat(), currency, amount / nominal])
            print(f'{currency} {len(entries)} rates ({entries[0].attrib["Date"]} - {entries[-1].attrib["Date"]})')


if __name__ == '__main__':
    main()
