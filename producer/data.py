"""Canonical, lossless CSV -> JSON conversion shared by producer and verifier."""
import csv
from datetime import datetime
from pathlib import Path

INTEGER_FIELDS = {'id', 'customer_age', 'product_quantity', 'sale_customer_id',
                  'sale_seller_id', 'sale_product_id', 'sale_quantity', 'product_reviews'}
DECIMAL_FIELDS = {'product_price', 'product_weight', 'product_rating', 'sale_total_price'}
DATE_FIELDS = {'sale_date', 'product_release_date', 'product_expiry_date'}


def events(directory='/data/mock'):
    seen = set()
    for index in range(10):
        path = Path(directory) / ('MOCK_DATA.csv' if index == 0 else f'MOCK_DATA ({index}).csv')
        with path.open(newline='', encoding='utf-8') as stream:
            rows = list(csv.DictReader(stream))
        if len(rows) != 1000:
            raise ValueError(f'{path}: expected 1000 records, got {len(rows)}')
        for row in rows:
            event = {}
            for name, raw in row.items():
                value = raw.strip()
                if value == '':
                    event[name] = None
                elif name in INTEGER_FIELDS:
                    event[name] = int(value)
                elif name in DATE_FIELDS:
                    event[name] = datetime.strptime(value, '%m/%d/%Y').date().isoformat()
                else:
                    # Decimal fields remain strings: no binary float rounding of money.
                    event[name] = value
            if not 1 <= event['id'] <= 1000:
                raise ValueError('CSV id is outside 1..1000')
            event['source_id'] = index * 1000 + event['id']
            event['source_file'] = path.name
            if event['source_id'] in seen:
                raise ValueError('Duplicate source_id')
            seen.add(event['source_id'])
            yield event
