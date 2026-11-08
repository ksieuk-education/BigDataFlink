import os
import json
import time
import urllib.request
from datetime import date
from decimal import Decimal

import psycopg
from confluent_kafka import Consumer, TopicPartition
from psycopg.rows import dict_row
from producer.data import events, DECIMAL_FIELDS, DATE_FIELDS


def processed(pg):
    return pg.execute('SELECT coalesce(sum(processed),0) FROM dwh.ingest_progress').fetchone()[0]


def stream_ready():
    base = os.environ.get('FLINK_REST', 'http://jobmanager:8081')
    with urllib.request.urlopen(base + '/jobs/overview', timeout=10) as response:
        jobs = json.load(response)['jobs']
    if len(jobs) != 1 or jobs[0]['state'] != 'RUNNING':
        return False
    with urllib.request.urlopen(base + '/jobs/' + jobs[0]['jid'] + '/checkpoints', timeout=10) as response:
        if json.load(response)['counts']['completed'] < 1:
            return False
    consumer = Consumer({'bootstrap.servers': os.environ.get('KAFKA_BOOTSTRAP', 'kafka:9092'),
                         'group.id': 'sales-star-v1', 'enable.auto.commit': False})
    try:
        partitions = [TopicPartition('sales', p) for p in range(3)]
        committed = consumer.committed(partitions, timeout=10)
        return all(p.offset >= consumer.get_watermark_offsets(p, timeout=10)[1] for p in committed)
    finally:
        consumer.close()


def check(minimum=10000, timeout=360):
    with psycopg.connect(os.environ['PG_DSN'], autocommit=True) as pg:
        deadline = time.monotonic() + timeout
        while True:
            count = pg.execute('SELECT count(*) FROM dwh.fact_sales').fetchone()[0]
            total = processed(pg)
            if count == 10000 and total >= minimum and stream_ready():
                break
            if count > 10000 or time.monotonic() > deadline:
                raise AssertionError(f'Incomplete stream: {count} facts, {total} commits, expected >= {minimum}')
            print(f'Waiting for Flink: {count}/10000 facts, {total}/{minimum} committed events', flush=True)
            time.sleep(3)
        expected = {}
        for event in events():
            for name in DECIMAL_FIELDS:
                if event[name] is not None:
                    event[name] = Decimal(event[name])
            for name in DATE_FIELDS:
                if event[name] is not None:
                    event[name] = date.fromisoformat(event[name])
            expected[event['source_id']] = event
        query = '''SELECT f.sale_id AS source_id,c.*,se.*,p.*,s.*,u.*,d.sale_date,
            f.sale_quantity,f.sale_total_price
            FROM dwh.fact_sales f
            JOIN dwh.dim_customer c USING(customer_id)
            JOIN dwh.dim_seller se USING(seller_id)
            JOIN dwh.dim_product p USING(product_id)
            JOIN dwh.dim_store s USING(store_id)
            JOIN dwh.dim_supplier u USING(supplier_id)
            JOIN dwh.dim_date d USING(date_key)'''
        with pg.cursor(row_factory=dict_row) as cursor:
            rows = cursor.execute(query).fetchall()
        assert len(rows) == len(expected) == 10000
        seen = set()
        ignored = {'id','sale_customer_id','sale_seller_id','sale_product_id','source_file'}
        for row in rows:
            key = row['source_id']
            assert key not in seen, key
            seen.add(key)
            for name, value in expected[key].items():
                if name not in ignored:
                    assert row[name] == value, (key,name,row[name],value)
        totals = pg.execute('SELECT sum(sale_quantity),sum(sale_total_price) FROM dwh.fact_sales').fetchone()
        assert totals == (54623,Decimal('2529852.12')), totals
        print(f'OK: all 10000 facts and all dimension attributes match CSV; {total} committed messages; totals {totals}; job RUNNING, checkpoint complete, Kafka lag=0')


if __name__ == '__main__':
    check()
