import json
import os
from datetime import date
from decimal import Decimal

import psycopg
from pyflink.common import Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource
from pyflink.datastream.functions import MapFunction, SinkFunction

from producer.data import DATE_FIELDS, DECIMAL_FIELDS, INTEGER_FIELDS


DIMENSIONS = {
    'customer': (
        'customer_first_name', 'customer_last_name', 'customer_age', 'customer_email',
        'customer_country', 'customer_postal_code', 'customer_pet_type', 'customer_pet_name',
        'customer_pet_breed',
    ),
    'seller': (
        'seller_first_name', 'seller_last_name', 'seller_email', 'seller_country',
        'seller_postal_code',
    ),
    'product': (
        'product_name', 'product_category', 'product_price', 'product_quantity', 'pet_category',
        'product_weight', 'product_color', 'product_size', 'product_brand', 'product_material',
        'product_description', 'product_rating', 'product_reviews', 'product_release_date',
        'product_expiry_date',
    ),
    'store': (
        'store_name', 'store_location', 'store_city', 'store_state', 'store_country',
        'store_phone', 'store_email',
    ),
    'supplier': (
        'supplier_name', 'supplier_contact', 'supplier_email', 'supplier_phone',
        'supplier_address', 'supplier_city', 'supplier_country',
    ),
}

INSERT_DATE = '''
    INSERT INTO dwh.dim_date (date_key, sale_date, year, month, quarter)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (date_key) DO NOTHING
'''

UPSERT_FACT = '''
    INSERT INTO dwh.fact_sales (
        sale_id, customer_id, seller_id, product_id, store_id, supplier_id,
        date_key, sale_quantity, sale_total_price
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (sale_id) DO UPDATE SET
        sale_quantity = EXCLUDED.sale_quantity,
        sale_total_price = EXCLUDED.sale_total_price
'''

RECORD_PROGRESS = '''
    INSERT INTO dwh.ingest_progress (subtask, processed) VALUES (%s, 1)
    ON CONFLICT (subtask) DO UPDATE SET processed = dwh.ingest_progress.processed + 1
'''


def dimension_upsert(entity, attributes):
    key = f'{entity}_id'
    columns = ', '.join((key, *attributes))
    placeholders = ', '.join(['%s'] * (1 + len(attributes)))
    updates = ', '.join(f'{attribute} = EXCLUDED.{attribute}' for attribute in attributes)
    return f'''
        INSERT INTO dwh.dim_{entity} ({columns}) VALUES ({placeholders})
        ON CONFLICT ({key}) DO UPDATE SET {updates}
    '''


def database_value(field, value):
    if value is None:
        return None
    if field in INTEGER_FIELDS:
        return int(value)
    if field in DECIMAL_FIELDS:
        return Decimal(value)
    if field in DATE_FIELDS:
        return date.fromisoformat(value)
    return value.strip()


class StoreSale(MapFunction):
    """Write the entire sale and its dimensions in one PostgreSQL transaction."""

    def open(self, runtime_context):
        self.subtask = runtime_context.get_index_of_this_subtask()
        self.dimension_statements = [
            (dimension_upsert(entity, fields), fields) for entity, fields in DIMENSIONS.items()
        ]
        self.connection = psycopg.connect(os.environ['PG_DSN'], autocommit=True)

    def map(self, message):
        event = json.loads(message, parse_float=Decimal)
        sale_id = event['source_id']
        if type(sale_id) is not int or not 1 <= sale_id <= 10000:
            raise ValueError(f'Invalid source_id: {sale_id!r}')
        day = date.fromisoformat(event['sale_date'])
        date_key = day.year * 10000 + day.month * 100 + day.day
        quarter = (day.month - 1) // 3 + 1

        with self.connection.transaction(), self.connection.cursor() as cursor:
            cursor.execute(INSERT_DATE, (date_key, day, day.year, day.month, quarter))
            for statement, fields in self.dimension_statements:
                values = [database_value(field, event[field]) for field in fields]
                cursor.execute(statement, (sale_id, *values))
            fact = (sale_id,) * 6 + (
                date_key, int(event['sale_quantity']), Decimal(event['sale_total_price']),
            )
            cursor.execute(UPSERT_FACT, fact)
            cursor.execute(RECORD_PROGRESS, (self.subtask,))
        return sale_id

    def close(self):
        self.connection.close()


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(5000)
    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(os.environ.get('KAFKA_BOOTSTRAP', 'kafka:9092'))
        .set_topics('sales')
        .set_group_id('sales-star-v1')
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )
    committed = (
        env.from_source(source, WatermarkStrategy.no_watermarks(), 'Kafka JSON sales')
        .uid('sales-kafka-source')
        .map(StoreSale(), output_type=Types.LONG())
        .name('Transactional PostgreSQL star')
        .uid('postgres-star-writer')
    )
    # The writer already persisted the event. No downstream consumer needs its ID.
    committed.add_sink(SinkFunction('org.apache.flink.streaming.api.functions.sink.DiscardingSink'))
    env.execute('Kafka to PostgreSQL star')


if __name__ == '__main__':
    main()
