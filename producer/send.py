import argparse
import json
import os
import time

from confluent_kafka import Producer
from producer.data import events


def send(delay_ms=0):
    producer = Producer({'bootstrap.servers': os.environ.get('KAFKA_BOOTSTRAP', 'kafka:9092'),
                         'enable.idempotence': True, 'acks': 'all'})
    errors = []
    def delivered(error, _message):
        if error:
            errors.append(str(error))
    count = 0
    for event in events():
        while True:
            try:
                producer.produce('sales', key=str(event['source_id']),
                                 value=json.dumps(event, ensure_ascii=False), on_delivery=delivered)
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
        count += 1
        if delay_ms:
            time.sleep(delay_ms / 1000)
    remaining = producer.flush(120)
    if errors or remaining:
        raise RuntimeError(f'Kafka delivery failed: {errors[:3]}, pending={remaining}')
    print(f'Kafka acknowledged {count} JSON records', flush=True)
    return count


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--delay-ms', type=float, default=0)
    args = parser.parse_args()
    send(args.delay_ms)
