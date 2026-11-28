import os
import psycopg
from producer.send import send
from scripts.check import check, processed

with psycopg.connect(os.environ['PG_DSN'], autocommit=True) as pg:
    baseline = processed(pg)
count = send()
check(minimum=baseline+count)
print('OK: replay was fully consumed; no duplicate facts')
