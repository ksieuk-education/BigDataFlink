FROM python:3.11-slim
RUN pip install --no-cache-dir 'confluent-kafka==2.8.2' 'psycopg[binary]==3.2.6'
WORKDIR /app
COPY producer /app/producer
COPY scripts /app/scripts
ENV PYTHONPATH=/app
ENTRYPOINT ["python3", "/app/producer/send.py"]
