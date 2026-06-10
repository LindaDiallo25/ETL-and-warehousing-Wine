FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir \
    kafka-python \
    snowflake-connector-python[pandas] \
    python-dotenv \
    pandas \
    snowflake-sqlalchemy \
    sqlalchemy

COPY . /app
ENV PYTHONPATH=/app

CMD ["bash"]
