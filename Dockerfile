FROM python:3.12.16-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    # Lets every job import the pipeline package: python -m pipeline.extract.extract_statcast
    PYTHONPATH=/app

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY pipeline pipeline
COPY sql sql

CMD ["python", "--version"]
