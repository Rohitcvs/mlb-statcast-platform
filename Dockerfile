FROM python:3.12.16-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    # Lets every job import the shared common/ package: python extract/extract_statcast.py
    PYTHONPATH=/app

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY common common
COPY extract extract
COPY transform transform
COPY load load
COPY sql sql
COPY quality quality
COPY contracts contracts

CMD ["python", "--version"]
