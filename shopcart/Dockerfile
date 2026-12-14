FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY scripts/ ./scripts/
COPY sql/ ./sql/
COPY tests/ ./tests/
COPY docs/ ./docs/
COPY README.md ./
COPY data/README.md ./data/README.md

RUN mkdir -p data/raw data/processed data/quarantine data/gold data/meta reports

CMD ["python", "-m", "scripts.scheduled_run", "--log-level", "INFO"]
