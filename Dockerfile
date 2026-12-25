FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN groupadd --system app && useradd --system --gid app app
WORKDIR /app

COPY pyproject.toml README.md ./
COPY lakehouse/ ./lakehouse/
COPY data/ ./data/
COPY dags/ ./dags/

RUN mkdir -p /app/artifacts && chown -R app:app /app
USER app

ENTRYPOINT ["python", "-m", "lakehouse.cli"]
CMD ["run", "--input-dir", "data/batches", "--db", "/app/artifacts/lakehouse.db", "--report-dir", "/app/artifacts"]
