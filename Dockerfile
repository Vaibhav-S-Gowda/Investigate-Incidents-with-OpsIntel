FROM python:3.13.18-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

RUN useradd --create-home --uid 10001 appuser

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY opsintel ./opsintel
COPY tests ./tests

USER appuser

CMD ["uvicorn", "opsintel.api:app", "--host", "0.0.0.0", "--port", "8000"]