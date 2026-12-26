FROM python:3.15.3-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

RUN addgroup --system app && adduser --system --ingroup app app

COPY requirements.txt .
RUN python -m pip install --no-cache-dir --requirement requirements.txt

COPY adapter.py mock_source_api.py scheduler.py ./

USER app

CMD ["python", "adapter.py"]