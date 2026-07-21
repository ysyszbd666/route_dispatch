FROM python:3.10-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY api_client.py k8s_scheduler.py main.py naming.py ./

RUN useradd --create-home --uid 10001 scheduler
USER scheduler

ENTRYPOINT ["python", "/app/main.py"]
