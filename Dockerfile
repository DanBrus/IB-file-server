FROM python:3.11-slim

ARG STORAGE_DIR=/data

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    FILESERVER_STORAGE_DIR=${STORAGE_DIR} \
    FILESERVER_HOST=0.0.0.0 \
    FILESERVER_PORT=8081

WORKDIR /app

RUN pip install --no-cache-dir fastapi uvicorn python-multipart

COPY src ./src

RUN mkdir -p "$FILESERVER_STORAGE_DIR" \
    && useradd -m appuser \
    && chown -R appuser:appuser "$FILESERVER_STORAGE_DIR" /app

USER appuser

EXPOSE 8081

CMD ["python", "src/main.py"]
