# FastAPI ingestion gateway
FROM python:3.11-slim

WORKDIR /app

# Layer dependencies before source for cache efficiency
COPY requirements-gateway.txt ./
RUN pip install --no-cache-dir -r requirements-gateway.txt

COPY src/ src/
COPY data/static/base_edges.json ./

EXPOSE 8000
CMD ["uvicorn", "src.api.gateway:app", "--host", "0.0.0.0", "--port", "8000", \
     "--workers", "4", "--loop", "uvloop", "--http", "httptools"]
