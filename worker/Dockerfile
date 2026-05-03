FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends docker.io \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Install dependencies (build context is project root)
COPY worker/requirements.txt requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# Copy packages — executor and observability may be overridden by volume mounts in dev
COPY executor/ ./executor/
COPY observability/ ./observability/
COPY worker/ ./worker/

# Run as module so Python resolves worker.* and executor.* relative to /app
CMD ["python", "-m", "worker.main"]
