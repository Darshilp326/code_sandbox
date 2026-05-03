FROM python:3.11-slim

# Install system dependencies for running diverse code
RUN apt-get update && apt-get install -y --no-install-recommends \
    bash curl wget git jq \
    iptables iproute2 \
    nodejs npm \
    asciinema \
    && rm -rf /var/lib/apt/lists/*

# Create non-root sandbox user but keep root for iptables setup in entrypoint
RUN useradd -m -u 1000 sandbox

WORKDIR /app
COPY runner.py .
COPY entrypoint.sh .
RUN chmod +x entrypoint.sh

# Workspace dir (will be owned by sandbox user after entrypoint)
RUN mkdir -p /workspace && chmod 777 /workspace

ENTRYPOINT ["/app/entrypoint.sh"]
