FROM python:3.11-slim-bookworm

# git is required for all Git plumbing; curl + ca-certificates for the
# container healthcheck and outbound HTTPS if SOURCE_URL points at a remote.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        git \
        curl \
        ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Install dependencies first for better layer caching.
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r /app/requirements.txt

COPY app /app/app

# Defaults for the compose deployment; all can be overridden via environment.
ENV APP_HOST=0.0.0.0 \
    APP_PORT=8080 \
    DATA_DIR=/data \
    SOURCE_REPO=/data/source-repo \
    SOURCE_URL=file:///data/source-repo \
    WORKER_CONCURRENCY=4 \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    GIT_TERMINAL_PROMPT=0 \
    GIT_CONFIG_COUNT=3 \
    GIT_CONFIG_KEY_0=uploadpack.allowFilter \
    GIT_CONFIG_VALUE_0=true \
    GIT_CONFIG_KEY_1=uploadpack.allowReachableSHA1InWant \
    GIT_CONFIG_VALUE_1=true \
    GIT_CONFIG_KEY_2=uploadpack.allowAnySHA1InWant \
    GIT_CONFIG_VALUE_2=true

EXPOSE 8080

HEALTHCHECK --interval=5s --timeout=5s --start-period=20s --retries=20 \
    CMD curl -fsS http://127.0.0.1:8080/healthz || exit 1

# Single uvicorn process (the Store is an in-process JSON store with a thread
# pool; scale horizontally only after moving state to a shared database).
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8080"]
