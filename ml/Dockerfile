# =============================================================================
# ML Training Pipeline — Multi-Stage Docker Build
# =============================================================================
# Stage 1: Build — install dependencies
# Stage 2: Runtime — slim image for training execution
# =============================================================================

# ---------------------------------------------------------------------------
# Stage 1: Builder
# ---------------------------------------------------------------------------
FROM python:3.11-slim AS builder

WORKDIR /build

# System deps for numpy/scipy/tensorflow compilation
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libhdf5-dev \
    pkg-config \
    && rm -rf /var/lib/apt/lists/*

COPY ml/requirements.txt /build/requirements.txt

RUN pip install --no-cache-dir --prefix=/install -r requirements.txt

# ---------------------------------------------------------------------------
# Stage 2: Runtime
# ---------------------------------------------------------------------------
FROM python:3.11-slim AS runtime

LABEL maintainer="self-healing-infra"
LABEL component="ml-pipeline"

# Runtime system deps
RUN apt-get update && apt-get install -y --no-install-recommends \
    libhdf5-103-1 \
    libgomp1 \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copy installed packages
COPY --from=builder /install /usr/local

# Create non-root user
RUN groupadd -r mluser && useradd -r -g mluser -d /app -s /sbin/nologin mluser

WORKDIR /app

# Copy ML code
COPY ml/ /app/ml/
COPY services/shared/ /app/services/shared/

# Ensure output directories exist
RUN mkdir -p /app/ml/artifacts \
             /app/ml/training/data \
             /app/ml/models \
    && chown -R mluser:mluser /app

# Environment
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app \
    TF_CPP_MIN_LOG_LEVEL=2

USER mluser

# Healthcheck — verify Python and key imports work
HEALTHCHECK --interval=30s --timeout=10s --retries=3 \
    CMD python -c "import sklearn; import tensorflow; print('ok')" || exit 1

# Default: run the pipeline orchestrator
ENTRYPOINT ["python", "-m", "ml.pipeline.orchestrator"]
