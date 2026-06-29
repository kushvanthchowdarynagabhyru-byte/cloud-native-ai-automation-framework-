# ── Build stage ───────────────────────────────────────────────────────────────
FROM python:3.12-slim AS builder

WORKDIR /build
COPY requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt

# ── Runtime stage ─────────────────────────────────────────────────────────────
FROM python:3.12-slim

LABEL org.opencontainers.image.title="Cloud-Native AI Automation Framework"
LABEL org.opencontainers.image.version="1.0.0"

# Non-root user for security
RUN useradd -m -u 1001 framework
USER framework
WORKDIR /app

COPY --from=builder /install /usr/local
COPY --chown=framework:framework . .

# Runtime config via environment variables
ENV LOG_LEVEL=INFO \
    API__HOST=0.0.0.0 \
    API__PORT=8080 \
    EVENT_BUS__BACKEND=in-memory \
    PYTHONPATH=/app \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8080/health')"

CMD ["python", "-m", "src.main"]
