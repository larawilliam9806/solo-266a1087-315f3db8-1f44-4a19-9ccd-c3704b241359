FROM python:3.11-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Install dependencies first for better layer caching.
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# Application code.
COPY app /app/app

EXPOSE 8000

HEALTHCHECK --interval=5s --timeout=3s --start-period=3s --retries=10 \
    CMD python3 -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2).status == 200 else 1)"

# The Compose file supplies ZONE_CAPACITIES / timeouts for the small demo.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
