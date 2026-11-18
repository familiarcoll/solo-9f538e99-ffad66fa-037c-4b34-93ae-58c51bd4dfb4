FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /srv

RUN pip install \
        fastapi==0.115.6 \
        uvicorn[standard]==0.34.0 \
        httpx==0.28.1

COPY gateway /srv/gateway

EXPOSE 8000

# One worker only: the upstream limiter is per-process state.
CMD ["uvicorn", "gateway.app:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
