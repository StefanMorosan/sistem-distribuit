# Imagine unică pentru toate serviciile Python; fiecare serviciu își alege comanda în compose.yaml.
# BASE_IMAGE poate fi schimbată la build (de ex. o oglindă internă a registrului).
ARG BASE_IMAGE=python:3.13-slim
FROM ${BASE_IMAGE}

ARG SDS_VERSION=dev
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONPATH=/app/src \
    SDS_VERSION=${SDS_VERSION} \
    SDS_BIND_HOST=0.0.0.0 \
    SDS_BROKER_DB=/data/broker.db \
    SDS_ORDERS_DB=/data/orders.db \
    SDS_PAYMENT_DB=/data/payments.db

WORKDIR /app

# Dependențele într-un strat separat: se reconstruiesc doar când se schimbă requirements.txt.
COPY requirements.txt ./
RUN pip install -r requirements.txt

# /data este punctul de montare al volumelor; trebuie să aparțină utilizatorului fără privilegii.
# Creat cu Python, nu cu mkdir/chown, ca imaginea să nu depindă de utilitarele din imaginea de bază.
RUN ["python", "-c", "import os; os.makedirs('/data', exist_ok=True); os.chown('/data', 10001, 10001)"]

COPY src/ ./src/

# Fără root în runtime. Fără secrete în imagine: tokenul vine la rulare, din /run/secrets.
USER 10001:10001

LABEL org.opencontainers.image.title="sistem-distribuit" \
      org.opencontainers.image.version="${SDS_VERSION}"

# Implicit: Order API. Fiecare serviciu din compose.yaml are propriul healthcheck.
EXPOSE 8001
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD ["python", "-m", "sds.healthcheck", "http://127.0.0.1:8001/health/live"]
CMD ["python", "-m", "sds.order_api"]
