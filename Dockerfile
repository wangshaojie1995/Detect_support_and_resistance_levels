FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DENSITY_SR_DATA_DIR=/klines \
    DENSITY_SR_STATE_FILE=/var/lib/density-sr/.data_dir.txt

WORKDIR /app
COPY requirements.txt ./
ARG PIP_INDEX_URL=https://pypi.org/simple
RUN python -m pip install --no-cache-dir -r requirements.txt

COPY app.py config.py LICENSE ./
COPY src/ src/
COPY static/ static/
COPY templates/ templates/
COPY data/ data/
RUN mkdir -p /klines /var/lib/density-sr /app/output \
    && chown 65534:65534 /var/lib/density-sr /app/output
USER 65534:65534

EXPOSE 5000
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s \
    CMD ["python", "-c", "from urllib.request import urlopen; urlopen('http://127.0.0.1:5000/api/health', timeout=3).close()"]
CMD ["waitress-serve", "--listen=0.0.0.0:5000", "app:app"]
