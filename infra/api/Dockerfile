FROM python:3.11.11-slim-bookworm
ENV PYTHONPATH=/opt/nexus/src PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /opt/nexus
COPY requirements-etl.txt .
RUN python -m pip install --no-cache-dir -r requirements-etl.txt
COPY src/nexus/ src/nexus/
COPY contracts/ contracts/
COPY docs/ docs/
COPY frontend/data/ frontend/data/
USER 10001:10001
HEALTHCHECK --interval=2s --timeout=3s --start-period=5s --retries=10 CMD ["python","-c","import json,urllib.request; r=json.load(urllib.request.urlopen('http://127.0.0.1:8765/health',timeout=2)); assert r['status']=='ready'"]
ENTRYPOINT ["python","-m","nexus.evidence_api","serve","--port","8765"]
