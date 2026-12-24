# The connector as a small web service. Build from the repo root:
#   docker build -f connector/Dockerfile -t atlas-connector .
FROM python:3.12-slim
WORKDIR /srv/connector
COPY connector/requirements.txt .
RUN pip install --no-cache-dir --require-hashes -r requirements.txt
COPY connector/atlas_mcp.py connector/hosted.py ./
COPY app/assets/img/favicon.svg app/assets/img/apple-touch-icon.png app/assets/img/icon-128.png app/assets/img/favicon.ico /srv/icons/
COPY app/data/warehouse /srv/warehouse
ENV ATLAS_HOST=0.0.0.0 ATLAS_PROXY_HOPS=1 ATLAS_ICONS=/srv/icons PYTHONUNBUFFERED=1
USER nobody
CMD ["python", "hosted.py"]
