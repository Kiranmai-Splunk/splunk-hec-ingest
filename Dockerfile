FROM python:3.12-slim
RUN useradd --create-home --uid 10001 app
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir . && mkdir -p /data && chown app /data
USER app
ENV CHECKPOINT_FILE=/data/.checkpoint.json
VOLUME ["/data"]
ENTRYPOINT ["hec-ingest"]
