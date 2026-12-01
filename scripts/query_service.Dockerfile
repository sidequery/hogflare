FROM rust:1-trixie AS build
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src src
COPY assets assets
RUN cargo build --locked --release --bin query_service

FROM ghcr.io/astral-sh/uv:0.13.7 AS uv
FROM python:3.13-slim-trixie
RUN apt-get update && apt-get install -y --no-install-recommends git libssl3t64 ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=uv /uv /usr/local/bin/uv
COPY --from=build /build/target/release/query_service /usr/local/bin/query_service
WORKDIR /app
COPY scripts/*.py scripts/
COPY models models
ENV HOGFLARE_APP_DIR=/app HOGFLARE_QUERY_ADDR=0.0.0.0:4871 HOGFLARE_ANALYTICS_PYTHON=/opt/analytics/bin/python \
    HOGFLARE_ANALYTICS_PREAGG_DATABASE=/data/analytics.duckdb HOGFLARE_SOURCEMAPS_DIR=/data/sourcemaps \
    HOGFLARE_RELEASES_DATABASE=/data/releases.sqlite3 UV_CACHE_DIR=/opt/uv-cache UV_PYTHON_DOWNLOADS=never HOME=/home/hogflare
RUN useradd --uid 10001 --create-home hogflare && mkdir /data /opt/uv-cache /opt/analytics && chown hogflare /data /opt/uv-cache /opt/analytics
USER hogflare
RUN cp scripts/product_analytics_sidemantic.py /tmp/analytics.py \
    && uv export --script /tmp/analytics.py --no-hashes -o /tmp/requirements.txt \
    && uv venv /opt/analytics && uv pip sync --python /opt/analytics/bin/python /tmp/requirements.txt \
    && /opt/analytics/bin/python -c 'import duckdb; con = duckdb.connect(); con.execute("INSTALL httpfs"); con.execute("INSTALL iceberg")'
ENV UV_OFFLINE=1
EXPOSE 4871
CMD ["query_service"]
