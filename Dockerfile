FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim@sha256:e5b65587bce7de595f299855d7385fe7fca39b8a74baa261ba1b7147afa78e58 AS runtime

ARG UID=10001
ARG GID=10001

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PADDLEX_HOME=/opt/paddlex \
    PADDLE_HOME=/opt/paddle

RUN sed -i 's|http://deb.debian.org|https://deb.debian.org|g' /etc/apt/sources.list.d/debian.sources \
    && apt-get -o Acquire::Retries=5 -o Acquire::https::Timeout=30 update \
    && apt-get -o Acquire::Retries=5 -o Acquire::https::Timeout=30 install --no-install-recommends -y \
        fonts-noto-cjk \
        libgl1 \
        libglib2.0-0 \
        libgomp1 \
        libreoffice-calc \
        libreoffice-impress \
        libreoffice-writer \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid "${GID}" app \
    && useradd --uid "${UID}" --gid app --create-home --shell /usr/sbin/nologin app \
    && mkdir -p /app/data /app/work /opt/paddlex /opt/paddle \
    && chown -R app:app /app /opt/paddlex /opt/paddle

ENV UV_HTTP_RETRIES=5 \
    UV_HTTP_TIMEOUT=300

WORKDIR /app
COPY --chown=app:app pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --extra ocr --no-install-project

COPY --chown=app:app src ./src
COPY --chown=app:app scripts ./scripts
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=cache,target=/root/.paddlex \
    uv sync --frozen --no-dev --extra ocr \
    && uv run --no-sync python scripts/prepare_ocr_models.py --smoke-test \
    && mkdir -p /home/app/.paddlex \
    && cp -a /root/.paddlex/. /home/app/.paddlex/ \
    && chown -R app:app /home/app/.paddlex /opt/paddlex /opt/paddle

ENV HOME=/home/app \
    PADDLE_PDX_DISABLE_MODEL_SOURCE_CHECK=True

USER app

HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=3 \
    CMD ["/app/.venv/bin/dify-folder-sync", "healthcheck"]

ENTRYPOINT ["/app/.venv/bin/dify-folder-sync"]
CMD ["run"]
