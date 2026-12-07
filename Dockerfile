###############################################################################
# Stage 0: Pinned uv binary source (never use floating :latest)
###############################################################################
FROM ghcr.io/astral-sh/uv:0.13.10@sha256:a3ea1357342c1a4bf9a0c53a3deb1b55379aefa037338d8113d5771efa01774f AS uv-bin

###############################################################################
# Stage 1: Builder — compile native extensions, install locked packages
###############################################################################
FROM python:3.14.10-slim@sha256:f57c4c23b985d95deea5bc5249e2f9c8a512b4cc9d5d3fd31900cbd2f5f0a604 AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

# Install pinned uv
COPY --from=uv-bin /uv /uvx /bin/

# Dependencies come from pyproject.toml + uv.lock (single locked source of truth).
# Exporting the frozen lockfile with hashes into /tmp lets us install exact
# lockfile pins via `uv pip install --require-hashes --no-deps` while keeping
# the dependency layer cached independently from source edits.
COPY pyproject.toml uv.lock README.md ./
# NOTE: `--extra postgres` is required, not optional, for this image. The
# driver lives in `[project.optional-dependencies]` because a pure-SQLite
# local run skips it, but every container here talks to PostgreSQL
# (`src/db/engine.py`, bare `postgresql://` URLs resolved to psycopg 3). Omitting the extra
# builds an image that crashes on startup with `No module named 'psycopg'`.
RUN --mount=type=cache,id=uv-cache-v2,target=/root/.cache/uv \
    uv export --frozen --no-dev --extra postgres --no-emit-project -o /tmp/requirements.txt && \
    uv pip install --no-config --system --no-deps --require-hashes -r /tmp/requirements.txt && \
    rm /tmp/requirements.txt
# NOTE: the `kbo-playwright` project itself is intentionally NOT installed
# here. Its setuptools build hangs indefinitely under this host's buildkit
# executor (reproduced 3x; the identical `uv pip install` finishes in ~30s
# in `docker run`), while nothing at runtime needs its dist-info: there are
# no `[project.scripts]` entry points and no `importlib.metadata` lookups.
# The runtime stage COPYs a fresh `src/` anyway, so the builder never needs
# the source tree at all.

###############################################################################
# Stage 2: Runtime — lean image without build-essential (~250 MB smaller)
###############################################################################
FROM python:3.14.10-slim@sha256:f57c4c23b985d95deea5bc5249e2f9c8a512b4cc9d5d3fd31900cbd2f5f0a604 AS runtime

ENV PYTHONUNBUFFERED=1 \
    PLAYWRIGHT_BROWSERS_PATH=/ms-playwright

WORKDIR /app

# Deployment provenance: the revision is stamped into the image at build
# time so a running container can answer "which commit are you?" without a
# checkout. Compose passes it via KBO_GIT_SHA; CI passes github.sha.
# ``unknown`` is the honest default when nobody stamps it.
ARG GIT_SHA=unknown
LABEL org.opencontainers.image.revision=$GIT_SHA

# Runtime-only system dependencies (Playwright libs + PostgreSQL client)
# libatomic1: python:3.14-slim does not ship libatomic.so.1, but the Playwright
# driver node binary links it at startup.  Without it, `python -m playwright
# install chromium` exits 127 before it can download anything.
RUN apt-get update && apt-get install -y --no-install-recommends \
    bash \
    postgresql-client \
    curl \
    wget \
    gnupg \
    unzip \
    fonts-liberation \
    libnss3 \
    libatk1.0-0 \
    libatk-bridge2.0-0 \
    libdrm2 \
    libxkbcommon0 \
    libxcomposite1 \
    libxdamage1 \
    libxfixes3 \
    libxrandr2 \
    libgbm1 \
    libpango-1.0-0 \
    libcairo2 \
    libasound2 \
    libatomic1 \
    gosu \
    && rm -rf /var/lib/apt/lists/*

# Copy installed Python packages from builder stage
COPY --from=builder /usr/local/lib/python3.14/site-packages /usr/local/lib/python3.14/site-packages
COPY --from=builder /usr/local/bin /usr/local/bin

# Install pinned uv (needed at runtime for potential pip operations)
COPY --from=uv-bin /uv /uvx /bin/

# Create appuser
RUN groupadd -r appuser && useradd -r -g appuser appuser

# Install Playwright Chromium as appuser
RUN mkdir -p /ms-playwright && chown appuser:appuser /ms-playwright && chmod 755 /ms-playwright && \
    su appuser -c "python -m playwright install chromium"

# Copy source code with correct ownership (avoids extra chown layer)
COPY --chown=appuser:appuser src/ ./src/
COPY --chown=appuser:appuser scripts/ ./scripts/
COPY --chown=appuser:appuser migrations/ ./migrations/
COPY --chown=appuser:appuser docker/ ./docker/
# Per-host robots policies are read at runtime by the source inventory job and
# by the crawler compliance check, both of which resolve them by relative path
# (source_inventory.ROBOTS_DIR, host_policy.POLICY_DIR, compliance). Without
# this COPY the directory does not exist inside the image, every host comes back
# unreachable, and the policy reads as enforced while enforcing nothing.
# Dockerfile.playwright already copies all of Docs/; this stage copies only what
# the runtime reads. The name is case-sensitive on Linux -- it must stay `Docs`.
COPY --chown=appuser:appuser Docs/robots/ ./Docs/robots/
COPY --chown=appuser:appuser pyproject.toml ./
RUN printf '{"git_sha":"%s"}\n' "$GIT_SHA" > BUILD_INFO.json && chown appuser:appuser BUILD_INFO.json

# Strip Windows CRLF from shell scripts (host checkout may use CRLF).
RUN sed -i 's/\r$//' docker/entrypoint.sh && chmod +x docker/entrypoint.sh

VOLUME /app/data

# entrypoint.sh starts as root, adjusts volume ownership, then drops
# to appuser via gosu.  This USER directive is intentionally omitted
# so that the entrypoint can perform the initial chown.  The actual
# process runs as appuser after gosu exec.
# USER appuser  -- see docker/entrypoint.sh for privilege-drop logic

EXPOSE 8000

# Full SQLite integrity checks remain in the startup guard. Runtime healthchecks
# stay lightweight so normal write contention does not mark the scheduler unhealthy.
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=3 \
    CMD python -c "from sqlalchemy import text; from src.db.engine import Engine; conn = Engine.connect(); conn.execute(text('SELECT 1')); conn.close()" || exit 1

ENTRYPOINT ["bash", "docker/entrypoint.sh"]
CMD ["python", "-m", "scripts.scheduler"]
