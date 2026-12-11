# syntax=docker/dockerfile:1
# The image a scheduler runs: `job run JOB --as-of DATE --publish`.
# Build it with the commit and image ref, which every run's snapshot records:
#   docker build --build-arg GIT_SHA=$(git rev-parse HEAD) --build-arg IMAGE=contoso.azurecr.io/{repo}:$(git rev-parse --short HEAD) .

# The build stage installs the dependencies. git is here, and not in the image, for a job-framework taken from git.
FROM python:3.14-slim AS build
COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /bin/uv
RUN apt-get update && apt-get install --yes --no-install-recommends git && rm -rf /var/lib/apt/lists/*
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
WORKDIR /app
# Dependencies first, so a code change rebuilds only the last layers. An internal index needs its credentials here,
# as a build secret, such as --mount=type=secret,id=uv_index,env=UV_INDEX_INTERNAL_PASSWORD.
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=uv.lock,target=uv.lock \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    uv sync --frozen --no-dev --no-install-project
COPY . .
RUN --mount=type=cache,target=/root/.cache/uv uv sync --frozen --no-dev
RUN /app/.venv/bin/ficore auth check-no-desktop

# The image. SQL Server's driver, mssql-python, bundles its ODBC driver, which links against these. tini is the
# container's first process and passes a stop signal on to job: the first process ignores a signal's default action,
# so job run as the first process would carry on past a stop. A stopped run commits nothing: its transactions roll back.
FROM python:3.14-slim
RUN apt-get update \
    && apt-get install --yes --no-install-recommends libltdl7 libkrb5-3 libgssapi-krb5-2 tini \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --no-create-home job
WORKDIR /app
COPY --from=build /app /app
ARG GIT_SHA
ARG IMAGE
ENV PATH=/app/.venv/bin:$PATH PYTHONUNBUFFERED=1 JOB_FRAMEWORK_GIT_SHA=$GIT_SHA JOB_FRAMEWORK_IMAGE=$IMAGE
USER 10001
ENTRYPOINT ["tini", "--", "job"]
CMD ["--help"]
