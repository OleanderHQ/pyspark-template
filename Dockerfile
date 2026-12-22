# The packed environment links to the Python it was built with, so it is built
# on the same base as Oleander's Spark image: Python 3.12 in /usr/local/bin on
# Debian bookworm. A different Python version or base will not start there.
ARG UV_VERSION=0.10.9
ARG PYTHON_VERSION=3.12

FROM ghcr.io/astral-sh/uv:${UV_VERSION} AS uv

FROM python:${PYTHON_VERSION}-slim-bookworm AS build

ENV LANG=C.UTF-8 \
    LC_ALL=C.UTF-8 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/build/environment \
    VIRTUAL_ENV=/build/environment \
    PATH=/build/environment/bin:/usr/local/bin:/usr/bin:/bin

# For dependencies that ship no wheel and compile on install.
RUN apt-get update \
    && apt-get install -y --no-install-recommends gcc libc6-dev \
    && rm -rf /var/lib/apt/lists/*

COPY --from=uv /uv /uvx /usr/local/bin/

WORKDIR /src

COPY pyproject.toml uv.lock ./

RUN mkdir -p /build /out \
    && /usr/local/bin/python3 -m venv "${VIRTUAL_ENV}"

RUN uv sync --locked --no-dev --no-install-project

RUN venv-pack -o /out/environment.tar.gz

FROM scratch AS artifact

COPY --from=build /out/environment.tar.gz /environment.tar.gz
