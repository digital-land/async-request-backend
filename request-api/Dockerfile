FROM python:3.13-slim-trixie

ARG GIT_COMMIT
ENV GIT_COMMIT=$GIT_COMMIT

RUN apt-get update && apt-get upgrade -y && apt-get install -y --no-install-recommends \
    libc-dev curl binutils && \
    rm -rf /var/lib/apt/lists/*
# RUN apk add --no-cache libcurl curl-dev build-base linux-headers libffi-dev

COPY request-api/requirements/requirements.txt requirements/requirements.txt

RUN python -m pip install --upgrade 'pip>=26.2' && \
    python -m pip install -r requirements/requirements.txt

COPY request-api/src/. .

COPY ../request_model ./request_model

COPY ../task_interface ./task_interface

COPY request-api/alembic.ini alembic.ini

COPY request-api/docker-entrypoint.sh docker-entrypoint.sh

COPY request-api/migrations migrations

COPY request-api/makefile makefile

# Run as an unprivileged user; the API writes no files.
RUN useradd --system --uid 10001 --no-create-home api
USER api

ENTRYPOINT ["./docker-entrypoint.sh"]
