FROM python:3.13-slim-trixie AS gdal-build

# Temporary source build: the worker needs a patched ogr2ogr for submitted data.
# Remove this stage once Trixie's gdal-bin includes the fix for CVE-2026-49014.
# https://security-tracker.debian.org/tracker/CVE-2026-49014
RUN apt-get update && apt-get install -y --no-install-recommends \
    cmake curl g++ ninja-build libcurl4-openssl-dev libexpat1-dev \
    libgeos-dev libproj-dev libspatialite-dev libsqlite3-dev libxml2-dev zlib1g-dev && \
    rm -rf /var/lib/apt/lists/*

COPY request-processor/build-gdal.sh /tmp/build-gdal.sh
RUN sh /tmp/build-gdal.sh

FROM python:3.13-slim-trixie

ARG GIT_COMMIT
ENV GIT_COMMIT=$GIT_COMMIT

RUN python -m pip install --no-cache-dir --upgrade 'pip>=26.2'

RUN apt-get update && apt-get upgrade -y && apt-get install -y --no-install-recommends \
    gcc g++ make git libc-dev curl proj-bin libproj-dev procps \
    libcurl4t64 libexpat1 libgeos-c1t64 libspatialite8t64 libxml2 \
    postgresql-client jq libsqlite3-mod-spatialite && \
    rm -rf /var/lib/apt/lists/*

COPY --from=gdal-build /stage/usr/local/ /usr/local/
RUN ldconfig


COPY request-processor/requirements/requirements.txt requirements/requirements.txt
COPY request-processor/makefile makefile
COPY request-processor/makerules/makerules.mk makerules/makerules.mk
COPY request-processor/makerules/python.mk makerules/python.mk
RUN python -m pip install 'setuptools>=84.2.1' -r requirements/requirements.txt && \
    make specification config


COPY request-processor/src/. .

COPY ../request_model ./request_model
COPY ../task_interface ./task_interface

COPY request-processor/docker-healthcheck.sh docker-healthcheck.sh

COPY request-processor/healthcheck-output-template.json healthcheck-output-template.json

HEALTHCHECK CMD "./docker-healthcheck.sh"

COPY request-processor/docker-entrypoint.sh docker-entrypoint.sh

# Run as an unprivileged user. The code and specification stay owned by root,
# so the worker can only write to its working directories (and /tmp).
RUN useradd --system --uid 10001 --create-home --home-dir /home/worker worker && \
    mkdir -p /opt/collection /opt/issue /opt/transformed /opt/converted \
        /opt/pipeline /var/column-field /var/dataset-resource /var/cache && \
    chown -R worker:worker /opt /var/column-field /var/dataset-resource /var/cache
USER worker

ENTRYPOINT ["./docker-entrypoint.sh"]
