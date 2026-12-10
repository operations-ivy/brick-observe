# The notification bus' Alertmanager bridge (brick_observe.alertmanager,
# brick-k8s-config#46), image whitepatrick/notify-bridge. Built and pushed by
# brick-cicd-config's build-image Jenkins job (a reproducible rootless
# BuildKit build on bricktop, multi-arch): IMAGE=whitepatrick/notify-bridge,
# REF=<full commit>, TAG=<version>. Deployed from k8s_config/.
#
# The base image is pinned by digest and dependencies come from poetry.lock
# (the kafka and metrics extras). Bump the base deliberately, with the digest from:
#   docker buildx imagetools inspect python:3.11-slim-bookworm
ARG PYTHON=python:3.11-slim-bookworm@sha256:ef56ae98435cc40d8a27020b0b32a9941515acd5840f0fba34858bb34dd362d1

# Poetry installs the locked dependencies into /venv; only /venv is kept.
FROM ${PYTHON} AS deps
ARG POETRY_VERSION=2.1.2
ENV PIP_DEFAULT_TIMEOUT=120 POETRY_NO_INTERACTION=1 VIRTUAL_ENV=/venv PATH=/venv/bin:$PATH
# One package at a time: the parallel installer races on the umask (wigle-sync).
ENV POETRY_INSTALLER_PARALLEL=false
RUN pip install --no-cache-dir "poetry==${POETRY_VERSION}"
WORKDIR /code
COPY pyproject.toml poetry.lock README.md /code/
RUN python -m venv --without-pip /venv && poetry install --no-root --only main --extras "kafka metrics"

FROM ${PYTHON}
COPY --from=deps /venv /venv
# Read-only root filesystem in the cluster, so no .pyc files.
ENV VIRTUAL_ENV=/venv PATH=/venv/bin:$PATH PYTHONPATH=/code PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /code
COPY brick_observe/ /code/brick_observe/

# Not root: nobody.
USER 65534:65534
EXPOSE 8080
ENTRYPOINT ["python", "-m", "brick_observe.alertmanager"]
