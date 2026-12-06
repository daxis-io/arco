# syntax=docker/dockerfile:1.28.0@sha256:bb22d9815c728170f72750f4e5b0d672e06176142e1d602c7e66c050100b7e5b

# PyIceberg client for the Arco quickstart (LOCAL ONLY).

FROM python:3.12-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1

COPY requirements.txt /opt/arco-quickstart/requirements.txt
RUN pip install --require-hashes --only-binary=:all: -r /opt/arco-quickstart/requirements.txt

COPY smoke.py /opt/arco-quickstart/smoke.py

USER 65534:65534
WORKDIR /tmp
CMD ["python", "/opt/arco-quickstart/smoke.py"]
