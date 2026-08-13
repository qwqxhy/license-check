FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    LANG=C.UTF-8 \
    LC_ALL=C.UTF-8 \
    SCANCODE_CACHE=/runtime/scancode-cache \
    SCANCODE_TEMP=/runtime/scancode-tmp \
    TMPDIR=/runtime/scancode-tmp

RUN apt-get update \
    && apt-get install -y --no-install-recommends git g++ pkg-config libicu-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt scancode_toolkit-31.1.1rc0-py3-none-any.whl ./
RUN pip install --no-cache-dir -r requirements.txt \
    && pip install --no-cache-dir ./scancode_toolkit-31.1.1rc0-py3-none-any.whl \
    && pip install --no-cache-dir --upgrade spdx-tools==0.6.1 \
    && pip install --no-cache-dir --force-reinstall 'setuptools<81'

COPY . .
RUN mkdir -p /runtime/work /runtime/scancode-cache /runtime/scancode-tmp \
    && chmod 1777 /runtime/work /runtime/scancode-cache /runtime/scancode-tmp
EXPOSE 8002
CMD ["python", "run_http_service.py"]
