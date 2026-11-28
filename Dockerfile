# syntax=docker/dockerfile:1

FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
  PYTHONDONTWRITEBYTECODE=1 \
  PIP_NO_CACHE_DIR=1 \
  PIP_DISABLE_PIP_VERSION_CHECK=1 \
  PIP_DEFAULT_TIMEOUT=120 \
  PIP_RETRIES=10

WORKDIR /app

RUN groupadd --system --gid 10001 app \
  && useradd --system --uid 10001 --gid app --no-create-home app

COPY requirements.txt ./
RUN pip install --no-cache-dir --retries 10 --timeout 120 \
  -i https://pypi.tuna.tsinghua.edu.cn/simple \
  -r requirements.txt
COPY normalizer.py transform.py ./

USER app

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
  CMD python -c "import os, sys, urllib.request; port = os.environ.get('HEALTH_CHECK_PORT', '8080'); sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:' + port + '/healthz', timeout=3).status == 200 else 1)"

CMD ["python", "-u", "transform.py"]
