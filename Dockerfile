FROM python:3.14-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    XDG_CACHE_HOME=/tmp/.cache \
    TZ=Europe/Budapest

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        rrdtool \
        tzdata \
        fonts-dejavu-core \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 1000 pingmon \
    && useradd \
        --uid 1000 \
        --gid pingmon \
        --create-home \
        --no-log-init \
        --shell /usr/sbin/nologin \
        pingmon

WORKDIR /app

COPY requirements.txt /app/requirements.txt

RUN python -m pip install \
    --no-cache-dir \
    --disable-pip-version-check \
    -r /app/requirements.txt

COPY --chown=pingmon:pingmon app.py /app/app.py

USER pingmon

CMD ["python", "app.py"]