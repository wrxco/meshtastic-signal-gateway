FROM python:3.12-slim

WORKDIR /srv/gateway
ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

RUN useradd --create-home --uid 10001 --shell /usr/sbin/nologin appuser

COPY --chown=appuser:appuser app ./app

USER appuser

ENTRYPOINT ["python", "-m", "app.main"]
CMD ["--config", "/srv/gateway/config/config.yaml"]
