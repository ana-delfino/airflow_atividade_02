# Autoscaler: Python + cliente Docker (com o plugin compose) para comandar o Docker do host
FROM docker:24.0.7-cli AS docker-cli

FROM python:3.11-slim
COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=docker-cli /usr/local/libexec/docker/cli-plugins/docker-compose /usr/local/libexec/docker/cli-plugins/docker-compose
RUN pip install --no-cache-dir psycopg2-binary==2.9.10
WORKDIR /app
COPY politica.py autoscaler.py ./
ENV PYTHONUNBUFFERED=1
CMD ["python", "autoscaler.py"]
