# One image for every microservice; SERVICE_NAME picks the process at runtime.
FROM python:3.12-slim AS build
WORKDIR /src
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir --prefix=/install ".[otel]"

FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
# Apply Debian security fixes on top of the base image (Trivy gate in CI fails on fixable HIGH/CRITICAL)
RUN apt-get update && apt-get upgrade -y --no-install-recommends && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10001 --create-home app
COPY --from=build /install /usr/local
USER 10001
EXPOSE 8000 8080
ENTRYPOINT ["transit-run"]
