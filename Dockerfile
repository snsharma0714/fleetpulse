# FleetPulse pipeline image for Condense (custom input connector + custom transforms).
# One image, four roles: set APP_ROLE=generator | enrich | insights | notify in
# the Condense deploy form. See docs/CONDENSE_SETUP.md.
FROM python:3.12-slim

WORKDIR /app

# confluent-kafka is vendored in wheels/ (the official PyPI wheel, librdkafka
# bundled) so the build works without reaching pypi.org. Falls back to PyPI
# only if the local wheel can't be used.
COPY requirements-pipeline.txt .
COPY wheels ./wheels
RUN pip install --no-cache-dir --no-index --find-links=./wheels -r requirements-pipeline.txt \
    || pip install --no-cache-dir --retries 5 --timeout 30 -r requirements-pipeline.txt

COPY fleetpulse ./fleetpulse
COPY data ./data

ENV PYTHONUNBUFFERED=1 \
    APP_ROLE=enrich \
    PORT=8080

EXPOSE 8080

CMD ["python", "-m", "fleetpulse.main"]
