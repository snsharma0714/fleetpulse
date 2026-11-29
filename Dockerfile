# FleetPulse pipeline image for Condense (custom input connector + custom transforms).
# One image, three roles: set APP_ROLE=generator | enrich | insights in the
# Condense deploy UI. See docs/CONDENSE_SETUP.md.
FROM python:3.12-slim

WORKDIR /app

COPY requirements-pipeline.txt .
RUN pip install --no-cache-dir --retries 10 --timeout 60 -r requirements-pipeline.txt

COPY fleetpulse ./fleetpulse
COPY data ./data

ENV PYTHONUNBUFFERED=1 \
    APP_ROLE=enrich \
    PORT=8080

EXPOSE 8080

CMD ["python", "-m", "fleetpulse.main"]
