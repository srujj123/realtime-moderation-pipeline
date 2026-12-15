FROM python:3.12-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir .

COPY config ./config
# Train the toxicity model at build time so every container ships the same model version.
RUN python -m modpipe.classifier --out models/toxicity.joblib

CMD ["python", "-m", "modpipe.worker"]
