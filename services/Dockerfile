# Build context is the project root (the shared contracts/ folder is needed at runtime and for tests).
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY services/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY contracts contracts
COPY services/pipeline pipeline
COPY services/tests tests
# Validation must match the Flink job: fail the build if the shared contract cases don't pass.
RUN python -m unittest discover -s tests -v
