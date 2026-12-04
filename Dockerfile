FROM python:3.12-slim

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
COPY data_generator ./data_generator
COPY config ./config
RUN pip install --no-cache-dir .

# generate data, run all batches with the quality gate, write reports/
CMD ["sh", "-c", "dqp generate && dqp run --fresh"]
