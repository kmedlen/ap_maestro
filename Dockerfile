FROM python:3.12-slim

WORKDIR /app

COPY pyproject.toml README.md .
COPY src ./src

RUN pip install --no-cache-dir .

COPY main.py demo_worker.py demo_metroid.py .

CMD ["python", "main.py"]