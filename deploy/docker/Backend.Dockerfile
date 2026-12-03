FROM python:3.12-slim
WORKDIR /app
RUN apt-get update \
	&& apt-get install -y --no-install-recommends build-essential \
	&& rm -rf /var/lib/apt/lists/*
COPY deploy/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY pyproject.toml setup.py ./
COPY src/ ./src/
RUN pip install --no-cache-dir .
COPY migrations/ /app/migrations/
COPY alembic.ini /app/alembic.ini
CMD ["sh", "-c", "alembic upgrade head && uvicorn core.backend.main:app --host 0.0.0.0 --port 8000"]
