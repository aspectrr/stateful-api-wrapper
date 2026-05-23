FROM python:3.12-slim

WORKDIR /app

# Install uv
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

# Copy project files
COPY pyproject.toml /app/
COPY stateful_wrapper/ /app/stateful_wrapper/
COPY management_api/ /app/management_api/
COPY examples/todo_app/app.py /app/example_app.py

# Install dependencies
RUN uv pip install --system -e ".[dev]" || pip install -e ".[dev]"

# Create data directory
RUN mkdir -p /data

EXPOSE 8000 8900

CMD ["uvicorn", "example_app:app", "--host", "0.0.0.0", "--port", "8000"]
