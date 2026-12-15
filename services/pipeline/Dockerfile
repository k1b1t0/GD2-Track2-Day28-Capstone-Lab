FROM python:3.12-slim

WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY contracts.yaml app.py ./

EXPOSE 28116
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "28116"]
