FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt requirements-kafka.txt ./
RUN pip install --no-cache-dir -r requirements.txt -r requirements-kafka.txt
COPY . .
