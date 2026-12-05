FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir pika
COPY alertas.py .
CMD ["python", "-u", "alertas.py"]