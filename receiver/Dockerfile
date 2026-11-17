FROM python:3.12-slim

WORKDIR /app
COPY server.py .

RUN mkdir -p /data
ENV DB_PATH=/data/uploads.db

EXPOSE 9000
# 9001（STATUS_PORT）默认只绑定容器内 127.0.0.1
CMD ["python", "server.py"]
