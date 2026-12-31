FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1

WORKDIR /app
COPY node.py /app/node.py

EXPOSE 8000

CMD ["python3", "/app/node.py"]
