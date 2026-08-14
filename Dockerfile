FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

ENV PORT=8787
EXPOSE 8787

CMD gunicorn --bind 0.0.0.0:$PORT --workers 2 --timeout 120 --worker-class gthread server:app
