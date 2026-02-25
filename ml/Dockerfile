FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY forecast_job.py .
CMD ["python","forecast_job.py","--loop","--interval","60"]
