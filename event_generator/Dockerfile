FROM python:3.11-slim
WORKDIR /app

# Install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy source
COPY generator_fastapi.py .

EXPOSE 8000
CMD ["uvicorn", "generator_fastapi:app", "--host", "0.0.0.0", "--port", "8000"]
