FROM python:3.12-slim

WORKDIR /app

# Install dependencies first (Docker caches this layer between builds)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY sales_generator.py .

# Don't run as root inside the container
RUN useradd --create-home appuser
USER appuser

ENTRYPOINT ["python", "sales_generator.py"]
CMD ["--rows", "200"]