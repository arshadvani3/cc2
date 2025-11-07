# Use Python 3.9 slim image
FROM python:3.9-slim

# Set working directory
WORKDIR /app

# Copy requirements file
COPY requirements.txt .

# Install dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Copy application files
COPY worker.py .

# Expose the RPyC port
EXPOSE 18861

# Run the worker
CMD ["python", "worker.py"]
