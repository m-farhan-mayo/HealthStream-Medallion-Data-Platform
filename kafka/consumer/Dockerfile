FROM python:3.11-slim

WORKDIR /usr/app/consumer

# Install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy consumer code
COPY . .

# Keep container alive
CMD ["python", "./consumer.py"]
