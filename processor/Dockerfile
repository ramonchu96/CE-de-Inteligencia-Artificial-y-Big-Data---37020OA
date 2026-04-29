FROM mcr.microsoft.com/devcontainers/python:3.11

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

CMD ["python", "-u", "app/main.py"]
