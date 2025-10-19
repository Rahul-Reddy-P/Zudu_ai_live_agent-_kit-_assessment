
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
COPY Makefile README.md README_DESIGN.md ./
EXPOSE 9090
CMD ["python", "-m", "app.main"]
