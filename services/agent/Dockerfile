FROM python:3.12-slim
WORKDIR /app
COPY services/agent/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY services/agent/*.py ./
EXPOSE 8100 8101
