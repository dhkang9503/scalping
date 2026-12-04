FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && useradd --system --create-home scalper \
    && mkdir -p /var/lib/scalper \
    && chown scalper:scalper /var/lib/scalper
COPY scalper scalper
ENV PYTHONUNBUFFERED=1
USER scalper
CMD ["python", "-m", "scalper"]
