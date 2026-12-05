FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /srv

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY license_service ./license_service
COPY booking_service ./booking_service

EXPOSE 9101
CMD ["uvicorn", "license_service.app:app", "--host", "0.0.0.0", "--port", "9101"]
