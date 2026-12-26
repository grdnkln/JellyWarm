FROM python:3.12-alpine

WORKDIR /app
COPY warm.py /app/warm.py
RUN mkdir -p /config/jellywarm \
    && chown -R 1000:1000 /config/jellywarm

ENV PYTHONUNBUFFERED=1
USER 1000:1000
CMD ["python", "-u", "/app/warm.py"]
