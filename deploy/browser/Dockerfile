# Isolated Playwright browser for the personal assistant. Runs on the `gcp` host;
# the personal container reaches it over an SSH-forwarded unix socket
# (deploy/production/systemd/vuzol-browser-tunnel@.service). Port 8080 is published
# to 127.0.0.1 only on the host, never to the internet.
FROM mcr.microsoft.com/playwright/python:v1.52.0-noble

RUN pip install --no-cache-dir playwright==1.52.0 fastapi "uvicorn[standard]" pydantic

RUN mkdir -p /data/profile \
    && chown -R pwuser:pwuser /data/profile \
    && chmod 700 /data/profile

COPY server.py /app/server.py

USER pwuser
EXPOSE 8080
CMD ["uvicorn", "server:app", "--host", "0.0.0.0", "--port", "8080", "--app-dir", "/app"]
