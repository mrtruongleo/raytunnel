FROM python:3.11-slim

WORKDIR /app

# Install from local source so container builds always match the checked-out version
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir .

VOLUME ["/data"]

# Expose API/WS control + path-routing port (8001) and optional legacy TCP port (8000)
EXPOSE 8000 8001

# Default environment variables
ENV HOST="0.0.0.0" \
    PORT="8001" \
    TCP_PORT="8000" \
    DOMAIN="s.yourdomain.com" \
    RAYTUNNEL_DATA_DIR="/data" \
    RAYTUNNEL_LEGACY_SSH="0"

# Command to run the server
CMD ["sh", "-c", "raytunnel server --host ${HOST} --port ${PORT} --tcp-port ${TCP_PORT} --token ${RAYTUNNEL_TOKEN:-change-me} --domain ${DOMAIN}"]
