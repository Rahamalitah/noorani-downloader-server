FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg nodejs curl \
 && rm -rf /var/lib/apt/lists/* \
 && pip install --no-cache-dir yt-dlp
WORKDIR /app
COPY server.py .
ENV PORT=7860
EXPOSE 7860
CMD ["python3", "server.py"]
