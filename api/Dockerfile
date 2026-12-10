FROM python:3.12-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .
COPY scotland.py .
COPY northern_ireland.py .
COPY elections.py .
COPY services/ ./services/
COPY tools/ ./tools/
COPY entrypoint.sh .
RUN chmod +x entrypoint.sh

RUN mkdir -p /app/data /app/snapshots

EXPOSE 8000

# entrypoint.sh restores CENSUS_SNAPSHOT_URL (if set) then execs uvicorn
CMD ["./entrypoint.sh"]
