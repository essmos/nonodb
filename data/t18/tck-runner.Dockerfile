# T18 TCK runner: the pinned openCypher corpus harness against the NonoDB
# daemon. Base is trixie to match the host-built daemon's glibc.
FROM python:3.13-slim-trixie

RUN pip install --no-cache-dir httpx==0.28.1

WORKDIR /src
ENTRYPOINT ["python3", "scripts/cypher_tck.py"]
