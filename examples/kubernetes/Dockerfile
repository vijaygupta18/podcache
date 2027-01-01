# Build from the root of the repository:
#   docker build -t podcache-example -f examples/kubernetes/Dockerfile .
FROM golang:1-alpine AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /podcached ./cmd/podcached

FROM python:3.13-slim
COPY --from=build /podcached /usr/local/bin/podcached
COPY clients/python /tmp/podcache
RUN pip install --no-cache-dir /tmp/podcache && rm -r /tmp/podcache
COPY examples/kubernetes/app.py /app.py
USER 1000
CMD ["python", "/app.py"]
