FROM golang:1.26-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
COPY migrations migrations
RUN CGO_ENABLED=0 GOMAXPROCS=2 go build -p 2 -trimpath -o /job-runner .

FROM alpine:3.23
RUN apk add --no-cache ca-certificates
COPY --from=builder /job-runner /usr/local/bin/job-runner
USER 65532:65532
EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=3s CMD wget -q -O /dev/null http://127.0.0.1:8080/healthz || exit 1
ENTRYPOINT ["job-runner","serve"]
