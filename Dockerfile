FROM golang:1.24.2-alpine3.20 AS builder
WORKDIR /app
COPY . .
RUN go mod download
RUN go build -o sensor-exporter 
FROM alpine:3.20 AS runner
WORKDIR /app
COPY --from=builder /app/sensor-exporter .
CMD ["./sensor-exporter"]
