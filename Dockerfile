# The build stage
FROM golang:1.23-alpine AS builder
WORKDIR /app

# Copy go files
COPY go.mod go.sum ./
COPY cmd/ ./cmd/
COPY internal/ ./internal/

# Verify module structure and build
RUN go mod tidy && \
    go mod verify && \
    CGO_ENABLED=0 GOOS=linux go build -v -o api ./cmd/api

# The run stage
FROM alpine:3
WORKDIR /app

ARG SERVICE_VERSION
ENV SERVICE_VERSION=$SERVICE_VERSION

# Create directories for CSV files and backup
RUN mkdir -p /app/csv /app/csv/backup

COPY --from=builder /app/api .

EXPOSE 4000

CMD ["./api"]
