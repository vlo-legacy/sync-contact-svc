# The build stage
FROM golang:1.23-alpine AS builder
WORKDIR /app

# First, download external dependencies only
COPY go.mod go.sum ./
RUN go mod download

# Then copy source code and build in offline mode
COPY cmd/ ./cmd/
COPY internal/ ./internal/

# Build in offline mode to prevent remote module resolution
RUN GOPROXY=off GOSUMDB=off CGO_ENABLED=0 GOOS=linux go build -mod=readonly -o api ./cmd/api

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
