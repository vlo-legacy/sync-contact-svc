# The build stage
FROM golang:1.23-alpine AS builder
WORKDIR /app

# Copy go mod files
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY . .

# Build the application
RUN CGO_ENABLED=0 GOOS=linux go build -o api ./cmd/api/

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

