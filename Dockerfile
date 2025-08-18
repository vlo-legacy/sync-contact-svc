# The build stage
FROM golang:1.24 AS builder
WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o api ./cmd/api

# The run stage
FROM alpine:3
WORKDIR /app

ARG SERVICE_VERSION
ENV SERVICE_VERSION=$SERVICE_VERSION

# Create directory for CSV files
RUN mkdir -p /app/csv

COPY --from=builder /app/api .

EXPOSE 4000

CMD ["./api"]

