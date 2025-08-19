# Sync Contact Service

A Golang microservice that polls CSV files from a directory, parses contact data, and publishes it to Apache Kafka.

## Features

- **File Watching**: Monitors a directory for new CSV files using fsnotify
- **CSV Parsing**: Robust CSV parsing with flexible field mapping
- **Kafka Integration**: Publishes contact events to Kafka with proper error handling
- **File Management**: Marks processed files and handles errors gracefully
- **Health Monitoring**: Built-in health check and status endpoints
- **Graceful Shutdown**: Proper cleanup of resources on shutdown

## Architecture

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│   CSV Files     │───▶│  Sync Contact    │───▶│     Kafka       │
│   Directory     │    │     Service      │    │     Topic       │
└─────────────────┘    └──────────────────┘    └─────────────────┘
                              │
                              ▼
                       ┌──────────────────┐
                       │   Health/Status  │
                       │    Endpoints     │
                       └──────────────────┘
```

## Configuration

Environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `PORT` | `4000` | HTTP server port |
| `ENV` | `development` | Environment name |
| `SERVICE_VERSION` | `1.0.0` | Service version |
| `CSV_DIRECTORY` | `./csv` | Directory to watch for CSV files |
| `CSV_BACKUP_DIRECTORY` | `./csv/backup` | Directory to move processed CSV files |
| `CSV_POLL_INTERVAL` | `10s` | Polling interval for file changes |
| `KAFKA_BROKERS` | `localhost:9092` | Comma-separated Kafka broker addresses |
| `KAFKA_CONTACT_TOPIC` | `vlo_contact.sync.contact_data` | Kafka topic for contact events |
| `KAFKA_FRAUD_TOPIC` | `vlo_contact.sync.fraud_data` | Kafka topic for fraud/spam data |
| `CORS_ALLOWED_ORIGIN` | `*` | CORS allowed origins |

## CSV Formats

The service supports multiple CSV formats and automatically detects the type based on filename patterns and column headers.

### Contact Data Format

For regular contact data, use CSV files with the following columns (case-insensitive headers):

```csv
id,first_name,last_name,email,phone,company,department,job_title,address,city,state,country,postal_code,notes
```

Example:
```csv
id,first_name,last_name,email,phone,company,department,job_title,address,city,state,country,postal_code,notes
1,John,Doe,john.doe@example.com,+1234567890,Acme Corp,Engineering,Software Engineer,123 Main St,Anytown,CA,USA,12345,VIP customer
2,Jane,Smith,jane.smith@example.com,+0987654321,Tech Inc,Marketing,Marketing Manager,456 Oak Ave,Somewhere,NY,USA,67890,New prospect
```

### Fraud/Spam Data Format

For fraud, spam, or blacklist data, use CSV files with the following columns:

```csv
phone_number,full_name,type,category,risk_level,source
```

Example:
```csv
phone_number,full_name,type,category,risk_level,source
02366888766,Unknown,fraud,Lừa đảo,5,system_detected
02488860469,Unknown,fraud,Lừa đảo,5,system_detected
02488855840,Unknown,spam,Quảng cáo,2,system_detected
```

**File Detection Rules:**
- Files containing "fraud", "spam", or "blacklist" in filename → Fraud data format
- Files with headers including "phone_number", "risk_level", and "type" → Fraud data format  
- All other CSV files → Contact data format

## Kafka Message Formats

The service publishes different message structures to different topics based on data type.

### Contact Data Messages (Contact Topic)

```json
{
  "operation": "create",
  "data": {
    "id": "contact_123",
    "first_name": "John",
    "last_name": "Doe",
    "email": "john.doe@example.com",
    "phone": "+1234567890",
    "company": "Acme Corp",
    "department": "Engineering",
    "job_title": "Software Engineer",
    "address": "123 Main St",
    "city": "Anytown",
    "state": "CA",
    "country": "USA",
    "postal_code": "12345",
    "notes": "VIP customer",
    "created_at": "2024-01-15T10:30:00Z",
    "processed_at": "2024-01-15T10:30:05Z"
  },
  "source": "contacts.csv",
  "timestamp": "2024-01-15T10:30:05Z"
}
```

### Fraud Data Messages (Fraud Topic)

```json
{
  "operation": "create",
  "data": {
    "id": "fraud_02366888766_fraud_1642255805",
    "phone_number": "02366888766",
    "full_name": "Unknown",
    "type": "fraud",
    "category": "Lừa đảo",
    "risk_level": 5,
    "source": "system_detected",
    "created_at": "2024-01-15T10:30:00Z",
    "processed_at": "2024-01-15T10:30:05Z"
  },
  "source": "phone_fraud_list.csv",
  "timestamp": "2024-01-15T10:30:05Z"
}
```

**Message Headers:**
- Contact messages include: `source`, `operation`, `timestamp`
- Fraud messages include: `source`, `operation`, `type`, `risk_level`, `timestamp`

## API Endpoints

- `GET /health` - Health check endpoint
- `GET /status` - Detailed service status

## File Processing

1. **Detection**: Service monitors the CSV directory for new `.csv` files
2. **Parsing**: CSV files are parsed with validation and error handling
3. **Publishing**: Valid contact records are published to Kafka
4. **Marking**: Processed files are marked with `.processed` suffix
5. **Error Handling**: Failed files are marked with `.error` suffix

## Building and Running

### Local Development

```bash
# Install dependencies
go mod tidy

# Run the service
make run

# Or with custom environment
CSV_DIRECTORY=/path/to/csv KAFKA_BROKERS=localhost:9092 make run
```

### Docker

```bash
# Build image
docker build -t sync-contact-svc .

# Run container
docker run -p 4000:4000 \
  -v /path/to/csv:/app/csv \
  -e KAFKA_BROKERS=kafka:9092 \
  sync-contact-svc
```

### Testing

```bash
# Run tests
make test

# Check health
curl http://localhost:4000/health

# Check status
curl http://localhost:4000/status
```

## Development

### Project Structure

```
sync-contact-svc/
├── cmd/api/                 # Application entry point
│   ├── main.go             # Main application
│   ├── api.go              # HTTP server and routing
│   └── health.go           # Health check handlers
├── internal/               # Internal packages
│   ├── consts/            # Constants
│   ├── env/               # Environment configuration
│   ├── models/            # Data models
│   ├── csv/               # CSV processing
│   │   ├── parser.go      # CSV parsing logic
│   │   └── watcher.go     # File watching logic
│   └── kafka/             # Kafka integration
│       └── producer.go    # Kafka producer
├── go.mod                 # Go module definition
├── Dockerfile            # Container definition
├── Makefile             # Build tasks
└── README.md           # This file
```

### Adding New Fields

To add new contact fields:

1. Update the `ContactData` struct in `internal/models/contact.go`
2. Add corresponding CSV tags for field mapping
3. Restart the service

### Error Handling

- Invalid CSV files are marked with `.error` suffix
- Kafka publishing errors are logged and retried
- Service continues processing other files on individual failures

## Monitoring

The service provides structured logging using Zap and exposes health endpoints for monitoring:

- Health checks via `/health` endpoint
- Service status via `/status` endpoint
- Structured JSON logs for easy parsing
- Graceful shutdown handling

## Contributing

1. Follow the existing code patterns
2. Add tests for new functionality
3. Update documentation as needed
4. Ensure proper error handling and logging
