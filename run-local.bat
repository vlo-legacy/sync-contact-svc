@echo off
echo Fixing go.mod if needed...
go mod tidy

echo Setting environment variables...
set PORT=4000
set ENV=development
set CSV_DIRECTORY=./csv
set KAFKA_BROKERS=192.168.24.101:9092
set KAFKA_CONTACT_TOPIC=vlo_contact.sync.contact_data
set KAFKA_FRAUD_TOPIC=vlo_contact.sync.fraud_data
