#!/bin/bash

set -e

echo "🚀 Initializing Analytics Platform local environment..."

echo "⏳ Waiting for Kafka to be ready..."
until docker exec analytics-kafka kafka-topics --bootstrap-server localhost:9092 --list > /dev/null 2>&1; do
  echo "Waiting for Kafka..."
  sleep 2
done

echo "✅ Kafka is ready!"

echo "📝 Creating Kafka topics..."

topics=(
  "ad-requests:20:1:86400000"
  "ad-impressions:15:1:604800000"
  "ad-clicks:10:1:2592000000"
  "conversions:5:1:7776000000"
  "enriched-events:15:1:604800000"
  "fraud-alerts:3:1:2592000000"
)

for topic_config in "${topics[@]}"; do
  IFS=':' read -r topic partitions replication retention <<< "$topic_config"
  
  echo "Creating topic: $topic (partitions: $partitions, retention: ${retention}ms)"
  
  docker exec analytics-kafka kafka-topics \
    --bootstrap-server localhost:9092 \
    --create \
    --if-not-exists \
    --topic "$topic" \
    --partitions "$partitions" \
    --replication-factor "$replication" \
    --config retention.ms="$retention" \
    --config compression.type=lz4
done

echo "✅ Kafka topics created successfully!"

echo "⏳ Waiting for Schema Registry to be ready..."
until curl -s http://localhost:8081/subjects > /dev/null 2>&1; do
  echo "Waiting for Schema Registry..."
  sleep 2
done

echo "✅ Schema Registry is ready!"

echo "📋 Registering Avro schemas..."

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

if [ -f "$PROJECT_ROOT/schemas/base-event.avsc" ]; then
  echo "Registering base-event schema..."
  SCHEMA_CONTENT=$(cat "$PROJECT_ROOT/schemas/base-event.avsc")
  echo "Schema content length: ${#SCHEMA_CONTENT} characters"
  echo "Schema content preview: ${SCHEMA_CONTENT:0:100}..."

  JSON_PAYLOAD=$(jq -n --arg schema "$SCHEMA_CONTENT" '{schema: $schema}')

  echo "$JSON_PAYLOAD" | curl -X POST \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    --data @- \
    http://localhost:8081/subjects/base-event/versions || echo "Failed to register base-event schema"
else
  echo "Warning: base-event.avsc not found at $PROJECT_ROOT/schemas/base-event.avsc"
fi

if [ -f "$PROJECT_ROOT/schemas/impression-event.avsc" ]; then
  SCHEMA_CONTENT=$(cat "$PROJECT_ROOT/schemas/impression-event.avsc")

  JSON_PAYLOAD=$(jq -n --arg schema "$SCHEMA_CONTENT" '{schema: $schema}')

  echo "$JSON_PAYLOAD" | curl -X POST \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    --data @- \
    http://localhost:8081/subjects/ad-impressions-value/versions || echo "Failed to register impression-event schema"
else
  echo "Warning: impression-event.avsc not found at $PROJECT_ROOT/schemas/impression-event.avsc"
fi

if [ -f "$PROJECT_ROOT/schemas/click-event.avsc" ]; then
  echo "Registering click-event schema..."
  SCHEMA_CONTENT=$(cat "$PROJECT_ROOT/schemas/click-event.avsc")
  echo "Schema content length: ${#SCHEMA_CONTENT} characters"

  JSON_PAYLOAD=$(jq -n --arg schema "$SCHEMA_CONTENT" '{schema: $schema}')

  echo "$JSON_PAYLOAD" | curl -X POST \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    --data @- \
    http://localhost:8081/subjects/ad-clicks-value/versions || echo "Failed to register click-event schema"
else
  echo "Warning: click-event.avsc not found at $PROJECT_ROOT/schemas/click-event.avsc"
fi

if [ -f "$PROJECT_ROOT/schemas/conversion-event.avsc" ]; then
  echo "Registering conversion-event schema..."
  SCHEMA_CONTENT=$(cat "$PROJECT_ROOT/schemas/conversion-event.avsc")
  echo "Schema content length: ${#SCHEMA_CONTENT} characters"

  JSON_PAYLOAD=$(jq -n --arg schema "$SCHEMA_CONTENT" '{schema: $schema}')

  echo "$JSON_PAYLOAD" | curl -X POST \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    --data @- \
    http://localhost:8081/subjects/conversions-value/versions || echo "Failed to register conversion-event schema"
else
  echo "Warning: conversion-event.avsc not found at $PROJECT_ROOT/schemas/conversion-event.avsc"
fi

if [ -f "$PROJECT_ROOT/schemas/ad-request-event.avsc" ]; then
  echo "Registering ad-request-event schema..."
  SCHEMA_CONTENT=$(cat "$PROJECT_ROOT/schemas/ad-request-event.avsc")
  echo "Schema content length: ${#SCHEMA_CONTENT} characters"

  JSON_PAYLOAD=$(jq -n --arg schema "$SCHEMA_CONTENT" '{schema: $schema}')

  echo "$JSON_PAYLOAD" | curl -X POST \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    --data @- \
    http://localhost:8081/subjects/ad-requests-value/versions || echo "Failed to register ad-request-event schema"
else
  echo "Warning: ad-request-event.avsc not found at $PROJECT_ROOT/schemas/ad-request-event.avsc"
fi

echo "✅ Schemas registered successfully!"

echo "🪣 Creating S3 buckets in LocalStack..."

aws --endpoint-url=http://localhost:4566 s3 mb s3://analytics-platform-dev-data || true

echo "✅ S3 buckets created!"

echo "📊 Creating CloudWatch log groups..."

aws --endpoint-url=http://localhost:4566 logs create-log-group \
  --log-group-name "/aws/analytics-platform" || true

aws --endpoint-url=http://localhost:4566 logs create-log-group \
  --log-group-name "/aws/analytics-platform/flink" || true

aws --endpoint-url=http://localhost:4566 logs create-log-group \
  --log-group-name "/aws/analytics-platform/lambda" || true

echo "✅ CloudWatch log groups created!"

echo "🔍 Creating OpenSearch indices..."

curl -X PUT "localhost:9200/analytics-dev-events" \
  -H 'Content-Type: application/json' \
  -d '{
    "settings": {
      "number_of_shards": 1,
      "number_of_replicas": 0
    },
    "mappings": {
      "properties": {
        "event_id": {"type": "keyword"},
        "event_type": {"type": "keyword"},
        "timestamp": {"type": "date"},
        "campaign_id": {"type": "keyword"},
        "user_id": {"type": "keyword"}
      }
    }
  }' || true

echo "✅ OpenSearch indices created!"

echo "🎉 Local environment initialization complete!"
echo ""
echo "Services available at:"
echo "  - Kafka: localhost:9092"
echo "  - Schema Registry: http://localhost:8081"
echo "  - Redis: localhost:6379"
echo "  - Flink Dashboard: http://localhost:8080"
echo "  - OpenSearch: http://localhost:9200"
echo "  - OpenSearch Dashboards: http://localhost:5601"
echo "  - LocalStack: http://localhost:4566"
echo ""