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

curl -X POST \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data @schemas/base-event.avsc \
  http://localhost:8081/subjects/base-event/versions

curl -X POST \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data @schemas/impression-event.avsc \
  http://localhost:8081/subjects/ad-impressions-value/versions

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