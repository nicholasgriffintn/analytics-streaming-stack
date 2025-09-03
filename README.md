# Analytics Streaming Stack

Just a basic analytics streaming stack with CDK and a range of technologies for me to test with an mess around with services like Kafka.

This stack processes analytics events (impressions, clicks, conversions) through a real-time streaming pipeline and then provides it for further analysis.

- **Event Ingestion**: REST API (API Gateway + Lambda) accepts events via HTTP POST
- **Message Queue**: Apache Kafka for reliable event streaming
- **Real-time Processing**: Apache Flink jobs for aggregation, enrichment, attribution, and fraud detection
- **Data Storage**: OpenSearch for real-time analytics, Redshift for batch analytics
- **Infrastructure**: Fully managed AWS services via CDK

## Data Flow

```
Events → API Gateway → Lambda → Kafka → Flink Jobs → OpenSearch/Redshift
     ↑          ↑          ↑        ↑         ↑            ↓
   Users    Validation   Auth    Topics   Processing   Dashboards
```

## Local Development Setup

### Prerequisites

- **Node.js** >= 22.0.0
- **Docker** and Docker Compose
- **AWS CLI** (configured with credentials)
- **Python 3.10+** (for Flink jobs)
- **Java 11+** (for Kafka and Flink)

### 1. Clone and Install Dependencies

```bash
# Install root dependencies
npm install

# Install CDK dependencies
cd cdk && npm install
```

### 2. Start Local Infrastructure

```bash
# Start all services (Kafka, Flink, OpenSearch, Redis, LocalStack)
npm run docker:up

# Or use docker-compose directly
docker-compose up -d
```

Wait for all services to be healthy (this may take 5-10 minutes):

```bash
# Check service status
docker-compose ps

# View logs
docker-compose logs -f kafka
```

### 3. Initialize Local Environment

```bash
# Run initialization script to create topics, schemas, and indices
./scripts/init-local-env.sh
```

This script will:
- ✅ Create Kafka topics with proper partitioning and retention
- ✅ Register Avro schemas with Schema Registry
- ✅ Create S3 buckets in LocalStack
- ✅ Set up CloudWatch log groups
- ✅ Initialize OpenSearch indices

### 4. Build and Deploy CDK Stack (Local)

```bash
# Build the CDK project
npm run build:cdk

# Deploy to local environment
cd cdk && npm run cdk:deploy -- --context environment=development
```

### 5. Test the Setup

#### Create API Keys for Testing

First, create the API keys secret in LocalStack:

```bash
# Create API keys secret in LocalStack
aws --endpoint-url=http://localhost:4566 secretsmanager create-secret \
  --name analytics/api-keys-development \
  --secret-string '{
    "keys": {
      "test-api-key-123": {
        "name": "Test Client",
        "permissions": ["events:ingest", "events:*"],
        "rateLimit": {
          "requestsPerMinute": 1000,
          "requestsPerHour": 50000
        },
        "enabled": true
      },
      "dev-api-key-456": {
        "name": "Development Client",
        "permissions": ["events:*"],
        "enabled": true
      }
    }
  }'

# Verify the secret was created
aws --endpoint-url=http://localhost:4566 secretsmanager list-secrets
```

#### Send Test Events

```bash
# Example API call to send events
curl -X POST http://localhost:8080/events \
  -H "Content-Type: application/json" \
  -H "x-api-key: your-api-key" \
  -d '{
    "events": [
      {
        "event_id": "123e4567-e89b-12d3-a456-426614174000",
        "event_type": "impression",
        "timestamp": "2024-01-01T10:00:00Z",
        "user_id": "user123",
        "campaign_id": "camp456",
        "creative_id": "creative789",
        "device_info": {
          "type": "mobile",
          "os": "iOS",
          "browser": "Safari"
        },
        "geo": {
          "country": "US",
          "region": "CA",
          "city": "San Francisco"
        }
      }
    ]
  }'
```

#### Monitor

```bash
# Check Kafka topics
docker exec analytics-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic ad-impressions \
  --from-beginning

# Check OpenSearch data
curl "http://localhost:9200/analytics-dev-events/_search?pretty"

# View Flink dashboard
open http://localhost:8080
```

## Services and Ports

| Service | Local Port | Description |
|---------|------------|-------------|
| Kafka | 9092 | Message broker |
| Schema Registry | 8081 | Avro schema management |
| Flink JobManager | 8080 | Flink dashboard |
| Flink TaskManager | N/A | Flink processing |
| OpenSearch | 9200 | Search and analytics |
| OpenSearch Dashboards | 5601 | Kibana-style interface |
| Redis | 6379 | Caching and state |
| LocalStack | 4566 | AWS services emulation |
| API Gateway (Local) | 8080 | Event ingestion API |

## Production Deployment

### AWS Prerequisites

```bash
# Configure AWS CLI
aws configure

# Bootstrap CDK (one-time)
cd cdk && cdk bootstrap
```

### Environment Configuration

The stack supports multiple environments:
- **development**: Local development with LocalStack
- **staging**: AWS staging environment
- **production**: Production environment

Configuration files:
- `cdk/lambda/config/base.ts` - Base configuration
- `cdk/lambda/config/development.ts` - Development overrides
- `cdk/lambda/config/production.ts` - Production overrides

### Deploy to Production

```bash
# Deploy with production context
cd cdk && cdk deploy --context environment=production

# Or use npm script
npm run cdk:deploy:prod
```
