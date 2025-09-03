# Event Enrichment Job

## Overview

The Event Enrichment Job is a real-time stream processing application that enriches raw advertising events with campaign metadata. It consumes events from multiple Kafka topics, fetches campaign information from Redis cache with DynamoDB fallback, and publishes enriched events for downstream processing.

This includes:

### Real-time Event Processing
- **Low Latency**: Sub-100ms enrichment processing per event
- **High Throughput**: Handles 50,000+ events/second with horizontal scaling
- **Fault Tolerance**: Automatic recovery with Flink checkpointing every 60 seconds

### Campaign Metadata Enrichment
- **Redis Cache**: Primary lookup with 1-hour TTL for optimal performance
- **DynamoDB Fallback**: Automatic fallback for cache misses with result caching
- **Default Metadata**: Graceful handling of unknown campaigns with placeholder data

### Data Quality & Reliability
- **Schema Validation**: Ensures event structure integrity before processing
- **Error Handling**: Continues processing with default metadata on failures
- **Monitoring**: Comprehensive metrics for cache hit rates and processing latency


## Data Flow

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│   Raw Events    │    │   Enrichment     │    │ Enriched Events │
│   (Kafka)       │───▶│   Processing     │───▶│   (Kafka)       │
│                 │    │                  │    │                 │
│ • ad-requests   │    │ ┌──────────────┐ │    │ enriched-events │
│ • ad-impressions│    │ │ Redis Cache  │ │    │                 │
│ • ad-clicks     │    │ │ (Primary)    │ │    │                 │
│ • conversions   │    │ └──────────────┘ │    │                 │
└─────────────────┘    │ ┌──────────────┐ │    └─────────────────┘
                       │ │ DynamoDB     │ │
                       │ │ (Fallback)   │ │
                       │ └──────────────┘ │
                       └──────────────────┘
```


## Input Events

The job consumes events from four Kafka topics:

### ad-requests
```json
{
  "event_id": "req_123456789",
  "event_type": "request",
  "timestamp": "2024-01-15T10:30:00.000Z",
  "user_id": "user_abc123",
  "session_id": "session_xyz789",
  "campaign_id": "camp_456",
  "creative_id": "creative_789",
  "placement_id": "placement_101",
  "device_info": {
    "type": "mobile",
    "os": "iOS",
    "browser": "Safari"
  },
  "geo": {
    "country": "US",
    "region": "CA",
    "city": "San Francisco"
  },
  "user_agent": "Mozilla/5.0...",
  "referrer": "https://example.com",
  "custom_attributes": {}
}
```

### ad-impressions
```json
{
  "event_id": "imp_123456789",
  "event_type": "impression",
  "timestamp": "2024-01-15T10:30:01.000Z",
  "user_id": "user_abc123",
  "session_id": "session_xyz789",
  "campaign_id": "camp_456",
  "creative_id": "creative_789",
  "placement_id": "placement_101",
  "bid_price_usd": 0.25,
  "device_info": { /* same as request */ },
  "geo": { /* same as request */ },
  "user_agent": "Mozilla/5.0...",
  "referrer": "https://example.com",
  "custom_attributes": {}
}
```

### ad-clicks
```json
{
  "event_id": "click_123456789",
  "event_type": "click",
  "timestamp": "2024-01-15T10:30:05.000Z",
  "user_id": "user_abc123",
  "session_id": "session_xyz789",
  "campaign_id": "camp_456",
  "creative_id": "creative_789",
  "placement_id": "placement_101",
  "bid_price_usd": 0.25,
  "device_info": { /* same as request */ },
  "geo": { /* same as request */ },
  "user_agent": "Mozilla/5.0...",
  "referrer": "https://example.com",
  "custom_attributes": {}
}
```

### conversions
```json
{
  "event_id": "conv_123456789",
  "event_type": "conversion",
  "timestamp": "2024-01-15T10:45:00.000Z",
  "user_id": "user_abc123",
  "session_id": "session_xyz789",
  "campaign_id": "camp_456",
  "creative_id": "creative_789",
  "placement_id": "placement_101",
  "conversion_value_usd": 25.00,
  "conversion_type": "purchase",
  "device_info": { /* same as request */ },
  "geo": { /* same as request */ },
  "user_agent": "Mozilla/5.0...",
  "referrer": "https://example.com",
  "custom_attributes": {}
}
```

## Campaign Metadata Structure

The enrichment process adds comprehensive campaign metadata from Redis/DynamoDB:

```json
{
  "campaign_id": "camp_456",
  "advertiser_id": "adv_123",
  "campaign_name": "Summer Sale 2024",
  "budget_usd": 10000.00,
  "daily_budget_usd": 500.00,
  "start_date": "2024-01-01",
  "end_date": "2024-03-31",
  "targeting": {
    "geo_countries": ["US", "CA", "GB"],
    "device_types": ["mobile", "desktop"],
    "demographics": {
      "age_ranges": ["18-24", "25-34"],
      "interests": ["technology", "gaming"]
    }
  },
  "creatives": [
    {
      "creative_id": "creative_789",
      "creative_type": "banner",
      "dimensions": "300x250",
      "format": "image/jpeg"
    }
  ]
}
```

## Output Events

Enriched events are published to the `enriched-events` topic:

```json
{
  "event_id": "imp_123456789",
  "event_type": "impression",
  "timestamp": "2024-01-15T10:30:01.000Z",
  "user_id": "user_abc123",
  "session_id": "session_xyz789",
  "campaign_id": "camp_456",
  "creative_id": "creative_789",
  "placement_id": "placement_101",
  "bid_price_usd": 0.25,
  "device_info": {
    "type": "mobile",
    "os": "iOS",
    "browser": "Safari"
  },
  "geo": {
    "country": "US",
    "region": "CA",
    "city": "San Francisco"
  },
  "user_agent": "Mozilla/5.0...",
  "referrer": "https://example.com",
  "custom_attributes": {},
  "campaign_metadata": {
    "campaign_id": "camp_456",
    "advertiser_id": "adv_123",
    "campaign_name": "Summer Sale 2024",
    "budget_usd": 10000.00,
    "daily_budget_usd": 500.00,
    "start_date": "2024-01-01",
    "end_date": "2024-03-31",
    "targeting": {
      "geo_countries": ["US", "CA", "GB"],
      "device_types": ["mobile", "desktop"],
      "demographics": {
        "age_ranges": ["18-24", "25-34"],
        "interests": ["technology", "gaming"]
      }
    },
    "creatives": [
      {
        "creative_id": "creative_789",
        "creative_type": "banner",
        "dimensions": "300x250",
        "format": "image/jpeg"
      }
    ]
  },
  "enrichment_timestamp": "2024-01-15T10:30:01.123Z"
}
```
