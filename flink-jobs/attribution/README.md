# Attribution Tracking Flink Job

This Flink job implements multi-touch attribution tracking for advertising events, providing insights into the customer journey and conversion attribution across different touchpoints.

## Overview

The attribution tracking job processes enriched click and conversion events to:

1. **Track User Journeys**: Maintains stateful processing of user touchpoints across 24-hour windows
2. **Calculate Multi-Touch Attribution**: Implements multiple attribution models (first-touch, last-touch, linear, time-decay, position-based)
3. **Output Attribution Results**: Writes detailed attribution analysis to Kafka topic and storage
4. **Manage State Efficiently**: Uses TTL configuration to automatically clean up expired user journeys

## Attribution Models

### First Touch Attribution
- **Logic**: 100% credit to the first touchpoint in the user journey
- **Use Case**: Understanding initial awareness and discovery channels

### Last Touch Attribution  
- **Logic**: 100% credit to the last touchpoint before conversion
- **Use Case**: Identifying closing/conversion channels

### Linear Attribution
- **Logic**: Equal credit distributed across all touchpoints
- **Use Case**: Balanced view of all touchpoint contributions

### Time Decay Attribution
- **Logic**: Exponential decay with more credit to recent touchpoints (12-hour half-life)
- **Use Case**: Emphasizing recency while considering full journey

### Position-Based Attribution
- **Logic**: 40% first touch, 40% last touch, 20% distributed among middle touchpoints
- **Use Case**: Balancing discovery and conversion while acknowledging nurturing

## Data Flow

```
Enriched Events (Kafka) 
    ↓
Event Parsing & Filtering (clicks + conversions only)
    ↓
Timestamp Assignment & Watermarking
    ↓
Key by User ID
    ↓
Stateful Attribution Processing
    ↓
Attribution Results (Kafka)
```

## State Management

- **Journey State**: Stores touchpoints for each user with 25-hour TTL
- **Conversion State**: Tracks pending conversions for attribution calculation
- **Cleanup**: Automatic state cleanup via TTL configuration
- **Checkpointing**: 2-minute intervals for fault tolerance

## Input Schema

Processes enriched events with the following structure:

```json
{
  "event_id": "uuid",
  "event_type": "click|conversion", 
  "timestamp": "ISO 8601",
  "user_id": "hashed_user_id",
  "campaign_id": "campaign_id",
  "creative_id": "creative_id",
  "conversion_value_usd": 123.45,
  "device_info": {...},
  "geo": {...}
}
```

## Output Schema

Produces attribution results for each conversion and model:

```json
{
  "conversion_event_id": "uuid",
  "conversion_timestamp": "ISO 8601",
  "user_id": "hashed_user_id", 
  "conversion_type": "purchase|signup|download",
  "conversion_value_usd": 123.45,
  "attribution_model": "first_touch|last_touch|linear|time_decay|position_based",
  "journey": {
    "user_id": "hashed_user_id",
    "total_touchpoints": 5,
    "unique_campaigns": 3,
    "journey_duration_hours": 18.5,
    "first_touch_timestamp": "ISO 8601",
    "last_touch_timestamp": "ISO 8601"
  },
  "attributed_touchpoints": [
    {
      "touchpoint": {
        "event_id": "uuid",
        "campaign_id": "campaign_id",
        "creative_id": "creative_id",
        "timestamp": "ISO 8601",
        "bid_price_usd": 1.25
      },
      "attribution_weight": 0.4,
      "attributed_value": 49.38
    }
  ],
  "total_attributed_value": 123.45,
  "calculation_timestamp": "ISO 8601"
}
```
