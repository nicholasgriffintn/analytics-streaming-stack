# Real-time Aggregation Job

## Overview

The Real-time Aggregation Job is a high-performance stream processing application that computes advertising metrics in real-time. It consumes enriched events from Kafka, calculates sliding window aggregations for multiple time intervals, and writes results to OpenSearch for immediate dashboard visualization.

This includes:

### Multi-Window Aggregations
- **1-Minute Windows**: Ultra-low latency metrics for real-time monitoring
- **5-Minute Windows**: Balanced view for operational dashboards  
- **1-Hour Windows**: Strategic metrics for campaign optimization
- **Sliding Windows**: Continuous updates every minute for smooth visualization

### Comprehensive Metrics
- **Performance**: CTR, CVR, CPM, CPC, CPA calculations
- **Revenue**: RPM, ROAS, total spend and revenue tracking
- **Segmentation**: Device type and geographic breakdowns
- **Unique Users**: Deduplicated user counting per window

### Real-time Processing
- **Sub-Second Latency**: Metrics available within 500ms of event ingestion
- **Event-Time Processing**: Handles late-arriving events with 2-minute watermarks
- **Fault Tolerance**: Checkpointing every 30 seconds for minimal data loss

## Data Flow

```
┌─────────────────┐    ┌──────────────────────────────────┐    ┌─────────────────┐
│ Enriched Events │    │        Aggregation Engine        │    │   OpenSearch    │
│    (Kafka)      │───▶│                                  │───▶│   Indices       │
│                 │    │ ┌─────────────┐ ┌─────────────┐  │    │                 │
│ enriched-events │    │ │  1-minute   │ │  5-minute   │  │    │ • 1m metrics   │
│                 │    │ │   Windows   │ │   Windows   │  │    │ • 5m metrics   │
└─────────────────┘    │ └─────────────┘ └─────────────┘  │    │ • 1h metrics   │
                       │ ┌─────────────┐                  │    │                 │
                       │ │  1-hour     │                  │    │                 │
                       │ │   Windows   │                  │    │                 │
                       │ └─────────────┘                  │    │                 │
                       └──────────────────────────────────┘    └─────────────────┘
```


## Input Events

The job consumes enriched events from the `enriched-events` Kafka topic:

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
  "campaign_metadata": {
    "advertiser_id": "adv_123",
    "campaign_name": "Summer Sale 2024",
    "budget_usd": 10000.00,
    "daily_budget_usd": 500.00
  },
  "enrichment_timestamp": "2024-01-15T10:30:01.123Z"
}
```

## Aggregation Logic

### Keying Strategy
Events are keyed by `(campaign_id, creative_id)` to enable parallel processing and ensure related events are processed together.

### Window Types
- **Sliding Windows**: Each window slides by 1 minute, providing continuous metric updates
- **Event Time**: Uses event timestamp for accurate time-based aggregations
- **Watermarks**: 2-minute watermark allows processing of late events

### Metric Calculations

#### Basic Counts
```python
impression_count = count(events where event_type == 'impression')
click_count = count(events where event_type == 'click')
conversion_count = count(events where event_type == 'conversion')
unique_users = distinct_count(user_id)
```

#### Performance Metrics
```python
# Click-Through Rate (percentage)
ctr = (click_count / impression_count) * 100

# Conversion Rate (percentage)  
cvr = (conversion_count / click_count) * 100

# Cost Per Mille (per 1000 impressions)
cpm = (total_spend_usd / impression_count) * 1000

# Cost Per Click
cpc = total_spend_usd / click_count

# Cost Per Acquisition
cpa = total_spend_usd / conversion_count
```

#### Revenue Metrics
```python
# Revenue Per Mille (per 1000 impressions)
rpm = (total_revenue_usd / impression_count) * 1000

# Return on Ad Spend
roas = total_revenue_usd / total_spend_usd
```

## Output Metrics

Aggregated metrics are written to OpenSearch with daily rotating indices:

### Index Structure
- **1-minute metrics**: `analytics-metrics-1m-2024.01.15`
- **5-minute metrics**: `analytics-metrics-5m-2024.01.15`  
- **1-hour metrics**: `analytics-metrics-60m-2024.01.15`

### Document Schema
```json
{
  "campaign_id": "camp_456",
  "creative_id": "creative_789",
  "advertiser_id": "adv_123",
  "window_start": "2024-01-15T10:30:00.000Z",
  "window_end": "2024-01-15T10:31:00.000Z",
  "window_size_minutes": 1,
  
  // Basic counts
  "impression_count": 1250,
  "click_count": 45,
  "conversion_count": 3,
  "unique_users": 892,
  
  // Financial metrics
  "total_spend_usd": 312.50,
  "total_revenue_usd": 75.00,
  
  // Performance metrics
  "ctr": 3.6000,
  "cvr": 6.6667,
  "cpm": 250.0000,
  "cpc": 6.9444,
  "cpa": 104.1667,
  "rpm": 60.0000,
  "roas": 0.2400,
  
  // Device breakdown
  "device_breakdown": {
    "mobile_impressions": 875,
    "desktop_impressions": 300,
    "tablet_impressions": 75,
    "mobile_clicks": 32,
    "desktop_clicks": 10,
    "tablet_clicks": 3
  },
  
  // Geographic breakdown
  "geo_breakdown": {
    "us_impressions": 750,
    "ca_impressions": 300,
    "gb_impressions": 150,
    "other_impressions": 50,
    "us_clicks": 27,
    "ca_clicks": 12,
    "gb_clicks": 5,
    "other_clicks": 1
  },
  
  "calculation_timestamp": "2024-01-15T10:31:00.456Z"
}
```
