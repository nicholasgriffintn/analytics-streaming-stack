# Fraud Detection Flink Job

AWS Managed Flink job for real-time fraud detection in advertising events.

## Overview

This job processes enriched advertising events to detect fraudulent activity patterns in real-time. It implements multiple fraud detection algorithms including click fraud detection, bot traffic identification, budget overspend protection, and statistical anomaly detection using machine learning techniques.

## Job Architecture

The fraud detection job:

1. **Consumes enriched events** from the `enriched-events` Kafka topic
2. **Maintains stateful user behavior tracking** using Flink's keyed state
3. **Implements pattern detection** for unusual click rates and bot behavior
4. **Creates anomaly detection algorithms** using statistical thresholds and Isolation Forest
5. **Writes fraud alerts** to monitoring system with severity levels
6. **Adds campaign budget overspend protection** logic with real-time alerts

## Fraud Detection Algorithms

### 1. Click Fraud Detection
- **High Click Rate**: Detects users exceeding configurable clicks per minute threshold
- **Regular Click Intervals**: Identifies bot-like regular clicking patterns using statistical analysis
- **Rapid Successive Clicks**: Flags multiple clicks within short time windows
- **Unusual CTR**: Detects abnormally high click-to-impression ratios

### 2. Bot Traffic Detection
- **User Agent Analysis**: Identifies single user agent with high activity volumes
- **Device Consistency**: Detects single device type with excessive click activity
- **Geographic Consistency**: Flags single location with high activity volume
- **Activity Pattern Analysis**: Uses coefficient of variation to detect uniform hourly patterns
- **Session Behavior**: Identifies extremely high event rates per hour
- **Missing Referrer Patterns**: Detects high click activity without referrer information

### 3. Budget Overspend Protection
- **Daily Budget Monitoring**: Tracks campaign spending against daily budget limits
- **Real-time Alerts**: Generates alerts when spending exceeds configurable thresholds (default: 90%)
- **Critical Alerts**: Escalates to critical severity when budget is fully exhausted
- **Spend Event Tracking**: Maintains detailed spend history for analysis

### 4. Statistical Anomaly Detection
- **Machine Learning**: Uses Isolation Forest algorithm for unsupervised anomaly detection
- **Feature Engineering**: Extracts behavioral features including event counts, diversity metrics, timing patterns
- **Adaptive Learning**: Continuously updates model with new behavioral data
- **Confidence Scoring**: Provides probabilistic confidence scores for detected anomalies

## State Management

The job maintains several types of keyed state per user:

- **User Behavior State**: Event counts, timing patterns, device/location diversity
- **Click Tracking State**: Click intervals, rapid click detection
- **Campaign Budget State**: Daily spend tracking, spend event history
- **Anomaly Detector State**: Feature history, trained model parameters

State cleanup is performed periodically to prevent memory issues.

## Output Format

Fraud alerts are published to the `fraud-alerts` Kafka topic with the following structure:

```json
{
  "alert_id": "fraud_event123_1640995200",
  "event_id": "event123",
  "fraud_type": "click_fraud|bot_traffic|budget_overspend|invalid_traffic",
  "confidence_score": 0.85,
  "detected_patterns": ["High click rate: 15.2 clicks/min"],
  "alert_timestamp": "2023-12-31T12:00:00Z",
  "severity": "high|medium|low|critical",
  "campaign_id": "campaign123",
  "user_id": "user456",
  "additional_data": {
    "click_rate": 15.2,
    "total_clicks": 152,
    "total_impressions": 1000
  }
}
```
