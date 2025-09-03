export interface MetricDimensions {
  campaign_id: string;
  creative_id?: string;
  geo_country?: string;
  device_type?: string;
  advertiser_id?: string;
}

export interface AggregatedMetrics {
  impressions: number;
  clicks: number;
  conversions: number;
  revenue_usd: number;
  spend_usd: number;
  ctr: number; // Click-through rate
  cpm: number; // Cost per mille
  cpc: number; // Cost per click
  cpa: number; // Cost per acquisition
  roas: number; // Return on ad spend
}

export interface WindowedMetrics {
  metric_id: string;
  window_start: string; // ISO 8601 timestamp
  window_end: string; // ISO 8601 timestamp
  window_duration_minutes: number;
  dimensions: MetricDimensions;
  metrics: AggregatedMetrics;
  calculated_at: string; // ISO 8601 timestamp
}

export interface AttributionEvent {
  attribution_id: string;
  user_id: string;
  conversion_event_id: string;
  attributed_events: AttributedEvent[];
  attribution_model: AttributionModel;
  total_attribution_value_usd: number;
  attribution_timestamp: string;
}

export interface AttributedEvent {
  event_id: string;
  event_type: string;
  campaign_id: string;
  creative_id: string;
  timestamp: string;
  attribution_weight: number; // 0.0 to 1.0
  attributed_value_usd: number;
}

export enum AttributionModel {
  FIRST_TOUCH = 'first_touch',
  LAST_TOUCH = 'last_touch',
  LINEAR = 'linear',
  TIME_DECAY = 'time_decay',
  POSITION_BASED = 'position_based',
}

export interface FraudAlert {
  alert_id: string;
  event_id: string;
  fraud_type: FraudType;
  confidence_score: number; // 0.0 to 1.0
  detected_patterns: string[];
  alert_timestamp: string;
  severity: AlertSeverity;
  campaign_id: string;
  user_id?: string;
}

export enum FraudType {
  CLICK_FRAUD = 'click_fraud',
  IMPRESSION_FRAUD = 'impression_fraud',
  BOT_TRAFFIC = 'bot_traffic',
  INVALID_TRAFFIC = 'invalid_traffic',
  BUDGET_OVERSPEND = 'budget_overspend',
}

export enum AlertSeverity {
  LOW = 'low',
  MEDIUM = 'medium',
  HIGH = 'high',
  CRITICAL = 'critical',
}
