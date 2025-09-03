export enum EventType {
  AD_REQUEST = 'ad-request',
  IMPRESSION = 'impression',
  CLICK = 'click',
  CONVERSION = 'conversion',
}

export enum DeviceType {
  MOBILE = 'mobile',
  DESKTOP = 'desktop',
  TABLET = 'tablet',
}

export interface DeviceInfo {
  type: DeviceType;
  os: string;
  browser: string;
}

export interface GeoLocation {
  country: string; // ISO 3166 country code
  region: string;
  city: string;
  lat: number;
  lon: number;
}

export interface BaseEvent {
  event_id: string; // UUID
  event_type: EventType;
  timestamp: string; // ISO 8601 timestamp
  user_id: string; // Hashed user identifier
  session_id: string;
  campaign_id: string;
  creative_id: string;
  placement_id: string;
  device_info: DeviceInfo;
  geo: GeoLocation;
  user_agent: string;
  referrer: string;
  custom_attributes: Record<string, any>;
}

export interface AdRequestEvent extends BaseEvent {
  event_type: EventType.AD_REQUEST;
  requested_formats: string[];
  floor_price_usd: number;
  auction_id: string;
}

export interface ImpressionEvent extends BaseEvent {
  event_type: EventType.IMPRESSION;
  bid_price_usd: number;
  auction_id: string;
  ad_size: string;
  viewability_score?: number;
}

export interface ClickEvent extends BaseEvent {
  event_type: EventType.CLICK;
  bid_price_usd: number;
  click_coordinates?: {
    x: number;
    y: number;
  };
  landing_page_url: string;
}

export interface ConversionEvent extends BaseEvent {
  event_type: EventType.CONVERSION;
  conversion_type: string;
  conversion_value_usd: number;
  order_id?: string;
  product_ids?: string[];
}

export type AdEvent =
  | AdRequestEvent
  | ImpressionEvent
  | ClickEvent
  | ConversionEvent;

export interface EnrichedEvent {
  event_id: string;
  event_type: EventType;
  timestamp: string;
  user_id: string;
  session_id?: string;
  campaign_id: string;
  creative_id?: string;
  placement_id?: string;
  bid_price_usd?: number;
  device_info?: DeviceInfo;
  geo?: GeoLocation;
  user_agent?: string;
  referrer?: string;
  custom_attributes?: Record<string, any>;
  campaign_metadata: CampaignMetadata;
  enrichment_timestamp: string;
}

export interface CampaignMetadata {
  campaign_id: string;
  advertiser_id: string;
  campaign_name: string;
  budget_usd: number;
  daily_budget_usd: number;
  start_date: string;
  end_date: string;
  targeting: {
    geo_countries: string[];
    device_types: DeviceType[];
    demographics: Record<string, any>;
  };
  creatives: Creative[];
}

export interface Creative {
  creative_id: string;
  creative_name: string;
  creative_type: string;
  asset_urls: string[];
  dimensions: {
    width: number;
    height: number;
  };
}
