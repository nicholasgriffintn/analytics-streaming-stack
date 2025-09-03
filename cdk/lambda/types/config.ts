export interface KafkaConfig {
  brokers: string[];
  clientId: string;
  groupId: string;
  sasl?: {
    mechanism: 'plain' | 'scram-sha-256' | 'scram-sha-512';
    username: string;
    password: string;
  };
  ssl?: boolean;
  connectionTimeout: number;
  requestTimeout: number;
  retry: {
    initialRetryTime: number;
    retries: number;
  };
}

export interface RedisConfig {
  host: string;
  port: number;
  password?: string;
  db: number;
  keyPrefix: string;
  ttl: number; // TTL in seconds
}

export interface S3Config {
  bucket: string;
  region: string;
  keyPrefix: string;
  partitionFormat: string; // e.g., "year={year}/month={month}/day={day}/hour={hour}"
}

export interface RedshiftConfig {
  host: string;
  port: number;
  database: string;
  username: string;
  password: string;
  schema: string;
}

export interface OpenSearchConfig {
  endpoint: string;
  region: string;
  indexPrefix: string;
  indexRotation: 'daily' | 'weekly' | 'monthly';
}

export interface MonitoringConfig {
  cloudwatch: {
    region: string;
    namespace: string;
    logGroup: string;
    endpoint?: string; // For LocalStack in development
  };
  xray: {
    enabled: boolean;
    samplingRate: number;
    endpoint?: string; // For LocalStack in development
  };
  prometheus: {
    endpoint?: string;
    pushGateway?: string;
  };
  grafana: {
    endpoint?: string;
    apiKey?: string;
  };
}

export interface ProcessingConfig {
  flink: {
    checkpointInterval: number;
    checkpointTimeout: number;
    parallelism: number;
    maxParallelism: number;
  };
  windows: {
    aggregationWindows: number[]; // Window sizes in minutes
    attributionWindow: number; // Attribution window in hours
    fraudDetectionWindow: number; // Fraud detection window in minutes
  };
  thresholds: {
    fraudConfidenceThreshold: number;
    budgetAlertThreshold: number;
    latencyAlertThreshold: number;
  };
}

export interface EnvironmentConfig {
  environment: 'development' | 'staging' | 'production';
  logLevel: 'debug' | 'info' | 'warn' | 'error';
  kafka: KafkaConfig;
  redis: RedisConfig;
  s3: S3Config;
  redshift: RedshiftConfig;
  opensearch: OpenSearchConfig;
  monitoring: MonitoringConfig;
  processing: ProcessingConfig;
}

export interface TopicConfig {
  name: string;
  partitions: number;
  replicationFactor: number;
  retentionMs: number;
  compressionType: 'none' | 'gzip' | 'snappy' | 'lz4' | 'zstd';
}

export const KAFKA_TOPICS: Record<string, TopicConfig> = {
  AD_REQUESTS: {
    name: 'ad-requests',
    partitions: 20,
    replicationFactor: 3,
    retentionMs: 24 * 60 * 60 * 1000, // 1 day
    compressionType: 'lz4',
  },
  AD_IMPRESSIONS: {
    name: 'ad-impressions',
    partitions: 15,
    replicationFactor: 3,
    retentionMs: 7 * 24 * 60 * 60 * 1000, // 7 days
    compressionType: 'lz4',
  },
  AD_CLICKS: {
    name: 'ad-clicks',
    partitions: 10,
    replicationFactor: 3,
    retentionMs: 30 * 24 * 60 * 60 * 1000, // 30 days
    compressionType: 'lz4',
  },
  CONVERSIONS: {
    name: 'conversions',
    partitions: 5,
    replicationFactor: 3,
    retentionMs: 90 * 24 * 60 * 60 * 1000, // 90 days
    compressionType: 'lz4',
  },
  ENRICHED_EVENTS: {
    name: 'enriched-events',
    partitions: 15,
    replicationFactor: 3,
    retentionMs: 7 * 24 * 60 * 60 * 1000, // 7 days
    compressionType: 'lz4',
  },
  FRAUD_ALERTS: {
    name: 'fraud-alerts',
    partitions: 3,
    replicationFactor: 3,
    retentionMs: 30 * 24 * 60 * 60 * 1000, // 30 days
    compressionType: 'lz4',
  },
};
