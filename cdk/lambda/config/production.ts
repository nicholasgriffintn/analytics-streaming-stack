import { EnvironmentConfig } from '../types/config';
import { baseConfig } from './base';

export const productionConfig: EnvironmentConfig = {
  ...baseConfig,
  environment: 'production',
  logLevel: 'info',
  kafka: {
    brokers: [
      process.env.ANALYTICS_KAFKA_BROKER_1!,
      process.env.ANALYTICS_KAFKA_BROKER_2!,
      process.env.ANALYTICS_KAFKA_BROKER_3!,
    ],
    clientId: 'analytics-platform-prod',
    groupId: 'analytics-consumer-prod',
    sasl: {
      mechanism: 'scram-sha-256',
      username: process.env.ANALYTICS_KAFKA_USERNAME!,
      password: process.env.ANALYTICS_KAFKA_PASSWORD!,
    },
    ssl: true,
    connectionTimeout: 3000,
    requestTimeout: 30000,
    retry: {
      initialRetryTime: 100,
      retries: 8,
    },
  },
  redis: {
    host: process.env.ANALYTICS_REDIS_HOST!,
    port: parseInt(process.env.ANALYTICS_REDIS_PORT || '6379'),
    password: process.env.ANALYTICS_REDIS_PASSWORD!,
    db: 0,
    keyPrefix: 'analytics:prod:',
    ttl: 7200, // 2 hours
  },
  s3: {
    bucket: process.env.ANALYTICS_S3_BUCKET!,
    region: process.env.AWS_REGION || 'eu-west-1',
    keyPrefix: 'events/',
    partitionFormat: 'year={year}/month={month}/day={day}/hour={hour}',
  },
  redshift: {
    host: process.env.ANALYTICS_REDSHIFT_HOST!,
    port: parseInt(process.env.ANALYTICS_REDSHIFT_PORT || '5439'),
    database: process.env.ANALYTICS_REDSHIFT_DATABASE!,
    username: process.env.ANALYTICS_REDSHIFT_USERNAME!,
    password: process.env.ANALYTICS_REDSHIFT_PASSWORD!,
    schema: 'analytics',
  },
  opensearch: {
    endpoint: process.env.ANALYTICS_OPENSEARCH_ENDPOINT!,
    region: process.env.AWS_REGION || 'eu-west-1',
    indexPrefix: 'analytics-prod',
    indexRotation: 'daily',
  },
  processing: {
    ...baseConfig.processing!,
    flink: {
      ...baseConfig.processing!.flink,
      parallelism: 8,
      maxParallelism: 128,
      checkpointInterval: 60000, // 1 minute
      checkpointTimeout: 600000, // 10 minutes
    },
    thresholds: {
      ...baseConfig.processing!.thresholds,
      fraudConfidenceThreshold: 0.85,
      budgetAlertThreshold: 0.95,
    },
  },
} as EnvironmentConfig;
