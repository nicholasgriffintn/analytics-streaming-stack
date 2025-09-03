import { EnvironmentConfig } from '../types/config';
import { baseConfig } from './base';

export const stagingConfig: EnvironmentConfig = {
  ...baseConfig,
  environment: 'staging',
  logLevel: 'info',
  kafka: {
    brokers: [
      process.env.ANALYTICS_KAFKA_BROKER_1 || 'kafka-staging-1:9092',
      process.env.ANALYTICS_KAFKA_BROKER_2 || 'kafka-staging-2:9092',
      process.env.ANALYTICS_KAFKA_BROKER_3 || 'kafka-staging-3:9092',
    ],
    clientId: 'analytics-platform-staging',
    groupId: 'analytics-consumer-staging',
    sasl: {
      mechanism: 'scram-sha-256',
      username: process.env.ANALYTICS_KAFKA_USERNAME || '',
      password: process.env.ANALYTICS_KAFKA_PASSWORD || '',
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
    host: process.env.ANALYTICS_REDIS_HOST || 'redis-staging',
    port: parseInt(process.env.ANALYTICS_REDIS_PORT || '6379'),
    password: process.env.ANALYTICS_REDIS_PASSWORD,
    db: 0,
    keyPrefix: 'analytics:staging:',
    ttl: 3600, // 1 hour
  },
  s3: {
    bucket:
      process.env.ANALYTICS_S3_BUCKET || 'analytics-platform-staging-data',
    region: process.env.AWS_REGION || 'eu-west-1',
    keyPrefix: 'events/',
    partitionFormat: 'year={year}/month={month}/day={day}/hour={hour}',
  },
  redshift: {
    host:
      process.env.ANALYTICS_REDSHIFT_HOST ||
      'redshift-staging.cluster.amazonaws.com',
    port: parseInt(process.env.ANALYTICS_REDSHIFT_PORT || '5439'),
    database: process.env.ANALYTICS_REDSHIFT_DATABASE || 'analytics_staging',
    username: process.env.ANALYTICS_REDSHIFT_USERNAME || 'analytics_user',
    password: process.env.ANALYTICS_REDSHIFT_PASSWORD || '',
    schema: 'analytics',
  },
  opensearch: {
    endpoint:
      process.env.ANALYTICS_OPENSEARCH_ENDPOINT ||
      'https://opensearch-staging.amazonaws.com',
    region: process.env.AWS_REGION || 'eu-west-1',
    indexPrefix: 'analytics-staging',
    indexRotation: 'daily',
  },
  processing: {
    ...baseConfig.processing!,
    flink: {
      ...baseConfig.processing!.flink,
      parallelism: 2,
      maxParallelism: 64,
    },
  },
} as EnvironmentConfig;
