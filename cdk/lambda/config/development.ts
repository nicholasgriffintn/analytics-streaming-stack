import { EnvironmentConfig } from '../types/config';
import { baseConfig } from './base';

export const developmentConfig: EnvironmentConfig = {
  ...baseConfig,
  environment: 'development',
  logLevel: 'debug',
  kafka: {
    brokers: ['localhost:9092'],
    clientId: 'analytics-platform-dev',
    groupId: 'analytics-consumer-dev',
    connectionTimeout: 3000,
    requestTimeout: 30000,
    retry: {
      initialRetryTime: 100,
      retries: 8,
    },
  },
  redis: {
    host: 'localhost',
    port: 6379,
    db: 0,
    keyPrefix: 'analytics:dev:',
    ttl: 3600, // 1 hour
  },
  s3: {
    bucket: 'analytics-platform-dev-data',
    region: 'eu-west-1',
    keyPrefix: 'events/',
    partitionFormat: 'year={year}/month={month}/day={day}/hour={hour}',
  },
  redshift: {
    host: 'localhost',
    port: 5439,
    database: 'analytics_dev',
    username: 'analytics_user',
    password: 'dev_password',
    schema: 'public',
  },
  opensearch: {
    endpoint: 'http://localhost:9200',
    region: 'eu-west-1',
    indexPrefix: 'analytics-dev',
    indexRotation: 'daily',
  },
  monitoring: {
    ...baseConfig.monitoring!,
    cloudwatch: {
      ...baseConfig.monitoring!.cloudwatch,
      namespace: 'AnalyticsPlatform/Dev',
      endpoint: 'http://localhost:4566', // LocalStack endpoint
    },
    xray: {
      ...baseConfig.monitoring!.xray,
      endpoint: 'http://localhost:4566', // LocalStack endpoint
    },
  },
  processing: {
    ...baseConfig.processing!,
    flink: {
      ...baseConfig.processing!.flink,
      parallelism: 1,
      checkpointInterval: 30000,
    },
  },
} as EnvironmentConfig;
