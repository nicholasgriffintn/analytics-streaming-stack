import * as ec2 from 'aws-cdk-lib/aws-ec2';

import type { EnvironmentConfig } from './types';

export const baseConfig: Omit<EnvironmentConfig, 'environment'> = {
  vpc: {
    cidr: '10.0.0.0/16',
    maxAzs: 3,
    natGateways: 3,
  },
  msk: {
    instanceType: ec2.InstanceType.of(ec2.InstanceClass.M5, ec2.InstanceSize.LARGE),
    numberOfBrokers: 3,
    storagePerBrokerGb: 100,
    monitoring: 'PER_TOPIC_PER_BROKER',
  },
  openSearch: {
    dataNodes: 1,
    dataNodeInstanceType: 't3.small.search',
    masterNodes: 0,
    storageGb: 20,
    zoneAwareness: false,
  },
  redshift: {
    baseCapacity: 8,
    storageGb: 32,
  },
  dataStorage: {
    lifecycleRules: {
      adRequestsRetentionDays: 365, // 1 year
      impressionsRetentionDays: 1095, // 3 years
      clicksConversionsRetentionDays: 2555, // 7 years
      conversionsRetentionDays: 2555, // 7 years
    },
  },
  lambda: {
    timeoutSeconds: 30,
    memorySize: 512,
    reservedConcurrentExecutions: 100,
  },
  flink: {
    enrichmentParallelism: 2,
    aggregationParallelism: 4,
    attributionParallelism: 2,
    fraudDetectionParallelism: 3,
    checkpointIntervalMs: 60000,
    windowHours: 24,
    fraudThreshold: 0.95,
    detectionWindowMinutes: 5,
  },
  apiGateway: {
    throttlingRateLimit: 10000,
    throttlingBurstLimit: 20000,
    logRetentionDays: 30,
  },
  monitoring: {
    logRetentionDays: 30,
    enableDetailedMonitoring: true,
    enableEnhancedMetrics: true,
    apiErrorThreshold: 10,
    apiLatencyThreshold: 500,
    lambdaDurationThreshold: 25000,
    lambdaThrottleThreshold: 1,
    mskCpuThreshold: 80,
    mskMemoryThreshold: 85,
    evaluationPeriods: 2,
    metricPeriodMinutes: 5,
  },
  kafka: {
    topics: {
      'ad-requests': {
        partitions: 20,
        replicationFactor: 3,
        retentionHours: 24,
        cleanupPolicy: 'delete',
        compressionType: 'lz4',
      },
      'ad-impressions': {
        partitions: 15,
        replicationFactor: 3,
        retentionHours: 168,
        cleanupPolicy: 'delete',
        compressionType: 'lz4',
      },
      'ad-clicks': {
        partitions: 10,
        replicationFactor: 3,
        retentionHours: 720,
        cleanupPolicy: 'delete',
        compressionType: 'lz4',
      },
      'conversions': {
        partitions: 5,
        replicationFactor: 3,
        retentionHours: 2160,
        cleanupPolicy: 'delete',
        compressionType: 'lz4',
      },
      'ad-requests-dlq': {
        partitions: 3,
        replicationFactor: 3,
        retentionHours: 168,
        cleanupPolicy: 'delete',
        compressionType: 'lz4',
      },
      'ad-impressions-dlq': {
        partitions: 3,
        replicationFactor: 3,
        retentionHours: 168,
        cleanupPolicy: 'delete',
        compressionType: 'lz4',
      },
      'ad-clicks-dlq': {
        partitions: 3,
        replicationFactor: 3,
        retentionHours: 168,
        cleanupPolicy: 'delete',
        compressionType: 'lz4',
      },
      'conversions-dlq': {
        partitions: 3,
        replicationFactor: 3,
        retentionHours: 168,
        cleanupPolicy: 'delete',
        compressionType: 'lz4',
      },
      'ad-requests-enriched': {
        partitions: 20,
        replicationFactor: 3,
        retentionHours: 24,
        cleanupPolicy: 'delete',
        compressionType: 'lz4',
      },
      'ad-impressions-enriched': {
        partitions: 15,
        replicationFactor: 3,
        retentionHours: 168,
        cleanupPolicy: 'delete',
        compressionType: 'lz4',
      },
      'ad-clicks-enriched': {
        partitions: 10,
        replicationFactor: 3,
        retentionHours: 720,
        cleanupPolicy: 'delete',
        compressionType: 'lz4',
      },
      'conversions-enriched': {
        partitions: 5,
        replicationFactor: 3,
        retentionHours: 2160,
        cleanupPolicy: 'delete',
        compressionType: 'lz4',
      },
    },
  },
};
