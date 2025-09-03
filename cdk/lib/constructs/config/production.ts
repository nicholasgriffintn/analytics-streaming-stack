import * as ec2 from 'aws-cdk-lib/aws-ec2';

import { baseConfig } from './base';
import type { EnvironmentConfig } from './types';

export const productionConfig: EnvironmentConfig = {
  ...baseConfig,
  environment: 'production',
  vpc: {
    ...baseConfig.vpc,
    maxAzs: 3,
    natGateways: 3,
  },
  msk: {
    ...baseConfig.msk,
    instanceType: ec2.InstanceType.of(ec2.InstanceClass.M5, ec2.InstanceSize.XLARGE),
    numberOfBrokers: 6,
    storagePerBrokerGb: 500,
    monitoring: 'PER_TOPIC_PER_BROKER',
  },
  openSearch: {
    ...baseConfig.openSearch,
    dataNodes: 6,
    dataNodeInstanceType: 'm6g.large.search',
    masterNodes: 3,
    masterNodeInstanceType: 'm6g.medium.search',
    storageGb: 500,
    zoneAwareness: true,
  },
  redshift: {
    ...baseConfig.redshift,
    baseCapacity: 64,
    storageGb: 128,
  },
  lambda: {
    ...baseConfig.lambda,
    timeoutSeconds: 60,
    memorySize: 1024,
    reservedConcurrentExecutions: 1000,
  },
  flink: {
    ...baseConfig.flink,
    enrichmentParallelism: 8,
    aggregationParallelism: 16,
    attributionParallelism: 8,
    fraudDetectionParallelism: 12,
    checkpointIntervalMs: 30000,
  },
  apiGateway: {
    ...baseConfig.apiGateway,
    throttlingRateLimit: 50000,
    throttlingBurstLimit: 100000,
  },
  monitoring: {
    ...baseConfig.monitoring,
    logRetentionDays: 90,
    apiErrorThreshold: 5,
    apiLatencyThreshold: 300,
    lambdaDurationThreshold: 20000,
    lambdaThrottleThreshold: 1,
    mskCpuThreshold: 70,
    mskMemoryThreshold: 80,
    evaluationPeriods: 3,
  },
};
