import { baseConfig } from './base';
import type { EnvironmentConfig } from './types';

export const stagingConfig: EnvironmentConfig = {
  ...baseConfig,
  environment: 'staging',
  msk: {
    ...baseConfig.msk,
    numberOfBrokers: 3,
    storagePerBrokerGb: 50,
    monitoring: 'PER_BROKER',
  },
  openSearch: {
    ...baseConfig.openSearch,
    dataNodes: 2,
    dataNodeInstanceType: 't3.medium.search',
    storageGb: 50,
    zoneAwareness: true,
  },
  redshift: {
    ...baseConfig.redshift,
    baseCapacity: 16,
  },
  lambda: {
    ...baseConfig.lambda,
    reservedConcurrentExecutions: 50,
  },
  flink: {
    ...baseConfig.flink,
    enrichmentParallelism: 2,
    aggregationParallelism: 3,
    attributionParallelism: 2,
    fraudDetectionParallelism: 2,
  },
  monitoring: {
    ...baseConfig.monitoring,
    apiErrorThreshold: 25,
    apiLatencyThreshold: 1000,
    lambdaDurationThreshold: 30000,
    evaluationPeriods: 2,
  },
};
