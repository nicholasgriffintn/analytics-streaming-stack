import { EnvironmentConfig, KAFKA_TOPICS } from '../types/config';

export const baseConfig: Partial<EnvironmentConfig> = {
  processing: {
    flink: {
      checkpointInterval: 60000, // 1 minute
      checkpointTimeout: 300000, // 5 minutes
      parallelism: 4,
      maxParallelism: 128,
    },
    windows: {
      aggregationWindows: [1, 5, 60], // 1min, 5min, 1hour
      attributionWindow: 24, // 24 hours
      fraudDetectionWindow: 5, // 5 minutes
    },
    thresholds: {
      fraudConfidenceThreshold: 0.8,
      budgetAlertThreshold: 0.9,
      latencyAlertThreshold: 500, // milliseconds
    },
  },
  monitoring: {
    cloudwatch: {
      region: 'eu-west-1',
      namespace: 'AnalyticsPlatform',
      logGroup: '/aws/analytics-platform',
    },
    xray: {
      enabled: true,
      samplingRate: 0.1, // 10% sampling rate
    },
    prometheus: {
      endpoint: undefined,
      pushGateway: undefined,
    },
    grafana: {
      endpoint: undefined,
      apiKey: undefined,
    },
  },
};

export { KAFKA_TOPICS };
