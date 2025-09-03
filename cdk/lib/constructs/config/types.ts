import * as ec2 from 'aws-cdk-lib/aws-ec2';

export interface EnvironmentConfig {
  environment: string;
  region?: string;
  vpc: {
    cidr: string;
    maxAzs: number;
    natGateways: number;
  };
  msk: {
    instanceType: ec2.InstanceType;
    numberOfBrokers: number;
    storagePerBrokerGb: number;
    monitoring: 'DEFAULT' | 'PER_BROKER' | 'PER_TOPIC_PER_BROKER';
  };
  openSearch: {
    dataNodes: number;
    dataNodeInstanceType: string;
    masterNodes: number;
    masterNodeInstanceType?: string;
    storageGb: number;
    zoneAwareness: boolean;
  };
  redshift: {
    baseCapacity: number;
    storageGb: number;
  };
  dataStorage: {
    lifecycleRules: {
      adRequestsRetentionDays: number;
      impressionsRetentionDays: number;
      clicksConversionsRetentionDays: number;
      conversionsRetentionDays: number;
    };
  };
  lambda: {
    timeoutSeconds: number;
    memorySize: number;
    reservedConcurrentExecutions: number;
  };
  flink: {
    enrichmentParallelism: number;
    aggregationParallelism: number;
    attributionParallelism: number;
    fraudDetectionParallelism: number;
    checkpointIntervalMs: number;
    windowHours: number;
    fraudThreshold: number;
    detectionWindowMinutes: number;
  };
  apiGateway: {
    throttlingRateLimit: number;
    throttlingBurstLimit: number;
    logRetentionDays: number;
  };
  monitoring: {
    logRetentionDays: number;
    enableDetailedMonitoring: boolean;
    enableEnhancedMetrics: boolean;
    apiErrorThreshold: number;
    apiLatencyThreshold: number;
    lambdaDurationThreshold: number;
    lambdaThrottleThreshold: number;
    mskCpuThreshold: number;
    mskMemoryThreshold: number;
    evaluationPeriods: number;
    metricPeriodMinutes: number;
  };
  kafka: {
    topics: {
      [topicName: string]: {
        partitions: number;
        replicationFactor: number;
        retentionHours: number;
        cleanupPolicy?: string;
        compressionType?: string;
      };
    };
  };
}

export type Environment = 'development' | 'staging' | 'production';

export function isValidEnvironment(env: string): env is Environment {
  return ['development', 'staging', 'production'].includes(env);
}
