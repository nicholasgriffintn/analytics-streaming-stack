import * as cdk from 'aws-cdk-lib';
import { Construct } from 'constructs';

import type { Environment, EnvironmentConfig } from './types';
import { isValidEnvironment } from './types';
import { developmentConfig } from './development';
import { stagingConfig } from './staging';
import { productionConfig } from './production';

export interface ConfigConstructProps {
  environment: Environment;
}

export class ConfigConstruct extends Construct {
  public readonly config: EnvironmentConfig;

  constructor(scope: Construct, id: string, props: ConfigConstructProps) {
    super(scope, id);

    if (!isValidEnvironment(props.environment)) {
      throw new Error(`Invalid environment: ${props.environment}. Must be one of: development, staging, production`);
    }

    switch (props.environment) {
      case 'development':
        this.config = developmentConfig;
        break;
      case 'staging':
        this.config = stagingConfig;
        break;
      case 'production':
        this.config = productionConfig;
        break;
    }

    this.validateConfig();

    this.logConfigurationSummary();
  }

  private validateConfig(): void {
    const { config } = this;

    if (config.msk.numberOfBrokers < 1) {
      throw new Error('MSK must have at least 1 broker');
    }

    if (config.openSearch.dataNodes < 1) {
      throw new Error('OpenSearch must have at least 1 data node');
    }

    if (config.redshift.baseCapacity < 8) {
      throw new Error('Redshift base capacity must be at least 8');
    }

    if (config.lambda.timeoutSeconds < 1 || config.lambda.timeoutSeconds > 900) {
      throw new Error('Lambda timeout must be between 1 and 900 seconds');
    }

    if (config.lambda.memorySize < 128 || config.lambda.memorySize > 10240) {
      throw new Error('Lambda memory size must be between 128MB and 10240MB');
    }
  }

  private logConfigurationSummary(): void {
    const { config } = this;

    const summary = {
      environment: config.environment,
      msk: {
        brokers: config.msk.numberOfBrokers,
        instanceType: config.msk.instanceType.toString(),
        storage: `${config.msk.storagePerBrokerGb}GB per broker`,
      },
      openSearch: {
        dataNodes: config.openSearch.dataNodes,
        instanceType: config.openSearch.dataNodeInstanceType,
        storage: `${config.openSearch.storageGb}GB`,
      },
      redshift: {
        capacity: config.redshift.baseCapacity,
      },
      lambda: {
        memory: `${config.lambda.memorySize}MB`,
        timeout: `${config.lambda.timeoutSeconds}s`,
        concurrency: config.lambda.reservedConcurrentExecutions,
      },
      flink: {
        enrichmentParallelism: config.flink.enrichmentParallelism,
        aggregationParallelism: config.flink.aggregationParallelism,
      },
    };

    new cdk.CfnOutput(this, 'ConfigurationSummary', {
      value: JSON.stringify(summary, null, 2),
      description: 'Configuration summary for the analytics platform',
      exportName: `analytics-config-summary-${config.environment}`,
    });
  }
}
