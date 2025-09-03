import * as cdk from 'aws-cdk-lib';
import * as cloudwatch from 'aws-cdk-lib/aws-cloudwatch';
import { Construct } from 'constructs';
import type { EnvironmentConfig } from './config/types';
import type { NamingUtils } from './utils/naming';

export interface MskMonitoringConstructProps {
  clusterName: string;
  config: EnvironmentConfig;
  naming: NamingUtils;
}

export class MskMonitoringConstruct extends Construct {
  public readonly dashboard: cloudwatch.Dashboard;
  public readonly alarms: cloudwatch.Alarm[];

  constructor(
    scope: Construct,
    id: string,
    props: MskMonitoringConstructProps
  ) {
    super(scope, id);

    const { config, naming } = props;

    this.alarms = [];

    this.dashboard = new cloudwatch.Dashboard(this, 'MskDashboard', {
      dashboardName: naming.resourceName('msk', 'dashboard'),
    });

    const clusterMetrics = this.createClusterMetrics(props.clusterName, config.monitoring.metricPeriodMinutes);
    const brokerMetrics = this.createBrokerMetrics(props.clusterName, config.monitoring.metricPeriodMinutes);

    this.dashboard.addWidgets(
      new cloudwatch.GraphWidget({
        title: 'Cluster Overview',
        left: [
          clusterMetrics.activeControllerCount,
          clusterMetrics.offlinePartitionsCount,
          clusterMetrics.underReplicatedPartitions,
        ],
        width: 12,
        height: 6,
      }),
      new cloudwatch.GraphWidget({
        title: 'Broker Performance',
        left: [brokerMetrics.cpuUser, brokerMetrics.cpuSystem],
        right: [brokerMetrics.memoryUsed],
        width: 12,
        height: 6,
      })
    );

    this.dashboard.addWidgets(
      new cloudwatch.GraphWidget({
        title: 'Network I/O',
        left: [brokerMetrics.networkRxPackets, brokerMetrics.networkTxPackets],
        right: [brokerMetrics.networkRxBytes, brokerMetrics.networkTxBytes],
        width: 12,
        height: 6,
      }),
      new cloudwatch.GraphWidget({
        title: 'Kafka Metrics',
        left: [
          brokerMetrics.messagesInPerSec,
          brokerMetrics.bytesInPerSec,
          brokerMetrics.bytesOutPerSec,
        ],
        width: 12,
        height: 6,
      })
    );

    this.createAlarms(props.clusterName, config, naming);

    // Apply standard tags
    naming.tagResource(this.dashboard, 'Monitoring');

    new cdk.CfnOutput(this, 'MskDashboardUrl', {
      value: `https://${
        cdk.Stack.of(this).region
      }.console.aws.amazon.com/cloudwatch/home?region=${
        cdk.Stack.of(this).region
      }#dashboards:name=${this.dashboard.dashboardName}`,
      description: 'URL to MSK CloudWatch dashboard',
      exportName: naming.exportName('msk-dashboard', 'url'),
    });
  }

  private createClusterMetrics(clusterName: string, metricPeriodMinutes: number) {
    return {
      activeControllerCount: new cloudwatch.Metric({
        namespace: 'AWS/Kafka',
        metricName: 'ActiveControllerCount',
        dimensionsMap: {
          'Cluster Name': clusterName,
        },
        statistic: 'Average',
        period: cdk.Duration.minutes(metricPeriodMinutes),
      }),
      offlinePartitionsCount: new cloudwatch.Metric({
        namespace: 'AWS/Kafka',
        metricName: 'OfflinePartitionsCount',
        dimensionsMap: {
          'Cluster Name': clusterName,
        },
        statistic: 'Average',
        period: cdk.Duration.minutes(metricPeriodMinutes),
      }),
      underReplicatedPartitions: new cloudwatch.Metric({
        namespace: 'AWS/Kafka',
        metricName: 'UnderReplicatedPartitions',
        dimensionsMap: {
          'Cluster Name': clusterName,
        },
        statistic: 'Average',
        period: cdk.Duration.minutes(metricPeriodMinutes),
      }),
    };
  }

  private createBrokerMetrics(clusterName: string, metricPeriodMinutes: number) {
    return {
      cpuUser: new cloudwatch.Metric({
        namespace: 'AWS/Kafka',
        metricName: 'CpuUser',
        dimensionsMap: {
          'Cluster Name': clusterName,
        },
        statistic: 'Average',
        period: cdk.Duration.minutes(metricPeriodMinutes),
      }),
      cpuSystem: new cloudwatch.Metric({
        namespace: 'AWS/Kafka',
        metricName: 'CpuSystem',
        dimensionsMap: {
          'Cluster Name': clusterName,
        },
        statistic: 'Average',
        period: cdk.Duration.minutes(metricPeriodMinutes),
      }),
      memoryUsed: new cloudwatch.Metric({
        namespace: 'AWS/Kafka',
        metricName: 'MemoryUsed',
        dimensionsMap: {
          'Cluster Name': clusterName,
        },
        statistic: 'Average',
        period: cdk.Duration.minutes(metricPeriodMinutes),
      }),
      networkRxPackets: new cloudwatch.Metric({
        namespace: 'AWS/Kafka',
        metricName: 'NetworkRxPackets',
        dimensionsMap: {
          'Cluster Name': clusterName,
        },
        statistic: 'Average',
        period: cdk.Duration.minutes(metricPeriodMinutes),
      }),
      networkTxPackets: new cloudwatch.Metric({
        namespace: 'AWS/Kafka',
        metricName: 'NetworkTxPackets',
        dimensionsMap: {
          'Cluster Name': clusterName,
        },
        statistic: 'Average',
        period: cdk.Duration.minutes(metricPeriodMinutes),
      }),
      networkRxBytes: new cloudwatch.Metric({
        namespace: 'AWS/Kafka',
        metricName: 'NetworkRxBytes',
        dimensionsMap: {
          'Cluster Name': clusterName,
        },
        statistic: 'Average',
        period: cdk.Duration.minutes(metricPeriodMinutes),
      }),
      networkTxBytes: new cloudwatch.Metric({
        namespace: 'AWS/Kafka',
        metricName: 'NetworkTxBytes',
        dimensionsMap: {
          'Cluster Name': clusterName,
        },
        statistic: 'Average',
        period: cdk.Duration.minutes(metricPeriodMinutes),
      }),
      messagesInPerSec: new cloudwatch.Metric({
        namespace: 'AWS/Kafka',
        metricName: 'MessagesInPerSec',
        dimensionsMap: {
          'Cluster Name': clusterName,
        },
        statistic: 'Average',
        period: cdk.Duration.minutes(metricPeriodMinutes),
      }),
      bytesInPerSec: new cloudwatch.Metric({
        namespace: 'AWS/Kafka',
        metricName: 'BytesInPerSec',
        dimensionsMap: {
          'Cluster Name': clusterName,
        },
        statistic: 'Average',
        period: cdk.Duration.minutes(metricPeriodMinutes),
      }),
      bytesOutPerSec: new cloudwatch.Metric({
        namespace: 'AWS/Kafka',
        metricName: 'BytesOutPerSec',
        dimensionsMap: {
          'Cluster Name': clusterName,
        },
        statistic: 'Average',
        period: cdk.Duration.minutes(metricPeriodMinutes),
      }),
    };
  }

  private createAlarms(clusterName: string, config: EnvironmentConfig, naming: NamingUtils) {
    const cpuAlarm = new cloudwatch.Alarm(this, 'HighCpuAlarm', {
      alarmName: naming.resourceName('msk', 'cpu', 'alarm'),
      alarmDescription: 'MSK cluster CPU usage is high',
      metric: new cloudwatch.Metric({
        namespace: 'AWS/Kafka',
        metricName: 'CpuUser',
        dimensionsMap: {
          'Cluster Name': clusterName,
        },
        statistic: 'Average',
        period: cdk.Duration.minutes(config.monitoring.metricPeriodMinutes),
      }),
      threshold: config.monitoring.mskCpuThreshold,
      evaluationPeriods: config.monitoring.evaluationPeriods,
      comparisonOperator: cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
    });

    const memoryAlarm = new cloudwatch.Alarm(this, 'HighMemoryAlarm', {
      alarmName: naming.resourceName('msk', 'memory', 'alarm'),
      alarmDescription: 'MSK cluster memory usage is high',
      metric: new cloudwatch.Metric({
        namespace: 'AWS/Kafka',
        metricName: 'MemoryUsed',
        dimensionsMap: {
          'Cluster Name': clusterName,
        },
        statistic: 'Average',
        period: cdk.Duration.minutes(config.monitoring.metricPeriodMinutes),
      }),
      threshold: config.monitoring.mskMemoryThreshold,
      evaluationPeriods: config.monitoring.evaluationPeriods,
      comparisonOperator: cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
    });

    const offlinePartitionsAlarm = new cloudwatch.Alarm(
      this,
      'OfflinePartitionsAlarm',
      {
        alarmName: naming.resourceName('msk', 'offline-partitions', 'alarm'),
        alarmDescription: 'MSK cluster has offline partitions',
        metric: new cloudwatch.Metric({
          namespace: 'AWS/Kafka',
          metricName: 'OfflinePartitionsCount',
          dimensionsMap: {
            'Cluster Name': clusterName,
          },
          statistic: 'Average',
          period: cdk.Duration.minutes(config.monitoring.metricPeriodMinutes),
        }),
        threshold: 0,
        evaluationPeriods: config.monitoring.evaluationPeriods,
        comparisonOperator:
          cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
      }
    );

    const underReplicatedAlarm = new cloudwatch.Alarm(
      this,
      'UnderReplicatedPartitionsAlarm',
      {
        alarmName: naming.resourceName('msk', 'under-replicated', 'alarm'),
        alarmDescription: 'MSK cluster has under-replicated partitions',
        metric: new cloudwatch.Metric({
          namespace: 'AWS/Kafka',
          metricName: 'UnderReplicatedPartitions',
          dimensionsMap: {
            'Cluster Name': clusterName,
          },
          statistic: 'Average',
          period: cdk.Duration.minutes(config.monitoring.metricPeriodMinutes),
        }),
        threshold: 0,
        evaluationPeriods: config.monitoring.evaluationPeriods,
        comparisonOperator:
          cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
      }
    );

    this.alarms.push(
      cpuAlarm,
      memoryAlarm,
      offlinePartitionsAlarm,
      underReplicatedAlarm
    );
  }
}
