import * as cdk from 'aws-cdk-lib';
import * as cloudwatch from 'aws-cdk-lib/aws-cloudwatch';
import * as sns from 'aws-cdk-lib/aws-sns';
import * as snsSubscriptions from 'aws-cdk-lib/aws-sns-subscriptions';
import * as cloudwatchActions from 'aws-cdk-lib/aws-cloudwatch-actions';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as apigateway from 'aws-cdk-lib/aws-apigateway';
import { Construct } from 'constructs';
import type { EnvironmentConfig } from './config/types';
import type { NamingUtils } from './utils/naming';

export interface ApiMonitoringConstructProps {
  lambdaFunction: lambda.Function;
  apiGateway: apigateway.RestApi;
  config: EnvironmentConfig;
  naming: NamingUtils;
  alertEmail?: string;
}

export class ApiMonitoringConstruct extends Construct {
  public readonly dashboard: cloudwatch.Dashboard;
  public readonly alertTopic: sns.Topic;

  constructor(
    scope: Construct,
    id: string,
    props: ApiMonitoringConstructProps
  ) {
    super(scope, id);

    const { config, naming } = props;

    this.alertTopic = new sns.Topic(this, 'ApiAlertTopic', {
      topicName: naming.resourceName('api', 'alerts'),
      displayName: 'Analytics API Alerts',
    });

    if (props.alertEmail) {
      this.alertTopic.addSubscription(
        new snsSubscriptions.EmailSubscription(props.alertEmail)
      );
    }

    const lambdaDurationMetric = new cloudwatch.Metric({
      namespace: 'AWS/Lambda',
      metricName: 'Duration',
      dimensionsMap: {
        FunctionName: props.lambdaFunction.functionName,
      },
      statistic: 'Average',
      period: cdk.Duration.minutes(5),
    });

    const lambdaErrorMetric = new cloudwatch.Metric({
      namespace: 'AWS/Lambda',
      metricName: 'Errors',
      dimensionsMap: {
        FunctionName: props.lambdaFunction.functionName,
      },
      statistic: 'Sum',
      period: cdk.Duration.minutes(config.monitoring.metricPeriodMinutes),
    });

    const lambdaInvocationMetric = new cloudwatch.Metric({
      namespace: 'AWS/Lambda',
      metricName: 'Invocations',
      dimensionsMap: {
        FunctionName: props.lambdaFunction.functionName,
      },
      statistic: 'Sum',
      period: cdk.Duration.minutes(config.monitoring.metricPeriodMinutes),
    });

    const lambdaThrottleMetric = new cloudwatch.Metric({
      namespace: 'AWS/Lambda',
      metricName: 'Throttles',
      dimensionsMap: {
        FunctionName: props.lambdaFunction.functionName,
      },
      statistic: 'Sum',
      period: cdk.Duration.minutes(config.monitoring.metricPeriodMinutes),
    });

    const apiGatewayLatencyMetric = new cloudwatch.Metric({
      namespace: 'AWS/ApiGateway',
      metricName: 'Latency',
      dimensionsMap: {
        ApiName: props.apiGateway.restApiName,
        Stage: config.environment,
      },
      statistic: 'Average',
      period: cdk.Duration.minutes(config.monitoring.metricPeriodMinutes),
    });

    const apiGateway4xxMetric = new cloudwatch.Metric({
      namespace: 'AWS/ApiGateway',
      metricName: '4XXError',
      dimensionsMap: {
        ApiName: props.apiGateway.restApiName,
        Stage: config.environment,
      },
      statistic: 'Sum',
      period: cdk.Duration.minutes(config.monitoring.metricPeriodMinutes),
    });

    const apiGateway5xxMetric = new cloudwatch.Metric({
      namespace: 'AWS/ApiGateway',
      metricName: '5XXError',
      dimensionsMap: {
        ApiName: props.apiGateway.restApiName,
        Stage: config.environment,
      },
      statistic: 'Sum',
      period: cdk.Duration.minutes(config.monitoring.metricPeriodMinutes),
    });

    const apiGatewayCountMetric = new cloudwatch.Metric({
      namespace: 'AWS/ApiGateway',
      metricName: 'Count',
      dimensionsMap: {
        ApiName: props.apiGateway.restApiName,
        Stage: config.environment,
      },
      statistic: 'Sum',
      period: cdk.Duration.minutes(config.monitoring.metricPeriodMinutes),
    });

    const lambdaErrorAlarm = new cloudwatch.Alarm(this, 'LambdaErrorAlarm', {
      alarmName: naming.resourceName('lambda', 'errors', 'alarm'),
      alarmDescription: 'Lambda function error rate is too high',
      metric: lambdaErrorMetric,
      threshold: config.monitoring.apiErrorThreshold,
      evaluationPeriods: config.monitoring.evaluationPeriods,
      comparisonOperator: cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
      treatMissingData: cloudwatch.TreatMissingData.NOT_BREACHING,
    });

    const lambdaDurationAlarm = new cloudwatch.Alarm(
      this,
      'LambdaDurationAlarm',
      {
        alarmName: naming.resourceName('lambda', 'duration', 'alarm'),
        alarmDescription: 'Lambda function duration is too high',
        metric: lambdaDurationMetric,
        threshold: config.monitoring.lambdaDurationThreshold,
        evaluationPeriods: config.monitoring.evaluationPeriods,
        comparisonOperator:
          cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
        treatMissingData: cloudwatch.TreatMissingData.NOT_BREACHING,
      }
    );

    const lambdaThrottleAlarm = new cloudwatch.Alarm(
      this,
      'LambdaThrottleAlarm',
      {
        alarmName: naming.resourceName('lambda', 'throttles', 'alarm'),
        alarmDescription: 'Lambda function is being throttled',
        metric: lambdaThrottleMetric,
        threshold: config.monitoring.lambdaThrottleThreshold,
        evaluationPeriods: config.monitoring.evaluationPeriods,
        comparisonOperator:
          cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
        treatMissingData: cloudwatch.TreatMissingData.NOT_BREACHING,
      }
    );

    const apiGateway5xxAlarm = new cloudwatch.Alarm(
      this,
      'ApiGateway5xxAlarm',
      {
        alarmName: naming.resourceName('api', '5xx-errors', 'alarm'),
        alarmDescription: 'API Gateway 5xx error rate is too high',
        metric: apiGateway5xxMetric,
        threshold: config.monitoring.apiErrorThreshold,
        evaluationPeriods: config.monitoring.evaluationPeriods,
        comparisonOperator:
          cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
        treatMissingData: cloudwatch.TreatMissingData.NOT_BREACHING,
      }
    );

    const apiGatewayLatencyAlarm = new cloudwatch.Alarm(
      this,
      'ApiGatewayLatencyAlarm',
      {
        alarmName: naming.resourceName('api', 'latency', 'alarm'),
        alarmDescription: 'API Gateway latency is too high',
        metric: apiGatewayLatencyMetric,
        threshold: config.monitoring.apiLatencyThreshold,
        evaluationPeriods: config.monitoring.evaluationPeriods,
        comparisonOperator:
          cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
        treatMissingData: cloudwatch.TreatMissingData.NOT_BREACHING,
      }
    );

    const alarms = [
      lambdaErrorAlarm,
      lambdaDurationAlarm,
      lambdaThrottleAlarm,
      apiGateway5xxAlarm,
      apiGatewayLatencyAlarm,
    ];

    alarms.forEach((alarm) => {
      alarm.addAlarmAction(new cloudwatchActions.SnsAction(this.alertTopic));
    });

    this.dashboard = new cloudwatch.Dashboard(this, 'ApiDashboard', {
      dashboardName: naming.resourceName('api', 'dashboard'),
    });

    this.dashboard.addWidgets(
      new cloudwatch.GraphWidget({
        title: 'API Gateway - Request Count',
        left: [apiGatewayCountMetric],
        width: 12,
        height: 6,
      }),
      new cloudwatch.GraphWidget({
        title: 'API Gateway - Latency',
        left: [apiGatewayLatencyMetric],
        width: 12,
        height: 6,
      })
    );

    this.dashboard.addWidgets(
      new cloudwatch.GraphWidget({
        title: 'API Gateway - Error Rates',
        left: [apiGateway4xxMetric, apiGateway5xxMetric],
        width: 24,
        height: 6,
      })
    );

    this.dashboard.addWidgets(
      new cloudwatch.GraphWidget({
        title: 'Lambda - Invocations & Errors',
        left: [lambdaInvocationMetric],
        right: [lambdaErrorMetric],
        width: 12,
        height: 6,
      }),
      new cloudwatch.GraphWidget({
        title: 'Lambda - Duration & Throttles',
        left: [lambdaDurationMetric],
        right: [lambdaThrottleMetric],
        width: 12,
        height: 6,
      })
    );

    const eventsProcessedMetric = new cloudwatch.Metric({
      namespace: 'Analytics/EventIngestion',
      metricName: 'EventsProcessed',
      dimensionsMap: {
        Environment: config.environment,
      },
      statistic: 'Sum',
      period: cdk.Duration.minutes(config.monitoring.metricPeriodMinutes),
    });

    const eventsRejectedMetric = new cloudwatch.Metric({
      namespace: 'Analytics/EventIngestion',
      metricName: 'EventsRejected',
      dimensionsMap: {
        Environment: config.environment,
      },
      statistic: 'Sum',
      period: cdk.Duration.minutes(config.monitoring.metricPeriodMinutes),
    });

    this.dashboard.addWidgets(
      new cloudwatch.GraphWidget({
        title: 'Business Metrics - Event Processing',
        left: [eventsProcessedMetric],
        right: [eventsRejectedMetric],
        width: 24,
        height: 6,
      })
    );

    naming.tagResource(this.alertTopic, 'Monitoring');
    naming.tagResource(this.dashboard, 'Monitoring');

    new cdk.CfnOutput(this, 'DashboardUrl', {
      value: `https://${
        cdk.Stack.of(this).region
      }.console.aws.amazon.com/cloudwatch/home?region=${
        cdk.Stack.of(this).region
      }#dashboards:name=${this.dashboard.dashboardName}`,
      description: 'CloudWatch Dashboard URL',
      exportName: naming.exportName('dashboard', 'url'),
    });

    new cdk.CfnOutput(this, 'AlertTopicArn', {
      value: this.alertTopic.topicArn,
      description: 'SNS Topic ARN for alerts',
      exportName: naming.exportName('alert-topic', 'arn'),
    });
  }
}
