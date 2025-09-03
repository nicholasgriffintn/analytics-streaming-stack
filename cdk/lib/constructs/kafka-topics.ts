import * as cdk from 'aws-cdk-lib';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as lambdaNodejs from 'aws-cdk-lib/aws-lambda-nodejs';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import * as cr from 'aws-cdk-lib/custom-resources';
import { Construct } from 'constructs';
import type { EnvironmentConfig } from './config/types';
import type { NamingUtils } from './utils/naming';

export interface KafkaTopicsConstructProps {
  vpc: ec2.IVpc;
  securityGroup: ec2.ISecurityGroup;
  mskClusterArn: string;
  bootstrapServers: string;
  kafkaSecretArn: string;
  config: EnvironmentConfig;
  naming: NamingUtils;
}

export interface TopicConfig {
  name: string;
  partitions: number;
  replicationFactor: number;
  retentionMs: number;
  cleanupPolicy?: string;
  compressionType?: string;
}

export class KafkaTopicsConstruct extends Construct {
  public readonly topicManagerFunction: lambda.Function;
  public readonly topics: TopicConfig[];

  constructor(scope: Construct, id: string, props: KafkaTopicsConstructProps) {
    super(scope, id);

    const { config } = props;

    this.topics = Object.entries(config.kafka.topics).map(([name, topicConfig]) => ({
      name,
      partitions: topicConfig.partitions,
      replicationFactor: topicConfig.replicationFactor,
      retentionMs: topicConfig.retentionHours * 60 * 60 * 1000,
      cleanupPolicy: topicConfig.cleanupPolicy,
      compressionType: topicConfig.compressionType,
    }));

    this.topicManagerFunction = new lambda.Function(
      this,
      'TopicManagerFunction',
      {
        functionName: props.naming.lambdaFunctionName('kafka-topic-manager'),
        runtime: lambda.Runtime.NODEJS_22_X,
        timeout: cdk.Duration.seconds(config.lambda.timeoutSeconds),
        memorySize: config.lambda.memorySize,
        reservedConcurrentExecutions: config.lambda.reservedConcurrentExecutions,
        vpc: props.vpc,
        vpcSubnets: {
          subnetType: ec2.SubnetType.PRIVATE_WITH_EGRESS,
        },
        securityGroups: [props.securityGroup],
        environment: {
          BOOTSTRAP_SERVERS: props.bootstrapServers,
          KAFKA_SECRET_ARN: props.kafkaSecretArn,
          MSK_CLUSTER_ARN: props.mskClusterArn,
        },
        handler: 'kafka-topic-manager.handler',
        code: lambda.Code.fromAsset('./dist/lambda'),
      }
    );

    this.topicManagerFunction.addToRolePolicy(
      new iam.PolicyStatement({
        effect: iam.Effect.ALLOW,
        actions: [
          'kafka:DescribeCluster',
          'kafka:GetBootstrapBrokers',
          'kafka-cluster:Connect',
          'kafka-cluster:AlterCluster',
          'kafka-cluster:DescribeCluster',
          'kafka-cluster:CreateTopic',
          'kafka-cluster:DescribeTopic',
          'kafka-cluster:AlterTopic',
          'kafka-cluster:DeleteTopic',
        ],
        resources: [props.mskClusterArn, `${props.mskClusterArn}/*`],
      })
    );

    this.topicManagerFunction.addToRolePolicy(
      new iam.PolicyStatement({
        effect: iam.Effect.ALLOW,
        actions: ['secretsmanager:GetSecretValue'],
        resources: [props.kafkaSecretArn],
      })
    );
    const provider = new cr.Provider(this, 'TopicProvider', {
      onEventHandler: this.topicManagerFunction,
    });

    new cdk.CustomResource(this, 'KafkaTopicsResource', {
      serviceToken: provider.serviceToken,
      properties: {
        Topics: this.topics,
        BootstrapServers: props.bootstrapServers,
        SecretArn: props.kafkaSecretArn,
        TopicsHash: cdk.Fn.base64(JSON.stringify(this.topics)),
      },
    });

    props.naming.tagResource(this.topicManagerFunction, 'Kafka');

    new cdk.CfnOutput(this, 'KafkaTopics', {
      value: this.topics.map((t) => t.name).join(','),
      description: 'List of created Kafka topics',
      exportName: props.naming.exportName('kafka-topics', 'list'),
    });

    new cdk.CfnOutput(this, 'TopicManagerFunctionArn', {
      value: this.topicManagerFunction.functionArn,
      description: 'ARN of the Kafka topic manager Lambda function',
      exportName: props.naming.exportName('kafka-topic-manager', 'arn'),
    });
  }
}
