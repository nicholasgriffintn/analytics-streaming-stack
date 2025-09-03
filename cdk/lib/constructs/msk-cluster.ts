import * as cdk from 'aws-cdk-lib';
import * as msk from 'aws-cdk-lib/aws-msk';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import * as logs from 'aws-cdk-lib/aws-logs';
import * as secretsmanager from 'aws-cdk-lib/aws-secretsmanager';
import { Construct } from 'constructs';
import type { EnvironmentConfig } from './config/types';
import type { NamingUtils } from './utils/naming';

export interface MskClusterConstructProps {
  vpc: ec2.IVpc;
  securityGroup: ec2.ISecurityGroup;
  config: EnvironmentConfig;
  naming: NamingUtils;
  clusterName?: string;
}

export class MskClusterConstruct extends Construct {
  public readonly cluster: msk.CfnCluster;
  public readonly clusterArn: string;
  public readonly bootstrapServers: string;
  public readonly zookeeperConnectString: string;
  public readonly kafkaSecret: secretsmanager.Secret;

  constructor(scope: Construct, id: string, props: MskClusterConstructProps) {
    super(scope, id);

    const { config, naming } = props;

    const clusterName =
      props.clusterName || naming.resourceName('kafka', 'cluster');

    const logGroup = new logs.LogGroup(this, 'MskLogGroup', {
      logGroupName: `/aws/msk/${clusterName}`,
      retention: config.monitoring.logRetentionDays,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });

    this.kafkaSecret = new secretsmanager.Secret(this, 'KafkaSecret', {
      secretName: naming.resourceName('kafka', 'credentials', 'secret'),
      description: 'SASL/SCRAM credentials for MSK cluster',
      generateSecretString: {
        secretStringTemplate: JSON.stringify({ username: 'kafka-admin' }),
        generateStringKey: 'password',
        excludeCharacters: '"@/\\\'',
        passwordLength: 32,
      },
    });

    const subnetIds = props.vpc.privateSubnets
      .slice(0, 3)
      .map((subnet) => subnet.subnetId);

    const clusterConfiguration = new msk.CfnConfiguration(
      this,
      'MskConfiguration',
      {
        name: `${clusterName}-config`,
        description: 'Configuration for analytics MSK cluster',
        kafkaVersionsList: ['3.7.2'],
        serverProperties: [
          'auto.create.topics.enable=false',
          'default.replication.factor=3',
          'min.insync.replicas=2',
          'num.network.threads=8',
          'num.io.threads=16',
          'socket.send.buffer.bytes=102400',
          'socket.receive.buffer.bytes=102400',
          'socket.request.max.bytes=104857600',
          'log.retention.hours=168', // 7 days default
          'log.segment.bytes=1073741824', // 1GB
          'log.cleanup.policy=delete',
          'compression.type=lz4',
          'transaction.state.log.replication.factor=3',
          'transaction.state.log.min.isr=2',
          'ssl.client.auth=none',
          'security.inter.broker.protocol=SASL_SSL',
          'sasl.mechanism.inter.broker.protocol=SCRAM-SHA-512',
          'sasl.enabled.mechanisms=SCRAM-SHA-512',
        ].join('\n'),
      }
    );

    this.cluster = new msk.CfnCluster(this, 'MskCluster', {
      clusterName,
      kafkaVersion: '3.7.2',
      numberOfBrokerNodes: config.msk.numberOfBrokers,
      brokerNodeGroupInfo: {
        instanceType: config.msk.instanceType.toString(),
        clientSubnets: subnetIds,
        securityGroups: [props.securityGroup.securityGroupId],
        storageInfo: {
          ebsStorageInfo: {
            volumeSize: config.msk.storagePerBrokerGb,
          },
        },
      },
      encryptionInfo: {
        encryptionInTransit: {
          clientBroker: 'TLS',
          inCluster: true,
        },
        encryptionAtRest: {
          dataVolumeKmsKeyId: 'alias/aws/kafka',
        },
      },
      clientAuthentication: {
        sasl: {
          scram: {
            enabled: true,
          },
        },
        tls: {
          enabled: false,
        },
      },
      enhancedMonitoring: config.msk.monitoring,
      loggingInfo: {
        brokerLogs: {
          cloudWatchLogs: {
            enabled: config.monitoring.enableDetailedMonitoring,
            logGroup: logGroup.logGroupName,
          },
        },
      },
      configurationInfo: {
        arn: clusterConfiguration.attrArn,
        revision: 1,
      },
    });

    this.clusterArn = this.cluster.ref;
    this.bootstrapServers = `bootstrap-servers-${clusterName}`;
    this.zookeeperConnectString = `zookeeper-${clusterName}`;

    new msk.CfnClusterPolicy(this, 'KafkaClusterPolicy', {
      clusterArn: this.cluster.ref,
      policy: {
        Version: '2012-10-17',
        Statement: [
          {
            Effect: 'Allow',
            Principal: {
              AWS: `arn:aws:iam::${cdk.Stack.of(this).account}:root`,
            },
            Action: [
              'kafka-cluster:Connect',
              'kafka-cluster:AlterCluster',
              'kafka-cluster:DescribeCluster',
            ],
            Resource: `arn:aws:kafka:${cdk.Stack.of(this).region}:${
              cdk.Stack.of(this).account
            }:cluster/${clusterName}/*`,
          },
        ],
      },
    });

    naming.tagResource(logGroup, 'Kafka');
    naming.tagResource(this.kafkaSecret, 'Kafka');

    new cdk.CfnOutput(this, 'MskClusterArn', {
      value: this.clusterArn,
      description: 'ARN of the MSK cluster',
      exportName: naming.exportName('msk-cluster', 'arn'),
    });

    new cdk.CfnOutput(this, 'MskBootstrapServers', {
      value: this.bootstrapServers,
      description: 'Bootstrap servers for MSK cluster (TLS)',
      exportName: naming.exportName('msk-bootstrap', 'servers'),
    });

    new cdk.CfnOutput(this, 'MskZookeeperConnect', {
      value: this.zookeeperConnectString,
      description: 'Zookeeper connection string for MSK cluster',
      exportName: naming.exportName('msk-zookeeper', 'connect'),
    });

    new cdk.CfnOutput(this, 'KafkaSecretArn', {
      value: this.kafkaSecret.secretArn,
      description: 'ARN of the Kafka SASL/SCRAM credentials secret',
      exportName: naming.exportName('kafka-secret', 'arn'),
    });
  }
}
