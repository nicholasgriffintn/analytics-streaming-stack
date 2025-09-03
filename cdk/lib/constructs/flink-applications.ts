import * as cdk from 'aws-cdk-lib';
import * as kinesisanalytics from 'aws-cdk-lib/aws-kinesisanalyticsv2';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as s3 from 'aws-cdk-lib/aws-s3';
import * as s3deploy from 'aws-cdk-lib/aws-s3-deployment';
import * as logs from 'aws-cdk-lib/aws-logs';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import { Construct } from 'constructs';
import type { EnvironmentConfig } from './config/types';
import type { NamingUtils } from './utils/naming';

export interface FlinkApplicationsConstructProps {
  vpc: ec2.IVpc;
  securityGroups: {
    kafka: ec2.ISecurityGroup;
    redis: ec2.ISecurityGroup;
    flink: ec2.ISecurityGroup;
  };
  kafkaBootstrapServers: string;
  redisEndpoint?: string;
  campaignTableName?: string;
  dataBucket: s3.IBucket;
  flinkExecutionRole: iam.Role;
  config: EnvironmentConfig;
  naming: NamingUtils;
  environment: string;
}

export class FlinkApplicationsConstruct extends Construct {
  public readonly applicationBucket: s3.Bucket;
  public readonly enrichmentApp: kinesisanalytics.CfnApplication;
  public readonly aggregationApp: kinesisanalytics.CfnApplication;
  public readonly attributionApp: kinesisanalytics.CfnApplication;
  public readonly fraudDetectionApp: kinesisanalytics.CfnApplication;

  constructor(
    scope: Construct,
    id: string,
    props: FlinkApplicationsConstructProps
  ) {
    super(scope, id);

    const { config, naming } = props;

    this.applicationBucket = new s3.Bucket(this, 'FlinkApplicationBucket', {
      bucketName: naming.bucketName('flink-apps'),
      versioned: true,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
      autoDeleteObjects: true,
    });

    new s3deploy.BucketDeployment(this, 'EnrichmentAppDeployment', {
      sources: [s3deploy.Source.asset('../flink-jobs/enrichment', {
        bundling: {
          image: cdk.DockerImage.fromRegistry('public.ecr.aws/sam/build-python3.10'),
          command: [
            'bash', '-c', [
              'cd /asset-input',
              'zip -r /asset-output/enrichment.zip .',
            ].join(' && ')
          ],
        },
      })],
      destinationBucket: this.applicationBucket,
      destinationKeyPrefix: 'applications/',
    });

    new s3deploy.BucketDeployment(this, 'AggregationAppDeployment', {
      sources: [s3deploy.Source.asset('../flink-jobs/aggregation', {
        bundling: {
          image: cdk.DockerImage.fromRegistry('public.ecr.aws/sam/build-python3.10'),
          command: [
            'bash', '-c', [
              'cd /asset-input',
              'zip -r /asset-output/aggregation.zip .',
            ].join(' && ')
          ],
        },
      })],
      destinationBucket: this.applicationBucket,
      destinationKeyPrefix: 'applications/',
    });

    new s3deploy.BucketDeployment(this, 'AttributionAppDeployment', {
      sources: [s3deploy.Source.asset('../flink-jobs/attribution', {
        bundling: {
          image: cdk.DockerImage.fromRegistry('public.ecr.aws/sam/build-python3.10'),
          command: [
            'bash', '-c', [
              'cd /asset-input',
              'zip -r /asset-output/attribution.zip .',
            ].join(' && ')
          ],
        },
      })],
      destinationBucket: this.applicationBucket,
      destinationKeyPrefix: 'applications/',
    });

    new s3deploy.BucketDeployment(this, 'FraudDetectionAppDeployment', {
      sources: [s3deploy.Source.asset('../flink-jobs/fraud-detection', {
        bundling: {
          image: cdk.DockerImage.fromRegistry('public.ecr.aws/sam/build-python3.10'),
          command: [
            'bash', '-c', [
              'cd /asset-input',
              'zip -r /asset-output/fraud-detection.zip .',
            ].join(' && ')
          ],
        },
      })],
      destinationBucket: this.applicationBucket,
      destinationKeyPrefix: 'applications/',
    });

    const flinkRole = props.flinkExecutionRole;

    this.applicationBucket.grantReadWrite(flinkRole);
    props.dataBucket.grantReadWrite(flinkRole);

    if (props.campaignTableName) {
      flinkRole.addToPolicy(
        new iam.PolicyStatement({
          effect: iam.Effect.ALLOW,
          actions: [
            'dynamodb:GetItem',
            'dynamodb:Query',
            'dynamodb:BatchGetItem',
          ],
          resources: [
            `arn:aws:dynamodb:${cdk.Stack.of(this).region}:${
              cdk.Stack.of(this).account
            }:table/${props.campaignTableName}`,
          ],
        })
      );
    }

    const logGroup = new logs.LogGroup(this, 'FlinkLogGroup', {
      logGroupName: naming.logGroupName('flink'),
      retention: config.monitoring.logRetentionDays,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });

    this.enrichmentApp = this.createEnrichmentApplication(
      props,
      flinkRole,
      logGroup
    );
    this.aggregationApp = this.createAggregationApplication(
      props,
      flinkRole,
      logGroup
    );
    this.attributionApp = this.createAttributionApplication(
      props,
      flinkRole,
      logGroup
    );
    this.fraudDetectionApp = this.createFraudDetectionApplication(
      props,
      flinkRole,
      logGroup
    );

    new cdk.CfnOutput(this, 'ApplicationBucketName', {
      value: this.applicationBucket.bucketName,
      description: 'S3 bucket for Flink application JARs',
      exportName: `analytics-flink-bucket-${props.environment}`,
    });
  }



  private createEnrichmentApplication(
    props: FlinkApplicationsConstructProps,
    role: iam.Role,
    logGroup: logs.LogGroup
  ): kinesisanalytics.CfnApplication {
        return new kinesisanalytics.CfnApplication(this, 'EnrichmentApplication', {
            applicationName: props.naming.resourceName('flink', 'enrichment'),
        applicationDescription:
          'Enriches advertising events with campaign metadata',
        runtimeEnvironment: 'FLINK-1_18',
        serviceExecutionRole: role.roleArn,
        applicationMode: 'STREAMING',

      applicationConfiguration: {
        applicationCodeConfiguration: {
          codeContent: {
            s3ContentLocation: {
              bucketArn: this.applicationBucket.bucketArn,
              fileKey: 'applications/enrichment.zip',
            },
          },
          codeContentType: 'ZIPFILE',
        },

        environmentProperties: {
          propertyGroups: [
            {
              propertyGroupId: 'application.properties',
              propertyMap: {
                KAFKA_BOOTSTRAP_SERVERS: props.kafkaBootstrapServers,
                REDIS_ENDPOINT: props.redisEndpoint || 'localhost:6379',
                CAMPAIGN_TABLE_NAME:
                  props.campaignTableName || 'campaign-metadata',
                KAFKA_AUTH_METHOD: 'IAM',
                AWS_REGION: cdk.Stack.of(this).region,
                S3_DATA_BUCKET: props.dataBucket.bucketName,
              },
            },
            {
              propertyGroupId: 'kinesis.analytics.flink.run.options',
              propertyMap: {
                'python': 'event_enrichment_job.py',
              },
            },
          ],
        },

        flinkApplicationConfiguration: {
          checkpointConfiguration: {
            configurationType: 'CUSTOM',
            checkpointingEnabled: true,
            checkpointInterval: props.config.flink.checkpointIntervalMs,
            minPauseBetweenCheckpoints: 5000,
          },
          monitoringConfiguration: {
            configurationType: 'CUSTOM',
            logLevel: 'INFO',
            metricsLevel: 'APPLICATION',
          },
          parallelismConfiguration: {
            configurationType: 'CUSTOM',
            parallelism: props.config.flink.enrichmentParallelism,
            parallelismPerKpu: 1,
            autoScalingEnabled: true,
          },
        },

        vpcConfigurations: [
          {
            subnetIds: props.vpc.privateSubnets.map(
              (subnet) => subnet.subnetId
            ),
            securityGroupIds: [props.securityGroups.flink.securityGroupId],
          },
        ],

        applicationSnapshotConfiguration: {
          snapshotsEnabled: true,
        },
      },

      tags: [
        { key: 'Environment', value: props.environment },
        { key: 'Application', value: 'EventEnrichment' },
        { key: 'Component', value: 'StreamProcessing' },
      ],
    });
  }

  private createAggregationApplication(
    props: FlinkApplicationsConstructProps,
    role: iam.Role,
    logGroup: logs.LogGroup
  ): kinesisanalytics.CfnApplication {
    return new kinesisanalytics.CfnApplication(this, 'AggregationApplication', {
      applicationName: `real-time-aggregation-${props.environment}`,
      applicationDescription: 'Real-time aggregation of advertising metrics',
      runtimeEnvironment: 'FLINK-1_18',
      serviceExecutionRole: role.roleArn,
      applicationMode: 'STREAMING',

      applicationConfiguration: {
        applicationCodeConfiguration: {
          codeContent: {
            s3ContentLocation: {
              bucketArn: this.applicationBucket.bucketArn,
              fileKey: 'applications/aggregation.zip',
            },
          },
          codeContentType: 'ZIPFILE',
        },

        environmentProperties: {
          propertyGroups: [
            {
              propertyGroupId: 'application.properties',
              propertyMap: {
                KAFKA_BOOTSTRAP_SERVERS: props.kafkaBootstrapServers,
                KAFKA_AUTH_METHOD: 'IAM',
                AWS_REGION: cdk.Stack.of(this).region,
                S3_DATA_BUCKET: props.dataBucket.bucketName,
              },
            },
            {
              propertyGroupId: 'kinesis.analytics.flink.run.options',
              propertyMap: {
                'python': 'real_time_aggregation_job.py',
              },
            },
          ],
        },

        flinkApplicationConfiguration: {
          checkpointConfiguration: {
            configurationType: 'CUSTOM',
            checkpointingEnabled: true,
            checkpointInterval: 30000,
            minPauseBetweenCheckpoints: 2000,
          },
          monitoringConfiguration: {
            configurationType: 'CUSTOM',
            logLevel: 'INFO',
            metricsLevel: 'APPLICATION',
          },
          parallelismConfiguration: {
            configurationType: 'CUSTOM',
            parallelism: 4,
            parallelismPerKpu: 2,
            autoScalingEnabled: true,
          },
        },

        vpcConfigurations: [
          {
            subnetIds: props.vpc.privateSubnets.map(
              (subnet) => subnet.subnetId
            ),
            securityGroupIds: [props.securityGroups.kafka.securityGroupId],
          },
        ],

        applicationSnapshotConfiguration: {
          snapshotsEnabled: true,
        },
      },

      tags: [
        { key: 'Environment', value: props.environment },
        { key: 'Application', value: 'RealTimeAggregation' },
        { key: 'Component', value: 'StreamProcessing' },
      ],
    });
  }

  private createAttributionApplication(
    props: FlinkApplicationsConstructProps,
    role: iam.Role,
    logGroup: logs.LogGroup
  ): kinesisanalytics.CfnApplication {
    return new kinesisanalytics.CfnApplication(this, 'AttributionApplication', {
      applicationName: `attribution-tracking-${props.environment}`,
      applicationDescription:
        'Multi-touch attribution tracking for conversions',
      runtimeEnvironment: 'FLINK-1_18',
      serviceExecutionRole: role.roleArn,
      applicationMode: 'STREAMING',

      applicationConfiguration: {
        applicationCodeConfiguration: {
          codeContent: {
            s3ContentLocation: {
              bucketArn: this.applicationBucket.bucketArn,
              fileKey: 'applications/attribution.zip',
            },
          },
          codeContentType: 'ZIPFILE',
        },

        environmentProperties: {
          propertyGroups: [
            {
              propertyGroupId: 'application.properties',
              propertyMap: {
                KAFKA_BOOTSTRAP_SERVERS: props.kafkaBootstrapServers,
                KAFKA_AUTH_METHOD: 'IAM',
                AWS_REGION: cdk.Stack.of(this).region,
                ATTRIBUTION_WINDOW_HOURS: '24',
                S3_DATA_BUCKET: props.dataBucket.bucketName,
              },
            },
            {
              propertyGroupId: 'kinesis.analytics.flink.run.options',
              propertyMap: {
                'python': 'attribution_tracking_job.py',
              },
            },
          ],
        },

        flinkApplicationConfiguration: {
          checkpointConfiguration: {
            configurationType: 'CUSTOM',
            checkpointingEnabled: true,
            checkpointInterval: 120000,
            minPauseBetweenCheckpoints: 10000,
          },
          monitoringConfiguration: {
            configurationType: 'CUSTOM',
            logLevel: 'INFO',
            metricsLevel: 'APPLICATION',
          },
          parallelismConfiguration: {
            configurationType: 'CUSTOM',
            parallelism: 2,
            parallelismPerKpu: 1,
            autoScalingEnabled: true,
          },
        },

        vpcConfigurations: [
          {
            subnetIds: props.vpc.privateSubnets.map(
              (subnet) => subnet.subnetId
            ),
            securityGroupIds: [props.securityGroups.kafka.securityGroupId],
          },
        ],

        applicationSnapshotConfiguration: {
          snapshotsEnabled: true,
        },
      },

      tags: [
        { key: 'Environment', value: props.environment },
        { key: 'Application', value: 'AttributionTracking' },
        { key: 'Component', value: 'StreamProcessing' },
      ],
    });
  }

  private createFraudDetectionApplication(
    props: FlinkApplicationsConstructProps,
    role: iam.Role,
    logGroup: logs.LogGroup
  ): kinesisanalytics.CfnApplication {
    return new kinesisanalytics.CfnApplication(
      this,
      'FraudDetectionApplication',
      {
        applicationName: `fraud-detection-${props.environment}`,
        applicationDescription:
          'Real-time fraud detection for advertising events',
        runtimeEnvironment: 'FLINK-1_18',
        serviceExecutionRole: role.roleArn,
        applicationMode: 'STREAMING',

        applicationConfiguration: {
          applicationCodeConfiguration: {
            codeContent: {
              s3ContentLocation: {
                bucketArn: this.applicationBucket.bucketArn,
                fileKey: 'applications/fraud-detection.zip',
              },
            },
            codeContentType: 'ZIPFILE',
          },

          environmentProperties: {
            propertyGroups: [
              {
                propertyGroupId: 'application.properties',
                propertyMap: {
                  KAFKA_BOOTSTRAP_SERVERS: props.kafkaBootstrapServers,
                  KAFKA_AUTH_METHOD: 'IAM',
                  AWS_REGION: cdk.Stack.of(this).region,
                  FRAUD_THRESHOLD: '0.95',
                  DETECTION_WINDOW_MINUTES: '5',
                  S3_DATA_BUCKET: props.dataBucket.bucketName,
                },
              },
              {
                propertyGroupId: 'kinesis.analytics.flink.run.options',
                propertyMap: {
                  'python': 'fraud_detection_job.py',
                },
              },
            ],
          },

          flinkApplicationConfiguration: {
            checkpointConfiguration: {
              configurationType: 'CUSTOM',
              checkpointingEnabled: true,
              checkpointInterval: 30000,
              minPauseBetweenCheckpoints: 2000,
            },
            monitoringConfiguration: {
              configurationType: 'CUSTOM',
              logLevel: 'INFO',
              metricsLevel: 'APPLICATION',
            },
            parallelismConfiguration: {
              configurationType: 'CUSTOM',
              parallelism: 3,
              parallelismPerKpu: 1,
              autoScalingEnabled: true,
            },
          },

          vpcConfigurations: [
            {
              subnetIds: props.vpc.privateSubnets.map(
                (subnet) => subnet.subnetId
              ),
              securityGroupIds: [props.securityGroups.kafka.securityGroupId],
            },
          ],

          applicationSnapshotConfiguration: {
            snapshotsEnabled: true,
          },
        },

        tags: [
          { key: 'Environment', value: props.environment },
          { key: 'Application', value: 'FraudDetection' },
          { key: 'Component', value: 'StreamProcessing' },
        ],
      }
    );
  }
}
