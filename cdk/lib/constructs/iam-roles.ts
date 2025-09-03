import * as cdk from 'aws-cdk-lib';
import * as iam from 'aws-cdk-lib/aws-iam';
import { Construct } from 'constructs';

export interface IamRolesConstructProps {
  environment: string;
}

export class IamRolesConstruct extends Construct {
  public readonly lambdaExecutionRole: iam.Role;
  public readonly managedFlinkRole: iam.Role;
  public readonly mskClusterRole: iam.Role;
  public readonly openSearchRole: iam.Role;
  public readonly redshiftRole: iam.Role;
  public readonly flinkExecutionRole: iam.Role;

  constructor(scope: Construct, id: string, props: IamRolesConstructProps) {
    super(scope, id);

    this.lambdaExecutionRole = new iam.Role(this, 'LambdaExecutionRole', {
      roleName: `analytics-lambda-execution-role-${props.environment}`,
      assumedBy: new iam.ServicePrincipal('lambda.amazonaws.com'),
      description: 'Execution role for analytics Lambda functions',
      managedPolicies: [
        iam.ManagedPolicy.fromAwsManagedPolicyName(
          'service-role/AWSLambdaVPCAccessExecutionRole'
        ),
      ],
    });

    this.lambdaExecutionRole.addToPolicy(
      new iam.PolicyStatement({
        effect: iam.Effect.ALLOW,
        actions: [
          'kafka:DescribeCluster',
          'kafka:GetBootstrapBrokers',
          'kafka:ListClusters',
          'kafka:ListNodes',
          'kafka:DescribeClusterV2',
          'kafka-cluster:Connect',
          'kafka-cluster:AlterCluster',
          'kafka-cluster:DescribeCluster',
          'kafka-cluster:CreateTopic',
          'kafka-cluster:DescribeTopic',
          'kafka-cluster:AlterTopic',
          'kafka-cluster:DeleteTopic',
        ],
        resources: [
          `arn:aws:kafka:*:${cdk.Stack.of(this).account}:cluster/analytics-*`,
        ],
      })
    );

    this.lambdaExecutionRole.addToPolicy(
      new iam.PolicyStatement({
        effect: iam.Effect.ALLOW,
        actions: ['kafka-cluster:WriteData', 'kafka-cluster:ReadData'],
        resources: [
          `arn:aws:kafka:*:${
            cdk.Stack.of(this).account
          }:topic/analytics-*/ad-*`,
          `arn:aws:kafka:*:${
            cdk.Stack.of(this).account
          }:topic/analytics-*/conversions`,
        ],
      })
    );

    this.lambdaExecutionRole.addToPolicy(
      new iam.PolicyStatement({
        effect: iam.Effect.ALLOW,
        actions: ['s3:GetObject', 's3:PutObject', 's3:DeleteObject'],
        resources: [`arn:aws:s3:::analytics-*-${props.environment}/*`],
      })
    );

    this.lambdaExecutionRole.addToPolicy(
      new iam.PolicyStatement({
        effect: iam.Effect.ALLOW,
        actions: [
          'secretsmanager:GetSecretValue',
          'secretsmanager:DescribeSecret',
        ],
        resources: [
          `arn:aws:secretsmanager:*:${
            cdk.Stack.of(this).account
          }:secret:analytics-*`,
        ],
      })
    );

    this.managedFlinkRole = new iam.Role(this, 'ManagedFlinkRole', {
      roleName: `analytics-managed-flink-role-${props.environment}`,
      assumedBy: new iam.ServicePrincipal('kinesisanalytics.amazonaws.com'),
      description: 'Role for Amazon Managed Service for Apache Flink',
      managedPolicies: [
        iam.ManagedPolicy.fromAwsManagedPolicyName(
          'service-role/KinesisAnalyticsServiceRole'
        ),
      ],
    });

    this.managedFlinkRole.addToPolicy(
      new iam.PolicyStatement({
        effect: iam.Effect.ALLOW,
        actions: [
          'kafka:DescribeCluster',
          'kafka:GetBootstrapBrokers',
          'kafka:ListClusters',
          'kafka-cluster:Connect',
          'kafka-cluster:AlterCluster',
          'kafka-cluster:DescribeCluster',
          'kafka-cluster:ReadData',
          'kafka-cluster:WriteData',
          'kafka-cluster:DescribeTopic',
          'kafka-cluster:DescribeGroup',
          'kafka-cluster:AlterGroup',
        ],
        resources: [
          `arn:aws:kafka:*:${cdk.Stack.of(this).account}:cluster/analytics-*`,
          `arn:aws:kafka:*:${cdk.Stack.of(this).account}:topic/analytics-*/*`,
          `arn:aws:kafka:*:${cdk.Stack.of(this).account}:group/analytics-*/*`,
        ],
      })
    );

    this.managedFlinkRole.addToPolicy(
      new iam.PolicyStatement({
        effect: iam.Effect.ALLOW,
        actions: [
          's3:GetObject',
          's3:PutObject',
          's3:DeleteObject',
          's3:ListBucket',
          's3:GetBucketLocation',
        ],
        resources: [
          `arn:aws:s3:::analytics-*-${props.environment}`,
          `arn:aws:s3:::analytics-*-${props.environment}/*`,
        ],
      })
    );

    this.managedFlinkRole.addToPolicy(
      new iam.PolicyStatement({
        effect: iam.Effect.ALLOW,
        actions: [
          'es:ESHttpPost',
          'es:ESHttpPut',
          'es:ESHttpGet',
          'es:ESHttpDelete',
          'es:DescribeDomain',
        ],
        resources: [
          `arn:aws:es:*:${cdk.Stack.of(this).account}:domain/analytics-*/*`,
        ],
      })
    );

    this.managedFlinkRole.addToPolicy(
      new iam.PolicyStatement({
        effect: iam.Effect.ALLOW,
        actions: [
          'redshift:GetClusterCredentials',
          'redshift:CreateClusterUser',
          'redshift:DescribeClusters',
          'redshift-data:ExecuteStatement',
          'redshift-data:GetStatementResult',
          'redshift-data:DescribeStatement',
        ],
        resources: [
          `arn:aws:redshift:*:${
            cdk.Stack.of(this).account
          }:cluster:analytics-*`,
        ],
      })
    );

    this.managedFlinkRole.addToPolicy(
      new iam.PolicyStatement({
        effect: iam.Effect.ALLOW,
        actions: [
          'ec2:DescribeVpcs',
          'ec2:DescribeSubnets',
          'ec2:DescribeSecurityGroups',
          'ec2:DescribeNetworkInterfaces',
          'ec2:CreateNetworkInterface',
          'ec2:DeleteNetworkInterface',
          'ec2:AttachNetworkInterface',
          'ec2:DetachNetworkInterface',
        ],
        resources: ['*'],
      })
    );

    this.mskClusterRole = new iam.Role(this, 'MskClusterRole', {
      roleName: `analytics-msk-cluster-role-${props.environment}`,
      assumedBy: new iam.ServicePrincipal('kafka.amazonaws.com'),
      description: 'Role for MSK cluster operations',
    });

    this.mskClusterRole.addToPolicy(
      new iam.PolicyStatement({
        effect: iam.Effect.ALLOW,
        actions: [
          'logs:CreateLogGroup',
          'logs:CreateLogStream',
          'logs:PutLogEvents',
          'logs:DescribeLogGroups',
          'logs:DescribeLogStreams',
        ],
        resources: [
          `arn:aws:logs:*:${cdk.Stack.of(this).account}:log-group:/aws/msk/*`,
        ],
      })
    );

    this.openSearchRole = new iam.Role(this, 'OpenSearchRole', {
      roleName: `analytics-opensearch-role-${props.environment}`,
      assumedBy: new iam.ServicePrincipal('opensearchservice.amazonaws.com'),
      description: 'Role for OpenSearch service operations',
    });

    this.redshiftRole = new iam.Role(this, 'RedshiftRole', {
      roleName: `analytics-redshift-role-${props.environment}`,
      assumedBy: new iam.ServicePrincipal('redshift.amazonaws.com'),
      description: 'Role for Redshift Serverless operations',
      managedPolicies: [
        iam.ManagedPolicy.fromAwsManagedPolicyName('AmazonS3ReadOnlyAccess'),
      ],
    });

    this.flinkExecutionRole = new iam.Role(this, 'FlinkExecutionRole', {
      roleName: `analytics-flink-execution-role-${props.environment}`,
      assumedBy: new iam.ServicePrincipal('kinesisanalytics.amazonaws.com'),
      description: 'Execution role for Analytics Flink applications',
      managedPolicies: [
        iam.ManagedPolicy.fromAwsManagedPolicyName(
          'service-role/KinesisAnalyticsServiceRole-ApplicationsV2'
        ),
      ],
    });

    this.flinkExecutionRole.addToPolicy(
      new iam.PolicyStatement({
        effect: iam.Effect.ALLOW,
        actions: [
          'kafka-cluster:Connect',
          'kafka-cluster:AlterCluster',
          'kafka-cluster:DescribeCluster',
          'kafka-cluster:*Topic*',
          'kafka-cluster:WriteData',
          'kafka-cluster:ReadData',
          'kafka-cluster:AlterGroup',
          'kafka-cluster:DescribeGroup',
        ],
        resources: [
          `arn:aws:kafka:*:${cdk.Stack.of(this).account}:cluster/analytics-*`,
          `arn:aws:kafka:*:${cdk.Stack.of(this).account}:topic/analytics-*/*`,
          `arn:aws:kafka:*:${cdk.Stack.of(this).account}:group/analytics-*/*`,
        ],
      })
    );

    this.flinkExecutionRole.addToPolicy(
      new iam.PolicyStatement({
        effect: iam.Effect.ALLOW,
        actions: [
          'ec2:CreateNetworkInterface',
          'ec2:DescribeNetworkInterfaces',
          'ec2:DeleteNetworkInterface',
          'ec2:AttachNetworkInterface',
          'ec2:DetachNetworkInterface',
          'ec2:DescribeVpcs',
          'ec2:DescribeSubnets',
          'ec2:DescribeSecurityGroups',
        ],
        resources: ['*'],
      })
    );

    const cloudWatchPolicy = new iam.PolicyStatement({
      effect: iam.Effect.ALLOW,
      actions: [
        'cloudwatch:PutMetricData',
        'cloudwatch:GetMetricStatistics',
        'cloudwatch:ListMetrics',
        'logs:CreateLogGroup',
        'logs:CreateLogStream',
        'logs:PutLogEvents',
        'logs:DescribeLogGroups',
        'logs:DescribeLogStreams',
      ],
      resources: ['*'],
    });

    [
      this.lambdaExecutionRole,
      this.managedFlinkRole,
      this.mskClusterRole,
      this.openSearchRole,
      this.redshiftRole,
      this.flinkExecutionRole,
    ].forEach((role) => {
      role.addToPolicy(cloudWatchPolicy);
    });

    const roles = [
      this.lambdaExecutionRole,
      this.managedFlinkRole,
      this.mskClusterRole,
      this.openSearchRole,
      this.redshiftRole,
      this.flinkExecutionRole,
    ];

    roles.forEach((role) => {
      cdk.Tags.of(role).add('Environment', props.environment);
      cdk.Tags.of(role).add('Component', 'IAM');
    });

    new cdk.CfnOutput(this, 'LambdaExecutionRoleArn', {
      value: this.lambdaExecutionRole.roleArn,
      description: 'ARN of Lambda execution role',
      exportName: `analytics-lambda-role-arn-${props.environment}`,
    });

    new cdk.CfnOutput(this, 'ManagedFlinkRoleArn', {
      value: this.managedFlinkRole.roleArn,
      description: 'ARN of Managed Flink service role',
      exportName: `analytics-managed-flink-role-arn-${props.environment}`,
    });

    new cdk.CfnOutput(this, 'OpenSearchRoleArn', {
      value: this.openSearchRole.roleArn,
      description: 'ARN of OpenSearch service role',
      exportName: `analytics-opensearch-role-arn-${props.environment}`,
    });

    new cdk.CfnOutput(this, 'RedshiftRoleArn', {
      value: this.redshiftRole.roleArn,
      description: 'ARN of Redshift Serverless service role',
      exportName: `analytics-redshift-role-arn-${props.environment}`,
    });

    new cdk.CfnOutput(this, 'FlinkExecutionRoleArn', {
      value: this.flinkExecutionRole.roleArn,
      description: 'ARN of Flink execution role',
      exportName: `analytics-flink-execution-role-arn-${props.environment}`,
    });
  }
}
