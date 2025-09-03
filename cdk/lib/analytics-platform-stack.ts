import { Construct } from 'constructs';
import * as cdk from 'aws-cdk-lib';

import { NetworkingConstruct } from './constructs/networking';
import { SecurityGroupsConstruct } from './constructs/security-groups';
import { IamRolesConstruct } from './constructs/iam-roles';
import { MskClusterConstruct } from './constructs/msk-cluster';
import { KafkaTopicsConstruct } from './constructs/kafka-topics';
import { MskMonitoringConstruct } from './constructs/msk-monitoring';
import { ApiGatewayLambdaConstruct } from './constructs/api-gateway-lambda';
import { FlinkApplicationsConstruct } from './constructs/flink-applications';
import { RedshiftAnalyticsConstruct } from './constructs/redshift-analytics';
import { OpenSearchAnalyticsConstruct } from './constructs/opensearch-analytics';
import { DataStorageConstruct } from './constructs/data-storage';
import { ConfigConstruct } from './constructs/config';
import { createNamingUtils } from './constructs/utils/naming';

export interface AnalyticsPlatformStackProps extends cdk.StackProps {
  environment: string;
  domainName?: string;
  certificateArn?: string;
  hostedZoneId?: string;
  alertEmail?: string;
}

export class AnalyticsPlatformStack extends cdk.Stack {
  public readonly config: ConfigConstruct;
  public readonly naming: ReturnType<typeof createNamingUtils>;
  public readonly networking: NetworkingConstruct;
  public readonly securityGroups: SecurityGroupsConstruct;
  public readonly iamRoles: IamRolesConstruct;
  public readonly mskCluster: MskClusterConstruct;
  public readonly kafkaTopics: KafkaTopicsConstruct;
  public readonly mskMonitoring: MskMonitoringConstruct;
  public readonly apiGatewayLambda: ApiGatewayLambdaConstruct;
  public readonly flinkApplications: FlinkApplicationsConstruct;
  public readonly redshiftAnalytics: RedshiftAnalyticsConstruct;
  public readonly openSearchAnalytics: OpenSearchAnalyticsConstruct;
  public readonly dataStorage: DataStorageConstruct;

  constructor(
    scope: Construct,
    id: string,
    props: AnalyticsPlatformStackProps
  ) {
    super(scope, id, props);

    this.config = new ConfigConstruct(this, 'Configuration', {
      environment: props.environment as any,
    });

    this.naming = createNamingUtils(this);

    this.networking = new NetworkingConstruct(this, 'Networking', {
      config: this.config.config,
      naming: this.naming,
    });

    this.securityGroups = new SecurityGroupsConstruct(this, 'SecurityGroups', {
      vpc: this.networking.vpc,
      naming: this.naming,
    });

    this.iamRoles = new IamRolesConstruct(this, 'IamRoles', {
      environment: props.environment,
    });

    this.mskCluster = new MskClusterConstruct(this, 'MskCluster', {
      vpc: this.networking.vpc,
      securityGroup: this.securityGroups.kafkaSecurityGroup,
      config: this.config.config,
      naming: this.naming,
    });

    this.kafkaTopics = new KafkaTopicsConstruct(this, 'KafkaTopics', {
      vpc: this.networking.vpc,
      securityGroup: this.securityGroups.kafkaSecurityGroup,
      mskClusterArn: this.mskCluster.clusterArn,
      bootstrapServers: this.mskCluster.bootstrapServers,
      kafkaSecretArn: this.mskCluster.kafkaSecret.secretArn,
      config: this.config.config,
      naming: this.naming,
    });

    this.mskMonitoring = new MskMonitoringConstruct(this, 'MskMonitoring', {
      clusterName: this.mskCluster.cluster.clusterName || `analytics-kafka-${props.environment}`,
      config: this.config.config,
      naming: this.naming,
    });

    this.apiGatewayLambda = new ApiGatewayLambdaConstruct(
      this,
      'ApiGatewayLambda',
      {
        vpc: this.networking.vpc,
        lambdaExecutionRole: this.iamRoles.lambdaExecutionRole,
        albSecurityGroup: this.securityGroups.albSecurityGroup,
        kafkaBootstrapServers: this.mskCluster.bootstrapServers,
        kafkaSecretArn: this.mskCluster.kafkaSecret.secretArn,
        config: this.config.config,
        naming: this.naming,
        environment: props.environment,
        domainName: props.domainName,
        certificateArn: props.certificateArn,
        hostedZoneId: props.hostedZoneId,
        alertEmail: props.alertEmail,
      }
    );

    this.dataStorage = new DataStorageConstruct(this, 'DataStorage', {
      config: this.config.config,
      naming: this.naming,
    });

    this.flinkApplications = new FlinkApplicationsConstruct(
      this,
      'FlinkApplications',
      {
        vpc: this.networking.vpc,
        securityGroups: {
          kafka: this.securityGroups.kafkaSecurityGroup,
          redis: this.securityGroups.databaseSecurityGroup,
          flink: this.securityGroups.managedFlinkSecurityGroup,
        },
        kafkaBootstrapServers: this.mskCluster.bootstrapServers,
        dataBucket: this.dataStorage.dataBucket,
        flinkExecutionRole: this.iamRoles.flinkExecutionRole,
        config: this.config.config,
        naming: this.naming,
        environment: props.environment,
      }
    );

    this.redshiftAnalytics = new RedshiftAnalyticsConstruct(
      this,
      'RedshiftAnalytics',
      {
        vpc: this.networking.vpc,
        dataBucket: this.dataStorage.dataBucket,
        redshiftSecurityGroup: this.securityGroups.redshiftSecurityGroup,
        redshiftRole: this.iamRoles.redshiftRole,
        config: this.config.config,
        naming: this.naming,
      }
    );

    this.openSearchAnalytics = new OpenSearchAnalyticsConstruct(
      this,
      'OpenSearchAnalytics',
      {
        vpc: this.networking.vpc,
        dataBucket: this.dataStorage.dataBucket,
        openSearchSecurityGroup: this.securityGroups.openSearchSecurityGroup,
        openSearchRole: this.iamRoles.openSearchRole,
        config: this.config.config,
        naming: this.naming,
      }
    );

    new cdk.CfnOutput(this, 'Environment', {
      value: props.environment,
      description: 'Deployment environment',
    });

    new cdk.CfnOutput(this, 'Region', {
      value: this.region,
      description: 'AWS region',
    });

    new cdk.CfnOutput(this, 'StackName', {
      value: this.stackName,
      description: 'CloudFormation stack name',
    });
  }
}
