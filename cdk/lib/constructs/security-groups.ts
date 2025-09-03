import * as cdk from 'aws-cdk-lib';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import { Construct } from 'constructs';
import type { NamingUtils } from './utils/naming';

export interface SecurityGroupsConstructProps {
  vpc: ec2.IVpc;
  naming: NamingUtils;
}

export class SecurityGroupsConstruct extends Construct {
  public readonly kafkaSecurityGroup: ec2.SecurityGroup;
  public readonly managedFlinkSecurityGroup: ec2.SecurityGroup;
  public readonly databaseSecurityGroup: ec2.SecurityGroup;
  public readonly lambdaSecurityGroup: ec2.SecurityGroup;
  public readonly albSecurityGroup: ec2.SecurityGroup;
  public readonly openSearchSecurityGroup: ec2.SecurityGroup;
  public readonly redshiftSecurityGroup: ec2.SecurityGroup;

  constructor(
    scope: Construct,
    id: string,
    props: SecurityGroupsConstructProps
  ) {
    super(scope, id);

    const { naming } = props;

    this.albSecurityGroup = new ec2.SecurityGroup(this, 'AlbSecurityGroup', {
      vpc: props.vpc,
      securityGroupName: naming.securityGroupName('alb', 'public'),
      description: 'Security group for Application Load Balancer',
      allowAllOutbound: true,
    });

    this.albSecurityGroup.addIngressRule(
      ec2.Peer.anyIpv4(),
      ec2.Port.tcp(443),
      'Allow HTTPS traffic from internet'
    );

    this.albSecurityGroup.addIngressRule(
      ec2.Peer.anyIpv4(),
      ec2.Port.tcp(80),
      'Allow HTTP traffic for health checks'
    );

    this.lambdaSecurityGroup = new ec2.SecurityGroup(
      this,
      'LambdaSecurityGroup',
      {
        vpc: props.vpc,
        securityGroupName: naming.securityGroupName('lambda', 'compute'),
        description: 'Security group for Lambda functions',
        allowAllOutbound: true,
      }
    );

    this.kafkaSecurityGroup = new ec2.SecurityGroup(
      this,
      'KafkaSecurityGroup',
      {
        vpc: props.vpc,
        securityGroupName: naming.securityGroupName('kafka', 'cluster'),
        description: 'Security group for Kafka/MSK cluster',
        allowAllOutbound: false,
      }
    );

    this.managedFlinkSecurityGroup = new ec2.SecurityGroup(
      this,
      'ManagedFlinkSecurityGroup',
      {
        vpc: props.vpc,
        securityGroupName: naming.securityGroupName('flink', 'processing'),
        description: 'Security group for Managed Flink applications',
        allowAllOutbound: true,
      }
    );

    this.kafkaSecurityGroup.addIngressRule(
      this.lambdaSecurityGroup,
      ec2.Port.tcp(9094),
      'Allow Lambda to connect to Kafka brokers (TLS)'
    );

    this.kafkaSecurityGroup.addIngressRule(
      ec2.Peer.ipv4(props.vpc.vpcCidrBlock),
      ec2.Port.tcp(9094),
      'Allow Managed Flink to connect to Kafka brokers (TLS)'
    );

    this.kafkaSecurityGroup.addIngressRule(
      this.kafkaSecurityGroup,
      ec2.Port.tcp(9094),
      'Allow Kafka inter-broker communication'
    );

    this.kafkaSecurityGroup.addIngressRule(
      this.kafkaSecurityGroup,
      ec2.Port.tcp(2181),
      'Allow Zookeeper client connections'
    );

    this.kafkaSecurityGroup.addIngressRule(
      this.kafkaSecurityGroup,
      ec2.Port.tcp(2888),
      'Allow Zookeeper peer connections'
    );

    this.kafkaSecurityGroup.addIngressRule(
      this.kafkaSecurityGroup,
      ec2.Port.tcp(3888),
      'Allow Zookeeper leader election'
    );

    this.databaseSecurityGroup = new ec2.SecurityGroup(
      this,
      'DatabaseSecurityGroup',
      {
        vpc: props.vpc,
        securityGroupName: naming.securityGroupName('database', 'cache'),
        description: 'Security group for databases (Redis, RDS)',
        allowAllOutbound: false,
      }
    );

    this.databaseSecurityGroup.addIngressRule(
      this.lambdaSecurityGroup,
      ec2.Port.tcp(6379),
      'Allow Lambda to access Redis'
    );

    this.databaseSecurityGroup.addIngressRule(
      this.managedFlinkSecurityGroup,
      ec2.Port.tcp(6379),
      'Allow Managed Flink to access Redis'
    );

    this.databaseSecurityGroup.addIngressRule(
      this.lambdaSecurityGroup,
      ec2.Port.tcp(5432),
      'Allow Lambda to access PostgreSQL'
    );

    this.databaseSecurityGroup.addIngressRule(
      this.managedFlinkSecurityGroup,
      ec2.Port.tcp(5432),
      'Allow Managed Flink to access PostgreSQL'
    );

    this.openSearchSecurityGroup = new ec2.SecurityGroup(
      this,
      'OpenSearchSecurityGroup',
      {
        vpc: props.vpc,
        securityGroupName: naming.securityGroupName('opensearch', 'search'),
        description: 'Security group for OpenSearch cluster',
        allowAllOutbound: true,
      }
    );

    this.openSearchSecurityGroup.addIngressRule(
      ec2.Peer.ipv4(props.vpc.vpcCidrBlock),
      ec2.Port.tcp(443),
      'Allow HTTPS access from VPC'
    );

    this.redshiftSecurityGroup = new ec2.SecurityGroup(
      this,
      'RedshiftSecurityGroup',
      {
        vpc: props.vpc,
        securityGroupName: naming.securityGroupName('redshift', 'warehouse'),
        description: 'Security group for Redshift Serverless',
        allowAllOutbound: true,
      }
    );

    this.redshiftSecurityGroup.addIngressRule(
      ec2.Peer.ipv4(props.vpc.vpcCidrBlock),
      ec2.Port.tcp(5439),
      'Allow Redshift access from VPC'
    );

    const securityGroups = [
      this.albSecurityGroup,
      this.lambdaSecurityGroup,
      this.kafkaSecurityGroup,
      this.managedFlinkSecurityGroup,
      this.databaseSecurityGroup,
      this.openSearchSecurityGroup,
      this.redshiftSecurityGroup,
    ];

    securityGroups.forEach((sg) => {
      naming.tagResource(sg, 'Security');
    });

    new cdk.CfnOutput(this, 'KafkaSecurityGroupId', {
      value: this.kafkaSecurityGroup.securityGroupId,
      description: 'Security Group ID for Kafka/MSK',
      exportName: naming.exportName('kafka-sg', 'id'),
    });

    new cdk.CfnOutput(this, 'ManagedFlinkSecurityGroupId', {
      value: this.managedFlinkSecurityGroup.securityGroupId,
      description: 'Security Group ID for Managed Flink applications',
      exportName: naming.exportName('flink-sg', 'id'),
    });

    new cdk.CfnOutput(this, 'DatabaseSecurityGroupId', {
      value: this.databaseSecurityGroup.securityGroupId,
      description: 'Security Group ID for databases',
      exportName: naming.exportName('database-sg', 'id'),
    });

    new cdk.CfnOutput(this, 'AlbSecurityGroupId', {
      value: this.albSecurityGroup.securityGroupId,
      description: 'Security Group ID for Application Load Balancer',
      exportName: naming.exportName('alb-sg', 'id'),
    });

    new cdk.CfnOutput(this, 'OpenSearchSecurityGroupId', {
      value: this.openSearchSecurityGroup.securityGroupId,
      description: 'Security Group ID for OpenSearch cluster',
      exportName: naming.exportName('opensearch-sg', 'id'),
    });

    new cdk.CfnOutput(this, 'RedshiftSecurityGroupId', {
      value: this.redshiftSecurityGroup.securityGroupId,
      description: 'Security Group ID for Redshift Serverless',
      exportName: naming.exportName('redshift-sg', 'id'),
    });
  }
}
