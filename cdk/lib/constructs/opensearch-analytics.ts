import * as cdk from 'aws-cdk-lib';
import * as opensearch from 'aws-cdk-lib/aws-opensearchservice';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import { NodejsFunction } from 'aws-cdk-lib/aws-lambda-nodejs';
import * as s3 from 'aws-cdk-lib/aws-s3';
import * as secretsmanager from 'aws-cdk-lib/aws-secretsmanager';
import { Construct } from 'constructs';
import type { EnvironmentConfig } from './config/types';
import type { NamingUtils } from './utils/naming';

export interface OpenSearchAnalyticsConstructProps {
  vpc: ec2.IVpc;
  dataBucket: s3.IBucket;
  openSearchSecurityGroup: ec2.ISecurityGroup;
  openSearchRole: iam.Role;
  config: EnvironmentConfig;
  naming: NamingUtils;
}

export class OpenSearchAnalyticsConstruct extends Construct {
  public readonly domain: opensearch.Domain;
  public readonly indexingLambda: NodejsFunction;
  public readonly adminSecret: secretsmanager.Secret;

  constructor(
    scope: Construct,
    id: string,
    props: OpenSearchAnalyticsConstructProps
  ) {
    super(scope, id);

    this.adminSecret = this.createAdminSecret(props);

    this.domain = this.createOpenSearchDomain(props);

    this.indexingLambda = this.createIndexingLambda(props);

    this.setupS3Indexing(props.dataBucket);

    this.initializeOpenSearch(props);
  }

  private createAdminSecret(
    props: OpenSearchAnalyticsConstructProps
  ): secretsmanager.Secret {
    const { naming } = props;

    return new secretsmanager.Secret(this, 'OpenSearchAdminSecret', {
      secretName: naming.resourceName('opensearch', 'admin', 'secret'),
      description: 'OpenSearch admin credentials for analytics platform',
      generateSecretString: {
        secretStringTemplate: JSON.stringify({ username: 'admin' }),
        generateStringKey: 'password',
        excludeCharacters: ' %+~`#$&*()|[]{}:;<>?!\'/@"\\',
        passwordLength: 32,
      },
    });
  }

  private createOpenSearchDomain(
    props: OpenSearchAnalyticsConstructProps
  ): opensearch.Domain {
    const { config, naming } = props;

    const domain = new opensearch.Domain(this, 'AnalyticsDomain', {
      domainName: `analytics-os-${props.config.environment}`,
      version: opensearch.EngineVersion.OPENSEARCH_2_11,

      capacity: {
        dataNodes: config.openSearch.dataNodes,
        dataNodeInstanceType: config.openSearch.dataNodeInstanceType,
        masterNodes: config.openSearch.masterNodes,
        masterNodeInstanceType: config.openSearch.masterNodeInstanceType,
      },

      ebs: {
        volumeSize: config.openSearch.storageGb,
        volumeType: ec2.EbsDeviceVolumeType.GP3,
      },

      vpc: props.vpc,
      vpcSubnets: [{ subnetType: ec2.SubnetType.PRIVATE_WITH_EGRESS }],
      securityGroups: [props.openSearchSecurityGroup],

      zoneAwareness: config.openSearch.zoneAwareness ? {
        enabled: true,
        availabilityZoneCount: 3,
      } : undefined,

      encryptionAtRest: { enabled: true },
      nodeToNodeEncryption: true,
      enforceHttps: true,

      accessPolicies: [
        new iam.PolicyStatement({
          effect: iam.Effect.ALLOW,
          principals: [new iam.AnyPrincipal()],
          actions: ['es:*'],
          resources: ['*'],
          conditions: {
            IpAddress: {
              'aws:SourceIp': [props.vpc.vpcCidrBlock],
            },
          },
        }),
      ],

      logging: {
        slowSearchLogEnabled: true,
        appLogEnabled: true,
        slowIndexLogEnabled: true,
      },

      advancedOptions: {
        'rest.action.multi.allow_explicit_index': 'true',
        'indices.fielddata.cache.size': '20%',
        'indices.query.bool.max_clause_count': '10000',
      },

      removalPolicy:
        config.environment === 'production'
          ? cdk.RemovalPolicy.RETAIN
          : cdk.RemovalPolicy.DESTROY,
    });

    return domain;
  }

  private createIndexingLambda(
    props: OpenSearchAnalyticsConstructProps
  ): NodejsFunction {
    const { config, naming } = props;

    const indexingFunction = new NodejsFunction(
      this,
      'OpenSearchIndexingFunction',
      {
        runtime: lambda.Runtime.NODEJS_22_X,
        functionName: naming.lambdaFunctionName('opensearch-indexing'),
        handler: 'handler',
        timeout: cdk.Duration.seconds(config.lambda.timeoutSeconds),
        memorySize: config.lambda.memorySize,
        reservedConcurrentExecutions: config.lambda.reservedConcurrentExecutions,
        entry: 'lambda/opensearch-indexing.ts',
        bundling: {
          externalModules: [
            'aws-sdk',
            '@aws-sdk/*',
            '@smithy/*',
            '@opensearch-project/opensearch'
          ],
          minify: true,
          sourceMap: true,
        },
        environment: {
          OPENSEARCH_ENDPOINT: this.domain.domainEndpoint,
          OPENSEARCH_SECRET_ARN: this.adminSecret.secretArn,
        },
      }
    );

    this.domain.grantIndexWrite('analytics-*', indexingFunction);
    this.domain.grantIndexRead('analytics-*', indexingFunction);

    props.dataBucket.grantRead(indexingFunction);
    this.adminSecret.grantRead(indexingFunction);

    return indexingFunction;
  }

  private setupS3Indexing(dataBucket: s3.IBucket): void {
    dataBucket.addEventNotification(
      s3.EventType.OBJECT_CREATED,
      new cdk.aws_s3_notifications.LambdaDestination(this.indexingLambda),
      { prefix: 'event_type=', suffix: '.json' }
    );
  }

  private initializeOpenSearch(props: OpenSearchAnalyticsConstructProps): void {
    const initFunction = new NodejsFunction(this, 'OpenSearchInitFunction', {
      runtime: lambda.Runtime.NODEJS_22_X,
      handler: 'handler',
      timeout: cdk.Duration.minutes(10),
      entry: 'lambda/opensearch-init.ts',
      bundling: {
        externalModules: [
          'aws-sdk',
          '@aws-sdk/*',
          '@smithy/*',
          '@opensearch-project/opensearch'
        ],
        minify: true,
        sourceMap: true,
      },
      environment: {
        OPENSEARCH_ENDPOINT: this.domain.domainEndpoint,
        OPENSEARCH_SECRET_ARN: this.adminSecret.secretArn,
      },
    });

    this.domain.grantIndexWrite('*', initFunction);
    this.domain.grantIndexRead('*', initFunction);
    this.adminSecret.grantRead(initFunction);

    new cdk.CustomResource(this, 'OpenSearchInit', {
      serviceToken: initFunction.functionArn,
    });
  }
}
