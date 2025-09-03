import * as cdk from 'aws-cdk-lib';
import * as redshiftserverless from 'aws-cdk-lib/aws-redshiftserverless';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as s3 from 'aws-cdk-lib/aws-s3';
import * as secretsmanager from 'aws-cdk-lib/aws-secretsmanager';
import * as s3notifications from 'aws-cdk-lib/aws-s3-notifications';
import { Construct } from 'constructs';
import type { EnvironmentConfig } from './config/types';
import type { NamingUtils } from './utils/naming';

export interface RedshiftAnalyticsConstructProps {
  vpc: ec2.IVpc;
  dataBucket: s3.IBucket;
  redshiftSecurityGroup: ec2.ISecurityGroup;
  redshiftRole: iam.Role;
  config: EnvironmentConfig;
  naming: NamingUtils;
}

export class RedshiftAnalyticsConstruct extends Construct {
  public readonly namespace: redshiftserverless.CfnNamespace;
  public readonly workgroup: redshiftserverless.CfnWorkgroup;
  public readonly etlLambda: lambda.Function;
  public readonly adminSecret: secretsmanager.Secret;

  constructor(
    scope: Construct,
    id: string,
    props: RedshiftAnalyticsConstructProps
  ) {
    super(scope, id);

    this.adminSecret = new secretsmanager.Secret(this, 'RedshiftAdminSecret', {
      description: 'Redshift admin credentials',
      generateSecretString: {
        secretStringTemplate: JSON.stringify({ username: 'admin' }),
        generateStringKey: 'password',
        excludeCharacters: '"@/\\',
      },
    });

    const { namespace, workgroup } = this.createRedshiftServerless(props);
    this.namespace = namespace;
    this.workgroup = workgroup;

    this.etlLambda = this.createETLLambda(props);

    this.setupS3Triggers(props.dataBucket);

    this.initializeSchema(props);
  }

  private createRedshiftServerless(props: RedshiftAnalyticsConstructProps): {
    namespace: redshiftserverless.CfnNamespace;
    workgroup: redshiftserverless.CfnWorkgroup;
  } {
    const { config, naming } = props;

    props.dataBucket.grantRead(props.redshiftRole);

    const namespace = new redshiftserverless.CfnNamespace(this, 'AnalyticsNamespace', {
      namespaceName: naming.resourceName('redshift', 'namespace'),
      adminUsername: 'admin',
      adminUserPassword: this.adminSecret.secretValueFromJson('password').unsafeUnwrap(),
      dbName: 'analytics',
      defaultIamRoleArn: props.redshiftRole.roleArn,
      iamRoles: [props.redshiftRole.roleArn],
    });

    const workgroup = new redshiftserverless.CfnWorkgroup(this, 'AnalyticsWorkgroup', {
      workgroupName: naming.resourceName('redshift', 'workgroup'),
      namespaceName: namespace.namespaceName,
      baseCapacity: config.redshift.baseCapacity,
      enhancedVpcRouting: true,
      publiclyAccessible: false,
      securityGroupIds: [props.redshiftSecurityGroup.securityGroupId],
      subnetIds: props.vpc.privateSubnets.map((subnet) => subnet.subnetId),
    });

    workgroup.addDependency(namespace);

    return { namespace, workgroup };
  }

  private createETLLambda(
    props: RedshiftAnalyticsConstructProps
  ): lambda.Function {
    const { config, naming } = props;

    const etlFunction = new lambda.Function(this, 'RedshiftETLFunction', {
      runtime: lambda.Runtime.NODEJS_22_X,
      functionName: naming.lambdaFunctionName('redshift-etl'),
      handler: 'redshift-etl.handler',
      timeout: cdk.Duration.seconds(config.lambda.timeoutSeconds),
      memorySize: config.lambda.memorySize,
      reservedConcurrentExecutions: config.lambda.reservedConcurrentExecutions,
      code: lambda.Code.fromAsset('../cdk/lambda'),
      environment: {
        WORKGROUP_NAME: this.workgroup.workgroupName!,
        REDSHIFT_ROLE_ARN: '',
      },
    });

    etlFunction.addToRolePolicy(
      new iam.PolicyStatement({
        effect: iam.Effect.ALLOW,
        actions: [
          'redshift-data:ExecuteStatement',
          'redshift-data:DescribeStatement',
          'redshift-data:GetStatementResult',
        ],
        resources: ['*'],
      })
    );

    props.dataBucket.grantRead(etlFunction);

    return etlFunction;
  }

  private setupS3Triggers(dataBucket: s3.IBucket): void {
    dataBucket.addEventNotification(
      s3.EventType.OBJECT_CREATED,
      new s3notifications.LambdaDestination(this.etlLambda),
      { prefix: 'event_type=', suffix: '.json' }
    );
  }

  private initializeSchema(props: RedshiftAnalyticsConstructProps): void {
    const schemaFunction = new lambda.Function(this, 'SchemaInitFunction', {
      runtime: lambda.Runtime.NODEJS_22_X,
      handler: 'redshift-schema-init.handler',
      timeout: cdk.Duration.minutes(10),
      code: lambda.Code.fromAsset('../cdk/lambda'),
      environment: {
        WORKGROUP_NAME: this.workgroup.workgroupName!,
      },
    });

    schemaFunction.addToRolePolicy(
      new iam.PolicyStatement({
        effect: iam.Effect.ALLOW,
        actions: [
          'redshift-data:ExecuteStatement',
          'redshift-data:DescribeStatement',
          'redshift-data:GetStatementResult',
        ],
        resources: ['*'],
      })
    );

    new cdk.CustomResource(this, 'SchemaInit', {
      serviceToken: schemaFunction.functionArn,
    });
  }
}
