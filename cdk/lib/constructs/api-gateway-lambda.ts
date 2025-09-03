import * as cdk from 'aws-cdk-lib';
import * as apigateway from 'aws-cdk-lib/aws-apigateway';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as logs from 'aws-cdk-lib/aws-logs';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import * as elbv2 from 'aws-cdk-lib/aws-elasticloadbalancingv2';
import * as elbv2Targets from 'aws-cdk-lib/aws-elasticloadbalancingv2-targets';
import * as certificatemanager from 'aws-cdk-lib/aws-certificatemanager';
import * as route53 from 'aws-cdk-lib/aws-route53';
import * as route53Targets from 'aws-cdk-lib/aws-route53-targets';
import { Construct } from 'constructs';
import { ApiMonitoringConstruct } from './api-monitoring';
import type { EnvironmentConfig } from './config/types';
import type { NamingUtils } from './utils/naming';

export interface ApiGatewayLambdaConstructProps {
  vpc: ec2.Vpc;
  lambdaExecutionRole: iam.Role;
  albSecurityGroup: ec2.ISecurityGroup;
  kafkaBootstrapServers: string;
  kafkaSecretArn: string;
  config: EnvironmentConfig;
  naming: NamingUtils;
  environment: string;
  domainName?: string;
  certificateArn?: string;
  hostedZoneId?: string;
  alertEmail?: string;
}

export class ApiGatewayLambdaConstruct extends Construct {
  public readonly eventIngestionLambda: lambda.Function;
  public readonly apiGateway: apigateway.RestApi;
  public readonly applicationLoadBalancer: elbv2.ApplicationLoadBalancer;
  public readonly apiGatewayLogGroup: logs.LogGroup;
  public readonly lambdaLogGroup: logs.LogGroup;
  public readonly monitoring: ApiMonitoringConstruct;

  constructor(
    scope: Construct,
    id: string,
    props: ApiGatewayLambdaConstructProps
  ) {
    super(scope, id);

    const { config, naming } = props;

    this.lambdaLogGroup = new logs.LogGroup(this, 'LambdaLogGroup', {
      logGroupName: naming.logGroupName('lambda', 'event-ingestion'),
      retention: config.monitoring.logRetentionDays,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });

    this.apiGatewayLogGroup = new logs.LogGroup(this, 'ApiGatewayLogGroup', {
      logGroupName: naming.logGroupName('apigateway', 'analytics'),
      retention: config.apiGateway.logRetentionDays,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });

    this.eventIngestionLambda = new lambda.Function(
      this,
      'EventIngestionLambda',
      {
        functionName: naming.lambdaFunctionName('event-ingestion'),
        runtime: lambda.Runtime.NODEJS_22_X,
        handler: 'event-ingestion-handler.albLambdaHandler',
        code: lambda.Code.fromAsset('./dist/lambda'),
        role: props.lambdaExecutionRole,
        timeout: cdk.Duration.seconds(config.lambda.timeoutSeconds),
        memorySize: config.lambda.memorySize,
        reservedConcurrentExecutions: config.lambda.reservedConcurrentExecutions,
        environment: {
          NODE_ENV: props.environment,
          ANALYTICS_KAFKA_BOOTSTRAP_SERVERS: props.kafkaBootstrapServers,
          ANALYTICS_KAFKA_SECRET_ARN: props.kafkaSecretArn,
          ANALYTICS_LOG_LEVEL:
            props.environment === 'production' ? 'info' : 'debug',
          API_KEY_HEADER: 'x-api-key',
          API_KEY_SECRET_NAME: `analytics/api-keys-${props.environment}`,
          ANALYTICS_ENABLE_XRAY: 'true',
          ANALYTICS_ENABLE_METRICS: 'true',
        },
        vpc: props.vpc,
        vpcSubnets: {
          subnetType: ec2.SubnetType.PRIVATE_WITH_EGRESS,
        },
        logGroup: this.lambdaLogGroup,
        tracing: lambda.Tracing.ACTIVE,
      }
    );

    this.apiGateway = new apigateway.RestApi(this, 'EventIngestionApi', {
      restApiName: naming.apiGatewayName('event-ingestion'),
      description: 'API Gateway for advertising event ingestion',
      deployOptions: {
        stageName: props.environment,
        throttlingRateLimit: config.apiGateway.throttlingRateLimit,
        throttlingBurstLimit: config.apiGateway.throttlingBurstLimit,
        loggingLevel: apigateway.MethodLoggingLevel.INFO,
        dataTraceEnabled: true,
        metricsEnabled: true,
        accessLogDestination: new apigateway.LogGroupLogDestination(
          this.apiGatewayLogGroup
        ),
        accessLogFormat: apigateway.AccessLogFormat.jsonWithStandardFields({
          caller: true,
          httpMethod: true,
          ip: true,
          protocol: true,
          requestTime: true,
          resourcePath: true,
          responseLength: true,
          status: true,
          user: true,
        }),
      },
      defaultCorsPreflightOptions: {
        allowOrigins: apigateway.Cors.ALL_ORIGINS,
        allowMethods: ['POST', 'OPTIONS'],
        allowHeaders: [
          'Content-Type',
          'X-Amz-Date',
          'Authorization',
          'X-Api-Key',
          'X-Amz-Security-Token',
          'X-Amz-User-Agent',
        ],
      },
      policy: new iam.PolicyDocument({
        statements: [
          new iam.PolicyStatement({
            effect: iam.Effect.ALLOW,
            principals: [new iam.AnyPrincipal()],
            actions: ['execute-api:Invoke'],
            resources: ['*'],
            conditions: {
              IpAddress: {
                'aws:SourceIp': ['0.0.0.0/0'],
              },
            },
          }),
        ],
      }),
    });

    const apiKey = new apigateway.ApiKey(this, 'EventIngestionApiKey', {
      apiKeyName: `analytics-event-ingestion-key-${props.environment}`,
      description: 'API Key for event ingestion endpoints',
    });

    const usagePlan = new apigateway.UsagePlan(
      this,
      'EventIngestionUsagePlan',
      {
        name: naming.resourceName('api', 'usage-plan', 'event-ingestion'),
        description: 'Usage plan for event ingestion API',
        throttle: {
          rateLimit: config.apiGateway.throttlingRateLimit,
          burstLimit: config.apiGateway.throttlingBurstLimit,
        },
        quota: {
          limit: 1000000,
          period: apigateway.Period.DAY,
        },
        apiStages: [
          {
            api: this.apiGateway,
            stage: this.apiGateway.deploymentStage,
          },
        ],
      }
    );

    usagePlan.addApiKey(apiKey);

    const lambdaIntegration = new apigateway.LambdaIntegration(
      this.eventIngestionLambda,
      {
        requestTemplates: {
          'application/json': '{ "statusCode": "200" }',
        },
        proxy: true,
      }
    );

    const eventsResource = this.apiGateway.root.addResource('events');

    eventsResource.addMethod('POST', lambdaIntegration, {
      apiKeyRequired: true,
      requestValidator: new apigateway.RequestValidator(
        this,
        'EventRequestValidator',
        {
          restApi: this.apiGateway,
          requestValidatorName: 'event-request-validator',
          validateRequestBody: true,
          validateRequestParameters: true,
        }
      ),
      requestModels: {
        'application/json': new apigateway.Model(this, 'EventRequestModel', {
          restApi: this.apiGateway,
          modelName: 'EventRequestModel',
          contentType: 'application/json',
          schema: {
            type: apigateway.JsonSchemaType.OBJECT,
            properties: {
              events: {
                type: apigateway.JsonSchemaType.ARRAY,
                items: {
                  type: apigateway.JsonSchemaType.OBJECT,
                  properties: {
                    event_id: { type: apigateway.JsonSchemaType.STRING },
                    event_type: {
                      type: apigateway.JsonSchemaType.STRING,
                      enum: ['impression', 'click', 'conversion', 'request'],
                    },
                    timestamp: { type: apigateway.JsonSchemaType.STRING },
                    user_id: { type: apigateway.JsonSchemaType.STRING },
                    campaign_id: { type: apigateway.JsonSchemaType.STRING },
                  },
                  required: [
                    'event_id',
                    'event_type',
                    'timestamp',
                    'user_id',
                    'campaign_id',
                  ],
                },
                minItems: 1,
                maxItems: 100,
              },
            },
            required: ['events'],
          },
        }),
      },
      methodResponses: [
        {
          statusCode: '202',
          responseModels: {
            'application/json': apigateway.Model.EMPTY_MODEL,
          },
        },
        {
          statusCode: '400',
          responseModels: {
            'application/json': apigateway.Model.ERROR_MODEL,
          },
        },
        {
          statusCode: '401',
          responseModels: {
            'application/json': apigateway.Model.ERROR_MODEL,
          },
        },
        {
          statusCode: '500',
          responseModels: {
            'application/json': apigateway.Model.ERROR_MODEL,
          },
        },
      ],
    });

    const healthResource = this.apiGateway.root.addResource('health');
    healthResource.addMethod(
      'GET',
      new apigateway.MockIntegration({
        integrationResponses: [
          {
            statusCode: '200',
            responseTemplates: {
              'application/json': JSON.stringify({
                status: 'healthy',
                timestamp: '$context.requestTime',
                version: '1.0.0',
              }),
            },
          },
        ],
        requestTemplates: {
          'application/json': '{ "statusCode": 200 }',
        },
      }),
      {
        methodResponses: [
          {
            statusCode: '200',
            responseModels: {
              'application/json': apigateway.Model.EMPTY_MODEL,
            },
          },
        ],
      }
    );

    this.applicationLoadBalancer = new elbv2.ApplicationLoadBalancer(
      this,
      'EventIngestionALB',
      {
        loadBalancerName: `analytics-alb-${props.environment}`,
        vpc: props.vpc,
        internetFacing: true,
        securityGroup: props.albSecurityGroup,
      }
    );

    const targetGroup = new elbv2.ApplicationTargetGroup(
      this,
      'LambdaTargetGroup',
      {
        targetGroupName: `analytics-lambda-tg-${props.environment}`,
        targetType: elbv2.TargetType.LAMBDA,
        targets: [new elbv2Targets.LambdaTarget(this.eventIngestionLambda)],
        healthCheck: {
          enabled: true,
          healthyHttpCodes: '200',
          interval: cdk.Duration.seconds(30),
          timeout: cdk.Duration.seconds(5),
          healthyThresholdCount: 2,
          unhealthyThresholdCount: 3,
        },
      }
    );

    this.eventIngestionLambda.addPermission('ALBInvokePermission', {
      principal: new iam.ServicePrincipal('elasticloadbalancing.amazonaws.com'),
      action: 'lambda:InvokeFunction',
    });

    let certificate: certificatemanager.ICertificate | undefined;
    if (props.certificateArn) {
      certificate = certificatemanager.Certificate.fromCertificateArn(
        this,
        'SSLCertificate',
        props.certificateArn
      );
    }

    if (certificate) {
      this.applicationLoadBalancer.addListener('HTTPSListener', {
        port: 443,
        protocol: elbv2.ApplicationProtocol.HTTPS,
        certificates: [certificate],
        defaultAction: elbv2.ListenerAction.forward([targetGroup]),
      });

      this.applicationLoadBalancer.addListener('HTTPListener', {
        port: 80,
        protocol: elbv2.ApplicationProtocol.HTTP,
        defaultAction: elbv2.ListenerAction.redirect({
          protocol: 'HTTPS',
          port: '443',
          permanent: true,
        }),
      });
    } else {
      this.applicationLoadBalancer.addListener('HTTPListener', {
        port: 80,
        protocol: elbv2.ApplicationProtocol.HTTP,
        defaultAction: elbv2.ListenerAction.forward([targetGroup]),
      });
    }

    if (props.domainName && props.hostedZoneId) {
      const hostedZone = route53.HostedZone.fromHostedZoneAttributes(
        this,
        'HostedZone',
        {
          hostedZoneId: props.hostedZoneId,
          zoneName: props.domainName,
        }
      );

      new route53.ARecord(this, 'ALBRecord', {
        zone: hostedZone,
        recordName: `api-${props.environment}`,
        target: route53.RecordTarget.fromAlias(
          new route53Targets.LoadBalancerTarget(this.applicationLoadBalancer)
        ),
      });
    }

    this.monitoring = new ApiMonitoringConstruct(this, 'ApiMonitoring', {
      lambdaFunction: this.eventIngestionLambda,
      apiGateway: this.apiGateway,
      config: props.config,
      naming: props.naming,
      alertEmail: props.alertEmail,
    });

    const resources = [
      this.eventIngestionLambda,
      this.apiGateway,
      this.applicationLoadBalancer,
      this.lambdaLogGroup,
      this.apiGatewayLogGroup,
    ];

    resources.forEach((resource) => {
      cdk.Tags.of(resource).add('Environment', props.environment);
      cdk.Tags.of(resource).add('Component', 'API');
    });

    new cdk.CfnOutput(this, 'ApiGatewayUrl', {
      value: this.apiGateway.url,
      description: 'API Gateway URL',
      exportName: `analytics-api-gateway-url-${props.environment}`,
    });

    new cdk.CfnOutput(this, 'LoadBalancerDNS', {
      value: this.applicationLoadBalancer.loadBalancerDnsName,
      description: 'Application Load Balancer DNS name',
      exportName: `analytics-alb-dns-${props.environment}`,
    });

    new cdk.CfnOutput(this, 'LambdaFunctionArn', {
      value: this.eventIngestionLambda.functionArn,
      description: 'Event ingestion Lambda function ARN',
      exportName: `analytics-lambda-arn-${props.environment}`,
    });

    new cdk.CfnOutput(this, 'ApiKeyId', {
      value: apiKey.keyId,
      description: 'API Gateway API Key ID',
      exportName: `analytics-api-key-id-${props.environment}`,
    });
  }


}
