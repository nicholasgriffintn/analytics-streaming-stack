import * as cdk from 'aws-cdk-lib';

export interface NamingConfig {
  project: string;
  environment: string;
  account: string;
  region: string;
}

export class NamingUtils {
  private config: NamingConfig;

  constructor(config: NamingConfig) {
    this.config = config;
  }

  /**
   * Generate a standardized resource name
   * @param component - Component name (e.g., 'kafka', 'lambda', 'api')
   * @param resource - Specific resource name (e.g., 'cluster', 'function', 'gateway')
   * @param suffix - Optional suffix for uniqueness
   * @returns Standardized resource name
   */
  public resourceName(component: string, resource: string, suffix?: string): string {
    const parts = [
      this.config.project,
      component,
      resource,
      this.config.environment,
    ];

    if (suffix) {
      parts.push(suffix);
    }

    return parts.join('-');
  }

  /**
   * Generate a standardized security group name
   * @param component - Component that uses the security group
   * @param purpose - Purpose of the security group (e.g., 'kafka', 'lambda', 'alb')
   * @returns Standardized security group name
   */
  public securityGroupName(component: string, purpose: string): string {
    return this.resourceName(component, 'sg', purpose);
  }

  /**
   * Generate a standardized IAM role name
   * @param service - AWS service (e.g., 'lambda', 'kinesisanalytics', 'redshift')
   * @param purpose - Purpose of the role (e.g., 'execution', 'service')
   * @returns Standardized IAM role name
   */
  public roleName(service: string, purpose: string): string {
    return this.resourceName(service, 'role', purpose);
  }

  /**
   * Generate a standardized log group name
   * @param component - Component that generates logs
   * @param resource - Specific resource (optional)
   * @returns Standardized log group name
   */
  public logGroupName(component: string, resource?: string): string {
    return `/aws/${this.config.project}/${component}${resource ? `/${resource}` : ''}/${this.config.environment}`;
  }

  /**
   * Generate a standardized S3 bucket name
   * @param purpose - Purpose of the bucket (e.g., 'data', 'logs', 'artifacts')
   * @returns Standardized S3 bucket name (globally unique)
   */
  public bucketName(purpose: string): string {
    return `${this.config.project}-${purpose}-${this.config.environment}-${this.config.account}`;
  }

  /**
   * Generate a standardized database/cluster name
   * @param service - Database service (e.g., 'redshift', 'opensearch', 'kafka')
   * @param instance - Instance identifier (optional)
   * @returns Standardized database/cluster name
   */
  public databaseName(service: string, instance?: string): string {
    return this.resourceName(service, instance || 'cluster');
  }

  /**
   * Generate a standardized Lambda function name
   * @param purpose - Purpose of the function (e.g., 'ingestion', 'processing', 'cleanup')
   * @returns Standardized Lambda function name
   */
  public lambdaFunctionName(purpose: string): string {
    return this.resourceName('lambda', purpose);
  }

  /**
   * Generate a standardized API Gateway name
   * @param purpose - Purpose of the API (e.g., 'ingestion', 'query', 'admin')
   * @returns Standardized API Gateway name
   */
  public apiGatewayName(purpose: string): string {
    return this.resourceName('api', purpose, 'gateway');
  }

  /**
   * Generate a standardized CloudFormation output name
   * @param resource - Resource identifier
   * @param attribute - Attribute being exported
   * @returns Standardized export name
   */
  public exportName(resource: string, attribute: string): string {
    return `${this.config.project}-${resource}-${attribute}-${this.config.environment}`;
  }

  /**
   * Get standardized tags for resources
   * @param component - Component name
   * @param additionalTags - Additional tags to include
   * @returns Standardized tags object
   */
  public standardTags(component: string, additionalTags?: Record<string, string>): Record<string, string> {
    const tags: Record<string, string> = {
      Project: this.config.project,
      Environment: this.config.environment,
      Component: component,
      ManagedBy: 'CDK',
      CreatedAt: new Date().toISOString().split('T')[0], // YYYY-MM-DD format
    };

    if (additionalTags) {
      Object.assign(tags, additionalTags);
    }

    return tags;
  }

  /**
   * Apply standard tags to a CDK resource
   * @param resource - CDK resource to tag
   * @param component - Component name
   * @param additionalTags - Additional tags to include
   */
  public tagResource(resource: cdk.IResource, component: string, additionalTags?: Record<string, string>): void {
    const tags = this.standardTags(component, additionalTags);

    Object.entries(tags).forEach(([key, value]) => {
      cdk.Tags.of(resource).add(key, value);
    });
  }
}

// Factory function to create naming utils with default config
export function createNamingUtils(stack: cdk.Stack, projectName: string = 'analytics'): NamingUtils {
  return new NamingUtils({
    project: projectName,
    environment: stack.node.tryGetContext('environment') || 'development',
    account: stack.account,
    region: stack.region,
  });
}
