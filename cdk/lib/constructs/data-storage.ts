import * as cdk from 'aws-cdk-lib';
import * as s3 from 'aws-cdk-lib/aws-s3';
import { Construct } from 'constructs';

import type { EnvironmentConfig } from './config/types';
import type { NamingUtils } from './utils/naming';

export interface DataStorageConstructProps {
  config: EnvironmentConfig;
  naming: NamingUtils;
}

export class DataStorageConstruct extends Construct {
  public readonly dataBucket: s3.Bucket;

  constructor(scope: Construct, id: string, props: DataStorageConstructProps) {
    super(scope, id);

    const { config, naming } = props;

    this.dataBucket = new s3.Bucket(this, 'AnalyticsDataBucket', {
      bucketName: naming.bucketName('data'),
      versioned: true,
      encryption: s3.BucketEncryption.S3_MANAGED,
      blockPublicAccess: s3.BlockPublicAccess.BLOCK_ALL,
      lifecycleRules: [
        {
          id: 'analytics-lifecycle-rule',
          enabled: true,
          transitions: [
            {
              storageClass: s3.StorageClass.INFREQUENT_ACCESS,
              transitionAfter: cdk.Duration.days(30),
            },
            {
              storageClass: s3.StorageClass.GLACIER,
              transitionAfter: cdk.Duration.days(90),
            },
            {
              storageClass: s3.StorageClass.DEEP_ARCHIVE,
              transitionAfter: cdk.Duration.days(365),
            },
          ],
          abortIncompleteMultipartUploadAfter: cdk.Duration.days(7),
        },
        {
          id: 'ad-requests-retention',
          enabled: true,
          prefix: 'event_type=ad-requests/',
          expiration: cdk.Duration.days(config.dataStorage.lifecycleRules.adRequestsRetentionDays),
        },
        {
          id: 'impressions-retention',
          enabled: true,
          prefix: 'event_type=ad-impressions/',
          expiration: cdk.Duration.days(config.dataStorage.lifecycleRules.impressionsRetentionDays),
        },
        {
          id: 'clicks-conversions-retention',
          enabled: true,
          prefix: 'event_type=ad-clicks/',
          expiration: cdk.Duration.days(config.dataStorage.lifecycleRules.clicksConversionsRetentionDays),
        },
        {
          id: 'conversions-retention',
          enabled: true,
          prefix: 'event_type=conversions/',
          expiration: cdk.Duration.days(config.dataStorage.lifecycleRules.conversionsRetentionDays),
        },
      ],
      removalPolicy:
        config.environment === 'production'
          ? cdk.RemovalPolicy.RETAIN
          : cdk.RemovalPolicy.DESTROY,
    });

    naming.tagResource(this.dataBucket, 'DataStorage');

    new cdk.CfnOutput(this, 'DataBucketName', {
      value: this.dataBucket.bucketName,
      description: 'S3 bucket for analytics data storage',
      exportName: naming.exportName('data-bucket', 'name'),
    });
  }
}
