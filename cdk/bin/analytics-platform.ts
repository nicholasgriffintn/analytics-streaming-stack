#!/usr/bin/env node
import 'source-map-support/register';
import * as cdk from 'aws-cdk-lib';

import { AnalyticsPlatformStack } from '../lib/analytics-platform-stack';

const app = new cdk.App();

const environment = app.node.tryGetContext('environment') || 'development';
const account =
  app.node.tryGetContext('account') || process.env.CDK_DEFAULT_ACCOUNT;
const region =
  app.node.tryGetContext('region') ||
  process.env.CDK_DEFAULT_REGION ||
  'us-east-1';

new AnalyticsPlatformStack(app, `AnalyticsPlatform-${environment}`, {
  env: {
    account,
    region,
  },
  environment,
  tags: {
    Environment: environment,
    Project: 'AnalyticsPlatform',
    ManagedBy: 'CDK',
  },
});
