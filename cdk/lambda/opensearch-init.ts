import { Client } from '@opensearch-project/opensearch';
import {
  SecretsManagerClient,
  GetSecretValueCommand,
} from '@aws-sdk/client-secrets-manager';
import { CloudFormationCustomResourceEvent, Context } from 'aws-lambda';

const secretsManager = new SecretsManagerClient({});

const getOpenSearchClient = async (): Promise<Client> => {
  const secretResponse = await secretsManager.send(
    new GetSecretValueCommand({ SecretId: process.env.OPENSEARCH_SECRET_ARN! })
  );

  if (!secretResponse.SecretString) {
    throw new Error('OpenSearch secret value is empty');
  }

  const credentials = JSON.parse(secretResponse.SecretString);

  return new Client({
    node: process.env.OPENSEARCH_ENDPOINT!,
    auth: {
      username: credentials.username,
      password: credentials.password,
    },
  });
};

const createIndexTemplates = async (client: Client): Promise<void> => {
  const templates = {
    'analytics-events': {
      index_patterns: ['analytics-*'],
      template: {
        settings: {
          number_of_shards: 1,
          number_of_replicas: 0,
          refresh_interval: '5s',
          'index.lifecycle.name': 'analytics-policy',
          'index.lifecycle.rollover_alias': 'analytics-events',
        },
        mappings: {
          properties: {
            '@timestamp': { type: 'date' },
            event_id: { type: 'keyword' },
            event_type: { type: 'keyword' },
            user_id: { type: 'keyword' },
            session_id: { type: 'keyword' },
            campaign_id: { type: 'keyword' },
            creative_id: { type: 'keyword' },
            placement_id: { type: 'keyword' },
            bid_price_usd: { type: 'float' },
            revenue_usd: { type: 'float' },
            device_type: { type: 'keyword' },
            geo_country: { type: 'keyword' },
            user_agent: { type: 'text', analyzer: 'standard' },
            s3_source: {
              properties: {
                bucket: { type: 'keyword' },
                key: { type: 'keyword' },
              },
            },
          },
        },
      },
    },
  };

  for (const [name, template] of Object.entries(templates)) {
    try {
      await client.indices.putIndexTemplate({
        name: name,
        body: template as any,
      });
      console.log(`Created index template: ${name}`);
    } catch (error) {
      console.error(`Failed to create template ${name}:`, error);
      throw error;
    }
  }
};

const createDashboards = async (client: Client): Promise<void> => {
  const dashboards = {
    'campaign-performance': {
      title: 'Campaign Performance Dashboard',
      type: 'dashboard',
      attributes: {
        title: 'Campaign Performance',
        description: 'Real-time campaign performance metrics',
        panelsJSON: JSON.stringify([
          {
            id: 'impressions-over-time',
            type: 'line',
            gridData: { x: 0, y: 0, w: 24, h: 15 },
          },
          {
            id: 'clicks-by-campaign',
            type: 'pie',
            gridData: { x: 24, y: 0, w: 24, h: 15 },
          },
          {
            id: 'conversion-funnel',
            type: 'bar',
            gridData: { x: 0, y: 15, w: 48, h: 15 },
          },
        ]),
      },
    },
  };

  for (const [id, dashboard] of Object.entries(dashboards)) {
    try {
      await client.index({
        index: '.kibana',
        id: `dashboard:${id}`,
        body: dashboard,
      });
      console.log(`Created dashboard: ${id}`);
    } catch (error) {
      console.error(`Failed to create dashboard ${id}:`, error);
    }
  }
};

export const handler = async (
  event: CloudFormationCustomResourceEvent,
  context: Context
): Promise<any> => {
  console.log(
    'OpenSearch initialization triggered:',
    JSON.stringify(event, null, 2)
  );

  try {
    if (event.RequestType === 'Create' || event.RequestType === 'Update') {
      const client = await getOpenSearchClient();
      await createIndexTemplates(client);
      await createDashboards(client);
      console.log('OpenSearch initialization completed successfully');
    }

    return {
      Status: 'SUCCESS',
      PhysicalResourceId: context.logStreamName,
      Data: {
        Message: 'OpenSearch initialized successfully',
      },
    };
  } catch (error) {
    console.error('OpenSearch initialization failed:', error);
    return {
      Status: 'FAILED',
      PhysicalResourceId: context.logStreamName,
      Reason: error instanceof Error ? error.message : 'Unknown error',
    };
  }
};
