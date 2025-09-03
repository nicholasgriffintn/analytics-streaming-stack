import { Client } from '@opensearch-project/opensearch';
import { S3Client, GetObjectCommand } from '@aws-sdk/client-s3';
import {
  SecretsManagerClient,
  GetSecretValueCommand,
} from '@aws-sdk/client-secrets-manager';
import { S3Event, Context } from 'aws-lambda';

const s3Client = new S3Client({});
const secretsManager = new SecretsManagerClient({});

let opensearchClient: Client | null = null;

const getOpenSearchClient = async (): Promise<Client> => {
  if (opensearchClient) {
    return opensearchClient;
  }

  const secretResponse = await secretsManager.send(
    new GetSecretValueCommand({ SecretId: process.env.OPENSEARCH_SECRET_ARN! })
  );

  if (!secretResponse.SecretString) {
    throw new Error('OpenSearch secret value is empty');
  }

  const credentials = JSON.parse(secretResponse.SecretString);

  opensearchClient = new Client({
    node: process.env.OPENSEARCH_ENDPOINT!,
    auth: {
      username: credentials.username,
      password: credentials.password,
    },
  });

  return opensearchClient;
};

const streamToString = async (stream: any): Promise<string> => {
  const chunks = [];
  for await (const chunk of stream) {
    chunks.push(chunk);
  }
  return Buffer.concat(chunks).toString('utf-8');
};

export const handler = async (
  event: S3Event,
  context: Context
): Promise<any> => {
  console.log('Indexing triggered:', JSON.stringify(event, null, 2));

  const results = [];

  try {
    const opensearchClient = await getOpenSearchClient();

    for (const record of event.Records) {
      if (
        record.eventSource === 'aws:s3' &&
        record.eventName.startsWith('ObjectCreated')
      ) {
        const bucket = record.s3.bucket.name;
        const key = decodeURIComponent(record.s3.object.key);

        const eventTypeMatch = key.match(/event_type=([^/]+)/);
        if (!eventTypeMatch) {
          console.log(`Skipping file without event type: ${key}`);
          continue;
        }

        const eventType = eventTypeMatch[1];

        try {
          const response = await s3Client.send(
            new GetObjectCommand({
              Bucket: bucket,
              Key: key,
            })
          );

          const content = await streamToString(response.Body);
          const data = JSON.parse(content);

          const indexName = `analytics-${eventType}-${new Date()
            .toISOString()
            .slice(0, 7)}`; // Monthly indices

          let indexedCount = 0;
          for (const event of data.events || []) {
            await opensearchClient.index({
              index: indexName,
              body: {
                ...event,
                '@timestamp': event.timestamp,
                event_type: eventType,
                s3_source: {
                  bucket: bucket,
                  key: key,
                },
              },
            });
            indexedCount++;
          }

          console.log(`Indexed ${indexedCount} events from ${key}`);
          results.push({
            key,
            eventType,
            indexedCount,
            status: 'success',
          });
        } catch (error) {
          console.error(`Failed to index ${key}:`, error);
          results.push({
            key,
            eventType,
            error: error instanceof Error ? error.message : 'Unknown error',
            status: 'failed',
          });
        }
      }
    }

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: 'Indexing completed',
        results,
      }),
    };
  } catch (error) {
    console.error('Indexing failed:', error);
    return {
      statusCode: 500,
      body: JSON.stringify({
        message: 'Indexing failed',
        error: error instanceof Error ? error.message : 'Unknown error',
      }),
    };
  }
};
