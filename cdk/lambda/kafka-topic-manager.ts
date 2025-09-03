import {
  SecretsManagerClient,
  GetSecretValueCommand,
} from '@aws-sdk/client-secrets-manager';
import type {
  CloudFormationCustomResourceEvent,
  CloudFormationCustomResourceResponse,
  Context,
} from 'aws-lambda';
import { Kafka, type Admin, type ITopicConfig } from 'kafkajs';

const secretsManager = new SecretsManagerClient({});

const createKafkaClient = (
  bootstrapServers: string,
  username: string,
  password: string
): Kafka => {
  return new Kafka({
    clientId: 'kafka-topic-manager',
    brokers: bootstrapServers.split(','),
    ssl: true,
    sasl: {
      mechanism: 'scram-sha-512',
      username,
      password,
    },
    connectionTimeout: 30000,
    requestTimeout: 30000,
  });
};

const createTopics = async (
  admin: Admin,
  topics: TopicConfig[]
): Promise<void> => {
  const kafkaTopics: ITopicConfig[] = topics.map((topic) => ({
    topic: topic.name,
    numPartitions: topic.partitions,
    replicationFactor: topic.replicationFactor,
    configEntries: [
      { name: 'retention.ms', value: topic.retentionMs.toString() },
      { name: 'cleanup.policy', value: topic.cleanupPolicy || 'delete' },
      { name: 'compression.type', value: topic.compressionType || 'lz4' },
      { name: 'min.insync.replicas', value: '2' },
    ],
  }));

  const existingTopics = await admin.listTopics();
  const topicsToCreate = kafkaTopics.filter(
    (topic) => !existingTopics.includes(topic.topic)
  );

  if (topicsToCreate.length > 0) {
    console.log(
      'Creating topics:',
      topicsToCreate.map((t) => t.topic)
    );
    await admin.createTopics({
      topics: topicsToCreate,
      waitForLeaders: true,
      timeout: 30000,
    });
    console.log('Successfully created topics');
  } else {
    console.log('All topics already exist');
  }
};

interface TopicConfig {
  name: string;
  partitions: number;
  replicationFactor: number;
  retentionMs: number;
  cleanupPolicy?: string;
  compressionType?: string;
}

interface ResourceProperties {
  Topics: TopicConfig[];
  BootstrapServers: string;
  SecretArn: string;
  TopicsHash: string;
}

const sendResponse = async (
  event: CloudFormationCustomResourceEvent,
  context: Context,
  responseStatus: 'SUCCESS' | 'FAILED',
  responseData: any = {}
): Promise<void> => {
  const responseBody: CloudFormationCustomResourceResponse = {
    Status: responseStatus,
    Reason: responseData.Reason || 'See CloudWatch logs for details',
    PhysicalResourceId:
      responseData.PhysicalResourceId || context.logStreamName,
    StackId: event.StackId,
    RequestId: event.RequestId,
    LogicalResourceId: event.LogicalResourceId,
    Data: responseData.Data || {},
  };

  console.log('Response body:', JSON.stringify(responseBody, null, 2));

  const https = require('https');
  const url = require('url');

  const parsedUrl = url.parse(event.ResponseURL);
  const options = {
    hostname: parsedUrl.hostname,
    port: 443,
    path: parsedUrl.path,
    method: 'PUT',
    headers: {
      'content-type': '',
      'content-length': JSON.stringify(responseBody).length,
    },
  };

  return new Promise((resolve, reject) => {
    const request = https.request(options, (response: any) => {
      console.log('Status code:', response.statusCode);
      resolve();
    });

    request.on('error', (error: Error) => {
      console.log('Error:', error);
      reject(error);
    });

    request.write(JSON.stringify(responseBody));
    request.end();
  });
};

export const handler = async (
  event: CloudFormationCustomResourceEvent,
  context: Context
): Promise<void> => {
  console.log('Event:', JSON.stringify(event, null, 2));

  const { RequestType, ResourceProperties } = event;
  const { Topics, BootstrapServers, SecretArn } =
    ResourceProperties as unknown as ResourceProperties;

  try {
    if (RequestType === 'Create' || RequestType === 'Update') {
      const secretResponse = await secretsManager.send(
        new GetSecretValueCommand({ SecretId: SecretArn })
      );

      if (!secretResponse.SecretString) {
        throw new Error('Secret value is empty');
      }

      const credentials = JSON.parse(secretResponse.SecretString);

      console.log(
        'Creating topics:',
        Topics.map((t) => t.name)
      );
      console.log('Bootstrap servers:', BootstrapServers);
      console.log('Using credentials for user:', credentials.username);

      const kafka = createKafkaClient(
        BootstrapServers,
        credentials.username,
        credentials.password
      );
      const admin = kafka.admin();

      try {
        await admin.connect();
        console.log('Connected to Kafka cluster');

        await createTopics(admin, Topics);

        const topicNames = Topics.map((t) => t.name);
        console.log('Successfully processed all topics:', topicNames);
      } finally {
        await admin.disconnect();
        console.log('Disconnected from Kafka cluster');
      }

      const topicNames = Topics.map((t) => t.name);

      await sendResponse(event, context, 'SUCCESS', {
        PhysicalResourceId: 'kafka-topics-' + Date.now(),
        Data: {
          TopicsCreated: topicNames.join(','),
          TopicCount: topicNames.length,
          BootstrapServers: BootstrapServers,
        },
      });
    } else if (RequestType === 'Delete') {
      console.log('Deleting topics (no-op for safety)');

      await sendResponse(event, context, 'SUCCESS', {
        PhysicalResourceId: (event as any).PhysicalResourceId,
      });
    }
  } catch (error) {
    console.error('Error:', error);

    await sendResponse(event, context, 'FAILED', {
      PhysicalResourceId:
        (event as any).PhysicalResourceId || 'failed-' + Date.now(),
      Reason: error instanceof Error ? error.message : 'Unknown error',
    });
  }
};
