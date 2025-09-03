import {
  Kafka,
  KafkaConfig as KafkaJSConfig,
  Producer,
  Consumer,
} from 'kafkajs';

import { KafkaConfig } from '../types';
import { logger } from './logger';

export class KafkaClient {
  private kafka: Kafka;
  private producer?: Producer;
  private consumer?: Consumer;

  constructor(private config: KafkaConfig) {
    const kafkaConfig: KafkaJSConfig = {
      clientId: config.clientId,
      brokers: config.brokers,
      connectionTimeout: config.connectionTimeout,
      requestTimeout: config.requestTimeout,
      retry: config.retry,
    };

    if (config.sasl) {
      kafkaConfig.sasl = {
        mechanism: config.sasl.mechanism as any,
        username: config.sasl.username,
        password: config.sasl.password,
      };
    }

    if (config.ssl) {
      kafkaConfig.ssl = true;
    }

    this.kafka = new Kafka(kafkaConfig);
  }

  /*
   * Get a producer instance.
   * If the producer is not initialized, create a new one and connect to Kafka.
   * If the producer is already initialized, return the existing instance.
   */
  async getProducer(): Promise<Producer> {
    if (!this.producer) {
      this.producer = this.kafka.producer({
        maxInFlightRequests: 1,
        idempotent: true,
        transactionTimeout: 30000,
      });

      await this.producer.connect();
      logger.info('Kafka producer connected');
    }

    return this.producer;
  }

  /*
   * Get a consumer instance.
   * If the consumer is not initialized, create a new one and connect to Kafka.
   * If the consumer is already initialized, return the existing instance.
   * @param groupId - The consumer group ID. If not provided, the default group ID from the config will be used.
   */
  async getConsumer(groupId?: string): Promise<Consumer> {
    if (!this.consumer) {
      this.consumer = this.kafka.consumer({
        groupId: groupId || this.config.groupId,
        sessionTimeout: 30000,
        heartbeatInterval: 3000,
      });

      await this.consumer.connect();
      logger.info('Kafka consumer connected', {
        groupId: groupId || this.config.groupId,
      });
    }

    return this.consumer;
  }

  /*
   * Disconnect the producer and consumer instances from Kafka.
   * If the producer or consumer is not initialized, do nothing.
   */
  async disconnect(): Promise<void> {
    const promises: Promise<void>[] = [];

    if (this.producer) {
      promises.push(this.producer.disconnect());
    }

    if (this.consumer) {
      promises.push(this.consumer.disconnect());
    }

    await Promise.all(promises);
    logger.info('Kafka client disconnected');
  }
}

/*
 * Get the partition key for a given advertiser ID.
 * The partition key is used to determine which partition the message will be sent to.
 * @param advertiserId - The advertiser ID.
 * @returns The partition key.
 */
export function getPartitionKey(advertiserId: string): string {
  return advertiserId;
}
