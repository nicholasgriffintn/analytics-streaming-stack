import type { Producer, ProducerRecord, RecordMetadata } from 'kafkajs';

import { type AdEvent, EventType, KAFKA_TOPICS } from '../types';
import { KafkaClient } from '../utils/kafka-utils';
import { getConfig } from '../config';
import { logger } from '../utils/logger';

export interface PublishResult {
  success: boolean;
  messageId?: string;
  partition?: number;
  offset?: string;
  error?: string;
}

export interface PublishBatchResult {
  successful: PublishResult[];
  failed: PublishResult[];
  totalProcessed: number;
}

export interface DeadLetterQueueEvent {
  originalEvent: AdEvent;
  error: string;
  timestamp: string;
  retryCount: number;
  originalTopic: string;
}

export class KafkaEventProducer {
  private producer: Producer | null = null;
  private kafkaClient: KafkaClient;
  private config = getConfig();
  private readonly maxRetries = 3;
  private readonly retryDelayMs = 1000;

  constructor(kafkaClient?: KafkaClient) {
    this.kafkaClient = kafkaClient || new KafkaClient(this.config.kafka);
  }

  async initialize(): Promise<void> {
    try {
      this.producer = await this.kafkaClient.getProducer();

      await this.producer.connect();

      logger.info('Kafka producer initialized successfully', {
        clientId: this.config.kafka.clientId,
        brokers: this.config.kafka.brokers,
      });
    } catch (error) {
      logger.error('Failed to initialize Kafka producer', {
        error: error instanceof Error ? error.message : 'Unknown error',
        stack: error instanceof Error ? error.stack : undefined,
      });
      throw error;
    }
  }

  /**
   * Publish a single event to the appropriate Kafka topic
   *
   * @param event - The event to publish
   * @returns A Promise that resolves with the publish result
   */
  async publishEvent(event: AdEvent): Promise<PublishResult> {
    if (!this.producer) {
      throw new Error('Producer not initialized. Call initialize() first.');
    }

    const topic = this.getTopicForEventType(event.event_type);
    const partitionKey = this.getPartitionKey(event);

    try {
      const message = {
        key: partitionKey,
        value: JSON.stringify(event),
        timestamp: new Date(event.timestamp).getTime().toString(),
        headers: {
          'event-type': event.event_type,
          'campaign-id': event.campaign_id,
          'user-id': event.user_id,
        },
      };

      const result = await this.sendWithRetry(topic, message);

      logger.debug('Event published successfully', {
        eventId: event.event_id,
        eventType: event.event_type,
        topic,
        partition: result.partition,
        offset: result.offset,
      });

      return {
        success: true,
        messageId: event.event_id,
        partition: result.partition,
        offset: result.offset,
      };
    } catch (error) {
      const errorMessage =
        error instanceof Error ? error.message : 'Unknown error';

      logger.error('Failed to publish event', {
        eventId: event.event_id,
        eventType: event.event_type,
        topic,
        error: errorMessage,
      });

      await this.sendToDeadLetterQueue(event, errorMessage, topic);

      return {
        success: false,
        messageId: event.event_id,
        error: errorMessage,
      };
    }
  }

  /**
   * Publish multiple events in a batch for better throughput
   * @param events - The events to publish
   * @returns A Promise that resolves with the publish result
   */
  async publishEventBatch(events: AdEvent[]): Promise<PublishBatchResult> {
    if (!this.producer) {
      throw new Error('Producer not initialized. Call initialize() first.');
    }

    if (events.length === 0) {
      return { successful: [], failed: [], totalProcessed: 0 };
    }

    const eventsByTopic = this.groupEventsByTopic(events);
    const results: PublishBatchResult = {
      successful: [],
      failed: [],
      totalProcessed: events.length,
    };

    for (const [topic, topicEvents] of eventsByTopic.entries()) {
      try {
        const messages = topicEvents.map((event) => ({
          key: this.getPartitionKey(event),
          value: JSON.stringify(event),
          timestamp: new Date(event.timestamp).getTime().toString(),
          headers: {
            'event-type': event.event_type,
            'campaign-id': event.campaign_id,
            'user-id': event.user_id,
          },
        }));

        const batchResult = await this.sendBatchWithRetry(topic, messages);

        batchResult.forEach((result, index) => {
          const event = topicEvents[index];
          if (result.success) {
            results.successful.push({
              success: true,
              messageId: event.event_id,
              partition: result.partition,
              offset: result.offset,
            });
          } else {
            results.failed.push({
              success: false,
              messageId: event.event_id,
              error: result.error,
            });
          }
        });
      } catch (error) {
        const errorMessage =
          error instanceof Error ? error.message : 'Unknown error';

        for (const event of topicEvents) {
          results.failed.push({
            success: false,
            messageId: event.event_id,
            error: errorMessage,
          });

          await this.sendToDeadLetterQueue(event, errorMessage, topic);
        }
      }
    }

    logger.info('Batch publish completed', {
      totalEvents: events.length,
      successful: results.successful.length,
      failed: results.failed.length,
    });

    return results;
  }

  /**
   * Send message with retry logic
   * @param topic - The Kafka topic to send the message to
   * @param message - The message to send
   * @returns A Promise that resolves with the record metadata
   */
  private async sendWithRetry(
    topic: string,
    message: any
  ): Promise<RecordMetadata> {
    let lastError: Error | null = null;

    for (let attempt = 1; attempt <= this.maxRetries; attempt++) {
      try {
        const producerRecord: ProducerRecord = {
          topic,
          messages: [message],
        };

        const results = await this.producer!.send(producerRecord);
        return results[0];
      } catch (error) {
        lastError = error instanceof Error ? error : new Error('Unknown error');

        if (attempt < this.maxRetries) {
          const delay = this.retryDelayMs * Math.pow(2, attempt - 1);
          logger.warn(
            `Retry attempt ${attempt} failed, retrying in ${delay}ms`,
            {
              topic,
              error: lastError.message,
              attempt,
            }
          );

          await this.sleep(delay);
        }
      }
    }

    throw lastError || new Error('Max retries exceeded');
  }

  /**
   * Send batch with retry logic
   * @param topic - The Kafka topic to send the batch to
   * @param messages - The messages to send
   * @returns A Promise that resolves with the batch result
   */
  private async sendBatchWithRetry(
    topic: string,
    messages: any[]
  ): Promise<
    Array<{
      success: boolean;
      partition?: number;
      offset?: string;
      error?: string;
    }>
  > {
    let lastError: Error | null = null;

    for (let attempt = 1; attempt <= this.maxRetries; attempt++) {
      try {
        const producerRecord: ProducerRecord = {
          topic,
          messages,
        };

        const results = await this.producer!.send(producerRecord);

        return results.map((result) => ({
          success: true,
          partition: result.partition,
          offset: result.offset,
        }));
      } catch (error) {
        lastError = error instanceof Error ? error : new Error('Unknown error');

        if (attempt < this.maxRetries) {
          const delay = this.retryDelayMs * Math.pow(2, attempt - 1);
          logger.warn(
            `Batch retry attempt ${attempt} failed, retrying in ${delay}ms`,
            {
              topic,
              batchSize: messages.length,
              error: lastError.message,
              attempt,
            }
          );

          await this.sleep(delay);
        }
      }
    }
    return messages.map(() => ({
      success: false,
      error: lastError?.message || 'Max retries exceeded',
    }));
  }

  /**
   * Send failed event to dead letter queue
   * @param event - The event that failed to publish
   * @param error - The error message
   * @param originalTopic - The original topic the event was published to
   * @returns A Promise that resolves when the event is sent to the dead letter queue
   */
  private async sendToDeadLetterQueue(
    event: AdEvent,
    error: string,
    originalTopic: string
  ): Promise<void> {
    try {
      const dlqEvent: DeadLetterQueueEvent = {
        originalEvent: event,
        error,
        timestamp: new Date().toISOString(),
        retryCount: this.maxRetries,
        originalTopic,
      };

      const dlqTopic = `${originalTopic}-dlq`;
      const message = {
        key: event.event_id,
        value: JSON.stringify(dlqEvent),
        timestamp: Date.now().toString(),
        headers: {
          'original-topic': originalTopic,
          'error-type': 'publish-failure',
          'event-id': event.event_id,
        },
      };

      await this.producer!.send({
        topic: dlqTopic,
        messages: [message],
      });

      logger.info('Event sent to dead letter queue', {
        eventId: event.event_id,
        originalTopic,
        dlqTopic,
        error,
      });
    } catch (dlqError) {
      logger.error('Failed to send event to dead letter queue', {
        eventId: event.event_id,
        originalTopic,
        error: error,
        dlqError:
          dlqError instanceof Error ? dlqError.message : 'Unknown error',
      });
    }
  }

  /**
   * Get the appropriate Kafka topic for an event type
   * @param eventType - The event type
   * @returns The Kafka topic for the event type
   */
  private getTopicForEventType(eventType: EventType): string {
    switch (eventType) {
      case EventType.AD_REQUEST:
        return KAFKA_TOPICS.AD_REQUESTS.name;
      case EventType.IMPRESSION:
        return KAFKA_TOPICS.AD_IMPRESSIONS.name;
      case EventType.CLICK:
        return KAFKA_TOPICS.AD_CLICKS.name;
      case EventType.CONVERSION:
        return KAFKA_TOPICS.CONVERSIONS.name;
      default:
        throw new Error(`Unknown event type: ${eventType}`);
    }
  }

  /**
   * Get partition key for event (using campaign_id for load distribution)
   * @param event - The event to get the partition key for
   * @returns The partition key for the event
   */
  private getPartitionKey(event: AdEvent): string {
    return event.campaign_id;
  }

  /**
   * Group events by their target topics for batch processing
   * @param events - The events to group
   * @returns A map of topic to events
   */
  private groupEventsByTopic(events: AdEvent[]): Map<string, AdEvent[]> {
    const grouped = new Map<string, AdEvent[]>();

    for (const event of events) {
      const topic = this.getTopicForEventType(event.event_type);

      if (!grouped.has(topic)) {
        grouped.set(topic, []);
      }

      grouped.get(topic)!.push(event);
    }

    return grouped;
  }

  /**
   * Sleep utility for retry delays
   * @param ms - The number of milliseconds to sleep
   * @returns A Promise that resolves after the specified time
   */
  private sleep(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }

  /**
   * Gracefully disconnect the producer
   * @returns A Promise that resolves when the producer is disconnected
   */
  async disconnect(): Promise<void> {
    if (this.producer) {
      await this.producer.disconnect();
      this.producer = null;
      logger.info('Kafka producer disconnected');
    }
  }

  /**
   * Get producer metrics for monitoring
   */
  getMetrics() {
    return {
      connected: this.producer !== null,
      clientId: this.config.kafka.clientId,
    };
  }
}
