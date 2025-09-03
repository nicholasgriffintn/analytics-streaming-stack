import type {
  APIGatewayProxyEvent,
  APIGatewayProxyResult,
  ALBEvent,
  ALBResult,
  Context,
} from 'aws-lambda';

import {
  validateEvent,
  type ValidationResult,
} from './validation/schema-validator';
import type { AdEvent } from './types';
import { logger } from './utils/logger';
import {
  createResponse,
  parseRequestBody,
  extractClientInfo,
} from './utils/lambda-utils';
import { AuthValidator } from './utils/auth-validator';
import { KafkaEventProducer } from './kafka/kafka-producer';

interface IngestionMetrics {
  eventsReceived: number;
  eventsValidated: number;
  eventsRejected: number;
  processingTimeMs: number;
}

export class EventIngestionHandler {
  private authValidator: AuthValidator;
  private kafkaProducer: KafkaEventProducer;

  constructor(kafkaProducer?: KafkaEventProducer) {
    this.authValidator = new AuthValidator({
      apiKeyHeader: process.env.API_KEY_HEADER || 'x-api-key',
      secretName: process.env.API_KEY_SECRET_NAME || 'analytics/api-keys',
    });

    this.kafkaProducer = kafkaProducer || new KafkaEventProducer();
  }

  /**
   * Initialize the handler and its dependencies
   * @returns {Promise<void>}
   */
  async initialize(): Promise<void> {
    await this.kafkaProducer.initialize();
    logger.info('Event ingestion handler initialized');
  }

  /**
   * Handle the event ingestion request
   * @param event
   * @param context
   * @returns {Promise<APIGatewayProxyResult>}
   */
  async handleEvent(
    event: APIGatewayProxyEvent,
    context: Context
  ): Promise<APIGatewayProxyResult> {
    const startTime = Date.now();
    const requestId = context.awsRequestId;
    const clientInfo = extractClientInfo(event);

    logger.info('Processing event ingestion request', {
      requestId,
      clientIp: clientInfo.ip,
      userAgent: clientInfo.userAgent,
      path: event.path,
    });

    try {
      const authResult = await this.authValidator.validateRequest(event);
      if (!authResult.isValid) {
        logger.warn('Authentication failed', {
          requestId,
          clientIp: clientInfo.ip,
          reason: authResult.reason,
        });

        return createResponse(401, {
          error: 'Authentication failed',
          message: authResult.reason || 'Invalid or missing API key',
        });
      }

      const parseResult = parseRequestBody(event);
      if (!parseResult.success) {
        logger.warn('Invalid request body', {
          requestId,
          error: parseResult.error,
        });

        return createResponse(400, {
          error: 'Invalid request body',
          message: parseResult.error,
        });
      }

      if (!parseResult.data) {
        logger.warn('Empty request body', { requestId });

        return createResponse(400, {
          error: 'Empty request body',
        });
      }

      const { events: adEvents } = parseResult.data;
      const metrics: IngestionMetrics = {
        eventsReceived: adEvents.length,
        eventsValidated: 0,
        eventsRejected: 0,
        processingTimeMs: 0,
      };

      const validationResults: Array<{
        event: AdEvent;
        validation: ValidationResult;
        index: number;
      }> = [];

      for (let i = 0; i < adEvents.length; i++) {
        const adEvent = adEvents[i];
        const validation = validateEvent(adEvent);

        validationResults.push({
          event: adEvent,
          validation,
          index: i,
        });

        if (validation.isValid) {
          metrics.eventsValidated++;
        } else {
          metrics.eventsRejected++;
          logger.warn('Event validation failed', {
            requestId,
            eventIndex: i,
            eventId: (adEvent as any)?.event_id,
            eventType: (adEvent as any)?.event_type,
            errors: validation.errors,
          });
        }
      }

      if (metrics.eventsRejected > 0) {
        const validationErrors = validationResults
          .filter((result) => !result.validation.isValid)
          .map((result) => ({
            index: result.index,
            eventId: (result.event as any)?.event_id,
            errors: result.validation.errors,
          }));

        return createResponse(400, {
          error: 'Event validation failed',
          message: `${metrics.eventsRejected} out of ${metrics.eventsReceived} events failed validation`,
          validationErrors,
          metrics,
        });
      }

      const validEvents = validationResults
        .filter((result) => result.validation.isValid)
        .map((result) => result.event);

      const enrichedEvents = validEvents.map((event) => ({
        ...event,
        ingestion_metadata: {
          request_id: requestId,
          ingestion_timestamp: new Date().toISOString(),
          client_ip: clientInfo.ip,
          user_agent: clientInfo.userAgent,
        },
      }));

      let publishResult;
      if (enrichedEvents.length === 1) {
        publishResult = await this.kafkaProducer.publishEvent(
          enrichedEvents[0]
        );

        if (!publishResult.success) {
          logger.error('Failed to publish event to Kafka', {
            requestId,
            eventId: enrichedEvents[0].event_id,
            error: publishResult.error,
          });

          return createResponse(500, {
            error: 'Event processing failed',
            message: 'Failed to publish event to processing pipeline',
            requestId,
          });
        }
      } else {
        const batchResult = await this.kafkaProducer.publishEventBatch(
          enrichedEvents
        );

        if (batchResult.failed.length > 0) {
          logger.error('Some events failed to publish to Kafka', {
            requestId,
            totalEvents: batchResult.totalProcessed,
            successful: batchResult.successful.length,
            failed: batchResult.failed.length,
          });

          if (batchResult.failed.length > batchResult.successful.length) {
            return createResponse(500, {
              error: 'Batch processing failed',
              message: `${batchResult.failed.length} out of ${batchResult.totalProcessed} events failed to publish`,
              requestId,
              publishResults: {
                successful: batchResult.successful.length,
                failed: batchResult.failed.length,
              },
            });
          }
        }

        publishResult = {
          success: batchResult.successful.length > 0,
          batchResults: batchResult,
        };
      }

      metrics.processingTimeMs = Date.now() - startTime;

      logger.info('Events processed and published successfully', {
        requestId,
        eventsProcessed: metrics.eventsValidated,
        processingTimeMs: metrics.processingTimeMs,
        publishedSuccessfully:
          enrichedEvents.length === 1
            ? publishResult.success
              ? 1
              : 0
            : 'batchResults' in publishResult
            ? publishResult.batchResults.successful.length
            : 0,
      });

      const responseBody: any = {
        message: 'Events accepted and published for processing',
        requestId,
        eventsAccepted: metrics.eventsValidated,
        processingTimeMs: metrics.processingTimeMs,
      };

      if (
        enrichedEvents.length > 1 &&
        'batchResults' in publishResult &&
        publishResult.batchResults
      ) {
        responseBody.publishResults = {
          successful: publishResult.batchResults.successful.length,
          failed: publishResult.batchResults.failed.length,
        };
      }

      return createResponse(202, responseBody, {
        'X-Request-ID': requestId,
        'X-Events-Processed': metrics.eventsValidated.toString(),
      });
    } catch (error) {
      const processingTimeMs = Date.now() - startTime;

      logger.error('Unexpected error processing request', {
        requestId,
        error: error instanceof Error ? error.message : 'Unknown error',
        stack: error instanceof Error ? error.stack : undefined,
        processingTimeMs,
      });

      return createResponse(500, {
        error: 'Internal server error',
        message: 'An unexpected error occurred while processing your request',
        requestId,
      });
    }
  }

  /**
   * Gracefully shutdown the handler and its dependencies
   * @returns {Promise<void>}
   */
  async shutdown(): Promise<void> {
    await this.kafkaProducer.disconnect();
    logger.info('Event ingestion handler shutdown complete');
  }
}

let handler: EventIngestionHandler | null = null;

/*
 *
 * Lambda handler function
 * @param event
 * @param context
 * @returns {Promise<APIGatewayProxyResult>}
 */
export const lambdaHandler = async (
  event: APIGatewayProxyEvent,
  context: Context
): Promise<APIGatewayProxyResult> => {
  if (!handler) {
    handler = new EventIngestionHandler();
    await handler.initialize();
  }

  return handler.handleEvent(event, context);
};

/*
 * ALB Lambda handler function
 * @param event
 * @param context
 * @returns {Promise<ALBResult>}
 */
export const albLambdaHandler = async (
  event: ALBEvent,
  context: Context
): Promise<ALBResult> => {
  if (!handler) {
    handler = new EventIngestionHandler();
    await handler.initialize();
  }

  const apiGatewayEvent: APIGatewayProxyEvent = {
    resource: event.path || '/',
    path: event.path || '/',
    httpMethod: event.httpMethod,
    headers: event.headers || {},
    multiValueHeaders: event.multiValueHeaders || {},
    queryStringParameters: event.queryStringParameters || null,
    multiValueQueryStringParameters:
      event.multiValueQueryStringParameters || null,
    pathParameters: null,
    stageVariables: null,
    requestContext: {
      resourceId: '',
      resourcePath: event.path || '/',
      httpMethod: event.httpMethod,
      requestId: context.awsRequestId,
      protocol: 'HTTP/1.1',
      accountId: context.invokedFunctionArn.split(':')[4],
      apiId: '',
      stage: 'prod',
      requestTime: new Date().toISOString(),
      requestTimeEpoch: Date.now(),
      path: event.path || '/',
      authorizer: {},
      identity: {
        cognitoIdentityPoolId: null,
        accountId: null,
        cognitoIdentityId: null,
        caller: null,
        sourceIp:
          event.headers?.['x-forwarded-for']?.split(',')[0] || '127.0.0.1',
        principalOrgId: null,
        accessKey: null,
        cognitoAuthenticationType: null,
        cognitoAuthenticationProvider: null,
        userArn: null,
        userAgent: event.headers?.['user-agent'] || '',
        user: null,
        apiKey: null,
        apiKeyId: null,
        clientCert: null,
      },
      domainName: event.headers?.host || '',
      domainPrefix: '',
    },
    body: event.body,
    isBase64Encoded: event.isBase64Encoded || false,
  };

  const result = await handler.handleEvent(apiGatewayEvent, context);

  const albResult: ALBResult = {
    statusCode: result.statusCode,
    statusDescription: `${result.statusCode} ${getStatusText(
      result.statusCode
    )}`,
    headers: result.headers || {},
    multiValueHeaders: {},
    body: result.body || '',
    isBase64Encoded: result.isBase64Encoded || false,
  };

  return albResult;
};

function getStatusText(statusCode: number): string {
  const statusTexts: { [key: number]: string } = {
    200: 'OK',
    202: 'Accepted',
    400: 'Bad Request',
    401: 'Unauthorized',
    403: 'Forbidden',
    404: 'Not Found',
    429: 'Too Many Requests',
    500: 'Internal Server Error',
    502: 'Bad Gateway',
    503: 'Service Unavailable',
  };
  return statusTexts[statusCode] || 'Unknown';
}
