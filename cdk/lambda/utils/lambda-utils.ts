import { APIGatewayProxyEvent, APIGatewayProxyResult } from 'aws-lambda';

import { AdEvent } from '../types';

export interface ClientInfo {
  ip: string;
  userAgent: string;
}

export interface ParseResult {
  success: boolean;
  data?: {
    events: AdEvent[];
    isBatch: boolean;
  };
  error?: string;
}

/**
 * Creates a standardized API Gateway response
 * @param statusCode HTTP status code
 * @param body Response body
 * @param headers Optional headers
 * @returns API Gateway response
 */
export function createResponse(
  statusCode: number,
  body: any,
  headers: Record<string, string> = {}
): APIGatewayProxyResult {
  const defaultHeaders = {
    'Content-Type': 'application/json',
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Headers':
      'Content-Type,X-Amz-Date,Authorization,X-Api-Key,X-Amz-Security-Token',
    'Access-Control-Allow-Methods': 'POST,OPTIONS',
    ...headers,
  };

  return {
    statusCode,
    headers: defaultHeaders,
    body: JSON.stringify(body),
  };
}

/**
 * Extracts client information from the API Gateway event
 * @param event API Gateway event
 * @returns Client information
 */
export function extractClientInfo(event: APIGatewayProxyEvent): ClientInfo {
  const ip =
    event.requestContext?.identity?.sourceIp ||
    event.headers?.['X-Forwarded-For']?.split(',')[0]?.trim() ||
    event.headers?.['x-forwarded-for']?.split(',')[0]?.trim() ||
    'unknown';

  const userAgent =
    event.headers?.['User-Agent'] || event.headers?.['user-agent'] || 'unknown';

  return { ip, userAgent };
}

/**
 * Parses and validates the request body
 * @param event API Gateway event
 * @returns Parsed request body
 */
export function parseRequestBody(event: APIGatewayProxyEvent): ParseResult {
  if (!event.body) {
    return {
      success: false,
      error: 'Request body is required',
    };
  }

  let parsedBody: any;
  try {
    parsedBody = JSON.parse(event.body);
  } catch (error) {
    return {
      success: false,
      error: 'Invalid JSON in request body',
    };
  }

  let events: AdEvent[];
  let isBatch: boolean;

  if (parsedBody && typeof parsedBody === 'object' && parsedBody.events) {
    if (!Array.isArray(parsedBody.events)) {
      return {
        success: false,
        error: 'Events property must be an array',
      };
    }

    events = parsedBody.events;
    isBatch = events.length > 1;

    if (events.length === 0) {
      return {
        success: false,
        error: 'Events array cannot be empty',
      };
    }

    if (events.length > 100) {
      return {
        success: false,
        error: 'Batch size cannot exceed 100 events',
      };
    }
  } else if (Array.isArray(parsedBody)) {
    events = parsedBody;
    isBatch = true;

    if (events.length === 0) {
      return {
        success: false,
        error: 'Event array cannot be empty',
      };
    }

    if (events.length > 100) {
      return {
        success: false,
        error: 'Batch size cannot exceed 100 events',
      };
    }
  } else if (parsedBody && typeof parsedBody === 'object') {
    events = [parsedBody];
    isBatch = false;
  } else {
    return {
      success: false,
      error:
        'Request body must contain an events array or be a single event object',
    };
  }

  return {
    success: true,
    data: {
      events,
      isBatch,
    },
  };
}

/**
 * Validates required headers are present
 * @param event API Gateway event
 * @param requiredHeaders Array of required headers
 * @returns Validation result
 */
export function validateRequiredHeaders(
  event: APIGatewayProxyEvent,
  requiredHeaders: string[]
): { isValid: boolean; missingHeaders: string[] } {
  const headers = event.headers || {};
  const missingHeaders: string[] = [];

  for (const header of requiredHeaders) {
    const headerValue = headers[header] || headers[header.toLowerCase()];
    if (!headerValue) {
      missingHeaders.push(header);
    }
  }

  return {
    isValid: missingHeaders.length === 0,
    missingHeaders,
  };
}

/**
 * Extracts correlation ID from headers or generates one
 * @param event API Gateway event
 * @returns Correlation ID
 */
export function getCorrelationId(event: APIGatewayProxyEvent): string {
  return (
    event.headers?.['X-Correlation-ID'] ||
    event.headers?.['x-correlation-id'] ||
    `req-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`
  );
}

/**
 * Checks if the request is a preflight OPTIONS request
 * @param event API Gateway event
 * @returns True if the request is a preflight OPTIONS request
 */
export function isPreflightRequest(event: APIGatewayProxyEvent): boolean {
  return event.httpMethod === 'OPTIONS';
}

/**
 * Creates a CORS preflight response
 * @returns API Gateway response
 */
export function createPreflightResponse(): APIGatewayProxyResult {
  return createResponse(
    200,
    {},
    {
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Headers':
        'Content-Type,X-Amz-Date,Authorization,X-Api-Key,X-Amz-Security-Token,X-Correlation-ID',
      'Access-Control-Allow-Methods': 'POST,OPTIONS',
      'Access-Control-Max-Age': '86400',
    }
  );
}
