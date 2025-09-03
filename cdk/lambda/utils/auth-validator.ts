import { APIGatewayProxyEvent } from 'aws-lambda';
import {
  SecretsManagerClient,
  GetSecretValueCommand,
} from '@aws-sdk/client-secrets-manager';

import { logger } from './logger';

export interface AuthConfig {
  apiKeyHeader: string;
  secretName: string;
}

export interface AuthResult {
  isValid: boolean;
  reason?: string;
  clientId?: string;
}

interface ApiKeyData {
  keys: Record<
    string,
    {
      name: string;
      permissions: string[];
      rateLimit?: {
        requestsPerMinute: number;
        requestsPerHour: number;
      };
      enabled: boolean;
    }
  >;
}

export class AuthValidator {
  private config: AuthConfig;
  private secretsClient: SecretsManagerClient;
  private apiKeysCache: ApiKeyData | null = null;
  private cacheExpiry: number = 0;
  private readonly CACHE_TTL_MS = 5 * 60 * 1000; // 5 minutes

  constructor(config: AuthConfig) {
    this.config = config;
    this.secretsClient = new SecretsManagerClient({
      region: process.env.AWS_REGION || 'us-east-1',
    });
  }

  /**
   * Validates the API key in the request headers.
   * @param event - The API Gateway event object containing the request headers
   * @returns A Promise that resolves to an AuthResult object indicating the validation result
   */
  async validateRequest(event: APIGatewayProxyEvent): Promise<AuthResult> {
    try {
      const apiKey = this.extractApiKey(event);
      if (!apiKey) {
        return {
          isValid: false,
          reason: 'Missing API key in request headers',
        };
      }

      const apiKeysData = await this.getApiKeys();
      if (!apiKeysData) {
        logger.error('Failed to retrieve API keys from Secrets Manager');
        return {
          isValid: false,
          reason: 'Authentication service unavailable',
        };
      }

      const keyData = apiKeysData.keys[apiKey];
      if (!keyData) {
        return {
          isValid: false,
          reason: 'Invalid API key',
        };
      }

      if (!keyData.enabled) {
        return {
          isValid: false,
          reason: 'API key is disabled',
        };
      }

      if (!this.hasRequiredPermissions(keyData.permissions)) {
        return {
          isValid: false,
          reason: 'Insufficient permissions for event ingestion',
        };
      }

      logger.debug('API key validation successful', {
        clientName: keyData.name,
        permissions: keyData.permissions,
      });

      return {
        isValid: true,
        clientId: keyData.name,
      };
    } catch (error) {
      logger.error('Authentication validation error', {
        error: error instanceof Error ? error.message : 'Unknown error',
      });

      return {
        isValid: false,
        reason: 'Authentication validation failed',
      };
    }
  }

  /**
   * Extracts the API key from the request headers.
   * @param event - The API Gateway event object containing the request headers
   * @returns The API key string or null if not found
   */
  private extractApiKey(event: APIGatewayProxyEvent): string | null {
    const headers = event.headers || {};

    const apiKey =
      headers[this.config.apiKeyHeader] ||
      headers[this.config.apiKeyHeader.toLowerCase()];

    if (apiKey) {
      return apiKey.trim();
    }
    const fallbackHeaders = ['x-api-key', 'api-key', 'authorization'];
    for (const headerName of fallbackHeaders) {
      const value = headers[headerName] || headers[headerName.toLowerCase()];
      if (value) {
        if (value.toLowerCase().startsWith('bearer ')) {
          return value.substring(7).trim();
        }
        return value.trim();
      }
    }

    return null;
  }

  /**
   * Gets the API keys from Secrets Manager.
   * @returns A Promise that resolves to the API keys data or null if not found
   */
  private async getApiKeys(): Promise<ApiKeyData | null> {
    if (this.apiKeysCache && Date.now() < this.cacheExpiry) {
      return this.apiKeysCache;
    }

    try {
      const command = new GetSecretValueCommand({
        SecretId: this.config.secretName,
      });

      const response = await this.secretsClient.send(command);

      if (!response.SecretString) {
        logger.error('Secret value is empty', {
          secretName: this.config.secretName,
        });
        return null;
      }

      const secretData = JSON.parse(response.SecretString) as ApiKeyData;

      if (!secretData.keys || typeof secretData.keys !== 'object') {
        logger.error('Invalid API keys secret structure', {
          secretName: this.config.secretName,
        });
        return null;
      }

      this.apiKeysCache = secretData;
      this.cacheExpiry = Date.now() + this.CACHE_TTL_MS;

      logger.debug('API keys loaded from Secrets Manager', {
        keyCount: Object.keys(secretData.keys).length,
        secretName: this.config.secretName,
      });

      return secretData;
    } catch (error) {
      logger.error('Failed to retrieve API keys from Secrets Manager', {
        secretName: this.config.secretName,
        error: error instanceof Error ? error.message : 'Unknown error',
      });

      if (this.apiKeysCache) {
        logger.warn(
          'Using expired API keys cache due to Secrets Manager error'
        );
        return this.apiKeysCache;
      }

      return null;
    }
  }

  /**
   * Checks if the API key has the required permissions for event ingestion.
   * @param permissions - The permissions array for the API key
   * @returns True if the API key has the required permissions, false otherwise
   */
  private hasRequiredPermissions(permissions: string[]): boolean {
    const requiredPermissions = ['events:ingest', 'events:*', '*'];

    return requiredPermissions.some((required) =>
      permissions.includes(required)
    );
  }

  /**
   * Clears the API keys cache
   */
  public clearCache(): void {
    this.apiKeysCache = null;
    this.cacheExpiry = 0;
  }

  /**
   * Gets cache statistics
   */
  public getCacheStats(): {
    isCached: boolean;
    expiresAt: number;
    keyCount: number;
  } {
    return {
      isCached: this.apiKeysCache !== null,
      expiresAt: this.cacheExpiry,
      keyCount: this.apiKeysCache
        ? Object.keys(this.apiKeysCache.keys).length
        : 0,
    };
  }
}
