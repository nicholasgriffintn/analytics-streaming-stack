import { EnvironmentConfig } from '../types/config';
import { developmentConfig } from './development';
import { stagingConfig } from './staging';
import { productionConfig } from './production';

/*
 *
 * Returns the configuration object based on the current environment.
 * If the environment is not recognized, it falls back to the development configuration.
 *
 * @returns {EnvironmentConfig} The configuration object for the current environment.
 */
export function getConfig(): EnvironmentConfig {
  const env = process.env.NODE_ENV || 'development';

  switch (env) {
    case 'development':
      return developmentConfig;
    case 'staging':
      return stagingConfig;
    case 'production':
      return productionConfig;
    default:
      console.warn(
        `Unknown environment: ${env}, falling back to development config`
      );
      return developmentConfig;
  }
}

export * from './base';
export { developmentConfig, stagingConfig, productionConfig };
