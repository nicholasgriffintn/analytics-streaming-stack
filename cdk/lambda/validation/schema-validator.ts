import { z } from 'zod';

import { EventType, DeviceType } from '../types';

export interface ValidationError {
  field: string;
  message: string;
  value?: any;
}

export interface ValidationResult {
  isValid: boolean;
  errors: ValidationError[];
}

const deviceTypeSchema = z.nativeEnum(DeviceType);

const eventTypeSchema = z.nativeEnum(EventType);

const deviceInfoSchema = z.object({
  type: deviceTypeSchema,
  os: z.string().min(1, 'OS cannot be empty'),
  browser: z.string().min(1, 'Browser cannot be empty'),
});

const geoLocationSchema = z.object({
  country: z
    .string()
    .regex(/^[A-Z]{2}$/, 'Must be a valid ISO 3166 country code (2 letters)'),
  region: z.string().min(1, 'Region cannot be empty'),
  city: z.string().min(1, 'City cannot be empty'),
  lat: z
    .number()
    .min(-90, 'Latitude must be >= -90')
    .max(90, 'Latitude must be <= 90'),
  lon: z
    .number()
    .min(-180, 'Longitude must be >= -180')
    .max(180, 'Longitude must be <= 180'),
});

const customAttributesSchema = z
  .record(z.string(), z.union([z.string(), z.number(), z.boolean(), z.null()]))
  .optional()
  .default({});

const baseEventSchema = z.object({
  event_id: z.string().uuid('Must be a valid UUID'),
  event_type: eventTypeSchema,
  timestamp: z.string().datetime('Must be a valid ISO 8601 timestamp'),
  user_id: z.string().min(1, 'User ID cannot be empty'),
  session_id: z.string().min(1, 'Session ID cannot be empty'),
  campaign_id: z.string().min(1, 'Campaign ID cannot be empty'),
  creative_id: z.string().min(1, 'Creative ID cannot be empty'),
  placement_id: z.string().min(1, 'Placement ID cannot be empty'),
  device_info: deviceInfoSchema,
  geo: geoLocationSchema,
  user_agent: z.string().min(1, 'User agent cannot be empty'),
  referrer: z.string().min(1, 'Referrer cannot be empty'),
  custom_attributes: customAttributesSchema,
});

export const adRequestEventSchema = baseEventSchema.extend({
  event_type: z.literal(EventType.AD_REQUEST),
  requested_formats: z
    .array(z.string().min(1, 'Format cannot be empty'))
    .min(1, 'Must contain at least one format'),
  floor_price_usd: z
    .number()
    .min(0, 'Floor price must be positive')
    .finite('Floor price must be finite'),
  auction_id: z.string().min(1, 'Auction ID cannot be empty'),
});

export const impressionEventSchema = baseEventSchema.extend({
  event_type: z.literal(EventType.IMPRESSION),
  bid_price_usd: z
    .number()
    .min(0, 'Bid price must be positive')
    .finite('Bid price must be finite'),
  auction_id: z.string().min(1, 'Auction ID cannot be empty'),
  ad_size: z
    .string()
    .regex(/^\d+x\d+$/, 'Must be in format "WIDTHxHEIGHT" (e.g., "300x250")'),
  viewability_score: z
    .number()
    .min(0, 'Viewability score must be >= 0')
    .max(1, 'Viewability score must be <= 1')
    .optional()
    .nullable(),
});

const clickCoordinatesSchema = z.object({
  x: z
    .number()
    .int('X coordinate must be an integer')
    .min(0, 'X coordinate must be non-negative'),
  y: z
    .number()
    .int('Y coordinate must be an integer')
    .min(0, 'Y coordinate must be non-negative'),
});

export const clickEventSchema = baseEventSchema.extend({
  event_type: z.literal(EventType.CLICK),
  bid_price_usd: z
    .number()
    .min(0, 'Bid price must be positive')
    .finite('Bid price must be finite'),
  click_coordinates: clickCoordinatesSchema.optional().nullable(),
  landing_page_url: z.string().url('Must be a valid URL'),
});

export const conversionEventSchema = baseEventSchema.extend({
  event_type: z.literal(EventType.CONVERSION),
  conversion_type: z.string().min(1, 'Conversion type cannot be empty'),
  conversion_value_usd: z
    .number()
    .min(0, 'Conversion value must be positive')
    .finite('Conversion value must be finite'),
  order_id: z.string().min(1, 'Order ID cannot be empty').optional().nullable(),
  product_ids: z
    .array(z.string().min(1, 'Product ID cannot be empty'))
    .optional()
    .nullable(),
});

export const eventSchema = z.discriminatedUnion('event_type', [
  adRequestEventSchema,
  impressionEventSchema,
  clickEventSchema,
  conversionEventSchema,
]);

/*
 *
 * Formats Zod errors into a more readable format.
 *
 * @param zodError - The Zod error object to format.
 * @returns An array of formatted validation errors.
 */
function formatZodErrors(zodError: z.ZodError): ValidationError[] {
  return zodError.issues.map((error: any) => ({
    field: error.path.join('.'),
    message: error.message,
    value: error.code === 'invalid_type' ? error.received : undefined,
  }));
}

/*
 * Validates an event against the schema.
 * @param event - The event to validate.
 * @returns A ValidationResult object containing the validation result.
 */
export function validateEvent(event: unknown): ValidationResult {
  const result = eventSchema.safeParse(event);

  if (result.success) {
    return {
      isValid: true,
      errors: [],
    };
  }

  return {
    isValid: false,
    errors: formatZodErrors(result.error),
  };
}

export {
  baseEventSchema,
  deviceInfoSchema,
  geoLocationSchema,
  customAttributesSchema,
};
