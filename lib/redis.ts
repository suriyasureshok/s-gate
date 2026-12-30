import { Redis } from "@upstash/redis";

/**
 * Upstash Redis REST client.
 * Reads REDIS_REST_URL/TOKEN from environment.
 */
export const redis = new Redis({
  url: process.env.REDIS_REST_URL ?? "",
  token: process.env.REDIS_REST_TOKEN ?? "",
});
