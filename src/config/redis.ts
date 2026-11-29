import { Redis } from 'ioredis';
import dotenv from 'dotenv';

dotenv.config();

const redisConfig: any = process.env.REDIS_URL
  ? process.env.REDIS_URL
  : {
      host: process.env.REDIS_HOST || '127.0.0.1',
      port: Number(process.env.REDIS_PORT) || 6379,
      password: process.env.REDIS_PASSWORD || undefined,
      maxRetriesPerRequest: null, // Required by BullMQ
      tls: process.env.REDIS_TLS === 'true' ? {} : undefined,
    };

export const redisConnection = typeof redisConfig === 'string'
  ? new Redis(redisConfig, { maxRetriesPerRequest: null })
  : new Redis(redisConfig);

redisConnection.on('connect', () => {
  console.log('Redis connected successfully for BullMQ');
});

redisConnection.on('error', (err) => {
  console.error('Redis connection error:', err.message);
});
