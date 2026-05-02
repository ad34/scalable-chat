import Redis from 'ioredis';
import { StreamEntry } from './types';

const redis = new Redis({
  host: process.env.REDIS_HOST ?? 'localhost',
  port: parseInt(process.env.REDIS_PORT ?? '6379'),
  lazyConnect: true,
});

redis.on('error', (err) => console.error('[StreamProducer] Redis error:', err));

export const STREAM_KEY = 'chat:stream';

class StreamProducer {
  async publish(msg: StreamEntry): Promise<void> {
    await redis.xadd(
      STREAM_KEY,
      'MAXLEN', '~', '10000', // trim to ~10k entries, approximate (faster)
      '*',                      // auto-generate stream ID
      'fromNode', msg.fromNode,
      'topic',    msg.topic,
      'payload',  msg.payload,
      'senderId', msg.senderId,
    );
  }
}

export const streamProducer = new StreamProducer();
