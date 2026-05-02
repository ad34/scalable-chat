import Redis from 'ioredis';
import { clientManager } from './clientManager';
import { topicManager } from './topicManager';
import { ServerEnvelope } from './types';
import { STREAM_KEY } from './streamProducer';

const redis = new Redis({
  host: process.env.REDIS_HOST ?? 'localhost',
  port: parseInt(process.env.REDIS_PORT ?? '6379'),
  lazyConnect: true,
});

redis.on('error', (err) => console.error('[StreamConsumer] Redis error:', err));

const BLOCK_MS = 100;
const BATCH_SIZE = 100;

class StreamConsumer {
  private lastId = '$'; // '$' = only new messages from now on
  private running = false;
  private nodeId: string;

  constructor(nodeId: string) {
    this.nodeId = nodeId;
  }

  async start(): Promise<void> {
    this.running = true;
    console.log(`[${this.nodeId}] Stream consumer started (lastId=${this.lastId})`);

    while (this.running) {
      try {
        const results = await redis.xread(
          'COUNT', BATCH_SIZE,
          'BLOCK', BLOCK_MS,
          'STREAMS', STREAM_KEY,
          this.lastId,
        ) as [string, [string, string[]][]][] | null;

        if (!results) continue;

        for (const [, entries] of results) {
          for (const [id, fields] of entries) {
            this.lastId = id;
            this.handleEntry(fields);
          }
        }
      } catch (err) {
        console.error(`[${this.nodeId}] Stream consumer error:`, err);
        await this.sleep(1000);
      }
    }
  }

  stop(): void {
    this.running = false;
  }

  private handleEntry(fields: string[]): void {
    // Redis Streams returns fields as a flat array: [key, value, key, value, ...]
    const msg: Record<string, string> = {};
    for (let i = 0; i < fields.length; i += 2) {
      msg[fields[i]] = fields[i + 1];
    }

    const { topic, payload, senderId, fromNode } = msg;
    if (!topic || !payload) return;

    const subscribers = topicManager.getSubscribers(topic);
    if (subscribers.size === 0) return;

    const envelope: ServerEnvelope = {
      type: 'message',
      topic,
      payload,
      senderId,
      fromNode,
    };
    const serialized = JSON.stringify(envelope);

    for (const clientId of subscribers) {
      const ws = clientManager.get(clientId);
      if (!ws) continue;
      try {
        ws.send(serialized, false); // false = not binary
      } catch {
        // Client disconnected between lookup and send — handled by close handler
      }
    }
  }

  private sleep(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }
}

export { StreamConsumer };
