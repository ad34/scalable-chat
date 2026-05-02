import uWS from 'uWebSockets.js';
import { v7 as uuiv7 } from 'uuid';
import { clientManager } from './clientManager';
import { topicManager } from './topicManager';
import { streamProducer } from './streamProducer';
import { StreamConsumer } from './streamConsumer';
import { ClientMessage, ServerEnvelope, WsHandle } from './types';

const NODE_ID = process.env.NODE_ID ?? `node-${uuiv7().slice(0, 8)}`;
const PORT = parseInt(process.env.PORT ?? '9001');

const app = uWS.App();

app.ws<{ clientId: string }>('/*', {
  compression: uWS.SHARED_COMPRESSOR,
  maxPayloadLength: 16 * 1024, // 16KB

  open: (ws) => {
    const clientId = uuiv7();
    ws.getUserData().clientId = clientId;
    clientManager.add(clientId, ws as unknown as WsHandle);

    const response: ServerEnvelope = { type: 'connected', clientId };
    ws.send(JSON.stringify(response), false);
    console.log(`[${NODE_ID}] + Client connected: ${clientId} (total: ${clientManager.count()})`);
  },

  message: (ws, message) => {
    const clientId = ws.getUserData().clientId;
    const raw = Buffer.from(message).toString('utf-8');

    let parsed: ClientMessage;
    try {
      parsed = JSON.parse(raw);
    } catch {
      const err: ServerEnvelope = { type: 'error', payload: 'Invalid JSON' };
      ws.send(JSON.stringify(err), false);
      return;
    }

    switch (parsed.type) {
      case 'subscribe': {
        if (!parsed.topic) return;
        topicManager.subscribe(parsed.topic, clientId);
        const res: ServerEnvelope = { type: 'subscribed', topic: parsed.topic };
        ws.send(JSON.stringify(res), false);
        console.log(`[${NODE_ID}] Client ${clientId} subscribed to "${parsed.topic}"`);
        break;
      }

      case 'unsubscribe': {
        if (!parsed.topic) return;
        topicManager.unsubscribe(parsed.topic, clientId);
        break;
      }

      case 'publish': {
        if (!parsed.topic || !parsed.payload) return;

        // All messages go through Redis Streams — simple, consistent, no local shortcut.
        //
        // Production note: you could optimise by checking topicManager.getSubscribers(topic)
        // and using uWS's built-in ws.publish() for clients local to this node, then only
        // hitting Redis for topics that have subscribers on other nodes. This saves a Redis
        // round-trip for local delivery. We skip that here to keep the flow simple and unified.
        streamProducer.publish({
          fromNode: NODE_ID,
          topic: parsed.topic,
          payload: parsed.payload,
          senderId: clientId,
        }).catch((err) => console.error(`[${NODE_ID}] Stream publish error:`, err));
        break;
      }
    }
  },

  close: (ws, code, message) => {
    const clientId = ws.getUserData().clientId;
    clientManager.remove(clientId);
    topicManager.unsubscribeAll(clientId);
    console.log(`[${NODE_ID}] - Client disconnected: ${clientId} (code: ${code}, total: ${clientManager.count()})`);
  },
});

// Health check endpoint
app.get('/health', (res) => {
  res.writeHeader('Content-Type', 'application/json');
  res.end(JSON.stringify({
    nodeId: NODE_ID,
    clients: clientManager.count(),
    status: 'ok',
  }));
});

// Start stream consumer
const consumer = new StreamConsumer(NODE_ID);
consumer.start().catch((err) => {
  console.error(`[${NODE_ID}] Fatal stream consumer error:`, err);
  process.exit(1);
});

// Start WebSocket server
app.listen(PORT, (token) => {
  if (token) {
    console.log(`[${NODE_ID}] Listening on ws://0.0.0.0:${PORT}`);
  } else {
    console.error(`[${NODE_ID}] Failed to listen on port ${PORT}`);
    process.exit(1);
  }
});

// Graceful shutdown
process.on('SIGTERM', () => {
  console.log(`[${NODE_ID}] SIGTERM received, shutting down...`);
  consumer.stop();
  process.exit(0);
});
