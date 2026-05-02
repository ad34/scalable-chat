# scalable-chat-redis-streams

Proof of concept: horizontally scalable WebSocket chat using **uWebSockets.js** + **Redis Streams**.

## Stack

- **uWebSockets.js** — WebSocket server
- **ioredis** — Redis Streams client
- **Redis 7** — message bus
- **Docker Compose** — 3-node POC

## Quick Start

```bash
# Build and start 3 nodes + Redis
docker compose up --build

# Health check
curl http://localhost:9001/health
curl http://localhost:9002/health
curl http://localhost:9003/health
```

## Test Cross-Node Delivery

Install wscat: `npm install -g wscat`

**Terminal 1** — Client A on Node 1:
```bash
wscat -c ws://localhost:9001
# You'll receive: {"type":"connected","clientId":"..."}
{"type":"subscribe","topic":"general"}
# You'll receive: {"type":"subscribed","topic":"general"}
```

**Terminal 2** — Client B on Node 2:
```bash
wscat -c ws://localhost:9002
{"type":"subscribe","topic":"general"}
```

**Terminal 3** — Client C on Node 3, publish:
```bash
wscat -c ws://localhost:9003
{"type":"publish","topic":"general","payload":"hello from node 3"}
```

Both Client A and Client B should receive:
```json
{"type":"message","topic":"general","payload":"hello from node 3","senderId":"...","fromNode":"node-3"}
```

## WebSocket Protocol

### Client → Server

```json
// Subscribe to a topic
{"type":"subscribe","topic":"general"}

// Unsubscribe from a topic
{"type":"unsubscribe","topic":"general"}

// Publish a message to a topic
{"type":"publish","topic":"general","payload":"your message here"}
```

### Server → Client

```json
// On connect
{"type":"connected","clientId":"<uuid>"}

// On subscribe confirmation
{"type":"subscribed","topic":"general"}

// On message received
{"type":"message","topic":"general","payload":"...","senderId":"<uuid>","fromNode":"node-2"}

// On error
{"type":"error","payload":"Invalid JSON"}
```

## Architecture

```
Client A ──► Node 1 ──► Redis Stream ──► Node 1 consumer ──► local subscribers
                    └──────────────────► Node 2 consumer ──► local subscribers
                    └──────────────────► Node 3 consumer ──► local subscribers
```

Every node:
1. **Produces** to `chat:stream` when a local client publishes
2. **Consumes** from `chat:stream` and delivers to its local subscribers

## Monitor Redis Stream

```bash
# Watch stream in real time
docker compose exec redis redis-cli XREAD COUNT 10 BLOCK 0 STREAMS chat:stream $

# Stream info
docker compose exec redis redis-cli XINFO STREAM chat:stream

# Stream length
docker compose exec redis redis-cli XLEN chat:stream
```

## Production Considerations

- **Consumer Groups** — for guaranteed delivery and multiple consumer types (e.g., analytics)
- **Stream trimming** — already set to `MAXLEN ~10000`, tune to your needs
- **Auth** — add JWT validation on `open` before accepting the client
- **Sticky sessions** — not required (cross-node works), but can reduce Redis round-trips
- **Hybrid local/remote delivery** — use `uWS.publish()` for local subscribers, Redis only for remote
