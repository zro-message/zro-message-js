# @zro-message/client (Node.js & Bun TypeScript/JavaScript SDK)

Official **zero-dependency**, production-grade TypeScript & JavaScript SDK for [**zromessage**](https://github.com/zro-message/zro-message) (`ZROv1` binary wire protocol) — works natively on **Node.js 18+** and **Bun 1.0+** with full ESM, CommonJS, and TypeScript `.d.ts` support.

- **Zero Runtime Dependencies**: Uses only `node:net`, `node:tls`, and `node:crypto` — no native C++ addons, no `node-gyp` build issues.
- **Full `ZROv1` Protocol**: 48-byte binary framing, Castagnoli CRC32C, client-side monotonic RFC 9562 `UUIDv7`, `PUB_BATCH`, `ExtHeader::OriginClusterId` (multi-region anti-loop).
- **Idiomatic Async API**: Both `for await (const msg of sub)` (`AsyncIterable`) and callback handlers, with `msg.ack()`, `msg.nack(delayMs)`, `msg.term()`, `msg.text()`, `msg.json()`.
- **3-Tier Delivery + UUIDv7 Controls**: Ephemeral `publish`, durable WAL `publishDurable`, 3-node Raft `publishQuorum`, scheduled `delayMs` / `deliverAtMs`, pre-delivery `update`, and in-flight `cancel`.
- **Smart 1-Hop `ZroClusterClient`**: Partition-aware Jump Consistent Hash routing with automatic `NotLeader` redirect & failover.

---

## Installation

```bash
# npm / Node.js
npm install @zro-message/client

# Bun
bun add @zro-message/client
```

---

## Quick Start (TypeScript / ESM — Node.js & Bun)

```ts
import {
  DeliveryCategory,
  ZroClient,
} from "@zro-message/client";

const client = await ZroClient.connect("127.0.0.1:7222", {
  // authToken: "your-secret-token",
  // tls: { rejectUnauthorized: true },
});

console.log(`Connected! RTT=${(await client.ping()).toFixed(2)}ms`);

// Subscribe using AsyncIterable (or pass a callback function)
const sub = await client.subscribe("orders.*");

// Publish a durable 1-to-1 message (returns client-generated UUIDv7 & WAL seq)
const { uuid, seq } = await client.publishDurable(
  "orders.created",
  JSON.stringify({ orderId: 1001, qty: 2 }),
  { category: DeliveryCategory.OneToOne, crc: true },
);
console.log(`Published uuid=${uuid} wal_seq=${seq}`);

// Receive and ACK
const msg = await sub.next(3000);
if (msg) {
  console.log("Received:", msg.id, msg.json());
  await msg.ack();
}

// Schedule a delayed message (+10s), update its payload, then cancel it by UUIDv7
const sched = await client.publishDurable("orders.reminder", "v1", {
  delayMs: 10_000,
});
await client.update("orders.reminder", sched.uuid, {
  payload: "v2-updated",
  ifUndeliveredOnly: true,
});
await client.cancel("orders.reminder", sched.uuid);

await sub.unsubscribe();
await client.close();
```

### Streaming Consumer (`for await`)

```ts
const sub = await client.subscribe("exec.>");
for await (const msg of sub) {
  try {
    console.log(msg.id, msg.text());
    await msg.ack();
  } catch {
    await msg.nack(500); // requeue with 500ms Timing Wheel delay
  }
}
```

### Smart 1-Hop Multi-Raft `ZroClusterClient`

```ts
import { ZroClusterClient } from "@zro-message/client";

const cluster = await ZroClusterClient.connect([
  "127.0.0.1:7221",
  "127.0.0.1:7222",
  "127.0.0.1:7223",
]);

const { uuid, seq } = await cluster.publishQuorum("orders.btcusd", "buy 1.5");
console.log(`Committed quorum uuid=${uuid} raft_idx=${seq}`);

await cluster.close();
```

### CommonJS (`require`)

```js
const { ZroClient } = require("@zro-message/client");
```

---

## Development & Testing

```bash
npm install
npm run build
npm test          # Node.js test runner
bun test          # Bun test runner
```

## License

[Apache-2.0](LICENSE)
