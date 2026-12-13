import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";

import {
  CancelStatus,
  DeliveryCategory,
  DeliveryTier,
  Opcode,
  UpdateStatus,
  UuidV7,
  ZroClient,
  crc32c,
  encodeFrame,
  encodeOriginClusterExt,
  makeFlags,
  parseOriginClusterFromExt,
  partitionForSubject,
  tryDecodeFrame,
} from "../dist/esm/index.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));

function findZrod() {
  if (process.env.ZROD_BIN && fs.existsSync(process.env.ZROD_BIN)) {
    return process.env.ZROD_BIN;
  }
  const candidate = path.resolve(__dirname, "../../../target/release/zrod");
  return fs.existsSync(candidate) ? candidate : null;
}

async function reservePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.once("error", reject);
    srv.listen(0, "127.0.0.1", () => {
      const addr = srv.address();
      srv.close(() => resolve(addr.port));
    });
  });
}

async function waitPort(host, port, timeoutMs = 3000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const ok = await new Promise((resolve) => {
      const s = net.createConnection({ host, port }, () => {
        s.destroy();
        resolve(true);
      });
      s.once("error", () => resolve(false));
    });
    if (ok) return true;
    await new Promise((r) => setTimeout(r, 25));
  }
  return false;
}

test("CRC32C matches RFC 3720 Castagnoli test vector", () => {
  const bytes = new TextEncoder().encode("123456789");
  assert.equal(crc32c(bytes), 0xe3069283);
});

test("UuidV7 is monotonic, valid, and roundtrips string", () => {
  const a = UuidV7.now();
  const b = UuidV7.now();
  assert.equal(a.isValidV7(), true);
  assert.equal(b.isValidV7(), true);
  assert.ok(a.timestampMs() > 0);
  assert.ok(b.toString() > a.toString());
  const parsed = UuidV7.fromString(a.toString());
  assert.equal(parsed.equals(a), true);
});

test("Frame encode/decode roundtrips with CRC32C and OriginClusterId", () => {
  const id = UuidV7.now();
  const ext = encodeOriginClusterExt(7);
  const wire = encodeFrame(
    {
      opcode: Opcode.Pub,
      flags: makeFlags(DeliveryTier.LocalWal, 2, true, true),
      subjectId: 12,
      msgUuid: id.bytes,
      deliverAtMs: 1700000000000,
      maxConsumers: DeliveryCategory.OneToOne,
      aux: 0,
    },
    new TextEncoder().encode("hello-js"),
    ext,
  );
  const dec = tryDecodeFrame(wire);
  assert.ok(dec);
  assert.equal(dec.consumed, wire.length);
  assert.equal(dec.header.subjectId, 12);
  assert.equal(new TextDecoder().decode(dec.payload), "hello-js");
  assert.equal(parseOriginClusterFromExt(dec.extRaw), 7);
});

test("partitionForSubject is deterministic and bounded", () => {
  const p1 = partitionForSubject("orders.btcusd", 64);
  const p2 = partitionForSubject("orders.btcusd", 64);
  assert.equal(p1, p2);
  assert.ok(p1 >= 0 && p1 < 64);
});

test("Live E2E against zrod: ping, durable pub/sub, ack, batch, delay+update+cancel, originClusterId", async (t) => {
  const zrodBin = findZrod();
  if (!zrodBin) {
    t.skip("zrod release binary not found; set ZROD_BIN to run live E2E");
    return;
  }

  const port = await reservePort();
  const addr = `127.0.0.1:${port}`;
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "zro-js-test-"));
  const proc = spawn(zrodBin, ["--listen", addr, "--data-dir", dataDir, "--shards", "1", "--no-pin", "--no-wal-sync"], {
    stdio: "ignore",
  });

  try {
    const ready = await waitPort("127.0.0.1", port);
    assert.equal(ready, true, "zrod did not start in time");

    const pub = await ZroClient.connect(addr);
    const sub = await ZroClient.connect(addr);

    const rtt = await pub.ping();
    assert.ok(rtt >= 0);

    const s = await sub.subscribe("orders.*");

    // 1. Durable publish with OriginClusterId -> receive -> ACK
    const { uuid, seq } = await pub.publishDurable("orders.created", JSON.stringify({ id: 99 }), {
      category: DeliveryCategory.OneToOne,
      crc: true,
      originClusterId: 3,
    });
    assert.ok(seq >= 0);

    const msg = await s.next(2000);
    assert.ok(msg, "expected delivered message");
    assert.equal(msg.id, uuid);
    assert.deepEqual(msg.json(), { id: 99 });
    assert.equal(msg.originClusterId, 3);
    await msg.ack();

    // 2. Batch publish
    const batchIds = await pub.publishBatch("orders.batch", [
      { payload: "b1", category: DeliveryCategory.Broadcast },
      { payload: "b2", category: DeliveryCategory.Broadcast },
    ]);
    assert.equal(batchIds.length, 2);
    const b1 = await s.next(2000);
    const b2 = await s.next(2000);
    assert.equal(b1?.text(), "b1");
    assert.equal(b2?.text(), "b2");

    // 3. Scheduled delay (+10s) -> Update -> Cancel by UUIDv7
    const sched = await pub.publishDurable("orders.delayed", "v1", { delayMs: 10_000 });
    const upd = await pub.update("orders.delayed", sched.uuid, {
      payload: "v2",
      ifUndeliveredOnly: true,
    });
    assert.equal(upd.status, UpdateStatus.Updated);

    const can = await pub.cancel("orders.delayed", sched.uuid);
    assert.equal(can.status, CancelStatus.Cancelled);

    // 4. Topology query
    const topo = await pub.clusterTopology();
    assert.ok(topo.nodes.length >= 1);

    await s.unsubscribe();
    await pub.close();
    await sub.close();
  } finally {
    proc.kill("SIGTERM");
    fs.rmSync(dataDir, { recursive: true, force: true });
  }
});
