import net from "node:net";
import tls from "node:tls";
import {
  BATCH_ENTRY_HEADER_LEN,
  CancelStatus,
  DeliveryCategory,
  DeliveryTier,
  MAX_FRAME_BODY_LEN,
  ORIGIN_CLUSTER_EXT_LEN,
  Opcode,
  TopologySnapshot,
  UPDATE_CATEGORY,
  UPDATE_DELIVER_AT,
  UPDATE_IF_UNDELIVERED_ONLY,
  UPDATE_PAYLOAD,
  UPDATE_PRIORITY,
  UpdateStatus,
  decodeTopology,
  encodeFrame,
  encodeOriginClusterExt,
  makeFlags,
  parseOriginClusterFromExt,
  resolveUuid,
  toBytes,
  tryDecodeFrame,
  type DecodedFrame,
} from "./proto.js";
import { NIL_UUID_BYTES, UuidV7 } from "./uuidv7.js";

export class BrokerError extends Error {
  readonly code: number;
  constructor(code: number, message?: string) {
    super(message ?? `zromessage broker error code ${code}`);
    this.name = "BrokerError";
    this.code = code;
  }
}

export class NotLeaderError extends Error {
  readonly leaderId: number;
  readonly leaderAddr: string;
  constructor(leaderId: number, leaderAddr: string) {
    super(`zromessage node is not leader (leaderId=${leaderId}, leaderAddr=${leaderAddr})`);
    this.name = "NotLeaderError";
    this.leaderId = leaderId;
    this.leaderAddr = leaderAddr;
  }
}

export interface ClientOptions {
  authToken?: string;
  connectTimeoutMs?: number;
  controlTimeoutMs?: number;
  tls?: tls.ConnectionOptions | boolean;
  keepAliveMs?: number;
}

export interface PublishOptions {
  category?: number;
  delayMs?: number;
  deliverAtMs?: number;
  tier?: DeliveryTier;
  priority?: number;
  crc?: boolean;
  uuid?: string | UuidV7;
  originClusterId?: number;
}

export interface BatchMessage {
  payload: Uint8Array | string;
  category?: number;
  delayMs?: number;
  deliverAtMs?: number;
  uuid?: string | UuidV7;
}

export interface UpdateOptions {
  delayMs?: number;
  deliverAtMs?: number;
  immediate?: boolean;
  payload?: Uint8Array | string;
  category?: number;
  priority?: number;
  ifUndeliveredOnly?: boolean;
  crc?: boolean;
}

export interface CancelResult {
  status: CancelStatus;
  alreadyDelivered: number;
}

export interface UpdateResult {
  status: UpdateStatus;
  alreadyDelivered: number;
}

export class ZroMessage {
  readonly uuid: UuidV7;
  readonly subjectId: number;
  readonly subId: number;
  readonly category: number;
  readonly deliverAtMs: number;
  readonly originClusterId?: number;
  readonly payload: Uint8Array;
  private readonly client: ZroClient;

  constructor(
    client: ZroClient,
    uuid: UuidV7,
    subjectId: number,
    subId: number,
    category: number,
    deliverAtMs: number,
    payload: Uint8Array,
    originClusterId?: number,
  ) {
    this.client = client;
    this.uuid = uuid;
    this.subjectId = subjectId;
    this.subId = subId;
    this.category = category;
    this.deliverAtMs = deliverAtMs;
    this.payload = payload;
    this.originClusterId = originClusterId;
  }

  get id(): string {
    return this.uuid.toString();
  }

  text(): string {
    return new TextDecoder().decode(this.payload);
  }

  json<T = unknown>(): T {
    return JSON.parse(this.text()) as T;
  }

  ack(): Promise<void> {
    return this.client.ack(this);
  }

  nack(retryDelayMs = 0): Promise<void> {
    return this.client.nack(this, retryDelayMs);
  }

  term(): Promise<void> {
    return this.client.term(this);
  }
}

export class ZroSubscription implements AsyncIterable<ZroMessage> {
  readonly subId: number;
  readonly pattern: string;
  private readonly queue: ZroMessage[] = [];
  private readonly waiters: Array<(res: IteratorResult<ZroMessage>) => void> = [];
  private closed = false;
  private readonly onUnsub: () => Promise<void>;

  constructor(subId: number, pattern: string, onUnsub: () => Promise<void>) {
    this.subId = subId;
    this.pattern = pattern;
    this.onUnsub = onUnsub;
  }

  /** @internal */
  push(msg: ZroMessage): void {
    if (this.closed) return;
    const waiter = this.waiters.shift();
    if (waiter) {
      waiter({ value: msg, done: false });
    } else {
      this.queue.push(msg);
    }
  }

  /** @internal */
  markClosed(): void {
    this.closed = true;
    while (this.waiters.length > 0) {
      const w = this.waiters.shift()!;
      w({ value: undefined as unknown as ZroMessage, done: true });
    }
  }

  async next(timeoutMs?: number): Promise<ZroMessage | null> {
    if (this.queue.length > 0) {
      return this.queue.shift()!;
    }
    if (this.closed) return null;

    return new Promise<ZroMessage | null>((resolve) => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const waiter = (res: IteratorResult<ZroMessage>) => {
        if (timer) clearTimeout(timer);
        resolve(res.done ? null : res.value);
      };
      this.waiters.push(waiter);
      if (timeoutMs !== undefined && timeoutMs >= 0) {
        timer = setTimeout(() => {
          const idx = this.waiters.indexOf(waiter);
          if (idx >= 0) this.waiters.splice(idx, 1);
          resolve(null);
        }, timeoutMs);
      }
    });
  }

  async unsubscribe(): Promise<void> {
    if (this.closed) return;
    this.markClosed();
    await this.onUnsub();
  }

  [Symbol.asyncIterator](): AsyncIterator<ZroMessage> {
    return {
      next: async (): Promise<IteratorResult<ZroMessage>> => {
        if (this.queue.length > 0) {
          return { value: this.queue.shift()!, done: false };
        }
        if (this.closed) {
          return { value: undefined as unknown as ZroMessage, done: true };
        }
        return new Promise<IteratorResult<ZroMessage>>((resolve) => {
          this.waiters.push(resolve);
        });
      },
    };
  }
}

interface PendingControl {
  expected: Opcode;
  resolve: (frame: DecodedFrame) => void;
  reject: (err: Error) => void;
  timer: ReturnType<typeof setTimeout>;
}

interface SubMeta {
  sub: ZroSubscription;
  handler?: (msg: ZroMessage) => void | Promise<void>;
  window: number;
  consumedMsgs: number;
  consumedBytes: number;
}

function parseAddr(addr: string): { host: string; port: number } {
  const idx = addr.lastIndexOf(":");
  if (idx <= 0) {
    throw new Error(`Invalid broker address (expected host:port): ${addr}`);
  }
  const host = addr.slice(0, idx).replace(/^\[|\]$/g, "");
  const port = Number(addr.slice(idx + 1));
  if (!Number.isInteger(port) || port <= 0 || port > 65535) {
    throw new Error(`Invalid broker port in address: ${addr}`);
  }
  return { host, port };
}

/**
 * Native async ZROv1 client for Node.js 18+ and Bun 1.0+.
 */
export class ZroClient {
  private readonly socket: net.Socket;
  private readonly controlTimeoutMs: number;
  private rxBuf: Uint8Array = new Uint8Array(0);
  private readonly pendingControls: PendingControl[] = [];
  private readonly subjectCache = new Map<string, number>();
  private readonly subs = new Map<number, SubMeta>();
  private nextSubId = 1;
  private closed = false;

  private constructor(socket: net.Socket, controlTimeoutMs: number) {
    this.socket = socket;
    this.controlTimeoutMs = controlTimeoutMs;

    socket.on("data", (chunk: Buffer) => this.onData(chunk));
    socket.on("error", (err: Error) => this.failAll(err));
    socket.on("close", () => this.failAll(new Error("zromessage connection closed")));
  }

  static async connect(addr: string, opts: ClientOptions = {}): Promise<ZroClient> {
    const { host, port } = parseAddr(addr);
    const connectTimeoutMs = opts.connectTimeoutMs ?? 5000;
    const controlTimeoutMs = opts.controlTimeoutMs ?? 5000;

    const socket = await new Promise<net.Socket>((resolve, reject) => {
      let settled = false;
      const timer = setTimeout(() => {
        if (!settled) {
          settled = true;
          sock.destroy();
          reject(new Error(`Connect to ${addr} timed out after ${connectTimeoutMs}ms`));
        }
      }, connectTimeoutMs);

      const onConnect = () => {
        if (!settled) {
          settled = true;
          clearTimeout(timer);
          sock.setNoDelay(true);
          if ((opts.keepAliveMs ?? 30000) > 0) {
            sock.setKeepAlive(true, opts.keepAliveMs ?? 30000);
          }
          resolve(sock);
        }
      };

      const onError = (err: Error) => {
        if (!settled) {
          settled = true;
          clearTimeout(timer);
          reject(err);
        }
      };

      const sock: net.Socket = opts.tls
        ? tls.connect(
            {
              host,
              port,
              ...(typeof opts.tls === "object" ? opts.tls : {}),
            },
            onConnect,
          )
        : net.createConnection({ host, port }, onConnect);

      sock.once("error", onError);
    });

    const client = new ZroClient(socket, controlTimeoutMs);
    if (opts.authToken) {
      await client.authenticate(opts.authToken);
    }
    return client;
  }

  get isClosed(): boolean {
    return this.closed;
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.failAll(new Error("zromessage client closed"));
    this.socket.destroy();
  }

  async authenticate(token: string): Promise<void> {
    const frame = encodeFrame(
      {
        opcode: Opcode.Auth,
        flags: 0,
        subjectId: 0,
        msgUuid: NIL_UUID_BYTES,
        deliverAtMs: 0,
        maxConsumers: 0,
        aux: 0,
      },
      toBytes(token),
    );
    const ack = await this.sendAndAwait(frame, Opcode.AuthAck);
    if (ack.header.aux !== 0) {
      throw new BrokerError(ack.header.aux, `Authentication failed (code ${ack.header.aux})`);
    }
  }

  async ping(): Promise<number> {
    const t0 = performance.now();
    const frame = encodeFrame({
      opcode: Opcode.Ping,
      flags: 0,
      subjectId: 0,
      msgUuid: NIL_UUID_BYTES,
      deliverAtMs: 0,
      maxConsumers: 0,
      aux: 0,
    });
    await this.sendAndAwait(frame, Opcode.Pong);
    return performance.now() - t0;
  }

  async registerSubject(subject: string): Promise<number> {
    const cached = this.subjectCache.get(subject);
    if (cached !== undefined) return cached;
    const frame = encodeFrame(
      {
        opcode: Opcode.RegSubject,
        flags: 0,
        subjectId: 0,
        msgUuid: NIL_UUID_BYTES,
        deliverAtMs: 0,
        maxConsumers: 0,
        aux: 0,
      },
      toBytes(subject),
    );
    const ack = await this.sendAndAwait(frame, Opcode.RegSubjectAck);
    if (this.subjectCache.size >= 65536) {
      this.subjectCache.clear();
    }
    this.subjectCache.set(subject, ack.header.subjectId);
    return ack.header.subjectId;
  }

  async publish(
    subject: string,
    payload: Uint8Array | string,
    opts: PublishOptions = {},
  ): Promise<string> {
    const sid = await this.registerSubject(subject);
    const uuid = resolveUuid(opts.uuid);
    const body = toBytes(payload);
    const ext =
      opts.originClusterId !== undefined
        ? encodeOriginClusterExt(opts.originClusterId)
        : new Uint8Array(0);
    const deliverAtMs =
      opts.deliverAtMs ?? (opts.delayMs && opts.delayMs > 0 ? Date.now() + opts.delayMs : 0);

    const frame = encodeFrame(
      {
        opcode: Opcode.Pub,
        flags: makeFlags(
          opts.tier ?? DeliveryTier.Ephemeral,
          opts.priority ?? 0,
          opts.crc ?? false,
          ext.length > 0,
        ),
        subjectId: sid,
        msgUuid: uuid.bytes,
        deliverAtMs,
        maxConsumers: opts.category ?? DeliveryCategory.Broadcast,
        aux: 0,
      },
      body,
      ext,
    );
    await this.writeFrame(frame);
    return uuid.toString();
  }

  async publishDurable(
    subject: string,
    payload: Uint8Array | string,
    opts: PublishOptions = {},
  ): Promise<{ uuid: string; seq: number }> {
    return this.publishAcked(subject, payload, { ...opts, tier: DeliveryTier.LocalWal });
  }

  async publishQuorum(
    subject: string,
    payload: Uint8Array | string,
    opts: PublishOptions = {},
  ): Promise<{ uuid: string; seq: number }> {
    return this.publishAcked(subject, payload, { ...opts, tier: DeliveryTier.Quorum });
  }

  private async publishAcked(
    subject: string,
    payload: Uint8Array | string,
    opts: PublishOptions,
  ): Promise<{ uuid: string; seq: number }> {
    const sid = await this.registerSubject(subject);
    const uuid = resolveUuid(opts.uuid);
    const body = toBytes(payload);
    const ext =
      opts.originClusterId !== undefined
        ? encodeOriginClusterExt(opts.originClusterId)
        : new Uint8Array(0);
    const deliverAtMs =
      opts.deliverAtMs ?? (opts.delayMs && opts.delayMs > 0 ? Date.now() + opts.delayMs : 0);

    const frame = encodeFrame(
      {
        opcode: Opcode.Pub,
        flags: makeFlags(
          opts.tier ?? DeliveryTier.LocalWal,
          opts.priority ?? 0,
          opts.crc ?? true,
          ext.length > 0,
        ),
        subjectId: sid,
        msgUuid: uuid.bytes,
        deliverAtMs,
        maxConsumers: opts.category ?? DeliveryCategory.OneToOne,
        aux: 0,
      },
      body,
      ext,
    );
    const ack = await this.sendAndAwait(frame, Opcode.PubAck);
    return { uuid: uuid.toString(), seq: ack.header.aux };
  }

  async publishBatch(
    subject: string,
    messages: BatchMessage[],
    opts: { tier?: DeliveryTier; priority?: number; crc?: boolean } = {},
  ): Promise<string[]> {
    if (messages.length === 0) return [];
    const sid = await this.registerSubject(subject);
    const flags = makeFlags(
      opts.tier ?? DeliveryTier.Ephemeral,
      opts.priority ?? 0,
      opts.crc ?? false,
    );

    const uuids: string[] = [];
    const encodedEntries: Uint8Array[] = [];
    for (const m of messages) {
      const id = resolveUuid(m.uuid);
      const p = toBytes(m.payload);
      if (BATCH_ENTRY_HEADER_LEN + p.length > MAX_FRAME_BODY_LEN) {
        throw new Error(`Batch entry exceeds 64 KiB frame limit`);
      }
      const entry = new Uint8Array(BATCH_ENTRY_HEADER_LEN + p.length);
      const dv = new DataView(entry.buffer);
      dv.setUint32(0, p.length >>> 0, true);
      entry.set(id.bytes, 4);
      const deliverAt = m.deliverAtMs ?? (m.delayMs && m.delayMs > 0 ? Date.now() + m.delayMs : 0);
      dv.setBigUint64(20, BigInt(Math.max(0, Math.floor(deliverAt))), true);
      dv.setUint32(28, (m.category ?? DeliveryCategory.Broadcast) >>> 0, true);
      entry.set(p, 32);
      encodedEntries.push(entry);
      uuids.push(id.toString());
    }

    let i = 0;
    while (i < encodedEntries.length) {
      let chunkBytes = 0;
      let count = 0;
      const start = i;
      while (i < encodedEntries.length && chunkBytes + encodedEntries[i].length <= MAX_FRAME_BODY_LEN) {
        chunkBytes += encodedEntries[i].length;
        count++;
        i++;
      }
      const body = new Uint8Array(chunkBytes);
      let pos = 0;
      for (let k = start; k < start + count; k++) {
        body.set(encodedEntries[k], pos);
        pos += encodedEntries[k].length;
      }
      const batchFrame = encodeFrame(
        {
          opcode: Opcode.PubBatch,
          flags,
          subjectId: sid,
          msgUuid: UuidV7.now().bytes,
          deliverAtMs: 0,
          maxConsumers: 0,
          aux: count,
        },
        body,
      );
      await this.writeFrame(batchFrame);
    }
    return uuids;
  }

  async subscribe(
    pattern: string,
    optsOrHandler?:
      | ((msg: ZroMessage) => void | Promise<void>)
      | { creditWindow?: number; handler?: (msg: ZroMessage) => void | Promise<void> },
  ): Promise<ZroSubscription> {
    const handler = typeof optsOrHandler === "function" ? optsOrHandler : optsOrHandler?.handler;
    const window =
      typeof optsOrHandler === "object" && optsOrHandler?.creditWindow
        ? Math.max(1, optsOrHandler.creditWindow)
        : 1024;
    const subId = this.nextSubId++;

    const sub = new ZroSubscription(subId, pattern, async () => {
      this.subs.delete(subId);
      if (!this.closed) {
        const unsubFrame = encodeFrame({
          opcode: Opcode.Unsub,
          flags: 0,
          subjectId: 0,
          msgUuid: NIL_UUID_BYTES,
          deliverAtMs: 0,
          maxConsumers: 0,
          aux: subId,
        });
        await this.writeFrame(unsubFrame);
      }
    });
    this.subs.set(subId, { sub, handler, window, consumedMsgs: 0, consumedBytes: 0 });

    const frame = encodeFrame(
      {
        opcode: Opcode.Sub,
        flags: 0,
        subjectId: 0,
        msgUuid: NIL_UUID_BYTES,
        deliverAtMs: 0,
        maxConsumers: window,
        aux: subId,
      },
      toBytes(pattern),
    );
    await this.sendAndAwait(frame, Opcode.Sub);
    return sub;
  }

  async ack(msg: ZroMessage): Promise<void> {
    const frame = encodeFrame({
      opcode: Opcode.Ack,
      flags: 0,
      subjectId: msg.subjectId,
      msgUuid: msg.uuid.bytes,
      deliverAtMs: 0,
      maxConsumers: 0,
      aux: msg.subId,
    });
    await this.writeFrame(frame);
  }

  async nack(msg: ZroMessage, retryDelayMs = 0): Promise<void> {
    const deliverAtMs = retryDelayMs > 0 ? Date.now() + retryDelayMs : 0;
    const frame = encodeFrame({
      opcode: Opcode.Nack,
      flags: 0,
      subjectId: msg.subjectId,
      msgUuid: msg.uuid.bytes,
      deliverAtMs,
      maxConsumers: 0,
      aux: msg.subId,
    });
    await this.writeFrame(frame);
  }

  async term(msg: ZroMessage): Promise<void> {
    const frame = encodeFrame({
      opcode: Opcode.Term,
      flags: 0,
      subjectId: msg.subjectId,
      msgUuid: msg.uuid.bytes,
      deliverAtMs: 0,
      maxConsumers: 0,
      aux: msg.subId,
    });
    await this.writeFrame(frame);
  }

  async cancel(subject: string, uuid: string | UuidV7): Promise<CancelResult> {
    const sid = await this.registerSubject(subject);
    const id = resolveUuid(uuid);
    const frame = encodeFrame({
      opcode: Opcode.Cancel,
      flags: 0,
      subjectId: sid,
      msgUuid: id.bytes,
      deliverAtMs: 0,
      maxConsumers: 0,
      aux: 0,
    });
    const ack = await this.sendAndAwait(frame, Opcode.CancelAck);
    return {
      status: (ack.header.aux & 0xff) as CancelStatus,
      alreadyDelivered: (ack.header.aux >>> 8) & 0xffffff,
    };
  }

  async update(
    subject: string,
    uuid: string | UuidV7,
    opts: UpdateOptions,
  ): Promise<UpdateResult> {
    let mask = 0;
    let deliverAtMs = 0;
    if (opts.immediate) {
      mask |= UPDATE_DELIVER_AT;
      deliverAtMs = 0;
    } else if (opts.deliverAtMs !== undefined) {
      mask |= UPDATE_DELIVER_AT;
      deliverAtMs = opts.deliverAtMs;
    } else if (opts.delayMs !== undefined) {
      mask |= UPDATE_DELIVER_AT;
      deliverAtMs = opts.delayMs > 0 ? Date.now() + opts.delayMs : 0;
    }

    let body: Uint8Array = new Uint8Array(0);
    if (opts.payload !== undefined) {
      mask |= UPDATE_PAYLOAD;
      body = toBytes(opts.payload);
    }
    if (opts.category !== undefined) {
      mask |= UPDATE_CATEGORY;
    }
    if (opts.priority !== undefined) {
      mask |= UPDATE_PRIORITY;
    }
    if (mask === 0) {
      throw new Error("zro: update must specify at least one mutation field");
    }
    if (opts.ifUndeliveredOnly) {
      mask |= UPDATE_IF_UNDELIVERED_ONLY;
    }

    const sid = await this.registerSubject(subject);
    const id = resolveUuid(uuid);
    const frame = encodeFrame(
      {
        opcode: Opcode.Update,
        flags: makeFlags(DeliveryTier.PolicyDefault, opts.priority ?? 0, opts.crc ?? true),
        subjectId: sid,
        msgUuid: id.bytes,
        deliverAtMs,
        maxConsumers: opts.category ?? 0,
        aux: mask,
      },
      body,
    );
    const ack = await this.sendAndAwait(frame, Opcode.UpdateAck);
    return {
      status: (ack.header.aux & 0xff) as UpdateStatus,
      alreadyDelivered: (ack.header.aux >>> 8) & 0xffffff,
    };
  }

  async clusterTopology(): Promise<TopologySnapshot> {
    const frame = encodeFrame({
      opcode: Opcode.ClusterTopology,
      flags: 0,
      subjectId: 0,
      msgUuid: NIL_UUID_BYTES,
      deliverAtMs: 0,
      maxConsumers: 0,
      aux: 0,
    });
    const ack = await this.sendAndAwait(frame, Opcode.ClusterTopologyAck);
    return decodeTopology(ack.payload);
  }

  private writeFrame(frame: Uint8Array): Promise<void> {
    if (this.closed) {
      return Promise.reject(new Error("zromessage client is closed"));
    }
    return new Promise<void>((resolve, reject) => {
      this.socket.write(frame, (err?: Error | null) => {
        if (err) reject(err);
        else resolve();
      });
    });
  }

  private sendAndAwait(frame: Uint8Array, expected: Opcode): Promise<DecodedFrame> {
    if (this.closed) {
      return Promise.reject(new Error("zromessage client is closed"));
    }
    return new Promise<DecodedFrame>((resolve, reject) => {
      const timer = setTimeout(() => {
        const idx = this.pendingControls.findIndex((p) => p.resolve === resolve);
        if (idx >= 0) this.pendingControls.splice(idx, 1);
        reject(new Error(`Timed out waiting for opcode 0x${expected.toString(16)}`));
      }, this.controlTimeoutMs);

      this.pendingControls.push({ expected, resolve, reject, timer });
      this.socket.write(frame, (err?: Error | null) => {
        if (err) {
          clearTimeout(timer);
          const idx = this.pendingControls.findIndex((p) => p.resolve === resolve);
          if (idx >= 0) this.pendingControls.splice(idx, 1);
          reject(err);
        }
      });
    });
  }

  private onData(chunk: Buffer): void {
    if (this.rxBuf.length === 0) {
      this.rxBuf = new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength).slice();
    } else {
      const merged = new Uint8Array(this.rxBuf.length + chunk.length);
      merged.set(this.rxBuf, 0);
      merged.set(chunk, this.rxBuf.length);
      this.rxBuf = merged;
    }

    try {
      while (true) {
        const decoded = tryDecodeFrame(this.rxBuf);
        if (!decoded) break;
        this.rxBuf =
          decoded.consumed === this.rxBuf.length
            ? new Uint8Array(0)
            : this.rxBuf.subarray(decoded.consumed);
        this.dispatchFrame(decoded);
      }
    } catch (err) {
      this.failAll(err instanceof Error ? err : new Error(String(err)));
      this.socket.destroy();
    }
  }

  private dispatchFrame(frame: DecodedFrame): void {
    const op = frame.header.opcode;
    if (op === Opcode.Deliver) {
      const subId = frame.header.aux;
      const meta = this.subs.get(subId);
      if (!meta) return;

      this.accountCredit(meta, frame.payload.length);
      const origin =
        frame.extRaw.length > 0 ? parseOriginClusterFromExt(frame.extRaw) : undefined;
      const msg = new ZroMessage(
        this,
        UuidV7.fromBytes(frame.header.msgUuid),
        frame.header.subjectId,
        subId,
        frame.header.maxConsumers,
        frame.header.deliverAtMs,
        frame.payload,
        origin,
      );
      if (meta.handler) {
        void Promise.resolve(meta.handler(msg));
      } else {
        meta.sub.push(msg);
      }
      return;
    }

    if (op === Opcode.CancelNotify) {
      return;
    }

    const pending = this.pendingControls.shift();
    if (!pending) return;
    clearTimeout(pending.timer);

    if (op === Opcode.NotLeader) {
      const leaderAddr = new TextDecoder().decode(frame.payload);
      pending.reject(new NotLeaderError(frame.header.aux, leaderAddr));
      return;
    }
    if (op === Opcode.Error) {
      pending.reject(new BrokerError(frame.header.aux));
      return;
    }
    if (op !== pending.expected) {
      pending.reject(
        new Error(
          `Unexpected opcode 0x${op.toString(16)} (expected 0x${pending.expected.toString(16)})`,
        ),
      );
      return;
    }
    pending.resolve(frame);
  }

  private accountCredit(meta: SubMeta, payloadLen: number): void {
    meta.consumedMsgs++;
    meta.consumedBytes += payloadLen;
    const threshold = Math.max(1, Math.floor(meta.window / 2));
    if (meta.consumedMsgs >= threshold) {
      const msgs = meta.consumedMsgs;
      const bytes = Math.max(meta.consumedBytes, msgs * 65536);
      meta.consumedMsgs = 0;
      meta.consumedBytes = 0;

      const body = new Uint8Array(12);
      const dv = new DataView(body.buffer);
      dv.setUint32(0, msgs >>> 0, true);
      dv.setBigUint64(4, BigInt(bytes), true);
      const creditFrame = encodeFrame(
        {
          opcode: Opcode.Credit,
          flags: 0,
          subjectId: 0,
          msgUuid: NIL_UUID_BYTES,
          deliverAtMs: 0,
          maxConsumers: 0,
          aux: meta.sub.subId,
        },
        body,
      );
      void this.writeFrame(creditFrame);
    }
  }

  private failAll(err: Error): void {
    this.closed = true;
    while (this.pendingControls.length > 0) {
      const p = this.pendingControls.shift()!;
      clearTimeout(p.timer);
      p.reject(err);
    }
    for (const meta of this.subs.values()) {
      meta.sub.markClosed();
    }
    this.subs.clear();
  }
}

export { ORIGIN_CLUSTER_EXT_LEN };
