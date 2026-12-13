import { crc32c } from "./crc32c.js";
import { NIL_UUID_BYTES, UuidV7 } from "./uuidv7.js";

export const HEADER_LEN = 48;
export const MAX_FRAME_BODY_LEN = 64 * 1024;
export const BATCH_ENTRY_HEADER_LEN = 32;

export const FLAG_HAS_EXT = 1 << 5;
export const FLAG_CHUNKED = 1 << 6;
export const FLAG_CRC_EN = 1 << 7;

export const EXT_TAG_ORIGIN_CLUSTER = 0x07;
export const ORIGIN_CLUSTER_EXT_LEN = 9;

export const UPDATE_DELIVER_AT = 1 << 0;
export const UPDATE_PAYLOAD = 1 << 1;
export const UPDATE_CATEGORY = 1 << 2;
export const UPDATE_PRIORITY = 1 << 3;
export const UPDATE_IF_UNDELIVERED_ONLY = 1 << 4;

export enum Opcode {
  Ping = 0x01,
  Pong = 0x02,
  RegSubject = 0x03,
  RegSubjectAck = 0x04,
  Pub = 0x05,
  PubBatch = 0x06,
  Sub = 0x07,
  Unsub = 0x08,
  Deliver = 0x09,
  Ack = 0x0a,
  Nack = 0x0b,
  Term = 0x0c,
  Credit = 0x0d,
  Cancel = 0x0e,
  CancelAck = 0x0f,
  CancelNotify = 0x10,
  Update = 0x11,
  UpdateAck = 0x12,
  PubAck = 0x13,
  ClusterTopology = 0x14,
  ClusterTopologyAck = 0x15,
  NotLeader = 0x16,
  Auth = 0x17,
  AuthAck = 0x18,
  Error = 0x3f,
}

export enum DeliveryTier {
  PolicyDefault = 0,
  Ephemeral = 1,
  LocalWal = 2,
  Quorum = 3,
}

export const DeliveryCategory = {
  Broadcast: 0,
  OneToOne: 1,
  maxConsumers: (n: number): number => Math.max(0, Math.floor(n)),
} as const;

export enum CancelStatus {
  Cancelled = 0,
  NotFound = 1,
  AlreadyDelivered = 2,
}

export enum UpdateStatus {
  Updated = 0,
  NotFound = 1,
  AlreadyDelivered = 2,
  Rejected = 3,
}

export interface FrameHeader {
  opcode: Opcode;
  flags: number;
  subjectId: number;
  msgUuid: Uint8Array;
  deliverAtMs: number;
  maxConsumers: number;
  bodyLen: number;
  aux: number;
  crc32c: number;
}

export interface DecodedFrame {
  header: FrameHeader;
  extRaw: Uint8Array;
  payload: Uint8Array;
  consumed: number;
}

export interface TopologySnapshot {
  selfNodeId: number;
  numPartitions: number;
  nodes: Array<{ nodeId: number; clientAddr: string }>;
  partitions: Array<{ partitionId: number; leaderId: number; term: bigint }>;
}

export function makeFlags(
  tier: DeliveryTier,
  priority = 0,
  crcEnabled = false,
  hasExt = false,
): number {
  const p = Math.max(0, Math.min(7, priority));
  let f = (tier & 0x03) | ((p & 0x07) << 2);
  if (hasExt) f |= FLAG_HAS_EXT;
  if (crcEnabled) f |= FLAG_CRC_EN;
  return f;
}

export function encodeOriginClusterExt(clusterId: number): Uint8Array {
  const buf = new Uint8Array(ORIGIN_CLUSTER_EXT_LEN);
  const dv = new DataView(buf.buffer);
  dv.setUint16(0, 7, true);
  buf[2] = EXT_TAG_ORIGIN_CLUSTER;
  dv.setUint16(3, 4, true);
  dv.setUint32(5, clusterId >>> 0, true);
  return buf;
}

export function parseOriginClusterFromExt(extRaw: Uint8Array): number | undefined {
  let pos = 0;
  while (pos < extRaw.length) {
    if (pos + 3 > extRaw.length) {
      throw new Error("zro: malformed extended headers");
    }
    const tag = extRaw[pos];
    const vlen = extRaw[pos + 1] | (extRaw[pos + 2] << 8);
    pos += 3;
    if (pos + vlen > extRaw.length) {
      throw new Error("zro: truncated extended header value");
    }
    if (tag === EXT_TAG_ORIGIN_CLUSTER) {
      if (vlen !== 4) {
        throw new Error("zro: invalid OriginClusterId length");
      }
      const dv = new DataView(extRaw.buffer, extRaw.byteOffset + pos, 4);
      return dv.getUint32(0, true);
    }
    pos += vlen;
  }
  return undefined;
}

export function encodeFrame(
  hdr: Omit<FrameHeader, "bodyLen" | "crc32c">,
  payload: Uint8Array = new Uint8Array(0),
  extBlock: Uint8Array = new Uint8Array(0),
): Uint8Array {
  const flags = extBlock.length > 0 ? hdr.flags | FLAG_HAS_EXT : hdr.flags;
  const bodyLen = extBlock.length + payload.length;
  if (bodyLen > MAX_FRAME_BODY_LEN) {
    throw new Error(`zro: frame body (${bodyLen}) exceeds 64 KiB limit`);
  }

  const out = new Uint8Array(HEADER_LEN + bodyLen);
  const dv = new DataView(out.buffer);
  out[0] = 0x5a; // 'Z'
  out[1] = 0x52; // 'R'
  out[2] = hdr.opcode & 0x3f;
  out[3] = flags & 0xff;
  dv.setUint32(4, hdr.subjectId >>> 0, true);
  out.set(hdr.msgUuid.length === 16 ? hdr.msgUuid : NIL_UUID_BYTES, 8);
  dv.setBigUint64(24, BigInt(Math.max(0, Math.floor(hdr.deliverAtMs))), true);
  dv.setUint32(32, hdr.maxConsumers >>> 0, true);
  dv.setUint32(36, bodyLen >>> 0, true);
  dv.setUint32(40, hdr.aux >>> 0, true);
  dv.setUint32(44, 0, true);

  let pos = HEADER_LEN;
  if (extBlock.length > 0) {
    out.set(extBlock, pos);
    pos += extBlock.length;
  }
  if (payload.length > 0) {
    out.set(payload, pos);
  }

  if ((flags & FLAG_CRC_EN) !== 0) {
    let c = crc32c(out.subarray(0, 44), 0);
    if (bodyLen > 0) {
      c = crc32c(out.subarray(HEADER_LEN), c);
    }
    dv.setUint32(44, c >>> 0, true);
  }

  return out;
}

export function tryDecodeFrame(buf: Uint8Array): DecodedFrame | null {
  if (buf.length < HEADER_LEN) return null;
  if (buf[0] !== 0x5a || buf[1] !== 0x52) {
    throw new Error("zro: invalid magic bytes");
  }
  if ((buf[2] >>> 6) !== 0) {
    throw new Error(`zro: unsupported protocol version ${buf[2] >>> 6}`);
  }
  const dv = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  const bodyLen = dv.getUint32(36, true);
  if (bodyLen > MAX_FRAME_BODY_LEN) {
    throw new Error(`zro: incoming frame body (${bodyLen}) exceeds 64 KiB`);
  }
  const total = HEADER_LEN + bodyLen;
  if (buf.length < total) return null;

  const header: FrameHeader = {
    opcode: (buf[2] & 0x3f) as Opcode,
    flags: buf[3],
    subjectId: dv.getUint32(4, true),
    msgUuid: buf.slice(8, 24),
    deliverAtMs: Number(dv.getBigUint64(24, true)),
    maxConsumers: dv.getUint32(32, true),
    bodyLen,
    aux: dv.getUint32(40, true),
    crc32c: dv.getUint32(44, true),
  };

  const body = buf.subarray(HEADER_LEN, total);
  if ((header.flags & FLAG_CRC_EN) !== 0) {
    let c = crc32c(buf.subarray(0, 44), 0);
    if (bodyLen > 0) c = crc32c(body, c);
    if (c !== header.crc32c) {
      throw new Error("zro: CRC32C checksum mismatch");
    }
  }

  let extRaw: Uint8Array = new Uint8Array(0);
  let payload: Uint8Array = body.slice();
  if ((header.flags & FLAG_HAS_EXT) !== 0) {
    if (body.length < 2) {
      throw new Error("zro: malformed extended headers");
    }
    const extLen = body[0] | (body[1] << 8);
    if (body.length < 2 + extLen) {
      throw new Error("zro: truncated extended headers");
    }
    extRaw = body.slice(2, 2 + extLen);
    payload = body.slice(2 + extLen);
  }

  return { header, extRaw, payload, consumed: total };
}

export function decodeTopology(buf: Uint8Array): TopologySnapshot {
  const dv = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  const dec = new TextDecoder();
  const selfNodeId = dv.getUint32(0, true);
  const numPartitions = dv.getUint16(4, true);
  const nodeCount = dv.getUint16(6, true);
  let pos = 8;

  const nodes: Array<{ nodeId: number; clientAddr: string }> = [];
  for (let i = 0; i < nodeCount; i++) {
    const nodeId = dv.getUint32(pos, true);
    const addrLen = dv.getUint16(pos + 4, true);
    pos += 6;
    const clientAddr = dec.decode(buf.subarray(pos, pos + addrLen));
    pos += addrLen;
    nodes.push({ nodeId, clientAddr });
  }

  const partCount = dv.getUint16(pos, true);
  pos += 2;
  const partitions: Array<{ partitionId: number; leaderId: number; term: bigint }> = [];
  for (let i = 0; i < partCount; i++) {
    const partitionId = dv.getUint16(pos, true);
    const leaderId = dv.getUint32(pos + 2, true);
    const term = dv.getBigUint64(pos + 6, true);
    pos += 14;
    partitions.push({ partitionId, leaderId, term });
  }

  return { selfNodeId, numPartitions, nodes, partitions };
}

/**
 * Deterministic subject-to-partition mapper (FNV-1a 64-bit + Google Jump Consistent Hash).
 * Matches Rust `zro-cluster` and Go `zro-message-go` byte-for-byte.
 */
export function partitionForSubject(subject: string, numPartitions: number): number {
  if (numPartitions <= 1) return 0;
  const bytes = new TextEncoder().encode(subject);
  let hash = 0xcbf29ce484222325n;
  const prime = 0x00000100000001b3n;
  const mask64 = 0xffffffffffffffffn;
  for (let i = 0; i < bytes.length; i++) {
    hash ^= BigInt(bytes[i]);
    hash = (hash * prime) & mask64;
  }

  let b = -1;
  let j = 0;
  let key = hash;
  while (j < numPartitions) {
    b = j;
    key = (key * 2862933555777941757n + 1n) & mask64;
    const denom = Number((key >> 33n) + 1n);
    j = Math.floor((b + 1) * (2147483648 / denom));
  }
  return b;
}

export function toBytes(data: Uint8Array | string): Uint8Array {
  if (typeof data === "string") {
    return new TextEncoder().encode(data);
  }
  return data;
}

export function resolveUuid(id?: string | UuidV7): UuidV7 {
  if (!id) return UuidV7.now();
  return typeof id === "string" ? UuidV7.fromString(id) : id;
}
