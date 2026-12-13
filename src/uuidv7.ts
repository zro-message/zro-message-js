import { randomBytes } from "node:crypto";

let lastMs = 0;
let lastSeq = 0;

const HEX: string[] = Array.from({ length: 256 }, (_, i) => i.toString(16).padStart(2, "0"));

export const NIL_UUID_BYTES = new Uint8Array(16);

/**
 * RFC 9562 monotonic UUIDv7 generator and validator (16 bytes big-endian).
 */
export class UuidV7 {
  readonly bytes: Uint8Array;

  private constructor(bytes: Uint8Array) {
    this.bytes = bytes;
  }

  static now(): UuidV7 {
    let ms = Date.now();
    if (ms <= lastMs) {
      lastSeq++;
      if (lastSeq > 0x0fff) {
        lastMs++;
        lastSeq = 0;
      }
      ms = lastMs;
    } else {
      lastMs = ms;
      const r = randomBytes(2);
      lastSeq = ((r[0] << 8) | r[1]) & 0x03ff;
    }

    const out = new Uint8Array(16);
    const hi = Math.floor(ms / 0x100000000);
    const lo = ms >>> 0;
    out[0] = (hi >>> 8) & 0xff;
    out[1] = hi & 0xff;
    out[2] = (lo >>> 24) & 0xff;
    out[3] = (lo >>> 16) & 0xff;
    out[4] = (lo >>> 8) & 0xff;
    out[5] = lo & 0xff;

    // Version 7 + 12-bit monotonic sequence
    out[6] = 0x70 | ((lastSeq >>> 8) & 0x0f);
    out[7] = lastSeq & 0xff;

    const tail = randomBytes(8);
    // Variant RFC 9562 (0b10xxxxxx)
    out[8] = (tail[0] & 0x3f) | 0x80;
    out.set(tail.subarray(1, 8), 9);

    return new UuidV7(out);
  }

  static fromBytes(bytes: Uint8Array): UuidV7 {
    if (bytes.length !== 16) {
      throw new Error(`UuidV7 must be 16 bytes, got ${bytes.length}`);
    }
    return new UuidV7(new Uint8Array(bytes));
  }

  static fromString(uuid: string): UuidV7 {
    if (!/^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/.test(uuid)) {
      throw new Error(`Invalid canonical UUID string: ${uuid}`);
    }
    const clean = uuid.replace(/-/g, "");
    const out = new Uint8Array(16);
    for (let i = 0; i < 16; i++) {
      out[i] = parseInt(clean.slice(i * 2, i * 2 + 2), 16);
    }
    const inst = new UuidV7(out);
    if (!inst.isValidV7()) {
      throw new Error(`UUID is not a valid RFC 9562 UUIDv7: ${uuid}`);
    }
    return inst;
  }

  isValidV7(): boolean {
    const ver = (this.bytes[6] >>> 4) & 0x0f;
    const variant = (this.bytes[8] >>> 6) & 0x03;
    return ver === 7 && variant === 2;
  }

  timestampMs(): number {
    const b = this.bytes;
    const hi = (b[0] << 8) | b[1];
    const lo = ((b[2] << 24) | (b[3] << 16) | (b[4] << 8) | b[5]) >>> 0;
    return hi * 0x100000000 + lo;
  }

  equals(other: UuidV7): boolean {
    for (let i = 0; i < 16; i++) {
      if (this.bytes[i] !== other.bytes[i]) return false;
    }
    return true;
  }

  toString(): string {
    const b = this.bytes;
    return (
      HEX[b[0]] + HEX[b[1]] + HEX[b[2]] + HEX[b[3]] + "-" +
      HEX[b[4]] + HEX[b[5]] + "-" +
      HEX[b[6]] + HEX[b[7]] + "-" +
      HEX[b[8]] + HEX[b[9]] + "-" +
      HEX[b[10]] + HEX[b[11]] + HEX[b[12]] + HEX[b[13]] + HEX[b[14]] + HEX[b[15]]
    );
  }
}
