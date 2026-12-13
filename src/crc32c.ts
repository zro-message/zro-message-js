/**
 * Fast Castagnoli CRC32C implementation (polynomial 0x82F63B78).
 * Zero native dependencies — identical behavior on Node.js and Bun.
 */
const CRC32C_TABLE = new Uint32Array(256);
for (let i = 0; i < 256; i++) {
  let c = i;
  for (let k = 0; k < 8; k++) {
    c = (c & 1) !== 0 ? (0x82f63b78 ^ (c >>> 1)) >>> 0 : c >>> 1;
  }
  CRC32C_TABLE[i] = c;
}

export function crc32c(data: Uint8Array, initial = 0): number {
  let crc = (~initial) >>> 0;
  for (let i = 0; i < data.length; i++) {
    crc = (CRC32C_TABLE[(crc ^ data[i]) & 0xff] ^ (crc >>> 8)) >>> 0;
  }
  return (~crc) >>> 0;
}
