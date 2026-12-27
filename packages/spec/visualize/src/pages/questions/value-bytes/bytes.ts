const hex = (byte: number): string => byte.toString(16).toUpperCase().padStart(2, "0");

/** A signed INT as a record holds it: big endian, with the sign bit flipped. */
export function intBytes(value: number): string[] {
  const flipped = (value ^ 0x80000000) >>> 0;
  return [24, 16, 8, 0].map((shift) => hex((flipped >>> shift) & 0xff));
}

/** A string as utf8mb4 writes it. */
export const textBytes = (text: string): string[] => Array.from(new TextEncoder().encode(text), hex);

/** The length of a value as the array of lengths holds it, in the order of the addresses, before the origin. */
export function lengthBytes(length: number, max: number): string[] {
  if (max <= 255 || length <= 127) return [hex(length)];
  return [hex(length & 0xff), hex(0x80 | (length >> 8))];
}
