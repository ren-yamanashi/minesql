import { isRecord, text } from "../c4/yaml-values.ts";

/** A block of a stack: what it is (`label`, left out where the specification does not say), and its status. */
export interface StackBlock {
  label?: string;
  status: string;
}

/**
 * The words of a stack drawn at each step: what its top and its bottom are, what an empty stack says, the marks of the
 * block pushed and of the block popped at a step, and the status of a block drawn marked (with a color and a mark).
 */
export interface StackWords {
  top: string;
  bottom: string;
  empty: string;
  pushed: string;
  popped: string;
  marked: string;
}

const wordKeys = ["top", "bottom", "empty", "pushed", "popped", "marked"] as const;

export function stackWords(value: unknown, where: string): StackWords {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  const unknownKeys = Object.keys(value).filter((key) => !(wordKeys as readonly string[]).includes(key));
  if (unknownKeys.length > 0) throw new Error(`${where}: unknown keys ${unknownKeys.join(", ")}`);
  const words = Object.fromEntries(wordKeys.map((key) => [key, text(value[key], `${where} ${key}`)]));
  return words as unknown as StackWords;
}

/** The blocks of a stack from the bottom to the top. */
export function stackState(value: unknown, where: string): StackBlock[] {
  if (!Array.isArray(value)) throw new Error(`${where}: not a list of blocks from the bottom`);
  return value.map((block, index) => {
    const at = `${where} ${index}`;
    if (!isRecord(block)) throw new Error(`${at}: not a mapping`);
    const unknownKeys = Object.keys(block).filter((key) => key !== "label" && key !== "status");
    if (unknownKeys.length > 0) throw new Error(`${at}: unknown keys ${unknownKeys.join(", ")}`);
    const status = text(block["status"], `${at} status`);
    return block["label"] === undefined ? { status } : { label: text(block["label"], `${at} label`), status };
  });
}
