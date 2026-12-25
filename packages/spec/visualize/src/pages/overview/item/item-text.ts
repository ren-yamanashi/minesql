import type { Quantity, Reason, Sources } from "./items";

const operators: Record<string, string> = { "!=": "≠", ">=": "≥", "<=": "≤", "-": "−", "*": "×", "/": "÷" };

const reasonNames: Record<string, string> = {
  because: "理由",
  purpose: "目的",
  use: "用途",
  consequence: "帰結",
};

export function quantityText({ subject, op, value, unit }: Quantity): string {
  const amount = unit === undefined ? `${value}` : `${value} ${unit}`;
  if (op === "~") return `${subject}が ${amount} に近づく`;
  return `${subject} ${operators[op] ?? op} ${amount}`;
}

export function reasonName(reason: Reason): string {
  return reasonNames[reason.kind] ?? reason.kind;
}

/** Line numbers with runs joined, e.g. [3, 4, 9] as "3-4, 9". */
export function linesText(lines: number[]): string {
  const runs: [number, number][] = [];
  for (const line of [...lines].sort((a, b) => a - b)) {
    const last = runs.at(-1);
    if (last !== undefined && line === last[1] + 1) last[1] = line;
    else runs.push([line, line]);
  }
  return runs.map(([first, end]) => (first === end ? `${first}` : `${first}-${end}`)).join(", ");
}

export function sourceText(sources: Sources): string {
  return [sources]
    .flat()
    .map((source) => `「${source.section}」${linesText(source.lines)} 行目`)
    .join("、");
}
