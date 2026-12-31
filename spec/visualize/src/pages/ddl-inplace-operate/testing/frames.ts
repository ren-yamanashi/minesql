import { examples } from "../examples";
import { isOfIndex, type RowLogRecord, type Server, startServer } from "../server";
import { runAll } from "../simulate/run";
import type { Frame } from "../simulate/trace";
import type { Logged } from "./by-rules";

/** The rules of each step, in the order in which the step shows them. */
export const rulesOf = (frames: readonly Frame[]): string[] =>
  frames.map(({ rules: shown = [] }) =>
    shown.map(({ rule, part }) => (part === undefined ? rule : `${rule}/${part}`)).join(" "),
  );

export const framesOf = (title: string): Frame[] => {
  const example = examples.find((one) => one.title === title);
  if (example === undefined) throw new Error(`no example ${title}`);
  return runAll(example.server, example.operations);
};

export const lastOf = (frames: readonly Frame[]): Server => frames.at(-1)?.server ?? startServer();

/** A record in the form that the rules call for it in. */
export function toLogged(record: RowLogRecord): Logged {
  if (isOfIndex(record)) return { kind: record.kind, id: record.key, c: record.value };
  const { kind } = record;
  if (kind === "削除 (作り直し)") {
    const { key, value, by } = record.oldKey;
    return { kind, id: key, by, ...(value !== undefined && { c: value }) };
  }
  const row = { kind, id: record.row.key, c: record.row.value, by: record.row.by };
  if (kind === "挿入 (作り直し)" || record.oldKey === undefined) return row;
  return { ...row, old: { c: record.oldKey.value ?? 0, by: record.oldKey.by } };
}

export const loggedOf = ({ rowLog }: Server): Logged[] =>
  [...(rowLog?.blocks.flat() ?? []), ...(rowLog?.memory ?? [])].map((record) => toLogged(record));
