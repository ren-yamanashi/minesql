import { BLOCK, LIMIT } from "../scale";
import type { Statement } from "../server";
import type { Version } from "./rows";

/** What a record of the row log says, by the columns of the row, and by those of the old primary key. */
export type Logged = { kind: string; id: number; c?: number; by?: number; old?: { c: number; by: number } };

export const REBUILDS: readonly Statement[] = ["add column", "add column and unique index", "change primary key"];
export const UNIQUE: readonly Statement[] = ["add unique index", "add column and unique index"];

/** Rules `spill-row-log` and `row-log-limit`: the records in the file, and those in the memory. */
export function blocksOf(records: readonly Logged[]): { file: Logged[][]; memory: Logged[] } {
  const all = Array.from({ length: Math.ceil(records.length / BLOCK) }, (_, at) =>
    records.slice(at * BLOCK, (at + 1) * BLOCK),
  );
  const full = Math.floor(records.length / BLOCK);
  if (full >= LIMIT) return { file: all.slice(0, LIMIT - 1), memory: [] };
  return { file: all.slice(0, full), memory: all[full] ?? [] };
}

/** Rule `apply-by-record`: the entries with the records of an index creation. */
export function withRecords(entries: ReadonlySet<string>, records: readonly Logged[]): Set<string> {
  const applied = new Set(entries);
  for (const { kind, c, id } of records) {
    if (kind === "挿入") applied.add(`(${c}, ${id})`);
    else applied.delete(`(${c}, ${id})`);
  }
  return applied;
}

/** Rules `row-log-records` and `old-primary-key`. */
export function recordsOf(
  statement: Statement,
  id: number,
  old: Version | undefined,
  now: Version | undefined,
): Logged[] {
  if (!REBUILDS.includes(statement)) {
    const deleted = old === undefined ? [] : [{ kind: "削除", id, c: old.value }];
    return now === undefined ? deleted : [...deleted, { kind: "挿入", id, c: now.value }];
  }
  const before = old !== undefined && statement === "change primary key" && { c: old.value, by: old.by };
  if (now === undefined) return [{ kind: "削除 (作り直し)", id, by: old?.by, ...(before && { c: before.c }) }];
  const row = { id, c: now.value, by: now.by };
  if (old === undefined) return [{ kind: "挿入 (作り直し)", ...row }];
  return [{ kind: "更新 (作り直し)", ...row, ...(before && { old: before }) }];
}
