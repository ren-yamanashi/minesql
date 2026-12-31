import { COLUMN_LIMIT, PARENTS, ROW_LIMIT, type Type, VERSION_LIMIT } from "../scale";
import { type Server, type Value, valueOf } from "../server";
import type { Operation } from "../simulate/run";
import type { Change, Method } from "../statement";

type Known = { type: Type; addedAt: number };
type KnownRow = { version: number; values: Map<string, Value> };
export type Outcome = Method | "error" | undefined;
type Alter = Extract<Operation, { kind: "alter" }>;

const bytesOf = (type: Type): number => {
  if (type.kind === "INT") return 4;
  const bytes = type.length * 4;
  return bytes <= 255 ? bytes + 1 : bytes + 2;
};

/** What the change needs by itself, from the table of the methods. "column" is what INSTANT or a rebuild can do. */
function needOf(
  change: Change,
  columns: ReadonlyMap<string, Known>,
): "rename" | "column" | "in-place" | "rebuild" | "copy" {
  switch (change.kind) {
    case "rename column":
      return "rename";
    case "add column":
    case "drop column":
      return "column";
    case "add primary key":
    case "drop primary key":
      return "rebuild";
    case "add foreign key":
      return "copy";
    case "modify column": {
      const from = columns.get(change.column)?.type;
      if (from?.kind !== "VARCHAR" || change.type.kind !== "VARCHAR") return "copy";
      // 63 characters of 4 bytes are the most that one byte can tell the length of
      const isWider = from.length <= 63 && change.type.length > 63;
      return change.type.length < from.length || isWider ? "copy" : "in-place";
    }
    default:
      return "in-place";
  }
}

/** The table that the rules of the model call for, as rows of values by name, and not as the simulation has it. */
export class ByRules {
  columns: Map<string, Known>;
  rows = new Map<number, KnownRow>();
  version = 0;
  dropped = 0;
  outcome: Outcome;
  /** The rule with the case that decides what becomes of a column that is added or dropped, of COPY, or of an update. */
  decisive?: string;
  /** The columns of the indexes and of the foreign keys, by name. */
  indexes: Map<string, string>;
  foreignKeys: Map<string, string>;
  primaryKey: string[];
  private referenced?: string;
  private id = "id";

  constructor({ table }: Server) {
    this.columns = new Map(table.columns.map(({ name, type }) => [name, { type, addedAt: 0 }]));
    this.referenced = table.referenced;
    this.primaryKey = [...table.primaryKey];
    this.indexes = new Map(table.indexes.map(({ name, column }) => [name, column]));
    this.foreignKeys = new Map(table.foreignKeys.map(({ name, column }) => [name, column]));
    for (const row of table.rows) {
      const values = new Map(table.columns.map((column) => [column.name, valueOf(row, column).value]));
      this.rows.set(Number(values.get("id")), { version: 0, values });
    }
  }

  apply(operation: Operation): void {
    this.outcome = undefined;
    this.decisive = undefined;
    switch (operation.kind) {
      case "insert": {
        const values = new Map([...this.columns.keys()].map((name, at) => [name, operation.values[at]]));
        this.rows.set(Number(values.get(this.id)), { version: this.version, values });
        return;
      }
      case "update":
        this.update(operation);
        return;
      case "alter":
        this.outcome = this.outcomeOf(operation);
        if (this.outcome !== "error" && this.outcome !== undefined) this.alter(operation.changes, this.outcome);
        return;
      default:
    }
  }

  private update({ id, column, value }: Extract<Operation, { kind: "update" }>): void {
    const row = this.rows.get(id);
    const known = this.columns.get(column);
    if (row === undefined || known === undefined) throw new Error("nothing to update");
    const isThere = known.addedAt <= row.version;
    const isSame = typeof value === "number" || String(row.values.get(column)).length === value.length;
    if ([...this.columns.values()].some(({ addedAt }) => addedAt > row.version))
      this.decisive = `update-old-record/${isThere && isSame ? "cases.1" : "otherwise"}`;
    if (!isThere || !isSame) row.version = this.version;
    row.values.set(column, value);
  }

  private outcomeOf({ changes, algorithm }: Alter): Outcome {
    const kinds = changes.map(({ kind }) => kind);
    if (kinds.includes("add primary key") !== kinds.includes("drop primary key")) return "error";
    const added = changes.flatMap((change) => (change.kind === "add column" ? [change.type] : []));
    const visible = this.columns.size + added.length - kinds.filter((kind) => kind === "drop column").length;
    if (visible > COLUMN_LIMIT) return "error";
    const method = this.methodOf(changes, algorithm, added);
    if (method === undefined || method === "instant" || method === "in-place") return method ?? "error";
    const checked = [...this.foreignKeys.values(), this.referenced];
    if (method === "copy" && changes.some((one) => one.kind === "rename column" && checked.includes(one.column))) {
      this.decisive = "copy-foreign-key-column";
      return "error";
    }
    if (this.sizeAfter(changes) > ROW_LIMIT) return "error";
    const orphans = changes.some(
      (change) =>
        change.kind === "add foreign key" &&
        [...this.rows.values()].some(({ values }) => !PARENTS.includes(Number(values.get(change.column)))),
    );
    return orphans ? "error" : method;
  }

  private methodOf(changes: readonly Change[], algorithm: Alter["algorithm"], added: Type[]): Method | undefined {
    if (algorithm === "COPY") return "copy";
    const needs = new Set(changes.map((change) => needOf(change, this.columns)));
    if (needs.has("copy")) return algorithm === undefined ? "copy" : undefined;
    const isInstantKind = !needs.has("in-place") && !needs.has("rebuild");
    if (isInstantKind && !needs.has("column")) {
      const isReferenced = changes.some(
        (change) => change.kind === "rename column" && change.column === this.referenced,
      );
      if (!isReferenced) return "instant";
      return algorithm === "INSTANT" ? undefined : "in-place";
    }
    if (isInstantKind) {
      const now = this.sizeOf([...this.columns.values()].map(({ type }) => type));
      // In the order of the specification, which takes the first one
      const cases = [
        algorithm === "INPLACE",
        algorithm === undefined && this.rows.size === 0,
        this.columns.size + this.dropped + added.length > COLUMN_LIMIT,
        this.version === VERSION_LIMIT,
        now + added.reduce((sum, type) => sum + bytesOf(type), 0) > ROW_LIMIT,
      ];
      const isInstant = !cases.includes(true);
      this.decisive = `instant-fallback/${isInstant ? "otherwise" : `cases.${cases.indexOf(true) + 1}`}`;
      if (isInstant) return "instant";
      if (algorithm !== "INSTANT") return "rebuild";
      this.decisive = "instant-error";
      return undefined;
    }
    if (algorithm === "INSTANT") return undefined;
    return needs.has("rebuild") || needs.has("column") ? "rebuild" : "in-place";
  }

  /** The record header, the ID of the transaction and the roll pointer take 18 bytes, and a row version one. */
  private sizeOf(types: readonly Type[], version = this.version): number {
    return types.reduce((sum, type) => sum + bytesOf(type), 18 + Math.min(version, 1));
  }

  private sizeAfter(changes: readonly Change[]): number {
    const types = new Map([...this.columns].map(([name, { type }]) => [name, type]));
    for (const change of changes) {
      if (change.kind === "drop column") types.delete(change.column);
      if (change.kind === "add column" || change.kind === "modify column") types.set(change.column, change.type);
    }
    return this.sizeOf([...types.values()], 0);
  }

  private alter(changes: readonly Change[], method: Method): void {
    const isInstant = method === "instant";
    const isAnew = method === "rebuild" || method === "copy";
    if (isInstant && changes.some(({ kind }) => kind !== "rename column")) this.version += 1;
    for (const change of changes) this.change(change, isInstant);
    if (!isAnew) return;
    this.version = 0;
    this.dropped = 0;
    for (const known of this.columns.values()) known.addedAt = 0;
    for (const row of this.rows.values()) row.version = 0;
  }

  private change(change: Change, isInstant: boolean): void {
    switch (change.kind) {
      case "add column":
        this.columns.set(change.column, { type: change.type, addedAt: isInstant ? this.version : 0 });
        for (const { values } of this.rows.values()) values.set(change.column, change.type.kind === "INT" ? 0 : "");
        return;
      case "drop column":
        this.columns.delete(change.column);
        for (const { values } of this.rows.values()) values.delete(change.column);
        if (isInstant) this.dropped += 1;
        return;
      case "rename column":
        this.rename(change.column, change.to);
        return;
      case "modify column": {
        const known = this.columns.get(change.column);
        if (known === undefined) throw new Error(`no column: ${change.column}`);
        if (known.type.kind !== change.type.kind)
          for (const { values } of this.rows.values()) values.set(change.column, String(values.get(change.column)));
        known.type = change.type;
        return;
      }
      case "add index":
        this.indexes.set(change.name, change.column);
        return;
      case "drop index":
        this.indexes.delete(change.name);
        return;
      case "add foreign key":
        this.foreignKeys.set(change.name, change.column);
        return;
      case "drop foreign key":
        this.foreignKeys.delete(change.name);
        return;
      case "add primary key":
        this.primaryKey = [...change.columns];
        return;
      default:
    }
  }

  private rename(from: string, to: string): void {
    const nameOf = (name: string): string => (name === from ? to : name);
    this.columns = new Map([...this.columns].map(([name, known]) => [nameOf(name), known]));
    for (const row of this.rows.values())
      row.values = new Map([...row.values].map(([name, value]) => [nameOf(name), value]));
    this.id = nameOf(this.id);
    this.primaryKey = this.primaryKey.map(nameOf);
    for (const keys of [this.indexes, this.foreignKeys])
      for (const [key, column] of keys) keys.set(key, nameOf(column));
    if (this.referenced !== undefined) this.referenced = nameOf(this.referenced);
  }
}
