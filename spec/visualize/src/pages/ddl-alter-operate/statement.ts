import { ADDED_TYPES, LENGTHS, MAX_CHANGES, type Type } from "./scale";
import { type Column, currentColumns, idColumn, type Table, typeText } from "./server";

type Named = { name: string; column: string };
export type Change =
  | { kind: "add column"; column: string; type: Type }
  | { kind: "drop column"; column: string }
  | { kind: "rename column"; column: string; to: string }
  | { kind: "modify column"; column: string; type: Type }
  | ({ kind: "add index" | "drop index" | "add foreign key" | "drop foreign key" } & Named)
  | { kind: "add primary key"; columns: readonly string[] }
  | { kind: "drop primary key" };

export const ALGORITHMS = ["INSTANT", "INPLACE", "COPY"] as const;
export type Algorithm = (typeof ALGORITHMS)[number];

/** The ways to carry out a statement, with the two of INPLACE apart. */
export type Method = "instant" | "in-place" | "rebuild" | "copy";
export const METHOD_TEXTS: Record<Method, string> = {
  instant: "INSTANT",
  "in-place": "INPLACE (作り直さない)",
  rebuild: "INPLACE (作り直す)",
  copy: "COPY",
};
/** What the specification calls the table that a rebuild or COPY takes the place of. */
export const replacedTableText = (method?: Method): string => (method === "copy" ? "元のテーブル" : "古いテーブル");

/** The statement that the server works on, with what it has judged so far. */
export type Statement = {
  changes: readonly Change[];
  algorithm?: Algorithm;
  /** The way of each change alone, in the order of the changes. */
  verdicts: readonly Method[];
  method?: Method;
  error?: string;
  /** The place of the change that the error is about, unless it is about the whole. */
  wrong?: number;
};

export function changeText(change: Change): string {
  switch (change.kind) {
    case "add column":
      return `ADD COLUMN ${change.column} ${typeText(change.type)}`;
    case "drop column":
      return `DROP COLUMN ${change.column}`;
    case "rename column":
      return `RENAME COLUMN ${change.column} TO ${change.to}`;
    case "modify column":
      return `MODIFY COLUMN ${change.column} ${typeText(change.type)}`;
    case "add index":
      return `ADD INDEX ${change.name} (${change.column})`;
    case "drop index":
      return `DROP INDEX ${change.name}`;
    case "add primary key":
      return `ADD PRIMARY KEY (${change.columns.join(", ")})`;
    case "drop primary key":
      return "DROP PRIMARY KEY";
    case "add foreign key":
      return `ADD CONSTRAINT ${change.name} FOREIGN KEY (${change.column}) REFERENCES p (id)`;
    case "drop foreign key":
      return `DROP FOREIGN KEY ${change.name}`;
  }
}

export function statementText({ changes, algorithm }: Pick<Statement, "changes" | "algorithm">): string {
  const clauses = changes.map(changeText);
  if (algorithm !== undefined) clauses.push(`ALGORITHM=${algorithm}`);
  return `ALTER TABLE t ${clauses.join(", ")}`;
}

/** The names that the change uses. Two changes of one statement have none in common. */
function namesIn(change: Change): string[] {
  switch (change.kind) {
    case "rename column":
      return [change.column, change.to];
    case "add primary key":
      return [...change.columns];
    case "drop primary key":
      return [];
    case "add column":
    case "drop column":
    case "modify column":
      return [change.column];
    default:
      return [change.name, change.column];
  }
}

const COLUMN_NAMES = [..."bdefghjklmnoqrsuvw"];
const numbered = (letter: string): string[] => Array.from({ length: 20 }, (_, at) => `${letter}${at + 1}`);

/** The first of the names that neither the table nor the changes before use. */
function nextName(names: readonly string[], table: Table, before: readonly Change[]): string {
  const used = new Set([
    // The name of a dropped column is free, but two columns of one name would be hard to tell apart in the picture
    ...[...table.columns, ...table.indexes, ...table.foreignKeys].map(({ name }) => name),
    ...before.flatMap(namesIn),
  ]);
  const name = names.find((one) => !used.has(one));
  if (name === undefined) throw new Error("no name is left");
  return name;
}

function typeChanges({ name, type }: Column): Change[] {
  if (type.kind === "INT") return [{ kind: "modify column", column: name, type: { kind: "VARCHAR", length: 20 } }];
  return LENGTHS.filter((length) => length !== type.length).map((length) => ({
    kind: "modify column",
    column: name,
    type: { kind: "VARCHAR", length },
  }));
}

function changesOfColumn(table: Table, column: Column, before: readonly Change[]): Change[] {
  const { name, type } = column;
  const rename: Change = { kind: "rename column", column: name, to: nextName(COLUMN_NAMES, table, before) };
  const foreignKey = table.foreignKeys.find((one) => one.column === name);
  if (foreignKey !== undefined) return [rename, { kind: "drop foreign key", ...foreignKey }];
  const index = table.indexes.find((one) => one.column === name);
  if (table.primaryKey.includes(name))
    return index === undefined ? [rename] : [rename, { kind: "drop index", ...index }];
  const changes = [rename, ...typeChanges(column)];
  if (index !== undefined) {
    changes.push({ kind: "drop index", ...index });
    if (type.kind === "INT")
      changes.push({ kind: "add foreign key", name: nextName(numbered("f"), table, before), column: name });
    return changes;
  }
  changes.push({ kind: "drop column", column: name });
  // An index holds no value as long as the largest type of ADD COLUMN has
  if (type.kind === "INT" || type.length <= Math.max(...LENGTHS))
    changes.push({ kind: "add index", name: nextName(numbered("i"), table, before), column: name });
  return changes;
}

function changesOfPrimaryKey(table: Table): Change[] {
  const id = idColumn(table).name;
  const others = currentColumns(table).filter(({ name, type }) => type.kind === "INT" && name !== id);
  const keys = table.primaryKey.length > 1 ? [[id]] : others.map(({ name }) => [name, id]);
  const added = keys.map((columns): Change => ({ kind: "add primary key", columns }));
  return table.referenced === undefined ? [{ kind: "drop primary key" }, ...added] : added;
}

/** The changes that a statement on the table can have after the ones before. */
export function changesFor(table: Table, before: readonly Change[] = []): Change[] {
  if (before.length >= MAX_CHANGES) return [];
  const used = before.flatMap(namesIn);
  const added = nextName(COLUMN_NAMES, table, before);
  const changes: Change[] = [
    ...ADDED_TYPES.map((type): Change => ({ kind: "add column", column: added, type })),
    ...currentColumns(table).flatMap((column) => changesOfColumn(table, column, before)),
    ...changesOfPrimaryKey(table),
  ];
  const isSecondKey = ({ kind }: Change): boolean =>
    kind.endsWith("primary key") && before.some((one) => one.kind === kind);
  return changes.filter((change) => !isSecondKey(change) && !namesIn(change).some((name) => used.includes(name)));
}

export const canAlter = (table: Table, changes: readonly Change[]): boolean =>
  changes.length > 0 &&
  changes.every((change, at) =>
    changesFor(table, changes.slice(0, at)).some((one) => changeText(one) === changeText(change)),
  );
