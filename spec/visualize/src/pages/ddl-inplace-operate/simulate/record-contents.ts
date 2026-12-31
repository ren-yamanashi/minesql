import { DDL, models } from "../../../model/model";
import { isOfIndex, type LoggedRow, type NewKey, type RebuildRecord, type RowLogRecord } from "../server";

export type Field = { name: string; size: number; value: string };

// The type inferred from the JSON is that of another module's layouts
const layouts = models[DDL].layouts as unknown as Record<string, { fields: readonly { name: string }[] }>;

/** The names of the fields in the order in which a record has them, as the model gives them. */
export const FIELDS: readonly string[] = layouts["row-log-record"].fields.map(({ name }) => name);

const INT = 4;
const TRANSACTION_ID = 6;
const ROLL_POINTER = 7;
// The columns are all INT NOT NULL, which take neither a length nor a bit for NULL
const LENGTHS = 0;

type Bytes = Omit<Field, "name">;
const byteOf = (value: string): Bytes => ({ size: 1, value });
const lengthsOf = byteOf(`${LENGTHS} (可変長のカラムも、NULL を許すカラムも無い)`);

const keyBytes = ({ key, value, by }: NewKey): Bytes => ({
  size: LENGTHS + (value === undefined ? INT : 2 * INT) + TRANSACTION_ID + ROLL_POINTER,
  value: `${value === undefined ? "" : `c ${value}、`}id ${key}、トランザクション ID ${by}、ロールバックポインタ`,
});
/** The row is that of the old table, which has no added column yet. */
const rowBytes = ({ key, value, by }: LoggedRow): Bytes => ({
  size: LENGTHS + 2 * INT + TRANSACTION_ID + ROLL_POINTER,
  value: `id ${key}、トランザクション ID ${by}、ロールバックポインタ、c ${value}`,
});

const CODES = { "挿入 (作り直し)": "0x41", "更新 (作り直し)": "0x42", "削除 (作り直し)": "0x43" } as const;

function rebuildBytes(record: RebuildRecord): Record<string, Bytes> {
  const oldKey = "oldKey" in record ? record.oldKey : undefined;
  return {
    種類: byteOf(`${CODES[record.kind]} ${record.kind}`),
    ...(oldKey && { 主キーの長さの部分の大きさ: lengthsOf, 主キー: keyBytes(oldKey) }),
    ...("row" in record && { 長さの部分の大きさ: lengthsOf, レコード: rowBytes(record.row) }),
  };
}

function indexBytes({ kind, value, key, by }: Extract<RowLogRecord, { key: number }>): Record<string, Bytes> {
  return {
    種類: byteOf(`${kind === "挿入" ? "0x61" : "0x62"} ${kind} (インデックスの作成)`),
    ...(by !== undefined && { "トランザクション ID": { size: TRANSACTION_ID, value: `${by}` } }),
    長さの部分の大きさ: lengthsOf,
    レコード: { size: LENGTHS + 2 * INT, value: `c ${value}、id ${key}` },
  };
}

/** The fields that the record has, with their sizes in bytes. */
export function contentsOf(record: RowLogRecord): Field[] {
  const bytes = isOfIndex(record) ? indexBytes(record) : rebuildBytes(record);
  return FIELDS.flatMap((name) => (bytes[name] === undefined ? [] : [{ name, ...bytes[name] }]));
}
