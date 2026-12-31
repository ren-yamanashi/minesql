import type { Difference } from "../buffer-questions/tables";
import { places } from "../ddl-questions/places";
import { LARGER_ROW, MATCHING_TYPES, MATCHING_TYPES_SHORT, NO_PROMOTION, NOT_HAD } from "./unlike-mysql";

const { ruleOf } = places.rules;

/** How the storage engine makes a change of a table, with the two ways of INPLACE apart. */
export type Way = "instant" | "in-place" | "rebuild" | "copy";

/** A rule with what a reader needs beside its text. */
export type Named = { rule: string; part?: string; notes?: string[] };

export type Change = {
  id: string;
  /** The key of the row of the rule `alter-method`. A change that MineSQL does not have is in no row. */
  row?: string;
  way?: Way;
  made?: string;
  /** What the change frees instead of making something. */
  freed?: string;
  /** When the change takes another way, short enough for the table. */
  exceptions: string[];
  exceptionRules: Named[];
  rules: Named[];
  /** What MySQL does in another way: in short for the table, then thing by thing. */
  mysql?: { short: string; differences: Difference[] };
};

function rowsOfMethods() {
  const rule = ruleOf("alter-method");
  if (rule?.shape !== "lookup") throw new Error("no lookup: alter-method");
  return rule.rows;
}

const rows = rowsOfMethods();

/** The way of the change as the model states it. */
export const methodOf = (key: string): string | undefined => rows.find((row) => row.key[0] === key)?.value[0];

export const rowKeys: readonly string[] = rows.map(({ key }) => key[0]);

/** What happens to the rows of the table, whichever change takes the way. */
export const rowsOf: Readonly<Record<Way, string>> = {
  instant: "書き換えない",
  "in-place": "書き換えない",
  rebuild: "すべての行を新しいテーブルに入れる",
  copy: "すべての行を中間テーブルにコピーする",
};

export const changes: readonly Change[] = [
  {
    id: "column",
    row: "`ADD COLUMN` / `DROP COLUMN` / `RENAME COLUMN`",
    way: "instant",
    exceptions: [
      "ADD COLUMN と DROP COLUMN は、テーブルが空のときや、カラムの数などの上限に当たるときは、INPLACE でテーブルを作り直す",
      "作り直した後のテーブルでも、行の最大の大きさが上限を超えるときは、エラーにする",
      "INSTANT で消したカラムを除いても、カラムの数が上限の 1017 を超えるときは、どの方式でもエラーにする",
      "RENAME COLUMN は、他のテーブルの外部キーがそのカラムを参照していれば、INPLACE で行う",
      "DROP COLUMN は、外部キーのカラムか、外部キーが参照するカラムを消すなら、エラーにする",
    ],
    exceptionRules: [
      {
        rule: "instant-fallback",
        notes: [
          "テーブルが空のときに作り直すのは、行バージョンを進めないため",
          "カラムの数の例: 今のカラムが 1000 で、INSTANT で消したカラムが 17 なら、1 つ足すと 1018 になり、上限を超える",
          "行バージョンの上限は 64",
          "行の最大の大きさは、すべてのカラムを最大長にしたレコードの大きさで、ヘッダーと隠しカラムを含む。上限は、ページサイズが 16 KB なら 8125 バイト",
        ],
      },
      { rule: "visible-column-limit" },
      { rule: "instant-error" },
      { rule: "rename-referenced-column" },
      { rule: "drop-foreign-key-column" },
    ],
    rules: [{ rule: "instant-definition" }, { rule: "bump-row-version" }],
    mysql: {
      short: LARGER_ROW,
      differences: [
        {
          item: "INSTANT にする、行の最大の大きさの上限",
          mysql: LARGER_ROW,
          minesql: "テーブルの作成と同じ上限にし、超えうるときは INSTANT にしない",
        },
      ],
    },
  },
  {
    id: "add-index",
    row: "`ADD INDEX` / `ADD UNIQUE`",
    way: "in-place",
    made: "インデックスの B+Tree",
    exceptions: [],
    exceptionRules: [],
    rules: [],
    mysql: {
      short: "足した UNIQUE キーが主キーに昇格するときは、INPLACE でテーブルを作り直す",
      differences: [
        {
          item: "足した UNIQUE キーが主キーに昇格するとき",
          mysql: "INPLACE で、テーブルを作り直す",
          minesql: NO_PROMOTION,
        },
      ],
    },
  },
  {
    id: "drop-index",
    row: "`DROP INDEX`",
    way: "in-place",
    freed: "消すインデックスの B+Tree を解放する",
    exceptions: [],
    exceptionRules: [],
    rules: [],
    mysql: {
      short: "主キーに昇格した UNIQUE キーを消すだけなら、COPY で行う",
      differences: [{ item: "主キーに昇格した UNIQUE キーを消すだけの変更", mysql: "COPY", minesql: NO_PROMOTION }],
    },
  },
  {
    id: "add-primary-key",
    row: "`ADD PRIMARY KEY`",
    way: "rebuild",
    made: "新しいテーブル",
    exceptions: ["DROP PRIMARY KEY を同時に指定しなければ、エラーにする"],
    exceptionRules: [{ rule: "add-primary-key" }],
    rules: [],
  },
  {
    id: "drop-primary-key",
    row: "`DROP PRIMARY KEY`",
    way: "rebuild",
    made: "新しいテーブル",
    exceptions: ["ADD PRIMARY KEY を同時に指定しなければ、エラーにする"],
    exceptionRules: [{ rule: "drop-primary-key" }],
    rules: [],
    mysql: {
      short: "DROP PRIMARY KEY だけを指定してもエラーにせず、COPY で行う",
      differences: [
        {
          item: "DROP PRIMARY KEY だけを指定したとき",
          mysql: "COPY で行う。NULL を許さない UNIQUE キーを主キーに昇格させ、なければ隠しクラスタ化インデックスを作る",
          minesql: "エラーにする",
        },
      ],
    },
  },
  {
    id: "type",
    row: "`MODIFY COLUMN` による型の変更",
    way: "copy",
    made: "中間テーブル",
    exceptions: [
      "VARCHAR の最大のバイト数を伸ばすだけの変更は、INPLACE で行うことがある",
      "外部キーのカラムか参照先のカラムの型を、合わない型に変えるときは、方式を決める前にエラーにする",
      "COPY で行うとき、外部キーの検査が有効なら、外部キーのカラムと、他のテーブルの外部キーが参照するカラムでは、エラーにする",
    ],
    exceptionRules: [
      { rule: "varchar-length" },
      { rule: "modify-foreign-key-type" },
      { rule: "matching-types" },
      { rule: "copy-foreign-key-column" },
    ],
    rules: [],
    mysql: { short: MATCHING_TYPES_SHORT, differences: [MATCHING_TYPES] },
  },
  {
    id: "varchar",
    row: "`MODIFY COLUMN` で VARCHAR の最大のバイト数を伸ばすだけの変更",
    way: "in-place",
    exceptions: [
      "最大のバイト数が 255 バイト以下から 256 バイト以上に変わるときは、COPY で行う",
      "COPY で行うとき、外部キーの検査が有効なら、外部キーのカラムと、他のテーブルの外部キーが参照するカラムでは、エラーにする",
    ],
    exceptionRules: [
      {
        rule: "varchar-length",
        notes: [
          "INPLACE にしないときは、型の変更と同じく COPY で行う",
          "256 バイト以上に変わるときに INPLACE にしないのは、長さを表すバイト数が変わるため",
          "変更前から 256 バイト以上なら、伸ばすだけの変更は INPLACE で行う",
        ],
      },
      { rule: "copy-foreign-key-column" },
    ],
    rules: [],
  },
  {
    id: "add-foreign-key",
    row: "`ADD FOREIGN KEY`",
    way: "copy",
    made: "中間テーブル",
    exceptions: ["外部キーのカラムと参照先のカラムの型が合わなければ、エラーにする"],
    exceptionRules: [{ rule: "foreign-key-types" }, { rule: "define-foreign-key-types" }, { rule: "matching-types" }],
    rules: [{ rule: "add-foreign-key", notes: ["理由: MineSQL は、外部キーの検査を無効にする設定を持たないため"] }],
    mysql: {
      short: "外部キーの検査を無効にしたときだけ、INPLACE にできる",
      differences: [
        {
          item: "外部キーの検査を無効にする設定",
          mysql: "無効にしたときだけ、INPLACE にできる",
          minesql: "設定を持たないので、常に COPY で行う",
        },
        MATCHING_TYPES,
      ],
    },
  },
  {
    id: "drop-foreign-key",
    row: "`DROP FOREIGN KEY`",
    way: "in-place",
    exceptions: [],
    exceptionRules: [],
    rules: [],
  },
  {
    id: "nullability",
    exceptions: [],
    exceptionRules: [],
    rules: [{ rule: "no-nullability-change", notes: ["理由: NULL を持たないため"] }],
    mysql: {
      short: "INPLACE でテーブルを作り直すか、COPY で行う",
      differences: [
        {
          item: "NULL を許すかどうかだけを変える変更",
          mysql: "INPLACE で、テーブルを作り直す",
          minesql: NOT_HAD,
          isAbsent: true,
        },
        {
          item: "strict モードでないときに、NULL を許さない定義にする変更",
          mysql: "COPY",
          minesql: NOT_HAD,
          isAbsent: true,
        },
        {
          item: "主キーに昇格した UNIQUE キーのカラムに、NULL を許す変更",
          mysql: "COPY",
          minesql: NOT_HAD,
          isAbsent: true,
        },
      ],
    },
  },
];
