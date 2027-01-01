import type { Change } from "./changes";
import { MATCHING_TYPES, MATCHING_TYPES_SHORT } from "./unlike-mysql";

/** The changes of the type, of the length, or of the attribute of a column. */
export const modifyColumn: readonly Change[] = [
  {
    id: "type",
    row: "`MODIFY COLUMN` による型の変更",
    way: "copy",
    made: "中間テーブル",
    exceptions: [
      "VARCHAR か VARBINARY の最大のバイト数を伸ばすだけの変更と、VARCHAR を VARBINARY に変える変更は、INPLACE で行うことがある",
      "外部キーのカラムか参照先のカラムの型を、合わない型に変えるときは、方式を決める前にエラーにする",
      "COPY で行うとき、外部キーの検査が有効なら、外部キーのカラムと、他のテーブルの外部キーが参照するカラムでは、エラーにする",
    ],
    exceptionRules: [
      { rule: "varchar-length" },
      { rule: "varchar-to-varbinary" },
      { rule: "modify-foreign-key-type" },
      { rule: "matching-types" },
      { rule: "copy-foreign-key-column" },
    ],
    rules: [],
    mysql: { short: MATCHING_TYPES_SHORT, differences: [MATCHING_TYPES] },
  },
  {
    id: "varbinary",
    row: "`MODIFY COLUMN` で `VARCHAR` を `VARBINARY` に変える変更",
    way: "in-place",
    exceptions: [
      "変更後のテーブルのインデックスのキーに、そのカラムが入っているときは、COPY で行う",
      "最大のバイト数を縮めるときと、255 バイト以下から 256 バイト以上に変わるときは、COPY で行う",
      "外部キーのカラムか参照先のカラムの型を、合わない型に変えるときは、方式を決める前にエラーにする",
    ],
    exceptionRules: [
      {
        rule: "varchar-to-varbinary",
        notes: [
          "例: VARCHAR(10) は、1 文字が最大 4 バイトなので、最大 40 バイト。VARBINARY(40) への変更は INPLACE で、VARBINARY(39) への変更は COPY で行う",
        ],
      },
      { rule: "varchar-length" },
      { rule: "modify-foreign-key-type" },
    ],
    rules: [],
  },
  {
    id: "varchar",
    row: "`MODIFY COLUMN` で `VARCHAR` か `VARBINARY` の最大のバイト数を伸ばすだけの変更",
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
    id: "auto-increment-attribute",
    row: "`MODIFY COLUMN` で `AUTO_INCREMENT` の属性を付けるか外す変更",
    way: "copy",
    made: "中間テーブル",
    exceptions: [
      "変更後のテーブルで、AUTO_INCREMENT のカラムが 2 つ以上になるか、それをキーの先頭に持つインデックスがなければ、エラーにする",
      "外部キーの検査が有効なら、外部キーのカラムと、他のテーブルの外部キーが参照するカラムでは、エラーにする",
      "属性を付ける変更で、値が 0 の行に振った値で一意のキーが重なれば、エラーにする",
    ],
    exceptionRules: [{ rule: "auto-increment-key" }, { rule: "copy-foreign-key-column" }],
    rules: [
      {
        rule: "give-auto-increment",
        notes: [
          "例: 主キー id が 0、10、20 の 3 行を持つテーブルで、id に属性を付けると、id は 1、10、20 になり、カウンタは 21 になる",
        ],
      },
    ],
  },
];
