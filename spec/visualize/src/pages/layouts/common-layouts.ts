import type { Field } from "./layout-model";

type CommonLayout = { name: string; base: string; fields: Field[] };

/**
 * The insides of the fields every page has, by the name of the field in the layout of the page. Only the specification
 * of the page has them, and it has no model to read them from. The test compares them with its tables.
 */
export const commonLayouts: Record<string, CommonLayout> = {
  ファイルヘッダー: {
    name: "ファイルヘッダーの欄",
    base: "ページの先頭",
    fields: [
      { name: "チェックサム", at: 0, size: 4, unit: "byte", meaning: "crc32 の値" },
      { name: "ページ番号", at: 4, size: 4, unit: "byte", meaning: "テーブルスペースの中のページ番号" },
      {
        name: "前のページ番号",
        at: 8,
        size: 4,
        unit: "byte",
        meaning: "同じレベルの前のページ (先頭のページではサーバーのバージョン)",
      },
      {
        name: "次のページ番号",
        at: 12,
        size: 4,
        unit: "byte",
        meaning: "同じレベルの次のページ (先頭のページではテーブルスペース形式のバージョン)",
      },
      {
        name: "Page LSN",
        at: 16,
        size: 8,
        unit: "byte",
        meaning: "ページを最後に変えた mini-transaction の終了 LSN",
      },
      {
        name: "ページ型",
        at: 24,
        size: 2,
        unit: "byte",
        meaning: "下のページ型の値",
        // The other types are of pages that are no node of a B+Tree
        values: { "17855": "インデックス" },
      },
      {
        name: "フラッシュ LSN",
        at: 26,
        size: 8,
        unit: "byte",
        meaning: "システムテーブルスペースの先頭のページだけが使う (ほかのページは 0)",
      },
      {
        name: "テーブルスペース ID",
        at: 34,
        size: 4,
        unit: "byte",
        meaning: "このページがあるテーブルスペースの ID",
      },
    ],
  },
  トレーラー: {
    name: "トレーラーの欄",
    base: "ページの末尾",
    fields: [
      { name: "チェックサム", at: -8, size: 4, unit: "byte", meaning: "ヘッダーのチェックサムと同じ値" },
      { name: "Page LSN の下位", at: -4, size: 4, unit: "byte", meaning: "ヘッダーの Page LSN の下位 4 バイト" },
    ],
  },
};
