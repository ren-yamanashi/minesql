import type { ScaledItem } from "../ddl-log-operate/explanation";

export type Type = { kind: "INT" } | { kind: "VARCHAR"; length: number };

/** The rows that the page starts with: the values of `id`, `a` and `c`. */
export const FIRST_ROWS = [
  [10, 1, "x"],
  [20, 3, "yy"],
  [30, 2, "zzz"],
] as const;
export const MAX_ROWS = 6;
/** The primary keys of the table that a foreign key refers to. */
export const PARENTS: readonly number[] = [1, 2, 3];

export const VERSION_LIMIT = 3;
/** The most columns that a table has, with those that INSTANT has dropped. */
export const COLUMN_LIMIT = 6;
/** The largest record, in bytes. */
export const ROW_LIMIT = 8125;
export const MAX_CHANGES = 2;

/** The bytes of a character of utf8mb4 at most. */
export const MAX_BYTES_PER_CHARACTER = 4;
/** The lengths of VARCHAR that MODIFY COLUMN can name. */
export const LENGTHS = [10, 20, 63, 64] as const;
/** The types that ADD COLUMN can name. A record holds a column of the last one, but not two. */
export const ADDED_TYPES: readonly Type[] = [
  { kind: "INT" },
  { kind: "VARCHAR", length: 10 },
  { kind: "VARCHAR", length: 1500 },
];
export const MAX_NUMBER = 99;
/** The values of a VARCHAR, which every length holds. */
export const TEXTS: readonly string[] = ["x", "yy", "zz", "zzz"];

/** What this page leaves out or fixes, against the specification. */
export const scaled: readonly ScaledItem[] = [
  { name: "行バージョンの上限", real: "64", here: `${VERSION_LIMIT}` },
  {
    name: "カラムの数の上限",
    real: "1017",
    here: `${COLUMN_LIMIT}。右の規則の図の数値は、仕様のまま`,
  },
  {
    name: "変更の組み合わせ",
    real: "1 つの ALTER TABLE に、いくつでも書ける",
    here: `${MAX_CHANGES} つまで。同じカラムへの変更は、組み合わせられない`,
  },
  {
    name: "変更の種類",
    real: "ADD UNIQUE、テーブル名の変更、複数のカラムのインデックスなどもある",
    here: "省く。ADD COLUMN には、UNIQUE、主キー、AUTO_INCREMENT、カラムの位置を付けない。型の変更は、INT から VARCHAR(20) へだけにする",
  },
  {
    name: "変更できるカラム",
    real: "主キー、インデックス、外部キーのカラムにも、消す変更や型の変更を書ける",
    here: "主キー、インデックス、外部キーのカラムは消せない。主キーと外部キーのカラムは、型も長さも変えられない。外部キーは、インデックスのある INT のカラムにだけ足せる",
  },
  {
    name: "行と値",
    real: "行も値も自由に決められる",
    here: `行は ${MAX_ROWS} 件まで。VARCHAR の値は ${TEXTS.map((text) => `'${text}'`).join("、")} から選ぶので、VARCHAR を縮めても値は収まる`,
  },
  {
    name: "他のテーブル",
    real: "外部キーで、他のテーブルのカラムを参照する",
    here: `足す外部キーは、id が ${PARENTS.join("、")} の行だけを持つテーブル p を参照する。p と、t を参照するテーブルは描かない`,
  },
  {
    name: "レコードの中身",
    real: "レコードヘッダー、値の長さ、トランザクション ID、ロールバックポインタも持つ",
    here: "カラムの値と行バージョンだけを描く。位置は、描いたカラムだけを数える。行の最大の大きさは、描かない部分も足して計算する",
  },
  {
    name: "B+Tree",
    real: "レコードはページに分かれる。セカンダリインデックスも、B+Tree を持つ",
    here: "クラスタ化インデックスのレコードの並びだけを描く。セカンダリインデックスは、名前とカラムだけを書く",
  },
  {
    name: "インデックスの構築",
    real: "ADD INDEX でも、本体の段でエントリーを集めて並べ替え、一括ロードで B+Tree に入れる",
    here: "ADD INDEX は、1 つの時点にまとめる。途中は「シミュレーション (INPLACE)」で見られる",
  },
  {
    name: "作り直しの間の DML",
    real: "テーブルを作り直す間も、他のトランザクションが行を変えられる。変更は行ログに書き、新しいテーブルに適用する",
    here: "省く。行ログは空のままになる",
  },
  {
    name: "DDL ログ",
    real: "テーブルや B+Tree を作るときと名前を変えるときも、ロールバックしたら取り消す操作を記録する",
    here: "コミットしたら行う操作の記録だけを描く。途中のクラッシュは「シミュレーション (DDL ログ)」で見られる",
  },
  {
    name: "メタデータロック",
    real: "テーブルを使っている他のトランザクションが終わるのを待つ。LOCK 句も書ける",
    here: "省く。他のトランザクションは無い",
  },
  {
    name: "DELETE とパージ",
    real: "行を消すと、レコードに削除マークが付き、パージされるまで残る",
    here: "省く。空のテーブルは「空のテーブルから始める」で選ぶ",
  },
  {
    name: "制約の検査",
    real: "主キーの値の重複や、参照先に無い外部キーの値は、INSERT と UPDATE のエラーになる",
    here: "エラーになる値は選べない。主キーのカラムの更新も省く",
  },
];
