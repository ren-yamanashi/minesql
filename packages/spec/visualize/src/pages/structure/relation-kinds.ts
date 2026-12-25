export type LineKindName = "composition" | "aggregation" | "association" | "dependency" | "mention" | "unknown";

export type LineEnd = "none" | "normal" | "vee" | "diamond" | "odiamond";

export type LineKind = {
  label: string;
  meaning: string;
  /** Stands in for the label of a relation that the model gives none. */
  verb: string;
  line: "solid" | "dashed" | "dotted";
  tail: LineEnd;
  head: LineEnd;
  color: "slate" | "sky" | "amber";
};

export const lineKinds: Record<LineKindName, LineKind> = {
  composition: {
    label: "合成",
    meaning: "菱形の側が持ち、消えると相手も消える",
    verb: "持つ",
    line: "solid",
    tail: "diamond",
    head: "vee",
    color: "slate",
  },
  aggregation: {
    label: "集約",
    meaning: "菱形の側が持つが、相手とは寿命が違う",
    verb: "持つ",
    line: "solid",
    tail: "odiamond",
    head: "vee",
    color: "slate",
  },
  association: {
    label: "関連",
    meaning: "矢印の先の場所を、番号や位置で指す",
    verb: "指す",
    line: "solid",
    tail: "none",
    head: "vee",
    color: "slate",
  },
  dependency: {
    label: "依存",
    meaning: "矢印の先を使う (呼び出す、読む)",
    verb: "使う",
    line: "dashed",
    tail: "none",
    head: "vee",
    color: "slate",
  },
  mention: {
    label: "記録",
    meaning: "矢印の先についての数 (個数、大きさ、変更回数) を値として持つ",
    verb: "記録する",
    line: "dotted",
    tail: "none",
    head: "vee",
    color: "sky",
  },
  unknown: {
    label: "種類が未定",
    meaning: "モデルにはあるが、種類をまだ決めていない関係",
    verb: "関係する",
    line: "solid",
    tail: "none",
    head: "normal",
    color: "amber",
  },
};

type RelationKind = { kind: LineKindName; reason: string };

/** The model has no kinds of relations, so they are given here, by relation id, from the lines each relation cites. */
export const relationKinds: Record<string, RelationKind> = {
  "index-root": {
    kind: "composition",
    reason: "インデックスは 1 つの B+Tree で、解放すると全ノードのページを返す (11〜12、35〜36 行)",
  },
  "node-siblings": {
    kind: "association",
    reason: "前後のノードのページ番号を持つ (42 行)",
  },
  "node-records": {
    kind: "composition",
    reason: "レコードはノードに置いた物理形式で、ノードのページの中にある (55 行)",
  },
  "record-child": {
    kind: "association",
    reason: "ノードポインタが子ノードのページ番号を持つ (61 行)",
  },
  "cursor-record": {
    kind: "association",
    reason: "カーソルはノード上のレコードの位置 (62 行)",
  },
  "persistent-cursor": {
    kind: "aggregation",
    reason:
      "カーソルを 1 つ持つが、カーソルは 1 つの操作の間だけ、永続カーソルは mini-transaction をまたいで存在する (62〜65 行)",
  },
  "open-table-cursor": { kind: "dependency", reason: "行の読み書きでカーソルを使う (83 行)" },
  "open-table-persistent": { kind: "dependency", reason: "行の読み書きで永続カーソルを使う (84 行)" },
  "purge-cursor": { kind: "dependency", reason: "削除マークつきのレコードを消すためにカーソルを使う (17、85 行)" },
  "ddl-index": { kind: "dependency", reason: "インデックスの作成・解放・構築を行う (86 行)" },
  "statistics-node": { kind: "dependency", reason: "リーフノードをサンプリングする (21、87 行)" },
  "dictionary-index": { kind: "association", reason: "定義がルートノードのページ番号を持つ (95 行)" },
  "optimizer-index": { kind: "dependency", reason: "区間の行数の見積もりを要求する (525 行)" },
  "record-next": { kind: "association", reason: "レコードヘッダーに次のレコードへのオフセットを持つ (52、56 行)" },
  "slot-owned-records": {
    kind: "aggregation",
    reason: "所有するが、スロットを分けたり均したりすると、レコードはそのままで所有するスロットが替わる (106〜116 行)",
  },
  "slot-owner": { kind: "association", reason: "所有者のオフセットを持つ (109 行)" },
  "page-header-slots": { kind: "mention", reason: "スロットの数を持つ (44 行)" },
  "page-header-record-count": { kind: "mention", reason: "レコードの数を持つ (44 行)" },
  "page-header-last-insert": { kind: "association", reason: "最後に挿入したレコードのオフセットを持つ (180 行)" },
  "page-header-free-list-head": { kind: "association", reason: "リストの先頭のレコードのオフセットを持つ (178 行)" },
  "page-header-free-list-size": { kind: "mention", reason: "リストにあるレコードの大きさの合計を持つ (179 行)" },
  "free-list-records": {
    kind: "aggregation",
    reason: "削除したレコードの領域を繋ぐが、挿入が再利用するとリストから外れる (125〜126 行)",
  },
  "btree-tablespace": { kind: "dependency", reason: "ページの確保と解放を任せる (5、11〜12 行)" },
  "btree-buffer": { kind: "dependency", reason: "ページの読み書きを任せる (5 行)" },
  "saved-position-buffer": {
    kind: "mention",
    reason: "バッファプールがページごとに持つ変更回数を控える (360〜361 行)",
  },
  "persistent-cursor-mini-transaction": {
    kind: "dependency",
    reason: "保存した位置を次の mini-transaction で復元する (64〜65 行)",
  },
  "btree-mini-transaction": { kind: "dependency", reason: "位置を保存してコミットする (391〜392、457 行)" },
};
