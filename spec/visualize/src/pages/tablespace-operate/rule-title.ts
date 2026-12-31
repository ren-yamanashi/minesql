import { ruleOf } from "./model-text";

/** Short names of the rules this page shows that the model gives no name, having only their sentences. */
const TITLES: Record<string, string> = {
  "allocate-page": "払い出すページを決める順",
  "hint-replace": "extent 記述子が無いヒントの扱い",
  "reserve-margin": "予約の余裕の条件",
  "reserve-factor": "予約の割合",
  "frag-extent-source": "FREE_FRAG リストが空のとき",
  "frag-page-choice": "frag ページの選び方",
  "frag-sharing": "frag ページの extent を分け合う",
  "allocate-outside-file": "払い出すページがファイルの外のとき",
  "lend-search": "extent を専有する前に確かめること",
  "lendable-extent": "segment に貸せる extent",
  "refill-free-list": "FREE リストが空のとき",
  fill: "fill",
  "fill-extends-file": "fill がファイルを伸ばす条件",
  "free-page": "ページの解放",
  "free-check": "解放の前に確かめること",
  "free-btree-order": "B+Tree を消す順",
  "free-segment-step": "segment の解放の 1 回",
  "free-segment-header-free": "segment header のページが空きのとき",
  "free-segment-done": "inode が既に未使用のとき",
  "free-inode-page": "inode ページを解放する条件",
  "reserve-extents": "extent の予約",
  "reserve-by-single": "予約していない操作の要求",
  "reserve-small": "1 extent に満たないテーブルスペースの予約",
  "extend-ibd": "ファイルを伸ばす幅",
  "extend-size-round": "伸ばした後のページ数",
  "file-per-table": "テーブルごとにファイルを 1 つ作る",
  "initial-file-pages": "作ったファイルのページ数",
  "leading-pages": "テーブルスペースの先頭のページ",
  "first-page-versions": "先頭のページの、前後のページ番号の欄",
  "no-page-number": "ページ番号の「なし」",
  "inode-page-refill": "空きのある inode ページが無いとき",
  "unused-inode": "未使用の inode と segment ID",
  "leaf-segment-no-page": "リーフノード用の segment の最初のページ",
  "btree-segment-headers": "B+Tree の segment header の置き場所",
  "delete-tablespace": "テーブルの削除でのファイルの扱い",
  "default-directories": "ディレクトリの既定",
  "directory-config": "ディレクトリを決める設定",
  "open-by-found-path": "テーブルスペースを開くパス",
  "extend-system": "システムテーブルスペースを伸ばす幅",
  "extend-undo": "undo テーブルスペースを伸ばす幅",
  "extend-allocate": "伸ばす分の領域の確保",
  "extend-zero-fill": "確保した領域に書くもの",
};

export function ruleTitle(id: string): string {
  const rule = ruleOf(id);
  const title = TITLES[id] ?? (rule !== undefined && "name" in rule ? rule.name : undefined);
  if (title === undefined) throw new Error(`no title: ${id}`);
  return title;
}
