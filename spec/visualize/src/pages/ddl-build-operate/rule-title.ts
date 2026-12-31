/** Short names of the rules this page shows, most of which the model gives no name, having only their sentences. */
const TITLES: Record<string, string> = {
  "write-sorted-run": "並べ替え済みの並びを書く時点",
  "build-memory": "エントリーを集めるメモリの大きさ",
  "build-share": "スレッドとインデックスで割った値",
  "build-io-buffer": "入出力のバッファの大きさ",
  "merge-runs": "並べ替え済みの並びのマージ",
  "add-node-pointer": "親のレベルに入れるノードポインタ",
  "copy-to-root": "ルートのページへのコピー",
  "build-threads": "走査と構築のスレッド",
  "keep-scan-order": "主キーの順が変わらない作り直し",
  "bulk-load-no-redo": "一括ロードと redo ログ",
  "fill-factor": "ページを埋める割合",
  "next-page": "次のページに移る条件",
  "reserved-space": "空けておく量",
  "build-defaults": "インデックスの構築の設定の既定",
  "build-file-directory": "一時ファイルを置くディレクトリ",
  "build-config": "インデックスの構築の設定",
};

export function ruleTitle(id: string): string {
  const title = TITLES[id];
  if (title === undefined) throw new Error(`no title: ${id}`);
  return title;
}
