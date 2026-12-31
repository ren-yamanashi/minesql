import { ruleOf } from "./model-text";

/** Short names of the rules on this page that the model gives no name, having only their sentences. */
const TITLES: Record<string, string> = {
  "pass-definition": "テーブルを開くときに渡すもの",
  "build-format": "内部形式の組み立て",
  "exclusive-open-table": "ステートメントが使う開いたテーブル",
  "keep-in-table-cache": "使い終えた開いたテーブルの行き先",
  "open-when-no-unused": "開く操作を要求するとき",
  "reset-after-take": "テーブルキャッシュから取った後のリセット",
  "reset-before-return": "テーブルキャッシュに返す前のリセット",
  "bind-to-transaction": "ステートメントの始まりと終わりの知らせ",
  autocommit: "BEGIN の外のステートメントのコミット",
  "start-transaction": "トランザクションを始めるとき",
  "consistent-read": "Consistent Read のバージョンの選び方",
  "locking-read": "ロック読み取りの行ロック",
  "search-by-key-and-move": "インデックスの検索に使う操作",
  "move-without-limit": "次の行を読む操作と前の行を読む操作が返す行",
  "prefetch-rows": "行の先読み",
  "return-stored-row": "溜めた行が残っているときの呼び出し",
  "fill-target": "先読みした行を溜める先",
  "prefetch-reads": "先読みする読み取り",
  "cache-fill-start": "8 行分のキャッシュに溜め始める時点",
  "buffer-fill-start": "レコードバッファに溜め始める時点",
  "fill-until-full": "溜める呼び出しで読む量",
  "first-row": "溜める呼び出しの、最初の行の扱い",
  "stop-filling": "溜めるのを止めるとき",
  "stopped-call-result": "溜めるのを止めた呼び出しが返すもの",
  "cursor-after-fill": "溜める呼び出しの後の、カーソルの位置",
  "cursor-before-unmatched": "探したキーと一致しないレコードで止まった後の、カーソルの位置",
  "forget-cursor": "範囲の終わりを越えて止まった後の、カーソルの位置",
  "discard-stored-rows": "溜めた行を捨てる操作",
  "cache-ignores-range-end": "8 行分のキャッシュと範囲の終わり",
  "give-record-buffer": "レコードバッファを渡すか",
  "record-buffer-size": "レコードバッファの大きさ",
  "server-does-not-read-buffer": "レコードバッファとサーバー",
  "detach-record-buffer": "レコードバッファが外れるとき",
  "who-checks-range-end": "範囲の終わりを判定する側",
  "give-range-end": "範囲の終わりを渡すか",
  "detach-range-end": "範囲の終わりが外れるとき",
  "backward-point-range": "逆順の走査での、1 点の範囲の読み方",
  "range-end-by-engine-condition": "インデックス条件を渡した走査で、範囲の終わりを越えたとき",
  "range-end-by-engine-buffer": "レコードバッファを渡した昇順の走査で、範囲の終わりを越えたとき",
};

export function ruleTitle(id: string): string {
  const rule = ruleOf(id);
  const title = TITLES[id] ?? (rule !== undefined && "name" in rule ? rule.name : undefined);
  if (title === undefined) throw new Error(`no title: ${id}`);
  return title;
}
