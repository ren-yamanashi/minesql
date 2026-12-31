import { visits } from "../../operate/simulate/trace";
import { blockOf, DUMP_FILE, insertRead, setBlock, SPACE, startPool, takeFree } from "../pool";
import { BLOCKS, DUMP_PERCENT, IO_CAPACITY, OLD_MIN_LENGTH } from "../scale";
import { Trace } from "./trace";
import { type Batch, endBatch, stackPage } from "./write";

const DUMP = "dump-at-shutdown";
const RESTORE = "restore-at-startup";
const INCOMPLETE = `${DUMP_FILE}.incomplete`;

/** Writes every dirty page, oldest first, so that the pool can go without losing a change. */
function flushAll(trace: Trace): void {
  const dirty = trace.pool.flush.toReversed();
  if (dirty.length === 0) return;
  const pages = dirty.map((id) => blockOf(trace.pool, id).page as number);
  const quiet = new Trace(trace.pool);
  const batch: Batch = { from: "flush", ids: [] };
  for (const id of dirty) stackPage(quiet, batch, id, true);
  endBatch(quiet, batch);
  trace.pool = quiet.pool;
  trace.show({
    text: "終了するときに、ダーティーページをすべてディスクへ書き出す",
    note: `ページ ${pages.join("、")} を、redo ログ、ダブルライトファイル、データファイルの順に書く。このシミュレーションでは 1 つの時点にまとめる`,
    rules: [{ rule: "flush-at-shutdown" }],
    focus: { blocks: dirty, pages, parts: ["redo", "doublewrite-flush", "flush"] },
  });
}

function countNote(length: number, scaled: number): string {
  if (length === 0) return "LRU リストにブロックが無いので、書くページは無い";
  const product = `LRU リストは ${length} 個で、ページ ID の書き出しの割合は ${DUMP_PERCENT}%。${length} × ${DUMP_PERCENT} ÷ 100 の小数点以下を切り捨てると ${scaled}`;
  return scaled === 0 ? `${product} になるので、1 ページを書く` : `${product} なので、${scaled} ページを書く`;
}

/** Writes the page IDs of the head of the LRU list to the dump file. */
function dump(trace: Trace): void {
  const { lru } = trace.pool;
  const scaled = Math.floor((lru.length * DUMP_PERCENT) / 100);
  const ids = lru.slice(0, lru.length === 0 ? 0 : Math.max(scaled, 1));
  const pages = ids.map((id) => blockOf(trace.pool, id).page as number);
  trace.show({
    path: visits(DUMP, "shutdown", "is-setting-2:no", "count"),
    note: `このシミュレーションの正常終了の設定は、既定の 1。${countNote(lru.length, scaled)}`,
    rules: [{ rule: "dump" }],
    focus: { blocks: ids, parts: ["lru"] },
  });
  trace.pool = { ...trace.pool, dump: { pages, isIncomplete: true } };
  trace.show({
    path: visits(DUMP, "write-incomplete"),
    note:
      pages.length === 0
        ? `${INCOMPLETE} は、1 行も無いファイルになる`
        : `LRU リストの先頭から順に、ページ ${pages.join("、")} のページ ID を ${INCOMPLETE} に 1 行ずつ書く。1 行は、テーブルスペース ID (このシミュレーションでは ${SPACE}) とページ番号をカンマで区切る`,
    rules: [{ rule: "dump-file" }, { rule: "dump-write-order" }],
    focus: { blocks: ids, parts: ["dump"] },
  });
  trace.pool = { ...trace.pool, dump: { pages, isIncomplete: false } };
  trace.show({
    path: visits(DUMP, "rename"),
    note: `${INCOMPLETE} の名前を ${DUMP_FILE} に変える`,
    rules: [{ rule: "dump-write-order" }],
    focus: { parts: ["dump"] },
  });
}

/** Starts with a pool of blocks without pages, and reads the pages of the dump file back into it. */
function restore(trace: Trace): void {
  const { disk, lsn, redoSynced, copies, dump: file, clock } = trace.pool;
  trace.pool = { ...startPool(), disk, lsn, redoSynced, copies, dump: file, clock };
  trace.show({
    path: visits(RESTORE, "startup"),
    note: "メモリ上のバッファプールは終了で無くなり、起動時に確保したブロックは、どれもフリーリストにある。ディスクのファイルは残っている",
    rules: [{ rule: "initial-free", part: "rows.バッファプールを作った時点" }],
    focus: { parts: ["free"] },
  });
  const pages = file?.pages ?? [];
  if (pages.length === 0) {
    trace.show({
      path: visits(RESTORE, "can-open-file:yes", "is-file-readable:yes", "read-file"),
      note: `${DUMP_FILE} にページ ID が無いので、読み戻すページは無い`,
      focus: { parts: ["dump"] },
      result: "読み戻すページは無かった",
    });
    return;
  }
  trace.show({
    path: visits(RESTORE, "can-open-file:yes", "is-file-readable:yes", "read-file"),
    note: `${DUMP_FILE} から、ページ ${pages.join("、")} のページ ID を読む。ページ ID は ${pages.length} 個で、上限 (このシミュレーションではブロックの数の ${BLOCKS}) を超えない`,
    rules: [{ rule: "restore", part: "notes.4" }, { rule: "dump-file" }],
    focus: { parts: ["dump"] },
  });
  const sorted = pages.toSorted((one, other) => one - other);
  trace.show({
    path: visits(RESTORE, "sort"),
    note: `テーブルスペース ID はどれも ${SPACE} なので、ページ番号の小さい順に、ページ ${sorted.join("、")} と並ぶ`,
    rules: [{ rule: "restore" }],
    focus: { pages: sorted, parts: ["dump"] },
  });
  const read: number[] = [];
  for (const page of sorted) {
    const [id] = trace.pool.free;
    const isShort = trace.pool.lru.length < OLD_MIN_LENGTH;
    trace.pool = setBlock(insertRead(takeFree(trace.pool), page), id, { newestLsn: disk[page] });
    read.push(id);
    trace.show({
      path: visits(RESTORE, "is-space-open:yes", "is-in-pool:no", "read-page"),
      text: `ページ ${page} をディスクから読み込んで LRU リストに戻す`,
      note: `このシミュレーションのテーブルスペースは 1 つで、いつでも開ける。ページ ${page} は、まだバッファプールに無い。フリーリストの先頭のブロック ${id} を取り出し、${isShort ? "LRU リストの先頭" : "Old Sublist の先頭のブロックの直後"}に入れ、ページテーブルに登録する。要求されたページではないので、最初にアクセスした時刻は記録しない`,
      rules: [
        isShort
          ? { rule: "no-midpoint-while-short" }
          : { rule: "lru-insert-position", part: "rows.ディスクから読み込むページ" },
        { rule: "page-table-entries", part: "rows.ページを読み込む前" },
      ],
      focus: { blocks: [id], pages: [page], parts: ["table"] },
    });
  }
  trace.show({
    text: "読み戻しが終わる",
    note: `終了前に LRU リストの先頭側にあったページ ${sorted.join("、")} が、要求される前にバッファプールに戻った。並べ替えた順に読み込むので、LRU リストの中の順は終了前と同じとは限らない。処理したページ ID は ${sorted.length} 個で、I/O 容量の ${IO_CAPACITY} 個に届かない。このため、サーバーにほかの処理があったかを 1 度も確かめなかった`,
    rules: [{ rule: "restore-pace" }],
    focus: { blocks: read },
    result: `ページ ${sorted.join("、")} を読み戻した`,
  });
}

/** Shuts the storage engine down and starts it again, with the dump file between the two. */
export function restart(trace: Trace): void {
  flushAll(trace);
  dump(trace);
  restore(trace);
}
