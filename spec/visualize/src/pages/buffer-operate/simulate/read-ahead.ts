import type { RuleRef } from "../../operate/model-text";
import { visits } from "../../operate/simulate/trace";
import { blockOf, evict, insertRead, isEvictable, type Pool, readMovesMidpoint, setBlock, takeFree } from "../pool";
import { AHEAD_MISSES, AHEAD_UNIT, OLD_MIN_LENGTH, PAGES, SCAN } from "../scale";
import { MIDPOINT_MOVED, type Trace } from "./trace";
import { flushSinglePage } from "./write";

const FLOW = "read-ahead";
const steps = (...names: string[]) => visits(FLOW, ...names);

/** The first and the last page of a unit of the read-ahead. */
type Unit = { low: number; high: number };

function unitOf(page: number): Unit {
  const low = Math.floor((page - 1) / AHEAD_UNIT) * AHEAD_UNIT + 1;
  return { low, high: low + AHEAD_UNIT - 1 };
}

const pagesOf = ({ low }: Unit): number[] => Array.from({ length: AHEAD_UNIT }, (_, at) => low + at);
const nameOf = ({ low, high }: Unit): string => `${low}〜${high}`;

/** A page that speaks against a scan of the unit, with the row of the rule of the misses that makes it one. */
type Miss = { page: number; row: 1 | 2 | 3 };

const MISS_TEXT = { 1: "バッファプールに無い", 2: "まだアクセスが無い", 3: "最初のアクセスの時刻が向きと逆" };

/** The misses of the unit for accesses in the direction: 1 for ascending page numbers, -1 for descending. */
function missesOf(pool: Pool, unit: Unit, direction: 1 | -1): Miss[] {
  const misses: Miss[] = [];
  let previous: number | undefined;
  for (const page of pagesOf(unit)) {
    const id = pool.table[page];
    const at = id === undefined ? undefined : blockOf(pool, id).accessedAt;
    if (at === undefined) {
      misses.push({ page, row: id === undefined ? 1 : 2 });
      continue;
    }
    if (previous !== undefined && at !== previous && Math.sign(at - previous) !== direction)
      misses.push({ page, row: 3 });
    previous = at;
  }
  return misses;
}

function missesNote(unit: Unit, misses: readonly Miss[], isTail: boolean): string {
  if (misses.length === 0)
    return `単位 ${nameOf(unit)} のどのページもバッファプールにあり、ページ番号の${isTail ? "昇順" : "降順"}にアクセスされているので、外れは 0 個`;
  const listed = misses.map(({ page, row }) => `ページ ${page} (${MISS_TEXT[row]})`).join("、");
  const judged = misses.length > AHEAD_MISSES ? `許す ${AHEAD_MISSES} 個を超える` : `許す ${AHEAD_MISSES} 個以内`;
  return `単位 ${nameOf(unit)} のうち、${listed} が外れ。外れは ${misses.length} 個で、${judged}`;
}

/** The unit that the first access to the page makes the read-ahead read, or nothing. */
function judge(trace: Trace, page: number, id: number): Unit | undefined {
  const unit = unitOf(page);
  const focus = { wanted: page, blocks: [id], pages: pagesOf(unit) };
  const trigger: RuleRef[] = [{ rule: "read-ahead-trigger" }, { rule: "read-ahead-unit" }];
  if (page !== unit.low && page !== unit.high) {
    trace.show({
      path: steps("first-access", "is-before-rollback:no", "is-border:no", "skip"),
      note: `ブロック ${id} への最初のアクセスだが、ページ ${page} は先読みの単位 ${nameOf(unit)} の先頭でも末尾でもないので、線形先読みを判定しない`,
      rules: trigger,
      focus,
    });
    return undefined;
  }
  const isTail = page === unit.high;
  trace.show({
    path: steps("first-access", "is-before-rollback:no", "is-border:yes"),
    note: `ブロック ${id} への最初のアクセスで、ページ ${page} は先読みの単位 ${nameOf(unit)} の${isTail ? "末尾" : "先頭"}なので、線形先読みを判定する`,
    rules: trigger,
    focus,
  });
  trace.show({
    path: steps("is-trx-sys:no", "is-space-open:yes", "is-unit-outside:no"),
    note: `ストレージエンジンの起動は済んでいる。このシミュレーションのデータファイルにトランザクションシステムのページは無く、テーブルスペースはいつでも開ける。単位 ${nameOf(unit)} は、データファイルのページ 1〜${PAGES} からはみ出さない`,
    rules: [{ rule: "read-ahead-skip" }],
    focus,
  });
  const misses = missesOf(trace.pool, unit, isTail ? 1 : -1);
  const isMissed = misses.length > AHEAD_MISSES;
  trace.show({
    path: steps("is-pending:no", ...(isMissed ? ["is-missed:yes", "skip"] : ["is-missed:no"])),
    note: `${missesNote(unit, misses, isTail)}。このシミュレーションでは読み込みが操作の中で終わるので、未完了の読み込みは無い`,
    rules: [
      misses.length > 0 ? { rule: "read-ahead-misses", part: `rows.${misses[0].row}` } : { rule: "read-ahead-misses" },
      { rule: "read-ahead-threshold" },
    ],
    focus,
  });
  if (isMissed) return undefined;
  const target = unitOf(isTail ? page + 1 : page - 1);
  const isOutside = target.low < 1 || target.high > PAGES;
  const linked = isTail
    ? `ページ ${page} の前のページ番号は ${page - 1} (自分 − 1) なので、次のページ番号 ${page + 1} を含む単位`
    : `ページ ${page} の次のページ番号は ${page + 1} (自分 + 1) なので、前のページ番号 ${page - 1} を含む単位`;
  trace.show({
    path: steps("is-linked:yes", "is-next-border:yes", ...(isOutside ? ["is-outside:yes", "skip"] : ["is-outside:no"])),
    note: isOutside
      ? `${linked}が読み込む範囲になるが、データファイルのページは 1〜${PAGES} なので、はみ出す`
      : `${linked} ${nameOf(target)} を読み込む。単位 ${nameOf(target)} は、データファイルのページ 1〜${PAGES} からはみ出さない。このシミュレーションでは、どのページもページ番号の順につながっている`,
    rules: [
      { rule: "read-ahead-range", part: isTail ? "rows.末尾のページ" : "rows.先頭のページ" },
      isOutside ? { rule: "read-ahead-skip", part: "rows.2" } : { rule: "read-ahead-skip" },
    ],
    focus: isOutside ? focus : { ...focus, pages: pagesOf(target) },
  });
  return isOutside ? undefined : target;
}

/** Gets a block without a page for a page read ahead, as a thread that asks for a page gets one, and tells from where. */
function takeBlock(trace: Trace): { id: number; from: string } {
  if (trace.pool.free.length > 0) {
    const [id] = trace.pool.free;
    trace.pool = takeFree(trace.pool);
    return { id, from: `フリーリストの先頭のブロック ${id} を取り出す` };
  }
  const tail = trace.pool.lru.slice(-SCAN).reverse();
  const clean = tail.find((id) => isEvictable(blockOf(trace.pool, id)));
  if (clean !== undefined) {
    const { page } = blockOf(trace.pool, clean);
    trace.pool = evict(trace.pool, clean, "ready");
    return {
      id: clean,
      from: `フリーリストは空なので、LRU リストの末尾からクリーンなブロック ${clean} (ページ ${page}) を追い出す`,
    };
  }
  // The block of the page asked for is pinned, and those read ahead just now are still being read
  const dirty = tail.find((id) => blockOf(trace.pool, id).pins === 0 && blockOf(trace.pool, id).io === "none");
  if (dirty === undefined) throw new Error("no block to read ahead into");
  const { page } = blockOf(trace.pool, dirty);
  trace.pool = { ...trace.pool, isWoken: true };
  trace.show({
    text: "LRU の末尾のダーティーページ 1 つを書き出して、先読みするページを読み込むブロックを空ける",
    note: `フリーリストは空で、LRU リストの末尾にクリーンなブロックも無い。ブロック ${dirty} のページ ${page} を書き出す前に、ページクリーナーも起こす`,
    rules: [{ rule: "wake-cleaner" }],
    focus: { blocks: [dirty] },
  });
  flushSinglePage(trace, dirty);
  trace.pool = takeFree(trace.pool);
  return { id: dirty, from: `書き出して空けたブロック ${dirty} (ページ ${page} が入っていた) を取り出す` };
}

/** Reads the pages of the unit that the pool does not have, each into a block of its own. */
function readUnit(trace: Trace, unit: Unit, wanted: number): void {
  const missing = pagesOf(unit).filter((page) => trace.pool.table[page] === undefined);
  if (missing.length === 0) {
    trace.show({
      path: steps("read-unit"),
      text: `単位 ${nameOf(unit)} のページは、どれもバッファプールにある`,
      note: "読み込むページは無い",
      focus: { wanted, pages: pagesOf(unit) },
    });
    return;
  }
  const read: number[] = [];
  for (const page of missing) {
    const { id, from } = takeBlock(trace);
    const isShort = trace.pool.lru.length < OLD_MIN_LENGTH;
    const moved = readMovesMidpoint(trace.pool) ? MIDPOINT_MOVED : "";
    trace.pool = setBlock(insertRead(trace.pool, page), id, { io: "read", latch: "X", isReadAhead: true });
    read.push(id);
    trace.show({
      path: steps("read-unit"),
      text: `ページ ${page} をバックグラウンドで読み込む`,
      note: `${from}。${isShort ? "LRU リストの先頭" : "Old Sublist の先頭のブロックの直後"}に入れ、ページテーブルに登録する。${moved}要求されたページではないので、Pin は増やさず、最初にアクセスした時刻も記録しない。ページを読み込むスレッドは、読み終えるまでブロックの X ラッチを持つ`,
      rules: [
        isShort
          ? { rule: "no-midpoint-while-short" }
          : { rule: "lru-insert-position", part: "rows.ディスクから読み込むページ" },
        { rule: "page-table-entries", part: "rows.ページを読み込む前" },
        { rule: "read-latch" },
      ],
      focus: { wanted, blocks: [id], pages: [page], parts: ["table"] },
    });
  }
  trace.pool = read.reduce(
    (pool, id) =>
      setBlock(pool, id, { io: "none", latch: undefined, newestLsn: pool.disk[blockOf(pool, id).page as number] }),
    trace.pool,
  );
  trace.show({
    text: "バックグラウンドの読み込みが終わる",
    note: `ページ ${missing.join("、")} が、要求される前にバッファプールに入った。読み終えたブロックの X ラッチを解放する`,
    rules: [{ rule: "read-latch" }],
    focus: { wanted, blocks: read },
  });
}

/** Judges the linear read-ahead at the first access to the block of a page, and reads the unit it decides on. */
export function readAhead(trace: Trace, id: number): void {
  const { page } = blockOf(trace.pool, id);
  if (page === undefined) throw new Error(`block ${id} has no page`);
  const unit = judge(trace, page, id);
  if (unit !== undefined) readUnit(trace, unit, page);
}
