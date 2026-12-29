import { visits } from "../../operate/simulate/trace";
import { AGGRESSIVE, MARGIN, SYNC } from "../bounds";
import { BUSY_SECONDS, CHECKPOINT_SECONDS, WINDOW } from "../scale";
import {
  candidateOf,
  dirtyPages,
  fileName,
  fileOf,
  freeLimit,
  gapOf,
  isWaiting,
  mib,
  requestedLsn,
  type Space,
  withCandidate,
} from "../space";
import { reuseFiles } from "./files";
import type { Trace } from "./trace";

const steps = (...names: string[]) => visits("checkpointer-round", ...names);

/** Starts the round, and gives whether it goes on to check anything. */
function start(trace: Trace): boolean {
  const { clock, lsn, checkpoint, checkpointer } = trace.space;
  const { isWoken, seen } = checkpointer;
  const now = isWoken ? clock : clock + 1;
  trace.space = { ...trace.space, clock: now, checkpointer: { seen: isWoken ? seen : lsn, isWoken: false } };
  const since = now - checkpoint.at;
  const isBusy = lsn !== seen;
  const isSkipped = !isWoken && isBusy && since < BUSY_SECONDS;
  const woken =
    "空きを待つスレッドに起こされたので、1 秒待たずに周を始める。起こされた周なので、空きとチェックポイントを確かめる";
  const timed = `1 秒待って周を始める。時計は ${now} 秒になる`;
  trace.show({
    path: steps("start"),
    note: isWoken
      ? woken
      : isSkipped
        ? `${timed}。前に 1 秒待って始めた周より後に変更があり、前回のチェックポイントから ${since} 秒で ${BUSY_SECONDS} 秒たっていないので、この周は空きもチェックポイントも確かめない`
        : `${timed}。${isBusy ? `前回のチェックポイントから ${since} 秒たっている` : "前に 1 秒待って始めた周より後に変更が無い"}ので、空きとチェックポイントを確かめる`,
    rules: [
      { rule: "checkpointer-interval" },
      { rule: "checkpointer-round-check", part: isWoken ? "rows.1" : isSkipped ? "rows.3" : undefined },
    ],
    focus: ["checkpointer"],
  });
  return !isSkipped;
}

function checkSpace(trace: Trace): void {
  trace.space = withCandidate(trace.space);
  const { space } = trace;
  const requested = requestedLsn(space);
  const gap = `差は、今の LSN ${space.lsn} + 空きの確認の余白 ${MARGIN} − チェックポイントの LSN の候補 ${candidateOf(space)} = ${gapOf(space)}`;
  trace.show({
    path: steps(`low-space:${requested === undefined ? "no" : "yes"}`),
    note: `${gap}。同期フラッシュの境 ${SYNC} を${requested === undefined ? "超えていないので、同期フラッシュは要らない" : "超えているので、ページの書き出しを急がせる"}`,
    rules: [{ rule: "sync-flush-gap" }, { rule: "sync-flush-bound" }],
    focus: ["checkpointer", "lsn"],
  });
  if (requested === undefined) return;
  trace.space = { ...space, cleaner: { ...space.cleaner, isWoken: true } };
  trace.show({
    path: steps("request-sync-flush"),
    note: `要求する LSN は、今の LSN + 空きの確認の余白 − 同期フラッシュの境に、前後を許す幅 2 MiB を足した ${requested}。ページクリーナーを起こし、ページクリーナーは、待たずに始める次の周で同期フラッシュを行う`,
    rules: [{ rule: "request-sync-flush" }, { rule: "sync-flush-request-lsn", part: "cases.1" }],
    focus: ["checkpointer", "cleaner"],
  });
}

/** Whether a checkpoint is written, and the row of the conditions that decides it, with the reason. */
function decide({ clock, lsn, checkpoint }: Space, candidate: number): { row?: number; why: string } {
  const since = clock - checkpoint.at;
  const distance = lsn + MARGIN - checkpoint.lsn;
  if (candidate === checkpoint.lsn)
    return { why: `候補が前回のチェックポイントの LSN ${checkpoint.lsn} より大きくないので、書かない` };
  if (since >= CHECKPOINT_SECONDS)
    return { row: 1, why: `候補が前回のチェックポイントの LSN より大きく、前回から ${since} 秒たっているので、書く` };
  if (fileOf(candidate) !== fileOf(checkpoint.lsn))
    return { row: 2, why: "候補が前回のチェックポイントの LSN を受け持つファイルの範囲を超えたので、書く" };
  if (distance >= AGGRESSIVE)
    return {
      row: 3,
      why: `前回のチェックポイントからの距離 ${distance} が、積極的なチェックポイントの境 ${AGGRESSIVE} 以上なので、書く`,
    };
  return {
    why: `前回のチェックポイントから 1 秒たっておらず、候補は同じファイルの中にあり、距離 ${distance} も積極的なチェックポイントの境 ${AGGRESSIVE} に届かないので、書かない`,
  };
}

function write(trace: Trace, candidate: number): void {
  const { space } = trace;
  const { checkpoint, clock } = space;
  const block = checkpoint.block === 1 ? 3 : 1;
  const [from, to] = [fileOf(checkpoint.lsn), fileOf(candidate)];
  trace.space = { ...space, checkpoint: { lsn: candidate, at: clock, block } };
  trace.show({
    path: steps("write"),
    note: `チェックポイントの LSN ${candidate} を受け持つ ${fileName(to)} のファイルヘッダーの、ブロック ${block} に書く。空きの限界は ${freeLimit(trace.space)} に進む`,
    rules: [{ rule: "write-checkpoint" }, { rule: "alternate-checkpoint-blocks" }, { rule: "free-check-limit" }],
    focus: ["checkpointer", "lsn", "files"],
  });
  if (from !== to) {
    trace.show({
      text: "チェックポイントのスレッドが、ファイルの管理のスレッドを起こす",
      note: `チェックポイントの LSN を受け持つファイルが、${fileName(from)} から ${fileName(to)} に進んだ`,
      rules: [{ rule: "wake-file-manager" }],
      focus: ["files"],
    });
    reuseFiles(trace);
  }
  const isFreed = isWaiting(space) && !isWaiting(trace.space);
  trace.end(
    `チェックポイントの LSN が ${mib(candidate - checkpoint.lsn)} 進んで ${candidate} になった${
      isFreed
        ? "。空きを待っていたスレッドは、変更を始められる"
        : isWaiting(trace.space)
          ? "。空きの限界がまだ今の LSN に届かないので、スレッドは待ち続ける"
          : ""
    }`,
  );
}

/** One round of the checkpointer: a second after the round before, or at once when a waiting thread woke it. */
export function checkpointerRound(trace: Trace): void {
  if (!start(trace)) {
    trace.end("空きもチェックポイントも確かめなかった");
    return;
  }
  checkSpace(trace);
  const { space } = trace;
  const candidate = candidateOf(space);
  trace.show({
    path: steps("compute-candidate"),
    note:
      dirtyPages(space) === 0
        ? `フラッシュリストが空なので、候補はフラッシュリストへの追加が済んだ変更の LSN ${candidate}`
        : candidate === space.checkpoint.lsn
          ? `フラッシュリストの末尾の LSN ${space.tail} から前後を許す幅 2 MiB を引くと、前回のチェックポイントの LSN 以下になる。候補は前回より小さくしないので、${candidate} のまま`
          : candidate > space.tail - WINDOW
            ? `フラッシュリストの末尾の LSN ${space.tail} から前後を許す幅 2 MiB を引くと、フラッシュリストが空だったときに計算した候補より小さくなる。候補は前に計算した値より小さくしないので、${candidate} のまま`
            : `候補は、フラッシュリストの末尾の LSN ${space.tail} − 前後を許す幅 2 MiB = ${candidate}`,
    rules: [{ rule: "checkpoint-candidate" }, { rule: "checkpoint-read-order" }],
    focus: ["checkpointer", "lsn"],
  });
  const { row, why } = decide(space, candidate);
  trace.show({
    path: steps(`should-write:${row === undefined ? "no" : "yes"}`),
    note: why,
    rules: [
      { rule: "checkpoint-write-condition", part: row === undefined ? undefined : `rows.${row}` },
      ...(row === undefined || row === 3
        ? [{ rule: "checkpoint-distance" }, { rule: "aggressive-checkpoint-bound" }]
        : []),
    ],
    focus: ["checkpointer", "lsn"],
  });
  if (row === undefined) trace.end(`チェックポイントの LSN は ${space.checkpoint.lsn} のまま`);
  else write(trace, candidate);
}
