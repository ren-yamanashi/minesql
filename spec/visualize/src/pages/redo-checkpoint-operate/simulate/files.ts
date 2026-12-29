import { fileName, fileOf } from "../space";
import type { Trace } from "./trace";

const rangeText = (from: number, to: number, isSpare = false): string =>
  from === to ? fileName(from, isSpare) : `${fileName(from, isSpare)} から ${fileName(to, isSpare)} まで`;

/** The file manager makes spare files of the ones that hold only what is before the checkpoint. */
export function reuseFiles(trace: Trace): void {
  const { files, checkpoint } = trace.space;
  const needed = fileOf(checkpoint.lsn);
  const count = needed - files.oldest;
  const old = `チェックポイントの LSN より前の部分だけになったファイルが ${count} 本 (${rangeText(files.oldest, needed - 1)}) ある`;
  if (files.spares > 0) {
    trace.show({
      text: "ファイルの管理のスレッドは、前のファイルをそのまま残す",
      note: `${old}。予備のファイルがまだ ${files.spares} 本あり、ほかの 3 つの条件にも当たらないので、使い終えたファイルにしない`,
      rules: [{ rule: "consume-previous-file" }, { rule: "recycle-oldest-file" }],
      focus: ["files"],
    });
    return;
  }
  const last = files.current + count;
  trace.space = { ...trace.space, files: { ...files, oldest: needed, spares: count } };
  trace.show({
    text: "ファイルの管理のスレッドが、使い終えたファイルを予備のファイルにする",
    note: `予備のファイルが 1 本も無く、${old}。すべて使い終えたファイルにし、名前を変えて、予備のファイル (${rangeText(files.current + 1, last, true)}) にする`,
    rules: [
      { rule: "recycle-oldest-file", part: "rows.1" },
      { rule: "consumed-file-to-spare", part: "cases.1" },
      { rule: "rename-to-spare" },
    ],
    focus: ["files"],
  });
}

/** The writer goes on to the spare files until one holds the current LSN. */
export function useSpares(trace: Trace): void {
  const { files, lsn } = trace.space;
  const count = Math.min(fileOf(lsn) - files.current, files.spares);
  if (count === 0) return;
  const current = files.current + count;
  const spares = files.spares - count;
  trace.space = { ...trace.space, files: { ...files, current, spares } };
  trace.show({
    text: "書き込みのスレッドが、予備のファイルを次のファイルとして使う",
    note: `今のファイルが満ちるたびに、予備のファイルの名前から _tmp を外して使う。使ったのは ${count} 本 (${rangeText(files.current + 1, current)}) で、予備のファイルは残り ${spares} 本になる`,
    rules: [{ rule: "use-spare-file" }, { rule: "rename-from-spare" }, { rule: "file-lsn-range" }],
    focus: ["files"],
  });
  if (spares > 0) return;
  reuseFiles(trace);
  useSpares(trace);
}
