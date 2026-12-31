import { CELL, ROW, ROWS, WIDTH } from "./place";
import { type Copy, type CopyFile, type Dump, DUMP_FILE, SPACE } from "./pool";
import { type NameView, PageCell, pages, type RowProps } from "./pool-rows";

const FILE = { height: 62, gap: 16, line: 16 };
const FILE_WIDTH = (ROW.width - 3 * FILE.gap) / 4;
const fileX = (at: number): number => ROW.x + at * (FILE_WIDTH + FILE.gap);

const USES: Record<CopyFile, string> = {
  lru: "LRU の末尾からの書き出し用",
  flush: "フラッシュリストからの書き出し用",
};

function copyText(copies: readonly Copy[] | undefined, isKept: boolean): string {
  if (copies === undefined) return "コピーは無い";
  return `ページ ${copies.map(({ page }) => page).join("、")} のコピー${isKept ? " (まだ要る)" : ""}`;
}

function dumpLines(dump: Dump | undefined): string[] {
  if (dump === undefined) return ["まだ無い"];
  const lines = dump.pages.map((page) => `${SPACE},${page}`).join(" ");
  return [`${DUMP_FILE}${dump.isIncomplete ? ".incomplete" : ""}`, lines === "" ? "1 行も無い" : lines];
}

type FileProps = { name: string; at: number; lines: string[]; isFocused: boolean; Name: NameView };

function FileBox({ name, at, lines, isFocused, Name }: FileProps) {
  const x = fileX(at);
  return (
    <g className={`pool-file${isFocused ? " is-focused" : ""}`}>
      <rect x={x} y={ROWS.files} width={FILE_WIDTH} height={FILE.height} rx="4" />
      <Name name={name} x={x + 10} y={ROWS.files + 18} />
      {lines.map((line, row) => (
        <text key={line} className="pool-file-text" x={x + 10} y={ROWS.files + 36 + row * FILE.line}>
          {line}
        </text>
      ))}
    </g>
  );
}

const copyFiles: CopyFile[] = ["lru", "flush"];

/** The files on disk: the redo log, the two doublewrite files, the dump file and the pages of the data file. */
export function Files({ pool, focus, Name }: RowProps) {
  return (
    <g>
      <rect
        className="pool-disk"
        x="0"
        y={ROWS.files - 22}
        width={WIDTH}
        height={ROWS.data + CELL.height + 26 - ROWS.files}
      />
      <text className="pool-note" x="6" y={ROWS.files - 6}>
        ここから下はディスク
      </text>
      <FileBox
        name="redo ログ"
        at={0}
        lines={[`記録した LSN ${pool.lsn}`, `ディスクに書いた LSN ${pool.redoSynced}`]}
        isFocused={focus.parts?.includes("redo") ?? false}
        Name={Name}
      />
      {copyFiles.map((file, at) => (
        <FileBox
          key={file}
          name="ダブルライトファイル"
          at={at + 1}
          lines={[USES[file], copyText(pool.copies?.[file], pool.unsynced?.includes(file) ?? false)]}
          isFocused={focus.parts?.includes(`doublewrite-${file}`) ?? false}
          Name={Name}
        />
      ))}
      <FileBox
        name="ページ ID のファイル"
        at={3}
        lines={dumpLines(pool.dump)}
        isFocused={focus.parts?.includes("dump") ?? false}
        Name={Name}
      />
      <Name name="データファイル" x={6} y={ROWS.data + 17} />
      <text className="pool-note" x="6" y={ROWS.data + 33}>
        Page LSN
      </text>
      {pages.map((page) => (
        <PageCell
          key={page}
          page={page}
          y={ROWS.data}
          text={pool.disk[page] === undefined ? "–" : `LSN ${pool.disk[page]}`}
          classes={[
            pool.disk[page] === undefined && "is-empty",
            focus.wanted === page && "is-wanted",
            (focus.pages?.includes(page) ?? false) && "is-focused",
          ]}
        />
      ))}
    </g>
  );
}
