import { Box, Flow, Picture } from "../buffer-questions/shapes";
import { type Change, rowsOf, type Way } from "./changes";

const WIDTH = 380;

/** How the rows get into what the way makes. INSTANT makes nothing. */
const FILLS: Readonly<Record<Way, string | undefined>> = {
  instant: undefined,
  "in-place": "行を読んで作る",
  rebuild: "ストレージエンジンが入れる",
  copy: "サーバーがコピーする",
};

/** What a change that only rewrites the definition rewrites in it. */
const REWRITTEN: Readonly<Record<string, string>> = {
  varchar: "定義の長さだけを書き換える",
  varbinary: "定義の型と長さだけを書き換える",
};

/** What the change does to the definition, to the rows, and to what it makes. */
export function MethodPicture({ change: { id, made, freed }, way }: { change: Change; way: Way }) {
  const isKept = way === "instant" || way === "in-place";
  const definition = REWRITTEN[id] ?? "新しい定義に変える";
  const rows = isKept ? "行は書き換えない" : "元のテーブルの行を読む";
  const none = freed ?? "新しく作るものはない";
  return (
    <Picture
      width={WIDTH + 20}
      height={made === undefined ? 136 : 172}
      label={`${definition}。${rows}。${made ?? none}`}
    >
      <Box x={10} y={8} width={WIDTH} height={32} lines={[definition]} isMarked />
      <Box x={10} y={52} width={WIDTH} height={32} lines={[rows]} kind="disk" />
      {made === undefined ? (
        <Box x={10} y={96} width={WIDTH} height={32} lines={[none]} kind="off" />
      ) : (
        <>
          <Flow d="M60 84 V119" text={FILLS[way]} x={70} y={107} anchor="start" />
          <Box x={10} y={122} width={WIDTH} height={42} lines={isKept ? [made] : [made, rowsOf[way]]} isMarked />
        </>
      )}
    </Picture>
  );
}
