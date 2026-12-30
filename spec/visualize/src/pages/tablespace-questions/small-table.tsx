import { Box, Bracket, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

const CELL = 34;

function Pages({ y, count, used, from = 20 }: { y: number; count: number; used: number; from?: number }) {
  return Array.from({ length: count }, (_, at) => (
    <Box
      key={at}
      x={from + at * CELL}
      y={y}
      width={CELL - 4}
      height={30}
      lines={[`${at}`]}
      kind={at < used ? "memory" : "plain"}
    />
  ));
}

function Created() {
  return (
    <Picture width={320} height={120} label="作った直後のファイルは 5 ページで、3 ページが使用中">
      <Pages y={30} count={5} used={3} />
      <Bracket from={20} to={20 + 5 * CELL - 4} y={70} isBelow />
      <Label x={20} y={92} text="5 ページ (80 KB)。使用中は 3 ページ" anchor="start" isStrong />
    </Picture>
  );
}

function ByPage() {
  return (
    <Picture width={320} height={120} label="64 ページ未満のファイルは、足りない分のページだけ伸びる">
      <Pages y={30} count={5} used={4} />
      <Box x={20 + 5 * CELL} y={30} width={CELL - 4} height={30} lines={["足す"]} kind="memory" isMarked />
      <Flow d={`M${20 + 6 * CELL} 45 H290`} />
      <Label x={20} y={92} text="足りない分のページだけ伸ばす" anchor="start" isStrong />
    </Picture>
  );
}

function ByExtent() {
  return (
    <Picture width={320} height={120} label="64 ページ以上のファイルは、extent の単位で伸びる">
      <Box x={20} y={30} width={80} height={30} lines={["1 MiB"]} kind="memory" />
      <Box x={104} y={30} width={80} height={30} lines={["1 MiB"]} kind="memory" isMarked />
      <Flow d="M188 45 H290" />
      <Label x={20} y={92} text="1 extent (1 MiB) か 4 extent ずつ伸ばす" anchor="start" isStrong />
    </Picture>
  );
}

export const smallTable: Answer = {
  ask: "テーブルの大きさはどれくらいか",
  cases: [
    {
      id: "created",
      when: "作った直後",
      then: "5 ページ",
      figure: <Created />,
      effect: "使用中のページは、ファイルを管理するページと、ルートページだけ",
      details: [{ rule: "initial-file-pages" }],
    },
    {
      id: "pages",
      when: "64 ページ未満",
      then: "ページの単位で伸びる",
      figure: <ByPage />,
      effect: "frag ページを使うので、1 extent を占めずに済む",
      details: [{ rule: "frag-sharing" }, { rule: "reserve-small" }],
      simulation: "小さなテーブルが、frag ページを使う",
    },
    {
      id: "extents",
      when: "64 ページ以上",
      then: "extent の単位で伸びる",
      figure: <ByExtent />,
      effect: "同じ segment のページが、ファイルの中で近くに並ぶ",
      details: [{ rule: "extend-ibd" }, { rule: "extent-size" }],
      simulation: "5 ページ目から、extent を専有する",
    },
  ],
  common: ["extend-allocate", "extend-zero-fill"],
};
