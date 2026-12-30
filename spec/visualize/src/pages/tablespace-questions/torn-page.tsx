import { Box, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

type PageProps = { trailer: number; body: "new" | "mixed" | "old"; isMatching: boolean; label: string };

/** A page on disk after a write of the change with the LSN 500 over the one with the LSN 300. */
function PageOnDisk({ trailer, body, isMatching, label }: PageProps) {
  const bodies = { new: ["新しい"], mixed: ["新しい", "古い", "新しい"], old: ["新しい", "古い"] }[body];
  const width = 156 / bodies.length;
  return (
    <Picture width={340} height={130} label={label}>
      <Label x={10} y={16} text="ディスクのページ" anchor="start" />
      <Box x={10} y={26} width={78} height={48} lines={["Page LSN", "500"]} kind="memory" />
      {bodies.map((text, at) => (
        <Box
          key={at}
          x={92 + at * width}
          y={26}
          width={width - 4}
          height={48}
          lines={[text]}
          kind={text === "古い" ? "dirty" : "memory"}
          isMarked={body === "mixed" && text === "古い"}
        />
      ))}
      <Box
        x={248}
        y={26}
        width={78}
        height={48}
        lines={["Page LSN", `${trailer}`]}
        kind={trailer === 500 ? "memory" : "dirty"}
        isMarked={trailer !== 500}
      />
      <Label x={49} y={92} text="ヘッダー" isMuted />
      <Label x={168} y={92} text="本体" isMuted />
      <Label x={287} y={92} text="トレーラー" isMuted />
      <Label x={10} y={120} text={isMatching ? "そのまま使う" : "破損したページとして扱う"} anchor="start" isStrong />
    </Picture>
  );
}

export const tornPage: Answer = {
  lead: (
    <p>
      ページを読むときは、Page LSN とチェックサムを照合する。クラッシュリカバリは、この 2
      つを合わせて、ダブルライトバッファのコピーから正しいものを選ぶ
    </p>
  ),
  ask: "ページを読んだとき、何が一致しないか",
  cases: [
    {
      id: "matching",
      when: "どちらも一致する",
      then: "最後まで書けている",
      figure: <PageOnDisk trailer={500} body="new" isMatching label="ヘッダーとトレーラーの Page LSN が同じページ" />,
      effect: "読んだ内容をそのまま使う",
      details: [{ rule: "write-page" }],
    },
    {
      id: "lsn",
      when: "ヘッダーとトレーラーの Page LSN",
      then: "後ろが古いまま残っている",
      figure: <PageOnDisk trailer={300} body="old" isMatching={false} label="トレーラーの Page LSN だけが古いページ" />,
      effect: "先頭と末尾で、別の時点の内容になっている",
      details: [{ rule: "verify-checksum" }],
    },
    {
      id: "checksum",
      when: "チェックサム",
      then: "途中が古いまま残っている",
      figure: (
        <PageOnDisk trailer={500} body="mixed" isMatching={false} label="Page LSN は同じで、本体の途中が古いページ" />
      ),
      effect: "本体から計算した値が、書いてあるチェックサムと違う",
      details: [{ rule: "verify-checksum" }, { rule: "checksum" }],
    },
  ],
  common: [],
};
