import { Box, Bracket, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

const CELL = 52;
const FREE = 5;

/** The free extents of a tablespace of 100 MiB, with those that the operation has to leave and those that it asks for. */
function FreeExtents({ kept, isEnough }: { kept: number; isEnough: boolean }) {
  const needed = 3;
  const total = Math.max(FREE, kept + needed);
  const x = (at: number) => 20 + at * CELL;
  return (
    <Picture width={x(6) + 10} height={150} label={`空き extent が ${FREE} つのとき、${needed} つを予約する`}>
      <Label x={20} y={16} text={`空き extent は ${FREE} つ`} anchor="start" />
      {Array.from({ length: total }, (_, at) => (
        <Box
          key={at}
          x={x(at)}
          y={28}
          width={CELL - 4}
          height={32}
          lines={[at < FREE ? "空き" : "無い"]}
          kind={at < FREE ? "memory" : "off"}
        />
      ))}
      {kept > 0 && (
        <>
          <Bracket from={x(0)} to={x(kept) - 6} y={76} isBelow />
          <Label x={(x(0) + x(kept)) / 2} y={96} text={`残しておく ${kept} つ`} />
        </>
      )}
      <Bracket from={x(kept)} to={x(kept + needed) - 6} y={76} isBelow />
      <Label x={(x(kept) + x(kept + needed)) / 2} y={96} text={`要る ${needed} つ`} />
      <Label x={20} y={134} text={isEnough ? "予約できる" : "予約できず、満杯のエラーになる"} anchor="start" isStrong />
    </Picture>
  );
}

export const fullDisk: Answer = {
  ask: "何のための予約か (100 MiB のテーブルスペースに空き extent が 5 つ残り、ファイルを伸ばせないとき)",
  cases: [
    {
      id: "normal",
      when: "通常 (B+Tree への挿入)",
      then: "一部を残すので、予約できない",
      figure: <FreeExtents kept={3} isEnough={false} />,
      effect: "空き extent を、残しておく数より減らさない",
      details: [{ rule: "reserve-kinds", part: "rows.通常" }],
      simulation: "ディスクに空きが無いと、通常の予約は失敗する",
    },
    {
      id: "cleanup",
      when: "片付け (パージなどのレコードの削除)",
      then: "残さずに使うので、予約できる",
      figure: <FreeExtents kept={0} isEnough />,
      effect: "通常の予約が失敗する状態でも、レコードの削除を進められる",
      details: [{ rule: "reserve-kinds", part: "rows.片付け" }],
      simulation: "ディスクに空きが無くても、片付けの予約はできる",
    },
  ],
  common: ["reserve-extents", "free-extent-count"],
};
