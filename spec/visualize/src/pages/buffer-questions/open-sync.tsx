import type { Answer } from "../questions/answer";
import { sequenceOf } from "./model-values";
import { Box, Flow, Picture } from "./shapes";

const TOP = 50;
const HEIGHT = 44;
const MIDDLE = TOP + HEIGHT / 2;
const BOTTOM = TOP + HEIGHT;

/** The way of a page from the pool to the data file, through the cache of the OS or past it, with the sync after the write. */
function OpenSync({ isDirect }: { isDirect: boolean }) {
  const [write, sync] = sequenceOf("sync-after-write").map((step, at) => `${"①②"[at]} ${step}`);
  return (
    <Picture width={500} height={144} label="ページをデータファイルへ書き込み、そのあと同期する道筋">
      <Box x={10} y={TOP} width={130} height={HEIGHT} lines={["バッファプール"]} kind="memory" />
      <Box
        x={190}
        y={TOP}
        width={120}
        height={HEIGHT}
        lines={isDirect ? ["OS のキャッシュ", "(通さない)"] : ["OS のキャッシュ"]}
        kind={isDirect ? "off" : "plain"}
      />
      <Box x={360} y={TOP} width={130} height={HEIGHT} lines={["データファイル"]} kind="disk" />
      {isDirect ? (
        <>
          <Flow d={`M75 ${TOP} V28 H425 V${TOP - 3}`} text={write} x={250} y={20} />
          <Flow d={`M75 ${BOTTOM} V116 H425 V${BOTTOM + 3}`} text={sync} x={250} y={134} />
        </>
      ) : (
        <>
          <Flow d={`M140 ${MIDDLE} H187`} text={write} x={165} y={TOP - 10} />
          <Flow d={`M310 ${MIDDLE} H357`} text={sync} x={335} y={TOP - 10} />
        </>
      )}
    </Picture>
  );
}

export const openSync: Answer = {
  ask: "OS のキャッシュを通さない形 (O_DIRECT) が、その環境で使えるか",
  cases: [
    {
      id: "direct",
      when: "O_DIRECT が使える",
      then: "OS のキャッシュを通さずに書き、そのあと同期する",
      figure: <OpenSync isDirect />,
      effect: "ページを OS のキャッシュに置かない",
      details: [{ rule: "open-direct" }, { rule: "sync-after-write" }],
    },
    {
      id: "buffered",
      when: "O_DIRECT が使えない",
      then: "通常の形で開き、書き込みのあとに同期する",
      figure: <OpenSync isDirect={false} />,
      effect: "ダブルライトファイルも、書き込みのあとに同期する",
      details: [{ rule: "open-direct" }],
    },
  ],
  common: ["sync-method"],
};
