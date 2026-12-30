import { Box, Flow, Label, Picture, Stroke } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

const NEWEST = 500;
const LOG = { from: 200, to: 800, x: 20, width: 420, y: 132, height: 38 };

const placeOf = (lsn: number) => LOG.x + ((lsn - LOG.from) / (LOG.to - LOG.from)) * LOG.width;

type Props = { synced: number; result: string; label: string };

/** A dirty page over the redo log, which is on the disk up to `synced`. */
function WritePage({ synced, result, label }: Props) {
  const isWritable = synced >= NEWEST;
  return (
    <Picture width={460} height={238} label={label}>
      <Box
        x={20}
        y={28}
        width={176}
        height={48}
        lines={["ダーティーページ", `最新の変更の LSN: ${NEWEST}`]}
        kind="dirty"
      />
      <Box x={310} y={28} width={130} height={48} lines={["データファイル"]} kind="disk" />
      <Flow d="M196 52 H307" text={isWritable ? "書ける" : "まだ書けない"} x={252} y={44} isStruck={!isWritable} />
      <Label x={20} y={118} text="redo ログ (横の軸は LSN)" anchor="start" />
      <Box
        x={LOG.x}
        y={LOG.y}
        width={placeOf(synced) - LOG.x}
        height={LOG.height}
        lines={[`${synced} まで同期済み`]}
        kind="disk"
      />
      <Box
        x={placeOf(synced)}
        y={LOG.y}
        width={LOG.x + LOG.width - placeOf(synced)}
        height={LOG.height}
        lines={["まだ同期していない"]}
        kind="off"
      />
      <Stroke d={`M${placeOf(NEWEST)} ${LOG.y - 6} v${LOG.height + 12}`} isMarked />
      <Label x={placeOf(NEWEST)} y={LOG.y + LOG.height + 22} text={`${NEWEST}`} />
      <Label x={20} y={228} text={result} anchor="start" isStrong />
    </Picture>
  );
}

export const writePage: Answer = {
  lead: (
    <p>
      ページを書く前に、そのページの最新の変更までの redo ログを同期する (Write-Ahead Logging)。ディスク上のページが
      redo ログより先に進まないので、redo ログからページを最新に戻せる。図のダーティーページは、最新の変更の LSN が 500
    </p>
  ),
  ask: "そのページの最新の変更の LSN まで、redo ログを同期したか",
  cases: [
    {
      id: "synced",
      when: "同期した",
      then: "そのまま書ける",
      figure: (
        <WritePage
          synced={600}
          result="500 までの redo ログは、もうディスクにある"
          label="redo ログは LSN 600 まで同期済みなので、LSN 500 まで変えたページを書ける"
        />
      ),
      effect: "このページのために、redo ログの同期を待つことはない",
      details: [{ rule: "newest-modification-lsn" }],
    },
    {
      id: "not-synced",
      when: "同期していない",
      then: "redo ログを同期してから書く",
      figure: (
        <WritePage
          synced={400}
          result="redo ログを 500 まで同期した後に、ページを書く"
          label="redo ログの同期は LSN 400 までなので、LSN 500 まで変えたページは、まだ書けない"
        />
      ),
      effect: "先にページを書くと、redo ログに無い変更がディスクのページに入る",
      details: [{ rule: "newest-modification-lsn" }],
    },
  ],
  common: [],
};
