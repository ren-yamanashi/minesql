import { Box, Label, Picture, Stroke } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

const PAGE_SIZE = 16384;
const [TOP, HEIGHT] = [28, 180];
const BOTTOM = TOP + HEIGHT;

type Props = { reserved: number; expression: string; limit: string; label: string };

/** A page with the space that the bulk load leaves at its bottom, in proportion to the size of the page. */
function Page({ reserved, expression, limit, label }: Props) {
  const kept = (HEIGHT * reserved) / PAGE_SIZE;
  const middle = BOTTOM - kept / 2;
  return (
    <Picture width={340} height={264} label={label}>
      <Label x={85} y={18} text="ページ (16384 バイト)" />
      <Box x={10} y={TOP} width={150} height={HEIGHT - kept} lines={["埋める"]} kind="memory" />
      {kept > 0 && <Box x={10} y={BOTTOM - kept} width={150} height={kept} kind="off" isMarked />}
      <Stroke d={`M160 ${middle} H182`} />
      <Label x={188} y={middle - 32} text="空けておく量" anchor="start" />
      <Label x={188} y={middle - 14} text={expression} anchor="start" />
      <Label x={188} y={middle + 4} text={`= ${reserved} バイト`} anchor="start" isStrong />
      <Label x={10} y={236} text={limit} anchor="start" />
      <Label x={10} y={254} text="次のページに移る" anchor="start" />
    </Picture>
  );
}

const below = (reserved: number) => `レコードを入れた後の空きが ${reserved} バイトを下回るなら、`;

export const fillPage: Answer = {
  lead: (
    <p>
      ページを埋める割合は設定で決まり、既定は 100%。図は、ページの大きさが 16 KiB で、ページにレコードが 2
      件以上ある場合。ページの箱は、埋める量と空けておく量の比だけを表し、ページの中の並びは表さない
    </p>
  ),
  ask: "設定した割合は 100% か、それより小さいか。100% なら、作るのはどちらの種類のインデックスか",
  cases: [
    {
      id: "clustered",
      when: "100% で、クラスタ化インデックス",
      then: "1/16 を空ける",
      figure: (
        <Page
          reserved={1024}
          expression="16384 / 16"
          limit={below(1024)}
          label="割合が 100% でも、クラスタ化インデックスのページは 1024 バイトを空ける"
        />
      ),
      effect: "割合が 100% でも、クラスタ化インデックスだけは空きを残す",
      details: [{ rule: "reserved-space" }],
      simulation: "割合 100 で、主キーの順が変わらない作り直し",
    },
    {
      id: "secondary",
      when: "100% で、セカンダリインデックス",
      then: "空きを残さずに埋める",
      figure: (
        <Page
          reserved={0}
          expression="16384 × 0 / 100"
          limit="次のレコードを入れる空きが足りないなら、"
          label="割合が 100% のセカンダリインデックスのページは、空きを残さずに埋める"
        />
      ),
      effect: "次のレコードが入らなくなるまで、同じページに入れる",
      details: [{ rule: "reserved-space" }],
      simulation: "割合 100 のセカンダリインデックス",
    },
    {
      id: "lowered",
      when: "80% に下げた",
      then: "20% を空ける",
      figure: (
        <Page
          reserved={3276}
          expression="16384 × 20 / 100"
          limit={below(3276)}
          label="割合が 80% のページは、3276 バイトを空ける"
        />
      ),
      effect: "空けておく量は、クラスタ化インデックスでもセカンダリインデックスでも同じ",
      details: [{ rule: "reserved-space" }],
      simulation: "割合を 80 に下げる",
    },
  ],
  common: ["fill-factor", "next-page", "build-config"],
};
