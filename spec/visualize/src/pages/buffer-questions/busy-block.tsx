import { BLOCK } from "../buffer-operate/place";
import type { Answer } from "../questions/answer";
import { Box, DirtyBlock, Flow, Label, Picture } from "./shapes";

function WaitForLatch() {
  return (
    <Picture
      width={320}
      height={150}
      label="フラッシュリストからの書き出しは、I/O の状態を書き出し中にしてから、SX ラッチが取れるまで待つ"
    >
      <Box x={6} y={40} width={110} height={40} lines={["ページクリーナー"]} kind="thread" />
      <Flow d="M116 60 H225" text="SX ラッチを待つ" x={171} y={52} />
      <DirtyBlock id={3} page={7} x={230} y={20} held={{ latch: "X", io: "write" }} />
      <Label x={314} y={138} text="ほかのスレッドが X ラッチを持つブロック" anchor="end" isMuted />
    </Picture>
  );
}

/** The blocks at the tail of the LRU list from the left, with what the thread that writes does with each. */
const TAIL = [
  { id: 5, page: 2, held: {}, does: "書き出す" },
  { id: 8, page: 9, held: { latch: "X" } as const, does: "飛ばす" },
  { id: 2, page: 4, held: { pins: 1 }, does: "飛ばす" },
];
const TAIL_PLACE = { left: 50, step: 80, y: 58 };

function SkipBusy() {
  const middle = (at: number): number => TAIL_PLACE.left + at * TAIL_PLACE.step + BLOCK.width / 2;
  return (
    <Picture width={320} height={184} label="LRU の末尾からの書き出しは、使われているブロックを飛ばす">
      <Label x={6} y={14} text="LRU リストの末尾 (右が末尾)" anchor="start" />
      <Flow d={`M${middle(2)} 48 H${middle(0)}`} text="末尾から見る" x={middle(1)} y={41} />
      {TAIL.map(({ id, page, held, does }, at) => (
        <g key={id}>
          <DirtyBlock id={id} page={page} x={TAIL_PLACE.left + at * TAIL_PLACE.step} y={TAIL_PLACE.y} held={held} />
          <Label x={middle(at)} y={176} text={does} isStrong />
        </g>
      ))}
    </Picture>
  );
}

function Fixed() {
  return (
    <Picture width={320} height={116} label="I/O の状態が固定のブロックは、フラッシュリストから外さず、移さない">
      <Label x={10} y={16} text="I/O の状態が固定のブロック" anchor="start" />
      <DirtyBlock id={6} page={5} x={10} y={28} />
      <Flow d="M76 52 H140" text="✕ フラッシュリストから外す" x={148} y={56} anchor="start" isStruck />
      <Flow d="M76 84 H140" text="✕ ブロックを移す" x={148} y={88} anchor="start" isStruck />
    </Picture>
  );
}

export const busyBlock: Answer = {
  ask: "どこから書き出すブロックか。そのブロックは、どんな状態か",
  cases: [
    {
      id: "flush-list",
      when: "フラッシュリストからの書き出し",
      then: "I/O の状態を書き出し中にしてから、SX ラッチが取れるまで待つ",
      figure: <WaitForLatch />,
      effect: "すぐに取れなければ、ダブルライトのバッチに積んだページを先に書き出す",
      details: [{ rule: "flush-latch-wait", part: "rows.フラッシュリストからの書き出し" }],
    },
    {
      id: "lru-tail",
      when: "LRU の末尾からの書き出し",
      then: "使われているブロックを飛ばす",
      figure: <SkipBusy />,
      effect:
        "書き出すブロックは、SX ラッチを取ってから I/O の状態を書き出し中にする。単一ページフラッシュも、同じように飛ばす",
      details: [{ rule: "flush-latch-wait", part: "rows.LRU の末尾からの書き出しと単一ページフラッシュ" }],
    },
    {
      id: "fixed",
      when: "I/O の状態が固定のブロック",
      then: "フラッシュリストから外さず、移さない",
      figure: <Fixed />,
      effect: "I/O の状態は、なし、読み込み中、書き出し中、固定のどれか",
      details: [{ rule: "io-fixed" }],
    },
  ],
  common: [],
};
