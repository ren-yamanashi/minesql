import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

const WORKERS = [140, 206, 272];
const CONFIGURED = 4;

/** The threads of one round of the purge, with who removes records. */
function Threads({ workers, result, label }: { workers: number; result: string; label: string }) {
  return (
    <Picture width={340} height={262} label={label}>
      <Box x={10} y={4} width={320} height={30} lines={["undo ログレコード"]} />
      <Flow d="M210 34 V57" text="集める" x={220} y={50} anchor="start" />
      <Box x={90} y={60} width={240} height={32} lines={["コーディネーター"]} kind="thread" isMarked />
      <Flow d="M110 92 V195" text={workers === 0 ? "消す" : "自分でも消す"} x={100} y={148} anchor="end" />
      {workers === 0 ? (
        <Label x={236} y={148} text="ワーカーはいない" isMuted />
      ) : (
        <Label x={203} y={113} text="配る" />
      )}
      {WORKERS.slice(0, workers).map((x) => (
        <g key={x}>
          <Flow d={`M${x + 30} 92 V125`} />
          <Box x={x} y={128} width={60} height={30} lines={["ワーカー"]} kind="thread" />
          <Flow d={`M${x + 30} 158 V195`} />
        </g>
      ))}
      {workers > 0 && <Label x={203} y={182} text="消す" />}
      <Box x={10} y={198} width={320} height={32} lines={["クラスタ化インデックスとセカンダリインデックス"]} />
      <Label x={10} y={252} text={result} anchor="start" isStrong />
    </Picture>
  );
}

type RoundProps = { x: number; title: string; length: number; used: number };

/** One round: how long the History List is, and how many of the configured threads the round uses. */
function Round({ x, title, length, used }: RoundProps) {
  return (
    <g>
      <Label x={x} y={18} text={title} anchor="start" isStrong />
      <Label x={x} y={44} text="History List の長さ" anchor="start" />
      <Box x={x} y={52} width={length} height={22} kind="memory" />
      <Label x={x} y={104} text={`使うスレッド ${used} 本`} anchor="start" />
      {Array.from({ length: CONFIGURED }, (_, at) => (
        <Box key={at} x={x + at * 34} y={112} width={30} height={30} kind={at < used ? "thread" : "off"} />
      ))}
    </g>
  );
}

type AdjustedProps = { before: RoundProps; now: RoundProps; reason: string; result: string; label: string };

/** The round before and this round side by side. */
function Adjusted({ before, now, reason, result, label }: AdjustedProps) {
  return (
    <Picture width={340} height={218} label={label}>
      <Round {...before} />
      <Flow d="M152 127 H183" />
      <Round {...now} />
      <Label x={10} y={166} text={`設定の数は ${CONFIGURED}`} anchor="start" isMuted />
      <Label x={10} y={188} text={reason} anchor="start" />
      <Label x={10} y={210} text={result} anchor="start" isStrong />
    </Picture>
  );
}

export const purgeThreads: Answer = {
  lead: (
    <p>
      スレッドの数は設定で決まり、コーディネーターを含めて数える。コーディネーターは、設定の数を上限に、1
      回ごとに使う数を変える
    </p>
  ),
  ask: "設定の数の既定はいくつか。1 回ごとに使う数は、どう変わるか",
  cases: [
    {
      id: "one",
      when: "CPU が 16 以下",
      then: "既定は 1 本。コーディネーターだけで動く",
      figure: (
        <Threads
          workers={0}
          result="集めるのも消すのも、コーディネーター"
          label="スレッドが 1 本なら、コーディネーターが undo ログレコードを集め、自分でレコードを消す"
        />
      ),
      effect: "ワーカーは 1 本もいない",
      details: [{ rule: "purge-threads-default", part: "rows.16 以下" }],
    },
    {
      id: "four",
      when: "CPU が 16 より多い",
      then: "既定は 4 本。ワーカーは 3 本",
      figure: (
        <Threads
          workers={3}
          result="図は、4 本とも使う回"
          label="スレッドが 4 本なら、コーディネーターは 3 本のワーカーに配り、1 本分を自分で消す"
        />
      ),
      effect: "コーディネーターも、1 本分を自分で消す",
      details: [{ rule: "purge-threads-default", part: "rows.それより多い" }, { rule: "coordinator-removes" }],
    },
    {
      id: "more",
      when: "History List が長くなった",
      then: "使う数を 1 本増やす",
      figure: (
        <Adjusted
          before={{ x: 10, title: "前の回", length: 70, used: 2 }}
          now={{ x: 190, title: "今の回", length: 120, used: 3 }}
          reason="History List が、前の回より長い"
          result="設定の数を上限に、1 本増やす"
          label="History List が前の回より長くなっていれば、使うスレッドを 2 本から 3 本に増やす"
        />
      ),
      effect: "設定の数に届いていれば、増やさない",
      details: [{ rule: "adjust-threads" }],
    },
    {
      id: "fewer",
      when: "History List が長くなっていない",
      then: "サーバーに処理があれば、使う数を 1 本減らす",
      figure: (
        <Adjusted
          before={{ x: 10, title: "前の回", length: 120, used: 3 }}
          now={{ x: 190, title: "今の回", length: 90, used: 2 }}
          reason="長くなっておらず、前の回からサーバーに処理がある"
          result="1 本を下限に、1 本減らす"
          label="History List が長くなっておらず、前の回からサーバーに処理があれば、使うスレッドを 3 本から 2 本に減らす"
        />
      ),
      effect: "1 本のときは、減らさない",
      details: [{ rule: "adjust-threads" }],
    },
  ],
  common: ["purge-threads"],
};
