import "./calls.css";

type Step = { text: string; kind?: "call" | "off" };

const scan: Step[] = [
  { text: "呼び出し 1: 行を読む", kind: "call" },
  { text: "位置を保存し、mini-transaction をコミットする" },
  { text: "位置を復元する" },
  { text: "呼び出し 2: 次の行を読む", kind: "call" },
  { text: "位置を保存し、mini-transaction をコミットする" },
];

const uniqueRead: Step[] = [
  { text: "呼び出し: 1 行を読む", kind: "call" },
  { text: "位置を保存しない", kind: "off" },
];

function Steps({ name, steps }: { name: string; steps: Step[] }) {
  return (
    <div>
      <small>{name}</small>
      <ol>
        {steps.map(({ text, kind }, at) => (
          <li key={at} className={kind === undefined ? undefined : `is-${kind}`}>
            {text}
          </li>
        ))}
      </ol>
    </div>
  );
}

/** The calls that an operation reading rows makes into the B+Tree, from left to right, with what it does between them. */
export function Calls() {
  return (
    <div className="resume-calls">
      <p>開いたテーブルの行を読む操作は、B+Tree を読む呼び出しのたびに位置を保存し、次の呼び出しの前に復元する</p>
      <Steps name="複数の行を読む走査" steps={scan} />
      <Steps name="クラスタ化インデックスを一意の条件で探す、ロックを取らない読み取り" steps={uniqueRead} />
    </div>
  );
}
