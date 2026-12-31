import { Box, Label, Picture, Stroke } from "../buffer-questions/shapes";
import { type Difference, Versus } from "../buffer-questions/tables";
import type { Answer } from "../questions/answer";
import { inMySQLOf } from "../rules/model";
import { places } from "./places";

const { ruleOf } = places.rules;

function stated(item: string, id: string): Difference {
  const rule = ruleOf(id);
  if (rule?.shape !== "invariant") throw new Error(`no invariant: ${id}`);
  return { item, mysql: inMySQLOf(rule), minesql: rule.statement };
}

const STATE = 78;
const MYSQL_STATES = ["未開始", "進行中", "準備済み", "コミット済み"];
const MINESQL_STATES = ["未開始", "進行中", "コミット済み"];

/** The states of a transaction of MySQL, above those of MineSQL. */
function States() {
  return (
    <Picture
      width={332}
      height={196}
      label="MySQL のトランザクションの状態は、未開始、進行中、準備済み、コミット済みと、非同期にロールバックされた印つきの未開始。MineSQL は、未開始、進行中、コミット済みの 3 つ"
    >
      <Label x={4} y={14} text="MySQL" anchor="start" isStrong />
      {MYSQL_STATES.map((state, at) => (
        <Box
          key={state}
          x={4 + at * (STATE + 4)}
          y={22}
          width={STATE}
          height={30}
          lines={[state]}
          kind={state === "準備済み" ? "dirty" : "plain"}
          isMarked={state === "準備済み"}
        />
      ))}
      <Box
        x={4}
        y={58}
        width={STATE * 3 + 8}
        height={30}
        lines={["非同期にロールバックされた印つきの未開始"]}
        kind="dirty"
        isMarked
      />
      <Label x={4} y={130} text="MineSQL" anchor="start" isStrong />
      {MINESQL_STATES.map((state, at) => (
        <Box key={state} x={4 + at * (STATE + 4)} y={138} width={STATE} height={30} lines={[state]} />
      ))}
    </Picture>
  );
}

const ROW = 92;
const ROWS = ["1 行目", "2 行目", "3 行目"];
const FIRST = 40;

function Records({ y, marked }: { y: number; marked: number }) {
  return (
    <>
      {ROWS.map((row, at) => (
        <Box key={row} x={FIRST + at * (ROW + 4)} y={y} width={ROW} height={30} lines={[row]} kind="disk" />
      ))}
      {ROWS.slice(0, marked).map((row, at) => (
        <Stroke key={row} d={`M${FIRST - 2 + at * (ROW + 4)} ${y - 10} v50`} isMarked />
      ))}
    </>
  );
}

/** Where a rollback can stop among the undo log records of a statement that changes three rows. */
function Savepoints() {
  return (
    <Picture
      width={332}
      height={222}
      label="3 行を変えるステートメントの undo ログレコードの並びで、MySQL はステートメントの開始時点と 1 行ごとにセーブポイントを持ち、名前付きのセーブポイントも持つ。MineSQL は、ステートメントの開始時点のものだけを持つ"
    >
      <Label x={4} y={14} text="MySQL" anchor="start" isStrong />
      <Label x={FIRST - 2} y={32} text="ステートメントの開始時点" anchor="start" isMuted />
      <Records y={48} marked={3} />
      <Label x={FIRST + ROW + 2} y={102} text="1 行ごと" anchor="start" isMuted />
      <Label x={FIRST + (ROW + 4) * 2 - 2} y={102} text="1 行ごと" anchor="start" isMuted />
      <Label x={4} y={124} text="ほかに、名前付きのセーブポイント" anchor="start" isMuted />
      <Label x={4} y={154} text="MineSQL" anchor="start" isStrong />
      <Label x={FIRST - 2} y={172} text="ステートメントの開始時点" anchor="start" isMuted />
      <Records y={188} marked={1} />
    </Picture>
  );
}

const ACCESS_MODES = ["START TRANSACTION READ ONLY", "START TRANSACTION READ WRITE"];

function AccessModes() {
  return (
    <Picture
      width={240}
      height={ACCESS_MODES.length * 40}
      label="MineSQL は、START TRANSACTION READ ONLY と START TRANSACTION READ WRITE を持たない"
    >
      {ACCESS_MODES.map((mode, at) => (
        <Box key={mode} x={4} y={4 + at * 40} width={232} height={32} lines={[mode]} kind="off" />
      ))}
    </Picture>
  );
}

export const unlikeMysql: Answer = {
  lead: (
    <p>
      トランザクションの仕組みは、InnoDB 8.4 と同じにする。持たない機能 (2
      相コミット、XA、名前付きのセーブポイント、テーブルロック) の分だけ、状態とセーブポイントを減らす
    </p>
  ),
  ask: "トランザクションの、どの部分についてか",
  cases: [
    {
      id: "states",
      when: "トランザクションの状態",
      then: "未開始、進行中、コミット済みの 3 つを持つ",
      figure: (
        <>
          <States />
          <Versus differences={[stated("トランザクションの状態", "states")]} />
        </>
      ),
      effect:
        "バイナリログと XA を持たないので、準備済みの状態を持たない。レプリケーションを持たないので、高優先度のトランザクションと、非同期のロールバックを持たない",
      details: [{ rule: "states" }],
    },
    {
      id: "savepoint",
      when: "セーブポイント",
      then: "ステートメントの開始時点のものだけを持つ",
      figure: (
        <>
          <Savepoints />
          <Versus differences={[stated("セーブポイントの種類", "statement-savepoint-only")]} />
        </>
      ),
      effect: "SAVEPOINT、ROLLBACK TO SAVEPOINT、RELEASE SAVEPOINT を持たない",
      details: [{ rule: "statement-savepoint-only" }],
    },
    {
      id: "read-write",
      when: "読み取り専用と読み書き",
      then: "排他の行ロックを取る前に、読み書きに切り替える",
      figure: (
        <>
          <Versus differences={[stated("読み書きに切り替えるとき", "switch-before-row-lock")]} />
          <AccessModes />
        </>
      ),
      effect: "切り替わる操作は MySQL と同じ。START TRANSACTION READ ONLY と READ WRITE は持たない",
      details: [{ rule: "switch-before-row-lock" }, { rule: "switch-by-operation" }],
    },
  ],
  common: [],
};
