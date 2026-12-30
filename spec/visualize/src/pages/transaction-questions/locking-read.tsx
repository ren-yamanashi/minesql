import type { Answer } from "../questions/answer";
import { type Step, Trace } from "./trace";

const BEGIN: Step = { does: "BEGIN", state: ["未開始"] };
const SHARE: Step = { does: "SELECT ... FOR SHARE", state: ["ID 0", "S の行ロック"] };

export const lockingRead: Answer = {
  lead: (
    <p>
      トランザクション ID
      は、トランザクションが読み書きになるときに払い出す。読み取りで始まったトランザクションは、読み書きに切り替わるまで
      ID 0 のまま
    </p>
  ),
  ask: "行に取るのは、共有の行ロックか、排他の行ロックか",
  cases: [
    {
      id: "for-share",
      when: "FOR SHARE で、共有の行ロックを取る",
      then: "ID を得ない",
      figure: (
        <Trace
          rows={3}
          steps={[BEGIN, { ...SHARE, isMarked: true }]}
          result="行ロックを持っていても、ID は 0"
          label="FOR SHARE では読み書きに切り替わらず、ID 0 のまま共有の行ロックを持つ"
        />
      ),
      effect: "進行中の読み書きのトランザクションの一覧に入らないので、ほかの Read View を大きくしない",
      details: [{ rule: "switch-by-operation", part: "rows.`FOR SHARE`" }, { rule: "read-only-not-in-list" }],
    },
    {
      id: "for-update",
      when: "FOR UPDATE で、排他の行ロックを取る",
      then: "行ロックを取る前に、ID を得る",
      figure: (
        <Trace
          rows={3}
          steps={[BEGIN, { does: "SELECT ... FOR UPDATE", state: ["ID 12", "X の行ロック"], isMarked: true }]}
          result="ID を得てから、X の行ロックを取る"
          label="FOR UPDATE の対象の探索で読み書きに切り替わり、ID 12 を得てから排他の行ロックを取る"
        />
      ),
      effect: "まだ何も変えていなくても、読み書きのトランザクションになる",
      details: [
        { rule: "switch-by-operation", part: "rows.`FOR UPDATE` の対象の探索" },
        { rule: "switch-before-row-lock" },
        { rule: "switch-steps" },
      ],
    },
    {
      id: "update-later",
      when: "FOR SHARE の後に、行を変える",
      then: "変えるステートメントで、ID を得る",
      figure: (
        <Trace
          rows={3}
          steps={[BEGIN, SHARE, { does: "UPDATE", state: ["ID 12", "S と X の行ロック"], isMarked: true }]}
          result="UPDATE の対象を探すときに切り替わる"
          label="FOR SHARE では ID 0 のままで、後の UPDATE の対象の探索で ID 12 を得る"
        />
      ),
      effect: "FOR SHARE で取った S の行ロックも、持ったまま",
      details: [{ rule: "switch-by-operation", part: "rows.UPDATE / DELETE の対象の探索" }, { rule: "switch-steps" }],
    },
  ],
  common: ["id-timing", "start-read-only"],
};
