import type { Answer } from "../questions/answer";
import { type Step, Trace } from "./trace";

const BEGIN: Step = { does: "BEGIN", state: ["未開始"] };
const LOST = "接続が切れる";

export const disconnect: Answer = {
  lead: (
    <p>
      接続が切れたときに進行中のトランザクションがあれば、ストレージエンジンはそのトランザクションを全体で戻す。図の
      UPDATE は、どれも最後まで終わっている
    </p>
  ),
  ask: "変更は、コミットされているか",
  cases: [
    {
      id: "active",
      when: "BEGIN の中で、まだコミットしていない",
      then: "変更をすべて戻す",
      figure: (
        <Trace
          rows={4}
          steps={[
            BEGIN,
            { does: "UPDATE", state: ["進行中"] },
            { does: LOST, state: ["全体を戻して", "未開始"], isMarked: true },
          ]}
          result="UPDATE の変更は残らない"
          label="BEGIN の中で接続が切れたので、終わったステートメントの変更も含めて全体を戻す"
        />
      ),
      effect: "トランザクションの行ロックも解放する",
      details: [{ rule: "whole-rollback-bound" }, { rule: "whole-rollback-end" }, { rule: "whole-rollback-sync" }],
    },
    {
      id: "committed",
      when: "BEGIN の中で、コミットした後",
      then: "変更は残る",
      figure: (
        <Trace
          rows={4}
          steps={[
            BEGIN,
            { does: "UPDATE", state: ["進行中"] },
            { does: "COMMIT", state: ["コミットして", "未開始"] },
            { does: LOST, state: ["未開始のまま"], isMarked: true },
          ]}
          result="UPDATE の変更は残る"
          label="コミットした後に接続が切れたので、戻すトランザクションが無い"
        />
      ),
      effect: "進行中のトランザクションが無いので、戻すものが無い",
      details: [{ rule: "commit-point" }],
    },
    {
      id: "outside",
      when: "BEGIN の外で、ステートメントが終わった後",
      then: "変更は残る",
      figure: (
        <Trace
          rows={4}
          steps={[
            { does: "UPDATE", state: ["コミットして", "未開始"] },
            { does: LOST, state: ["未開始のまま"], isMarked: true },
          ]}
          result="UPDATE の変更は残る"
          label="BEGIN の外の UPDATE は終わりにコミットするので、接続が切れても変更は残る"
        />
      ),
      effect: "BEGIN の外では、ステートメントごとにコミットする",
      details: [{ rule: "commit-at-statement-end" }],
    },
  ],
  common: ["rollback-on-disconnect"],
};
