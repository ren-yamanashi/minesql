import type { Answer } from "../questions/answer";
import { Versions } from "../undo-questions/versions";

type Props = { newest: number; second: number; result: string; label: string };

/** The versions of a row while the purge handles the undo log record of the change of ID 101 from 20 to 10. */
function Purged({ newest, second, result, label }: Props) {
  const value = 20;
  return (
    <Versions
      record={{ value, isDeleteMarked: newest !== value }}
      versions={[
        { id: 105, value: newest },
        { id: 103, value: second },
        { id: 101, value: 10 },
        { id: 89, value, said: "比べない" },
      ]}
      result={result}
      label={label}
    />
  );
}

export const secondaryPurge: Answer = {
  lead: (
    <p>
      図では、パージが、値を 20 から 10 に変えた更新の undo ログレコードを処理する。消す候補は、変える前の値 20
      のレコード。ID はトランザクション ID で、パージ用の Read View からは、ID 101 までの変更が見える
    </p>
  ),
  ask: "レコードと等しいバージョンが残っているか",
  cases: [
    {
      id: "current",
      when: "今のバージョンが等しい",
      then: "消せない",
      figure: (
        <Purged
          newest={20}
          second={30}
          result="今のバージョンのために残す"
          label="今のバージョンが、レコードと同じ値 20 を持つ"
        />
      ),
      effect: "後の更新が、値を 20 に戻している",
      details: [{ rule: "secondary-removable" }],
    },
    {
      id: "old",
      when: "古いバージョンが等しい",
      then: "消せない",
      figure: (
        <Purged
          newest={30}
          second={20}
          result="古いバージョンのために残す"
          label="1 つ前のバージョンが、レコードと同じ値 20 を持つ"
        />
      ),
      effect: "古いバージョンを読む Read View が、残っているかもしれない",
      details: [{ rule: "secondary-needed" }, { rule: "secondary-removable" }],
    },
    {
      id: "none",
      when: "どのバージョンも等しくない",
      then: "消せる",
      figure: (
        <Purged
          newest={40}
          second={30}
          result="レコードを消す"
          label="残っているバージョンは、どれも値 20 を持たない"
        />
      ),
      effect: "ID 89 のバージョンは、どの Read View も読まない",
      details: [{ rule: "secondary-removable" }, { rule: "worker-removes" }],
    },
  ],
  common: ["purge-update"],
};
