import { examples } from "./examples";
import { type Conditions, isInsert, type Statement, sqlOf } from "./server";

type Props = { conditions: Conditions; onChange: (conditions: Conditions) => void };

const STATEMENTS: readonly Statement[] = [
  "insert",
  "insert-many",
  "insert-explicit",
  "insert-mixed",
  "insert-duplicate",
  "update",
  "delete",
];
const INCREMENTS = [1, 10];

const isSame = (one: Conditions, other: Conditions): boolean =>
  (Object.keys(one) as (keyof Conditions)[]).every((key) => one[key] === other[key]);

/** The conditions with the changes. What a choice leaves without use goes back to its first value. */
export function changed(conditions: Conditions, changes: Partial<Conditions>): Conditions {
  const next = { ...conditions, ...changes };
  return {
    ...next,
    increment: isInsert(next) ? next.increment : 1,
    ending: next.isInBegin ? next.ending : "commit",
  };
}

export function Controls({ conditions, onChange }: Props) {
  const change = (changes: Partial<Conditions>) => onChange(changed(conditions, changes));
  return (
    <div className="operate-controls boundary-controls">
      <div className="operate-row">
        <label>
          ステートメント
          <select
            value={conditions.statement}
            onChange={({ target }) => change({ statement: target.value as Statement })}
          >
            {STATEMENTS.map((statement) => (
              <option key={statement} value={statement}>
                {sqlOf({ ...conditions, statement })}
              </option>
            ))}
          </select>
        </label>
        <label>
          AUTO_INCREMENT の増分
          <select
            value={conditions.increment}
            disabled={!isInsert(conditions)}
            onChange={({ target }) => change({ increment: Number(target.value) })}
          >
            {INCREMENTS.map((increment) => (
              <option key={increment} value={increment}>
                {increment}
              </option>
            ))}
          </select>
        </label>
      </div>
      <div className="operate-row">
        <label>
          <input
            type="checkbox"
            checked={conditions.isInBegin}
            onChange={({ target }) => change({ isInBegin: target.checked })}
          />
          BEGIN の後に実行する
        </label>
        <label>
          トランザクションの終わり
          <select
            value={conditions.ending}
            disabled={!conditions.isInBegin}
            onChange={({ target }) => change({ ending: target.value as Conditions["ending"] })}
          >
            <option value="commit">COMMIT</option>
            <option value="rollback">ROLLBACK</option>
          </select>
        </label>
      </div>
      <div className="operate-row is-quiet">
        例で見る:
        {examples.map(({ title, conditions: chosen }) => (
          <button key={title} type="button" aria-pressed={isSame(chosen, conditions)} onClick={() => onChange(chosen)}>
            {title}
          </button>
        ))}
      </div>
    </div>
  );
}
