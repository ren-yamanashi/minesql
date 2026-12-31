import { examples } from "./examples";
import { type Conditions, POINT, RANGE } from "./server";

type Props = { conditions: Conditions; onChange: (conditions: Conditions) => void };

const isSame = (one: Conditions, other: Conditions): boolean =>
  (Object.keys(one) as (keyof Conditions)[]).every((key) => one[key] === other[key]);

/** The conditions with the changes. A scan from the upper end takes no index condition. */
export function changed(conditions: Conditions, changes: Partial<Conditions>): Conditions {
  const next = { ...conditions, ...changes };
  return next.isBackward ? { ...next, hasCondition: false } : next;
}

export function Controls({ conditions, onChange }: Props) {
  const change = (changes: Partial<Conditions>) => onChange(changed(conditions, changes));
  const check = (name: keyof Conditions, text: string, isDisabled = false) => (
    <label key={name}>
      <input
        type="checkbox"
        checked={conditions[name]}
        disabled={isDisabled}
        onChange={({ target }) => change({ [name]: target.checked })}
      />
      {text}
    </label>
  );
  return (
    <div className="operate-controls boundary-controls">
      <div className="operate-row">
        <label>
          範囲
          <select
            value={conditions.isPoint ? "point" : "range"}
            onChange={({ target }) => change({ isPoint: target.value === "point" })}
          >
            <option value="range">{`a >= ${RANGE.low} AND a <= ${RANGE.high}`}</option>
            <option value="point">{`a = ${POINT} (1 点)`}</option>
          </select>
        </label>
        <label>
          向き
          <select
            value={conditions.isBackward ? "backward" : "forward"}
            onChange={({ target }) => change({ isBackward: target.value === "backward" })}
          >
            <option value="forward">昇順</option>
            <option value="backward">逆順</option>
          </select>
        </label>
        {check("hasCondition", "インデックス条件を渡す (逆順では渡さない)", conditions.isBackward)}
        {check("wantsBuffer", "レコードバッファを渡す")}
      </div>
      <div className="operate-row">
        {check("isLocking", "ロック読み取り (FOR UPDATE)")}
        {check("hasUnused", "テーブルキャッシュに、未使用の開いたテーブルがある")}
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
