import { Figure } from "../rules/figure";
import { type Rule, ruleById } from "../rules/model";
import type { RuleRef } from "./model-text";
import { PageDirectoryExplanation } from "./page-directory";
import { ruleTitle } from "./rule-title";
import type { Frame, Latch } from "./simulate/trace";
import "../rules/rules.css";
import "../rules/figures.css";
import "../rules/tables.css";
import "./explanation.css";

const MODES = [
  { mode: "S", when: "対象を読むだけのとき", shares: "S、SX" },
  { mode: "SX", when: "ノードの分割やマージをするとき", shares: "S" },
  { mode: "X", when: "対象を書き換えるとき", shares: "無し" },
];

const CHANGE_MODES = [
  {
    mode: "optimistic",
    name: "楽観モード",
    changes: "リーフノードだけ",
    latches: "B+Tree レベルを S (リーフノードのページラッチを取ったら解放する)、リーフノードを X",
  },
  {
    mode: "pessimistic",
    name: "悲観モード",
    changes: "複数のノード (分割やマージで、ノードの数や親子のつながりが変わる)",
    latches:
      "B+Tree レベルを SX (途中で解放する条件に当たれば、操作の終わりより先に解放する)、通るブランチノード、リーフノード、左右の兄弟ノードを X",
  },
];

const SEARCH_MODE_USES: Record<string, string> = {
  G: "ある値より大きい範囲を、小さい方から読む (WHERE id > 20)",
  GE: "等しいキーを探す (WHERE id = 20)。ある値以上の範囲を、小さい方から読む (WHERE id >= 20)",
  L: "ある値より小さい範囲を、大きい方から読む (WHERE id < 20 ORDER BY id DESC)",
  LE: "挿入する位置を探す。ある値以下の範囲を、大きい方から読む (WHERE id <= 20 ORDER BY id DESC)",
};

/** The rule of the search modes with a column that says when each mode is used. */
function withUses(rule: Rule): Rule {
  if (rule.id !== "search-mode" || rule.shape !== "lookup") return rule;
  return {
    ...rule,
    values: [...rule.values, "このモードで検索する例"],
    rows: rule.rows.map((row) => ({ ...row, value: [...row.value, SEARCH_MODE_USES[row.key[0]]] })),
  };
}

function ChangeModeExplanation({ mode: current }: { mode: string }) {
  return (
    <section className="operate-explanation">
      <h3>楽観モードと悲観モード</h3>
      <p>
        多くの操作はリーフノードを変えるだけで終わるので、まず楽観モードで試し、それで済まないときだけ悲観モードに切り替える。最初から悲観モードにすると、SX
        は同時に 1 つの操作しか持てないので、分割もマージもしない操作どうしまで順番待ちになる
      </p>
      <table className="rules-table">
        <thead>
          <tr>
            <th>モード</th>
            <th>変えるもの</th>
            <th>取るラッチ</th>
          </tr>
        </thead>
        <tbody>
          {CHANGE_MODES.map(({ mode, name, changes, latches }) => (
            <tr key={mode} className={mode === current ? "is-applied" : undefined}>
              <th>{name}</th>
              <td>{changes}</td>
              <td>{latches}</td>
            </tr>
          ))}
        </tbody>
      </table>
      <p className="operate-applies">色の付いた行が、このステップのモード</p>
    </section>
  );
}

/** The place of the case or the row that the step takes, counted from 1. */
export function placeOf(rule: Rule | undefined, part?: string): string | undefined {
  const [field, name] = part?.split(".") ?? [];
  if (field === "cases") return name;
  if (field === "otherwise") return field;
  if (field === "rows" && rule?.shape === "decision-table") return name;
  if (field !== "rows" || rule?.shape !== "lookup") return undefined;
  return String(rule.rows.findIndex(({ key }) => key.includes(name)) + 1);
}

function RuleExplanation({ rule: ref }: { rule: RuleRef }) {
  const rule = ruleById.get(ref.rule);
  if (rule === undefined) return null;
  const place = placeOf(rule, ref.part);
  return (
    <section className="operate-explanation" data-applies={place}>
      <h3>{ruleTitle(ref.rule)}</h3>
      <Figure rule={withUses(rule)} />
      {place !== undefined && <p className="operate-applies">色の付いた行が、このステップに当てはまる</p>}
      {ref.rule === "branch-search-mode" && ref.part === "rows.GE" && (
        <p className="operate-reason">
          <strong>等しいキーがあっても選ばない理由</strong>:
          複数のカラムからなるキーを、先頭のカラムの値だけで探すことがある。そのとき、同じ値のレコードが左の子ノードの末尾にもありうるので、等しいキーの子ノードへ直接降りると見落とす。左の子ノードから探し、そこに無ければ右隣のリーフノードへ移る
        </p>
      )}
    </section>
  );
}

function LatchExplanation({ modes }: { modes: string[] }) {
  return (
    <section className="operate-explanation">
      <h3>ラッチ</h3>
      <p>
        並行する操作が同じノードを同時に変えて、中身が食い違うのを防ぐ。ノードを読み書きする間だけ持つもので、トランザクションが終わるまで持つロックとは別のもの
      </p>
      <p>
        <strong>B+Tree レベルのラッチ</strong>はツリー全体のノードの数と親子のつながりを、<strong>ページラッチ</strong>
        はノード 1 つを守る
      </p>
      <table className="rules-table">
        <thead>
          <tr>
            <th>種類</th>
            <th>使うとき</th>
            <th>ほかの操作が同時に持てるラッチ</th>
          </tr>
        </thead>
        <tbody>
          {MODES.map(({ mode, when, shares }) => (
            <tr key={mode} className={modes.includes(mode) ? "is-applied" : undefined}>
              <th>
                <span className={`operate-latch-name is-${mode.toLowerCase()}`}>ラッチ ({mode})</span>
              </th>
              <td>{when}</td>
              <td>{shares}</td>
            </tr>
          ))}
        </tbody>
      </table>
      {modes.length > 0 && <p className="operate-applies">色の付いた行が、このステップで取る種類</p>}
    </section>
  );
}

type Props = {
  frame: Pick<Frame, "path" | "rules" | "changeMode"> & { latches?: readonly Latch[] };
  latchesBefore?: readonly Latch[];
};

/** What the rules, the mode of the change and the latches of the step mean. */
export function Explanations({ frame: { path, rules = [], changeMode, latches = [] }, latchesBefore = [] }: Props) {
  const taken = latches.filter((latch) => !latchesBefore.includes(latch));
  const hasReleased = latchesBefore.some((latch) => !latches.includes(latch));
  return (
    <>
      {rules.map((ref) => (
        <RuleExplanation key={`${ref.rule} ${ref.part}`} rule={ref} />
      ))}
      {path.some(({ step }) => step === "binary-search" || step === "search-in-leaf") && <PageDirectoryExplanation />}
      {changeMode !== undefined && <ChangeModeExplanation mode={changeMode} />}
      {(taken.length > 0 || hasReleased) && <LatchExplanation modes={taken.map(({ mode }) => mode)} />}
    </>
  );
}
