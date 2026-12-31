import { flows } from "../model-text";
import type { Conditions } from "../server";
import type { Frame } from "../simulate/trace";
import { hasBuffer } from "./by-rules";

/** A step of the statement outside of the calls for a row: the steps of the flow, the request and the rules. */
export type Step = { path: string[]; request?: string; rules: string[] };

const RESET_AFTER = "状態をリセットする (テーブルキャッシュから取った後)";
const RESET_BEFORE = "リセットする (テーブルキャッシュに返す前)";
const access = (name: string, ...rules: string[]): Step => ({
  path: ["access"],
  request: name,
  rules: [`operations/rows.${name}`, ...rules].toSorted(),
});

/** The case of `give-range-end` that has the server hand the end of the range, or undefined where it does not. */
function caseOfGiving({ isBackward, hasCondition }: Conditions): string | undefined {
  if (!isBackward) return "cases.1";
  return hasCondition ? "cases.2" : undefined;
}

/** The steps up to the first call for a row, as the flow and the conditions have them. */
export function stepsBefore(conditions: Conditions): Step[] {
  const { hasUnused, hasCondition, wantsBuffer } = conditions;
  const opened: Step[] = hasUnused
    ? [
        { path: ["is-unused:yes"], rules: ["keep-in-table-cache"] },
        { path: ["take"], rules: ["exclusive-open-table", "keep-in-table-cache"] },
        { path: ["reset-state"], request: RESET_AFTER, rules: [`operations/rows.${RESET_AFTER}`, "reset-after-take"] },
      ]
    : [
        { path: ["is-unused:no"], rules: ["open-when-no-unused"] },
        {
          path: ["open", "return-open-table"],
          request: "テーブルを開く",
          rules: ["build-format", "exclusive-open-table", "pass-definition"],
        },
      ];
  const given = hasBuffer(conditions)
    ? [access("レコードバッファを渡す", "give-record-buffer/rows.1", "record-buffer-size")]
    : [];
  const asked = access(
    "レコードバッファを使えるかを問う",
    `give-record-buffer/rows.${hasBuffer(conditions) ? 1 : 2}`,
    "prefetch-reads",
  );
  const giving = caseOfGiving(conditions);
  return [
    ...opened,
    { path: ["notify-start"], request: "ステートメントの始まりを知らせる", rules: ["bind-to-transaction"] },
    ...(hasCondition ? [access("インデックス条件を渡す")] : []),
    access("使うインデックスを決める"),
    ...(wantsBuffer ? [asked, ...given] : []),
    ...(giving === undefined ? [] : [access("範囲の終わりを渡す", `give-range-end/${giving}`)]),
  ];
}

/** The steps after the last call for a row. */
export function stepsAfter(conditions: Conditions): Step[] {
  return [
    access(
      "インデックスの走査を終える",
      ...(hasBuffer(conditions) ? ["detach-record-buffer"] : []),
      ...(caseOfGiving(conditions) === undefined ? [] : ["detach-range-end"]),
    ),
    { path: ["notify-end"], request: "ステートメントの終わりを知らせる", rules: ["bind-to-transaction"] },
    { path: ["is-outside:yes", "commit"], rules: ["autocommit"] },
    { path: ["reset"], request: RESET_BEFORE, rules: [`operations/rows.${RESET_BEFORE}`, "reset-before-return"] },
    { path: ["return-to-cache"], rules: ["keep-in-table-cache"] },
  ];
}

/** The rules that a step shows, in the order of their names. */
export const rulesIn = ({ rules }: Frame): string[] =>
  rules.map(({ rule, part }) => (part === undefined ? rule : `${rule}/${part}`)).toSorted();

export const stepOf = (frame: Frame): Step => ({
  path: frame.path.map(({ step, answer }) => (answer === undefined ? step : `${step}:${answer}`)),
  request: frame.request?.name,
  rules: rulesIn(frame),
});

const ACTORS: Record<string, string> = {
  プリペア: "prepare",
  内部セッション: "session",
  エグゼキュータ: "executor",
};

/** The part of the server that the flow has do the first step of the frame. */
export function actorOf({ path }: Frame): string | undefined {
  const step = flows[path[0].flow].steps[path[0].step] as { actor?: string };
  return ACTORS[step.actor ?? ""];
}
