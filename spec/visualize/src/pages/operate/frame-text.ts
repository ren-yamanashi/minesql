import type { Flows, FlowStep } from "./model-text";
import type { Operation } from "./simulate/run";
import type { Answer, Frame, Visit } from "./simulate/trace";

export type Branch = { answer: Answer; label: string; leadsTo: string; isTaken: boolean };

function stepOf(flows: Flows, { flow, step }: Visit): FlowStep {
  const found = flows[flow]?.steps[step];
  if (found === undefined) throw new Error(`no step of ${flow}: ${step}`);
  return found;
}

export function visitText(flows: Flows, visit: Visit): string {
  const { text, question } = stepOf(flows, visit);
  return text ?? question ?? visit.step;
}

/** Both ways out of a decision, or nothing for a step that is not one. */
export function branchesOf(flows: Flows, visit: Visit): Branch[] {
  const { yes, no } = stepOf(flows, visit);
  if (visit.answer === undefined) return [];
  return (["yes", "no"] as const).map((answer) => {
    const target = answer === "yes" ? yes : no;
    return {
      answer,
      label: answer === "yes" ? "はい" : "いいえ",
      leadsTo: target === undefined ? "ここで終わる" : visitText(flows, { flow: visit.flow, step: target }),
      isTaken: answer === visit.answer,
    };
  });
}

export function headingOf(flows: Flows, { text, path }: Pick<Frame, "text" | "path">): string {
  const last = path.at(-1);
  if (text !== undefined || last === undefined) return text ?? "";
  return visitText(flows, last);
}

export function operationText(operation: Operation): string {
  switch (operation.kind) {
    case "search":
      return `${operation.key} を検索する`;
    case "insert":
      return operation.size === 2 ? `2 マスの ${operation.key} を挿入する` : `${operation.key} を挿入する`;
    case "update":
      return operation.size === undefined
        ? `${operation.key} の値を更新する`
        : `${operation.key} を ${operation.size} マスの値に更新する`;
    case "rekey":
      return `${operation.key} のキーを ${operation.to} に変える`;
    case "estimate":
      return `${operation.key} 以上 ${operation.to} 以下の行数を見積もる`;
    case "delete":
      return `${operation.key} を削除する`;
    case "rollback":
      return `${operation.key} の挿入をロールバックする`;
    case "scan":
      return `${operation.key} から${operation.isBackward ? "小さい方" : "大きい方"}へ走査する`;
    case "purge":
      return "パージする";
  }
}
