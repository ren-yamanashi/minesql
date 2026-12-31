import type { Statement } from "../server";

const STEPS = ["準備", "走査", "並べ替え", "一括ロード", "書き出し", "適用", "コミット", "終わり"] as const;
export type Step = (typeof STEPS)[number];
/** Rule `keep-scan-order`: the rebuild that keeps the primary key neither collects the entries nor sorts them. */
export const stepsOf = (statement: Statement): readonly Step[] =>
  statement === "add column" ? STEPS.filter((step) => step !== "走査" && step !== "並べ替え") : STEPS;
/** The steps at which a rebuild looks at its row log. */
export const READERS: readonly Step[] = ["走査", "並べ替え", "一括ロード", "適用", "コミット"];
