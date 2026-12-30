import type { Latch } from "./model";

const actions: Record<string, string> = { acquire: "取る", release: "解放する", hold: "持ち続ける" };

function nameOf(on: string): string {
  if (on === "ツリー") return "ツリーラッチ";
  // The model has ラッチ alone where its sentence does not say what the latch is on
  return on.endsWith("ラッチ") ? on : `${on}のラッチ`;
}

/** One latch operation as a sentence. The mode is left out when the specification does not state it. */
export function latchText(latch: Latch): string {
  const mode = latch.mode === undefined ? "" : ` ${latch.mode} ${latch.orStronger ? "以上で" : "で"}`;
  const at = latch.at === undefined ? "" : `${latch.at}、`;
  const until = latch.until === undefined ? "" : ` (期間: ${latch.until})`;
  return `${at}${nameOf(latch.on)}を${mode}${actions[latch.action]}${until}`;
}
