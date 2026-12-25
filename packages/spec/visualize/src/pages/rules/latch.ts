import type { Latch } from "./model";

const actions: Record<string, string> = { acquire: "取る", release: "解放する", hold: "持ち続ける" };

/** One latch operation as a sentence. The mode is left out when the specification does not state it. */
export function latchText(latch: Latch): string {
  const mode = latch.mode === undefined ? "" : ` ${latch.mode} ${latch.orStronger ? "以上で" : "で"}`;
  const at = latch.at === undefined ? "" : `${latch.at}、`;
  const until = latch.until === undefined ? "" : ` (期間: ${latch.until})`;
  return `${at}${latch.on}のラッチを${mode}${actions[latch.action]}${until}`;
}
