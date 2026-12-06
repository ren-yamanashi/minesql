import { fill, type UiTexts } from "../../site/ui-texts.ts";

/** What a playback shows at a step: the template of `announce` that reads it, and the values the template takes. */
export interface Shown {
  template: keyof UiTexts["announce"];
  values: Record<string, string>;
}

/** What a screen reader says at a step: where the playback stands, then what it shows there (none: nothing more). */
export function announcement(words: UiTexts["announce"], status: string, shown?: Shown): string {
  if (!shown || status === "") return status;
  return fill(words[shown.template], { status, ...shown.values });
}
