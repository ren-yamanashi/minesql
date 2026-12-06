import texts from "virtual:ui-texts";
import { otherScheme } from "./scheme.ts";
import { chooseScheme, useScheme } from "./use-scheme.ts";

/** The button that switches the site to the other color scheme, named by the scheme it switches to. */
export function SchemeButton() {
  const next = otherScheme(useScheme());
  return (
    <button type="button" className="scheme-button" onClick={() => chooseScheme(next)}>
      {texts.scheme[next]}
    </button>
  );
}
