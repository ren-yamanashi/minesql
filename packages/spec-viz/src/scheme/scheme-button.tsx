import texts from "virtual:ui-texts";
import { Button } from "../ui/button.tsx";
import { otherScheme } from "./scheme.ts";
import { chooseScheme, useScheme } from "./use-scheme.ts";

/** The button that switches the site to the other color scheme, named by the scheme it switches to. */
export function SchemeButton() {
  const next = otherScheme(useScheme());
  return (
    <Button kind="plain" className="scheme-button" onClick={() => chooseScheme(next)}>
      {texts.scheme[next]}
    </Button>
  );
}
