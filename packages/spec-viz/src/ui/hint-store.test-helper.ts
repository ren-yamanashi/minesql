import { hideHovered, showHovered } from "./hint-store.ts";

/** Leaves the store of the description with nothing shown, kept or going: a description shown, then hidden. */
export function resetHovered(): void {
  showHovered({ id: "", title: "", html: "", rect: {} as DOMRect });
  hideHovered();
}
