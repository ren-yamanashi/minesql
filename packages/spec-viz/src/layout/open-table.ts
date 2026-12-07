import { moveFocusTo } from "../ui/focus.ts";

// The clicked field carries the name before the change and the opened table's band after it, so that the band grows
// out of the field (as a module's diagram grows out of its element in the overview). The rest of the page is not
// cross-faded (styles/layouts.css): it scrolls, and the two scroll positions would show on top of each other.
const name = "open-table";
const openingAttribute = "data-open-table";

/** Brings the band of a table into view on the page just moved to, and moves the focus to it. */
export function showTable(band: HTMLElement): void {
  band.scrollIntoView({ block: "center" });
  moveFocusTo(band);
}

/** Brings the band of the table into view, growing it out of the field that opens it. */
export function openTable(field: HTMLElement, band: HTMLElement): void {
  const show = () => {
    field.style.removeProperty("view-transition-name");
    band.style.setProperty("view-transition-name", name);
    band.scrollIntoView({ block: "center" });
    moveFocusTo(band);
  };
  if (!("startViewTransition" in document)) {
    show();
    return;
  }
  field.style.setProperty("view-transition-name", name);
  document.documentElement.setAttribute(openingAttribute, "");
  const transition = document.startViewTransition(show);
  void transition.finished.finally(() => {
    band.style.removeProperty("view-transition-name");
    document.documentElement.removeAttribute(openingAttribute);
  });
}
