import { fadedStyle } from "../../c4/colors.ts";
import type { ClassTone, PageClass } from "../../site/models.ts";
import { fill, type UiTexts } from "../../site/ui-texts.ts";
import { inlineHtml } from "../layout/field-html.ts";
import type { DrawnHint } from "../ui/drawn-hints.ts";

/** The deepest nesting the colors give a fill of its own: a box nested deeper is filled like one this deep. */
const deepestLayer = 4;

/** The fill of a class and the color of its text, as CSS values: like the element of the diagram of the parts it stands for. */
export function toneColors(tone: ClassTone): { fill: string; text: string } {
  if (tone.kind === "accent") return { fill: "var(--accent)", text: "var(--on-accent)" };
  if (tone.kind === "layer") {
    return { fill: `var(--accent-layer-${Math.min(Math.max(tone.depth, 1), deepestLayer)})`, text: "var(--text)" };
  }
  const faded = fadedStyle(tone.color);
  return {
    fill: faded?.["--likec4-palette-fill"] ?? "var(--paper)",
    text: faded?.["--likec4-palette-hiContrast"] ?? "var(--text)",
  };
}

/**
 * The box mermaid draws for the class in the SVG: mermaid gives it the id `<svg id>-classId-<name>-<counter>`.
 * Undefined when the SVG has none.
 */
export function classNode(svg: Element, name: string): Element | undefined {
  const prefix = `${svg.id}-classId-${name}-`;
  return [...svg.querySelectorAll("g.node")].find(
    (node) => node.id.startsWith(prefix) && /^\d+$/.test(node.id.slice(prefix.length)),
  );
}

/** Fills each class of the drawn diagram like its element, and shows the description of a described class on hover and focus. */
export function toneClasses(svg: Element, scope: string, classes: PageClass[], words: UiTexts["classes"]): DrawnHint[] {
  return classes.flatMap((found) => {
    const node = classNode(svg, found.name) as (Element & ElementCSSInlineStyle) | undefined;
    if (!node) return [];
    const { fill: color, text } = toneColors(found.tone);
    node.classList.add("class-toned");
    node.style.setProperty("--class-fill", color);
    node.style.setProperty("--class-text", text);
    if (found.description.length === 0) return [];
    const items = found.description.map((item) => `<li>${inlineHtml(item)}</li>`).join("");
    const description = found.description.map((item) => item.replaceAll("`", "")).join(" ");
    return [
      {
        element: node,
        hint: { id: `${scope}#${found.name}`, title: found.name, html: `<ul>${items}</ul>` },
        label: fill(words.described, { name: found.name, description }),
        role: words.class,
      },
    ];
  });
}
