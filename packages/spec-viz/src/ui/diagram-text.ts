import { fill } from "../../site/ui-texts.ts";
import type { UiTexts } from "../../site/ui-texts.ts";

/** An element of a LikeC4 view as a screen reader reads it; the description is plain text. */
export interface ViewElement {
  id: string;
  title: string;
  description: string;
  parent: string | null;
  /** The view the element opens. */
  navigateTo?: string | null | undefined;
}

/** A line of a LikeC4 view between two elements. */
export interface ViewLine {
  id: string;
  source: string;
  target: string;
  label: string | null;
  dir?: "forward" | "back" | "both" | undefined;
}

/** What a screen reader reads for an element or a line, and whether the keyboard stops at it. */
export interface Readout {
  label: string;
  focusable: boolean;
}

/** An item of the text that stands for a diagram, with the items it contains. */
export interface TextItem {
  key: string;
  text: string;
  children: TextItem[];
}

/** A list of what a drawing shows, under the word for what the list holds. */
export interface TextGroup {
  heading: string;
  items: TextItem[];
}

const oneLine = (text: string) => text.replaceAll(/\s+/g, " ").trim();

/**
 * A title of the drawing as text: a line break in it only says where the drawing breaks the title's line
 * (`アカウント\n照合ハンドラ`), and a space meant between the lines stays before it.
 */
export const titleText = (title: string) => title.replaceAll("\n", "");

/**
 * An element read as its title and description, then where it leads. The keyboard stops at an element that opens a
 * page, or that has a description to show.
 */
export function elementReadout(element: ViewElement, texts: UiTexts["diagram"]): Readout {
  const title = oneLine(element.title);
  const description = oneLine(element.description);
  const label = description ? fill(texts.described, { title, description }) : title;
  return {
    label: element.navigateTo ? fill(texts.opensView, { label, title }) : label,
    focusable: Boolean(element.navigateTo) || description !== "",
  };
}

/**
 * A line read as the elements it joins, in its direction, and its label, then where it leads. The keyboard stops at a
 * line that opens a page (`opens`) only.
 */
export function lineReadout(
  line: ViewLine,
  elements: ViewElement[],
  texts: UiTexts["diagram"],
  opens: boolean,
): Readout {
  const titleOf = (id: string) => oneLine(elements.find((element) => element.id === id)?.title ?? id);
  const [source, target] = line.dir === "back" ? [line.target, line.source] : [line.source, line.target];
  const template = line.dir === "both" ? texts.both : texts.forward;
  const label = fill(template, { source: titleOf(source), target: titleOf(target), label: oneLine(line.label ?? "") })
    .replace(/[:：]\s*$/, "")
    .trim();
  return { label: opens ? fill(texts.opensRelation, { label }) : label, focusable: opens };
}

/** The elements as a tree, each under the element that contains it, in the order of the view. */
export function elementTree(elements: ViewElement[], texts: UiTexts["diagram"]): TextItem[] {
  const under = (parent: string | null): TextItem[] =>
    elements
      .filter((element) => element.parent === parent)
      .map((element) => ({
        key: element.id,
        text: elementReadout({ ...element, navigateTo: null }, texts).label,
        children: under(element.id),
      }));
  return under(null);
}
