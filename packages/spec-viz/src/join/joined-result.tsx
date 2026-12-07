import texts from "virtual:ui-texts";
import type { JoinItem, PageJoin } from "../../site/joins.ts";
import { fill } from "../../site/ui-texts.ts";
import { InlineText } from "../relation/spec-markdown.tsx";
import { Button } from "../ui/button.tsx";
import { scrollBehavior } from "../ui/motion.ts";
import { oneLine } from "./lit.ts";

const words = texts.joins;

/** What an item lights in other drawings: one join with the items it lights. */
export type Lights = { join: PageJoin; items: JoinItem[] }[];

/** Markdown without its code spans' backticks, for a screen reader. */
const plain = (markdown: string) => markdown.replaceAll("`", "");

/** The words that say what the chosen item lights in the drawings other than the overview, for a screen reader. */
export function litText(lights: Lights): string {
  return lights
    .filter(({ join }) => join.target !== "overview")
    .map(({ join, items }) =>
      fill(words.marked, { title: join.title, items: items.map((item) => oneLine(item.label)).join(", ") }),
    )
    .map(plain)
    .join(" ");
}

/** The words of the items a join lights, by the kind of the drawing they are in. */
const guides = { flowchart: words.steps, table: words.rows, tree: words.nodes } as const;

/** For each drawing other than the overview that the rows of a table light, what is marked there when one is chosen. */
export function JoinedGuide({ joins }: { joins: PageJoin[] }) {
  return joins.flatMap((join) =>
    join.target === "overview"
      ? []
      : [
          <p key={join.id} className="choice-guide">
            {fill(guides[join.target], { title: join.title })}
          </p>,
        ],
  );
}

/**
 * For each drawing other than the overview that the chosen item lights, its title and the items lit in it, each with
 * the button that brings the item into view.
 */
export function JoinedResult({ lights }: { lights: Lights }) {
  const shown = lights.filter(({ join }) => join.target !== "overview");
  if (shown.length === 0) return null;
  return (
    <ul className="join-result">
      {shown.map(({ join, items }) => (
        <li key={join.id}>
          <span className="join-result-title">{fill(words.on, { title: join.title })}</span>
          {items.map((item) => (
            <span key={item.key} className="join-result-item">
              <span lang="ja">
                <InlineText text={oneLine(item.label)} />
              </span>
              <Button
                kind="plain"
                className="join-show"
                name={fill(words.showName, { item: plain(oneLine(item.label)) })}
                onClick={() => showItem(join.to, item.key)}
              >
                {words.show}
              </Button>
            </span>
          ))}
        </li>
      ))}
    </ul>
  );
}

/** Scrolls the item of the drawing into the middle of the screen. */
function showItem(figure: string, key: string): void {
  const drawing = document.querySelector(`[data-join="${CSS.escape(figure)}"]`);
  const item = drawing?.querySelector(`[data-join-item="${CSS.escape(key)}"]`) ?? drawing;
  item?.scrollIntoView({ block: "center", behavior: scrollBehavior() });
}
