import { type CSSProperties, type RefObject, useLayoutEffect, useRef, useState } from "react";
import texts from "virtual:ui-texts";
import type { PlacedItem } from "../../site/link-layout.ts";
import type { PageLinks } from "../../site/links.ts";
import { InlineText } from "../relation/spec-markdown.tsx";
import { Button } from "../ui/button.tsx";
import { Decor, HiddenText } from "../ui/decor.tsx";
import { Figure } from "../ui/figure.tsx";
import { Section } from "../ui/section.tsx";
import { TextAlternative } from "../ui/text-alternative.tsx";
import { useViewport } from "../viewport/viewport.ts";
import { chosenText, gridRows, itemKey, linePath, linksText, lit, sideColumn } from "./link-grid.ts";

const words = texts.links;

type Point = { x: number; y: number };
/** The two ends of a line; undefined before its items are drawn. */
type Ends = [Point, Point] | undefined;

/**
 * Items on the left and on the right with lines that join an item of one side to an item of the other: a line runs
 * along a row where it can, with its label over it (below it on a narrow screen). An item no line joins is drawn pale.
 * Choosing an item highlights its lines and the items at their other ends until it is chosen again.
 */
export function LinkMap({ links }: { links: PageLinks }) {
  const narrow = useViewport() === "narrow";
  const [chosen, setChosen] = useState<string>();
  const mapRef = useRef<HTMLDivElement>(null);
  const cells = useRef(new Map<string, HTMLElement>());
  const ends = useLineEnds(mapRef, cells, links, narrow);
  const grid = gridRows(links, narrow);
  const on = lit(links, chosen);
  const labelled = links.lines.some((line) => line.label !== undefined);
  const mapClass = ["link-map", narrow && "link-map-narrow", labelled && "link-map-labelled"].filter(Boolean);
  const place = (item: PlacedItem, rows: string) =>
    ({ gridRow: rows, gridColumn: sideColumn(item.side), "--link-depth": item.depth }) as CSSProperties;

  const itemCell = (item: PlacedItem) => {
    const key = itemKey(item.side, item.name);
    const className = [
      "link-item",
      `link-item-${item.side}`,
      item.box ? "link-item-box" : !item.linked && "link-item-alone",
      on.items.has(key) && "link-item-lit",
      chosen === key && "link-item-chosen",
    ].filter(Boolean);
    const content = (
      <>
        <span className="link-name" lang="ja">
          <InlineText text={item.name} />
        </span>
        {item.detail !== undefined && (
          <span className="link-detail" lang="ja">
            <InlineText text={item.detail} />
          </span>
        )}
      </>
    );
    return (
      <div
        key={key}
        className={className.join(" ")}
        style={place(item, String(grid.start(item.row)))}
        ref={(element) => {
          if (element) cells.current.set(key, element);
          else cells.current.delete(key);
        }}
      >
        {item.linked ? (
          <Button
            kind="plain"
            className="link-button"
            pressed={chosen === key}
            onClick={() => setChosen((before) => (before === key ? undefined : key))}
          >
            {content}
          </Button>
        ) : (
          <span className="link-button">{content}</span>
        )}
      </div>
    );
  };

  const body = (
    <Figure name={links.title || words.diagram}>
      <TextAlternative groups={linksText(links, words)} />
      <div className={mapClass.join(" ")} style={{ gridTemplateRows: `repeat(${grid.count}, auto)` }} ref={mapRef}>
        {links.titleRow !== undefined &&
          (["left", "right"] as const).map((side) => (
            <p key={side} className="link-side-title" style={{ gridRow: 1, gridColumn: sideColumn(side) }} lang="ja">
              {links.titles[side]}
            </p>
          ))}
        {links.items
          .filter((item) => item.box)
          .map((item) => (
            <Decor
              key={`box ${itemKey(item.side, item.name)}`}
              className="link-box"
              style={place(item, grid.item(item))}
            />
          ))}
        {links.items.map(itemCell)}
        {links.lines.map((line, index) => {
          if (line.label === undefined || line.row === undefined) return null;
          const [from, to] = ends[index] ?? [];
          // Below its line on a narrow screen, the label marks the middle of the line, wherever the sides leave it.
          const middle = from && to ? { "--link-middle": `${(from.x + to.x) / 2}px` } : {};
          return (
            <div
              key={`label ${line.left} ${line.right}`}
              className={on.lines.has(line) ? "link-label link-label-lit" : "link-label"}
              style={{ gridRow: grid.label(line.row), gridColumn: narrow ? "1 / -1" : 2, ...middle } as CSSProperties}
            >
              <p lang="ja">
                <InlineText text={line.label} />
              </p>
            </div>
          );
        })}
        <Decor className="link-lines">
          <svg>
            {links.lines.map((line, index) => {
              const [from, to] = ends[index] ?? [];
              if (!from || !to) return null;
              return (
                <g key={`${line.left} ${line.right}`} className={on.lines.has(line) ? "link-line-lit" : undefined}>
                  <path className="link-line" d={linePath(from, to)} />
                  <circle className="link-end" cx={from.x} cy={from.y} />
                  <circle className="link-end" cx={to.x} cy={to.y} />
                </g>
              );
            })}
          </svg>
        </Decor>
      </div>
      <HiddenText live>{chosenText(links, chosen, words)}</HiddenText>
    </Figure>
  );
  return links.title ? (
    <Section className="flow links" heading={links.title} headingClassName="flow-title">
      <p className="links-hint">{words.hint}</p>
      {body}
    </Section>
  ) : (
    <div className="flow links">
      <p className="links-hint">{words.hint}</p>
      {body}
    </div>
  );
}

/**
 * Where each line meets its items, measured on the drawing (the rows are as tall as their text wraps): the middle of
 * the right edge of its left item and of the left edge of its right item. Measured again when the drawing's size
 * changes.
 */
function useLineEnds(
  mapRef: RefObject<HTMLDivElement | null>,
  cells: RefObject<Map<string, HTMLElement>>,
  links: PageLinks,
  narrow: boolean,
): Ends[] {
  const [ends, setEnds] = useState<Ends[]>([]);
  useLayoutEffect(() => {
    const map = mapRef.current;
    if (!map) return undefined;
    const measure = () => {
      const origin = map.getBoundingClientRect();
      const end = (side: "left" | "right", name: string): Point | undefined => {
        const rect = cells.current.get(itemKey(side, name))?.getBoundingClientRect();
        if (!rect) return undefined;
        const x = (side === "left" ? rect.right : rect.left) - origin.left;
        return { x, y: rect.top + rect.height / 2 - origin.top };
      };
      setEnds(
        links.lines.map((line): Ends => {
          const [from, to] = [end("left", line.left), end("right", line.right)];
          return from && to ? [from, to] : undefined;
        }),
      );
    };
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(map);
    return () => observer.disconnect();
  }, [mapRef, cells, links, narrow]);
  return ends;
}
