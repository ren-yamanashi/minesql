import { type ReactNode, type RefObject, useLayoutEffect, useRef, useState } from "react";
import texts from "virtual:ui-texts";
import type { PageSyntax } from "../../site/syntax.ts";
import { Decor } from "../ui/decor.tsx";
import { Section } from "../ui/section.tsx";
import { RuleDrawing } from "./rule-drawing.tsx";
import type { Measure } from "./syntax-layout.ts";
import type { BoxKind } from "./syntax-parts.ts";

const words = texts.syntax;

/** The kinds of text the drawing measures, each with the class that gives its font. */
const fonts: Record<BoxKind | "caption", string> = {
  word: "syntax-box syntax-box-word",
  token: "syntax-box syntax-box-token",
  rule: "syntax-box syntax-box-rule",
  caption: "syntax-caption",
};

/** The boxes the legend shows, each with what it means. */
const legend = [
  [fonts.word, "legendWord"],
  [fonts.token, "legendToken"],
  [fonts.rule, "legendRule"],
  [`${fonts.rule} syntax-jump`, "legendJump"],
] as const;

/**
 * The syntax diagrams of the rules of a model of models/, under its title, with what the boxes and the lines mean.
 * The diagrams take the width of the drawing: a row too wide for it goes on in rows below one another.
 */
export function SyntaxDiagram({ syntax }: { syntax: PageSyntax }) {
  const { area, probes, room, measure } = useRoom();
  return (
    <Section className="flow syntax" heading={syntax.title} headingClassName="flow-title">
      <p className="syntax-hint">{words.hint}</p>
      <ul className="syntax-legend">
        {legend.map(([className, key]) => (
          <li key={key}>
            <Decor className={className}>abc</Decor>
            {words[key]}
          </li>
        ))}
      </ul>
      <div className="syntax-rules" ref={area}>
        {probes}
        {measure &&
          room !== undefined &&
          syntax.rules.map((rule) => (
            <RuleDrawing key={rule.name} rule={rule} drawn={syntax.drawn} measure={measure} room={room} />
          ))}
      </div>
    </Section>
  );
}

/**
 * The width of `area` (measured before the screen shows it, and again each time it changes) and the widths of the
 * texts of the boxes, in the fonts of `probes`, which the area holds out of sight.
 */
function useRoom(): {
  area: RefObject<HTMLDivElement | null>;
  probes: ReactNode;
  room: number | undefined;
  measure: Measure | undefined;
} {
  const area = useRef<HTMLDivElement>(null);
  const found = useRef(new Map<string, HTMLElement>());
  const [room, setRoom] = useState<number>();
  const [measure, setMeasure] = useState<Measure>();
  useLayoutEffect(() => {
    const element = area.current;
    const context = document.createElement("canvas").getContext("2d");
    if (!element || !context) return undefined;
    const font = (kind: string) => {
      const probe = found.current.get(kind);
      if (!probe) return "";
      const style = getComputedStyle(probe);
      return `${style.fontStyle} ${style.fontWeight} ${style.fontSize} ${style.fontFamily}`;
    };
    const read = Object.fromEntries(Object.keys(fonts).map((kind) => [kind, font(kind)]));
    setMeasure(() => (text: string, kind: BoxKind | "caption") => {
      context.font = read[kind] ?? "";
      return Math.ceil(context.measureText(text).width);
    });
    setRoom(element.clientWidth);
    const observer = new ResizeObserver(() => setRoom(element.clientWidth));
    observer.observe(element);
    return () => observer.disconnect();
  }, []);
  const probes = (
    <Decor className="syntax-probes">
      {Object.entries(fonts).map(([kind, className]) => (
        <span
          key={kind}
          className={className}
          ref={(probe) => {
            if (probe) found.current.set(kind, probe);
          }}
        />
      ))}
    </Decor>
  );
  return { area, probes, room, measure };
}
