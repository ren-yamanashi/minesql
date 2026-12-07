import { useMemo } from "react";
import texts from "virtual:ui-texts";
import type { SyntaxRule } from "../../extract/syntax-model.ts";
import { fill } from "../../site/ui-texts.ts";
import { Button } from "../ui/button.tsx";
import { Decor } from "../ui/decor.tsx";
import { Figure } from "../ui/figure.tsx";
import { useJumpBack, jumpTo } from "../ui/jump.ts";
import { Section } from "../ui/section.tsx";
import { TextAlternative } from "../ui/text-alternative.tsx";
import { layoutRule, type Measure } from "./syntax-layout.ts";
import { sizes, type SyntaxBox } from "./syntax-parts.ts";
import { syntaxText } from "./syntax-text.ts";

const words = texts.syntax;

/** The id of the part of the page that holds the diagram of a rule. */
export const ruleId = (rule: string) => `syntax-rule-${rule}`;
const boxId = (rule: string, index: number) => `syntax-from-${rule}-${index}`;
const ruleOfBox = (id: string) => /^syntax-from-(\w+)-\d+$/.exec(id)?.[1] ?? "";

interface RuleDrawingProps {
  rule: SyntaxRule;
  /** The rules the page draws: a box of one of them, but the rule's own, goes to its diagram. */
  drawn: string[];
  measure: Measure;
  /** The width the diagram may take, in pixels. */
  room: number;
}

/**
 * The syntax diagram of a rule under its name: the line runs from the mark on the left to the mark on the right
 * through the boxes, around the parts that may be left out and back under the parts repeated. A box of a rule the page
 * draws goes to the diagram of that rule, which then offers to go back.
 */
export function RuleDrawing({ rule, drawn, measure, room }: RuleDrawingProps) {
  const drawing = useMemo(() => layoutRule(rule.body, measure, room), [rule, measure, room]);
  const leads = (box: SyntaxBox) => box.kind === "rule" && box.text !== rule.name && drawn.includes(box.text);
  const id = ruleId(rule.name);
  const ids = [id, ...drawing.boxes.flatMap((box, index) => (leads(box) ? [boxId(rule.name, index)] : []))];
  const back = useJumpBack(id, ids);
  const items = useMemo(() => syntaxText(rule, words), [rule]);
  const { turn } = sizes;
  return (
    <Section
      className={back ? "syntax-rule syntax-rule-arrived" : "syntax-rule"}
      id={id}
      heading={<code>{rule.name}</code>}
      headingClassName="syntax-rule-name"
    >
      {back && (
        <Button className="syntax-back" onClick={back.back}>
          {fill(words.back, { rule: ruleOfBox(back.from) })}
        </Button>
      )}
      <Figure className="syntax-figure" name={fill(words.diagram, { rule: rule.name })}>
        <TextAlternative groups={[{ heading: rule.name, items }]} />
        <div className="syntax-canvas" style={{ width: drawing.width, height: drawing.height }}>
          <Decor>
            <svg className="syntax-lines" width={drawing.width} height={drawing.height}>
              {drawing.paths.map((path, index) => (
                <path key={index} d={path} />
              ))}
              {drawing.arrows.map((arrow, index) => (
                <path
                  key={`arrow ${index}`}
                  className="syntax-arrow"
                  d={`M${arrow.x + turn / 2} ${arrow.y - turn / 2}L${arrow.x - turn / 2} ${arrow.y}L${arrow.x + turn / 2} ${arrow.y + turn / 2}`}
                />
              ))}
            </svg>
          </Decor>
          {drawing.boxes.map((box, index) =>
            box.caption === undefined ? null : (
              <Decor
                key={`caption ${index}`}
                className="syntax-caption"
                style={{ left: box.x, top: box.y - sizes.caption, width: box.width, height: sizes.caption }}
              >
                {box.caption}
              </Decor>
            ),
          )}
          {drawing.boxes.map((box, index) => {
            const style = { left: box.x, top: box.y, width: box.width, height: sizes.boxHeight };
            if (!leads(box)) {
              return (
                <Decor key={index} className={`syntax-box syntax-box-${box.kind}`} style={style}>
                  {box.text}
                </Decor>
              );
            }
            const from = boxId(rule.name, index);
            return (
              <span key={index} className="syntax-place" style={style}>
                <Button
                  kind="plain"
                  id={from}
                  className="syntax-box syntax-box-rule syntax-jump"
                  name={fill(words.jump, { rule: box.text })}
                  onClick={() => jumpTo(from, ruleId(box.text))}
                >
                  {box.text}
                </Button>
              </span>
            );
          })}
        </div>
      </Figure>
    </Section>
  );
}
