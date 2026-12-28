import type { NameProps } from "../buffer-operate/pool-rows";
import { Hint } from "../overview/hint";
import { partTexts } from "./parts";

const LABEL = { width: 200, height: 24 };

/** The question mark of a part, when the page has a text for it. */
export const hintOf = (name: string) => partTexts[name] !== undefined && <Hint name={name} text={partTexts[name]} />;

/** The name of a part in a picture, with its question mark. */
export function HintedName({ name, x, y, isCentered = false }: NameProps) {
  return (
    <foreignObject className="buffer-overview-name" x={isCentered ? x - LABEL.width / 2 : x} y={y - 17} {...LABEL}>
      <div className={isCentered ? "is-centered" : undefined}>
        {name}
        {hintOf(name)}
      </div>
    </foreignObject>
  );
}
