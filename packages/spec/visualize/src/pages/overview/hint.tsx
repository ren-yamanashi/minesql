import { type ReactNode, useState } from "react";
import { createPortal } from "react-dom";
import { type PartName, partTexts } from "./parts";
import "./hint.css";

const WIDTH = 320;
const MARGIN = 8;
/** Room for the longest text. */
const HEIGHT = 130;

/** The handlers of what the text explains, and the text while the pointer or the focus is on it. */
function useHint(text: string) {
  const [at, setAt] = useState<{ left: number; top?: number; bottom?: number }>();
  const show = ({ currentTarget }: { currentTarget: Element }) => {
    const { left, top, bottom } = currentTarget.getBoundingClientRect();
    const isLow = bottom + HEIGHT > window.innerHeight;
    setAt({
      left: Math.max(MARGIN, Math.min(left, window.innerWidth - WIDTH - MARGIN)),
      ...(isLow ? { bottom: window.innerHeight - top + 6 } : { top: bottom + 6 }),
    });
  };
  const hide = () => setAt(undefined);
  return {
    handlers: { onPointerEnter: show, onPointerLeave: hide, onFocus: show, onBlur: hide },
    bubble:
      at !== undefined &&
      // Inside the picture, the parts drawn later would cover it
      createPortal(
        <div className="overview-hint-text" style={{ ...at, maxWidth: WIDTH }}>
          {text}
        </div>,
        document.body,
      ),
  };
}

/** A question mark that shows what the named thing is. */
export function Hint({ name, text }: { name: string; text: string }) {
  const { handlers, bubble } = useHint(text);
  return (
    <>
      <button type="button" className="overview-hint" aria-label={`${name}: ${text}`} {...handlers}>
        ?
      </button>
      {bubble}
    </>
  );
}

/** Pieces of a picture that show what the part is, without a question mark. */
export function Explained({ part, children }: { part: PartName; children: ReactNode }) {
  const { handlers, bubble } = useHint(partTexts[part]);
  return (
    <>
      <g className="overview-explained" {...handlers}>
        {children}
      </g>
      {bubble}
    </>
  );
}

const LABEL = { width: 260, height: 24 };

type LabelProps = {
  /** The left end of the label, or its middle when it is centered. */
  x: number;
  /** The middle of the height. */
  y: number;
  part: PartName;
  /** Leaves only the question mark, for a part whose name is in the picture already. */
  isMark?: boolean;
  isCentered?: boolean;
};

/** The name of a part in a picture, with its question mark. */
export function PartLabel({ x, y, part, isMark = false, isCentered = false }: LabelProps) {
  return (
    <foreignObject
      className="overview-label"
      x={isCentered ? x - LABEL.width / 2 : x}
      y={y - LABEL.height / 2}
      {...LABEL}
    >
      <div className={isCentered ? "is-centered" : undefined}>
        {!isMark && part}
        <Hint name={part} text={partTexts[part]} />
      </div>
    </foreignObject>
  );
}
