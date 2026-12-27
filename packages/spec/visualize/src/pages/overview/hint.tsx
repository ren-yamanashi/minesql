import { useState } from "react";
import { createPortal } from "react-dom";
import { type PartName, partTexts } from "./parts";
import "./hint.css";

const WIDTH = 320;
const MARGIN = 8;

/** A question mark that shows what the named thing is while the pointer or the focus is on it. */
export function Hint({ name, text }: { name: string; text: string }) {
  const [at, setAt] = useState<{ left: number; top: number }>();
  const show = ({ currentTarget }: { currentTarget: HTMLElement }) => {
    const { left, bottom } = currentTarget.getBoundingClientRect();
    setAt({ left: Math.max(MARGIN, Math.min(left, window.innerWidth - WIDTH - MARGIN)), top: bottom + 6 });
  };
  const hide = () => setAt(undefined);
  return (
    <>
      <button
        type="button"
        className="overview-hint"
        aria-label={`${name}: ${text}`}
        onPointerEnter={show}
        onPointerLeave={hide}
        onFocus={show}
        onBlur={hide}
      >
        ?
      </button>
      {at !== undefined &&
        // Inside the picture, the parts drawn later would cover it
        createPortal(
          <div className="overview-hint-text" style={{ ...at, maxWidth: WIDTH }}>
            {text}
          </div>,
          document.body,
        )}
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
