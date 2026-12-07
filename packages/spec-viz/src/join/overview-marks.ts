/** A rectangle on the screen, as getBoundingClientRect gives it. */
export interface Rect {
  left: number;
  top: number;
  width: number;
  height: number;
}

/** A mark over a box of the overview: the element's fqn and where the box is in the frame the overview is drawn in. */
export interface Mark extends Rect {
  fqn: string;
}

/**
 * The marks over the boxes of the elements `fqns` that the drawing shows (`boxOf` gives the box's rectangle on the
 * screen, or nothing for an element it does not show), in the coordinates of `frame`.
 */
export function overviewMarks(frame: Rect, fqns: string[], boxOf: (fqn: string) => Rect | undefined): Mark[] {
  return fqns.flatMap((fqn) => {
    const box = boxOf(fqn);
    if (!box || box.width === 0) return [];
    return [{ fqn, left: box.left - frame.left, top: box.top - frame.top, width: box.width, height: box.height }];
  });
}
