/** Where an element is drawn on the screen. */
export interface Place {
  top: number;
  left: number;
}

/** How far apart two tops may be and still read as one row. */
const rowTolerance = 8;

/** The indexes of the places in the order they are read: rows from the top, each from the left. */
export function screenOrder(places: Place[]): number[] {
  return places
    .map((place, index) => ({ place, index }))
    .sort((a, b) =>
      Math.abs(a.place.top - b.place.top) > rowTolerance ? a.place.top - b.place.top : a.place.left - b.place.left,
    )
    .map(({ index }) => index);
}
