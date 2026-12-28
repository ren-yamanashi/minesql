const ID = "buffer-arrow";

/** What a line of a picture with an arrowhead takes as its marker. */
export const ARROW = `url(#${ID})`;

/** The head of the arrows of a picture, which the picture defines once. */
export function Arrowhead() {
  return (
    <defs>
      <marker
        id={ID}
        viewBox="0 0 10 10"
        refX="9"
        refY="5"
        markerWidth="7"
        markerHeight="7"
        orient="auto-start-reverse"
      >
        <path d="M0 0 L10 5 L0 10 z" />
      </marker>
    </defs>
  );
}
