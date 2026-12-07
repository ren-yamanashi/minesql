import type { PageFormula } from "../../site/formulas.ts";

/**
 * The two formulas of an item, each after the name the item gives it, the second marked the same way where it is a
 * part of the first.
 */
export function Formula({ formula }: { formula: PageFormula }) {
  return (
    <figure className="formula">
      <figcaption className="formula-title">{formula.title}</figcaption>
      <dl className="formula-list">
        {formula.formulas.map(({ name, pieces }) => (
          <div className="formula-line" key={name}>
            <dt className="formula-name">{name}</dt>
            <dd className="formula-body">
              <code>
                {pieces.map((piece, index) =>
                  piece.shared ? (
                    <mark className="formula-shared" key={index}>
                      {piece.text}
                    </mark>
                  ) : (
                    piece.text
                  ),
                )}
              </code>
            </dd>
          </div>
        ))}
      </dl>
    </figure>
  );
}
