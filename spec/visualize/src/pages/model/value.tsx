/** Shown beside the content, as the connections and as the lines of the specification. */
const SHOWN_ELSEWHERE = ["links", "source"];

const isPlain = (value: unknown): boolean => typeof value !== "object" || value === null;

/** A value of the model as it is, with the names of the fields that the model gives them. */
export function Value({ value }: { value: unknown }) {
  if (isPlain(value)) return <span>{String(value)}</span>;
  if (Array.isArray(value)) {
    return (
      <ol className="model-list">
        {value.map((one, at) => (
          <li key={at}>
            <Value value={one} />
          </li>
        ))}
      </ol>
    );
  }
  return (
    <dl className="model-fields">
      {Object.entries(value as object)
        .filter(([name]) => !SHOWN_ELSEWHERE.includes(name))
        .map(([name, inner]) => (
          <div key={name} className={isPlain(inner) ? undefined : "is-nested"}>
            <dt>{name}</dt>
            <dd>
              <Value value={inner} />
            </dd>
          </div>
        ))}
    </dl>
  );
}
