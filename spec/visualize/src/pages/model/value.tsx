import { fieldName, isKeyed, valueName } from "./names";

/** Shown beside the content, as the connections and as the lines of the specification. */
const SHOWN_ELSEWHERE = ["links", "source"];

const isPlain = (value: unknown): boolean => typeof value !== "object" || value === null;

/** A name in Japanese with the word of the model after it, for the reader who compares the page with the model. */
export function Named({ name, word }: { name: string | undefined; word: string }) {
  if (name === undefined) return <>{word}</>;
  return (
    <>
      {name} <code className="model-word">{word}</code>
    </>
  );
}

/**
 * A value of the model as it is written, with the names of the fields in Japanese beside those that the model gives them.
 * `field` is the field that has the value, and `isEntry` says that the value is one of the entries of that field.
 */
export function Value({ value, field, isEntry = false }: { value: unknown; field?: string; isEntry?: boolean }) {
  if (isPlain(value)) {
    return (
      <span>
        <Named name={valueName(field, value)} word={String(value)} />
      </span>
    );
  }
  if (Array.isArray(value)) {
    return (
      <ol className="model-list">
        {value.map((one, at) => (
          <li key={at}>
            <Value value={one} field={field} isEntry />
          </li>
        ))}
      </ol>
    );
  }
  // The names in such a value are the model's own, like the ids of the steps, and the schema names the fields below them
  const hasOwnNames = !isEntry && isKeyed(field);
  return (
    <dl className="model-fields">
      {Object.entries(value as object)
        .filter(([name]) => !SHOWN_ELSEWHERE.includes(name))
        .map(([name, inner]) => (
          <div key={name} className={isPlain(inner) ? undefined : "is-nested"}>
            <dt>{hasOwnNames ? name : <Named name={fieldName(name, field)} word={name} />}</dt>
            <dd>
              <Value value={inner} field={hasOwnNames ? field : name} isEntry={hasOwnNames} />
            </dd>
          </div>
        ))}
    </dl>
  );
}
