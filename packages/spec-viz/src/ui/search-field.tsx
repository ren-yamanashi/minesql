import { useId } from "react";

interface SearchFieldProps {
  /** What the words typed do, shown above the box and read as its name. */
  label: string;
  value: string;
  onChange: (value: string) => void;
  /** What the words keep (how many rows or items), shown under the box and read out each time it changes. */
  status: string;
}

/** A box the reader types words into to keep the things that hold them; Escape empties it. */
export function SearchField({ label, value, onChange, status }: SearchFieldProps) {
  const id = useId();
  return (
    <div className="search-field">
      <label className="search-label" htmlFor={id}>
        {label}
      </label>
      <div className="search-row">
        <input
          id={id}
          className="search-input"
          type="search"
          autoComplete="off"
          spellCheck={false}
          value={value}
          onChange={(event) => onChange(event.target.value)}
          onKeyDown={(event) => {
            if (event.key === "Escape" && value !== "") {
              event.preventDefault();
              onChange("");
            }
          }}
        />
      </div>
      <output className="search-status" htmlFor={id}>
        {status}
      </output>
    </div>
  );
}
