import { useId } from "react";

interface SearchFieldProps {
  /** What the words typed do, shown above the box and read as its name. */
  label: string;
  value: string;
  onChange: (value: string) => void;
  /** What the words keep (how many rows), shown under the box and read out each time it changes. */
  status: string;
}

/** A box the reader types words into to keep the things that hold them. */
export function SearchField({ label, value, onChange, status }: SearchFieldProps) {
  const id = useId();
  return (
    <div className="search-field">
      <label className="search-label" htmlFor={id}>
        {label}
      </label>
      <input
        id={id}
        className="search-input"
        type="search"
        value={value}
        autoComplete="off"
        spellCheck={false}
        onChange={(event) => onChange(event.target.value)}
      />
      <p className="search-status" aria-live="polite">
        {status}
      </p>
    </div>
  );
}
