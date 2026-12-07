import { useId, useRef } from "react";
import { Button } from "./button.tsx";

interface SearchFieldProps {
  /** What the words typed do, shown above the box and read as its name. */
  label: string;
  value: string;
  onChange: (value: string) => void;
  /** What the words keep (how many rows or items), shown under the box and read out each time it changes. */
  status: string;
  /** The words of a button beside the box that empties it; no button when left out. */
  clear?: string;
}

/** A box the reader types words into to keep the things that hold them; Escape empties it. */
export function SearchField({ label, value, onChange, status, clear }: SearchFieldProps) {
  const id = useId();
  const input = useRef<HTMLInputElement>(null);
  const empty = () => {
    onChange("");
    // The button is disabled once the box is empty, which would leave the keyboard nowhere.
    input.current?.focus();
  };
  return (
    <div className="search-field">
      <label className="search-label" htmlFor={id}>
        {label}
      </label>
      <div className="search-row">
        <input
          id={id}
          ref={input}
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
        {clear !== undefined && (
          <Button onClick={empty} disabled={value === ""}>
            {clear}
          </Button>
        )}
      </div>
      <output className="search-status" htmlFor={id}>
        {status}
      </output>
    </div>
  );
}
