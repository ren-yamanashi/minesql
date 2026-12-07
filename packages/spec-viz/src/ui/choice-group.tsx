import type { ReactNode } from "react";
import { moveFocusTo } from "./focus.ts";

interface ChoiceGroupProps {
  /** What the values are values of (a column's header). */
  legend: ReactNode;
  /** Ties the group's options together: unique on the page. */
  name: string;
  options: { value: string; label: ReactNode }[];
  chosen: string | undefined;
  onChoose: (value: string) => void;
}

/**
 * The values of one thing, of which the reader chooses one: radio buttons drawn as a row of buttons. The arrow keys move
 * the choice among them, as for any radio buttons.
 */
export function ChoiceGroup({ legend, name, options, chosen, onChoose }: ChoiceGroupProps) {
  return (
    <fieldset className="choice-group">
      <legend className="choice-legend">{legend}</legend>
      <div className="choice-options">
        {options.map((option) => (
          <label className="choice-option" key={option.value}>
            <input
              className="visually-hidden"
              type="radio"
              name={name}
              value={option.value}
              checked={chosen === option.value}
              onChange={() => onChoose(option.value)}
            />
            {option.label}
          </label>
        ))}
      </div>
    </fieldset>
  );
}

/**
 * Moves the focus to the first option of the first group in `container`: the button that cleared the choices is
 * disabled then, and the keyboard would lose its place.
 */
export function focusFirstOption(container: HTMLElement | null): void {
  const option = container?.querySelector<HTMLInputElement>(".choice-group input");
  if (option) moveFocusTo(option);
}
