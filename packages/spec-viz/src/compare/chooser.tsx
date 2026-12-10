import type { ReactNode } from "react";
import texts from "virtual:ui-texts";
import type { PageChooser } from "../../site/compare.ts";
import type { PageNote } from "../../site/flows.ts";
import { ChoiceGroup } from "../ui/choice-group.tsx";
import { Compare } from "./compare.tsx";

interface ChooserProps {
  chooser: PageChooser;
  /** The element chosen, by its fqn. */
  chosen: string;
  onChoose: (element: string) => void;
  /** The page's drawings a column may hold, by their ids. */
  drawings: Map<string, ReactNode>;
  /** The notes below the page's drawings, by their ids. */
  notes: Map<string, PageNote[]>;
}

/** The elements of the page's diagram as a row of choices, and the section of the one chosen in two columns. */
export function Chooser({ chooser, chosen, onChoose, drawings, notes }: ChooserProps) {
  const option = chooser.options.find((candidate) => candidate.element === chosen) ?? chooser.options[0];
  return (
    <section className="chooser">
      <ChoiceGroup
        legend={texts.compare.choose}
        name="chooser"
        options={chooser.options.map(({ element, title }) => ({ value: element, label: title }))}
        chosen={option?.element}
        onChoose={onChoose}
      />
      {option && <Compare key={option.element} compare={option.compare} drawings={drawings} notes={notes} />}
    </section>
  );
}
