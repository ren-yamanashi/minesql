import type { PageState, PageStateDiagram } from "../../site/states.ts";
import { fill, type UiTexts } from "../../site/ui-texts.ts";
import { inlineHtml } from "../layout/field-html.ts";
import type { TextGroup } from "../ui/diagram-text.ts";
import type { Hint } from "../ui/hint.ts";

type Words = UiTexts["states"];

/** The words a state is called by: the name the specification gives it with its id (`受付済み (accepted)`). */
export function stateWords(states: PageState[], words: Words): (state: string) => string {
  return (id) => {
    const name = states.find((state) => state.id === id)?.name;
    return name ? fill(words.named, { id, name }) : id;
  };
}

/** Markdown without its code spans' backticks, for a screen reader. */
const plain = (markdown: string) => markdown.replaceAll("`", "");

/**
 * The hint of a state the specification says the meaning of (`scope` keeps the ids of two drawings apart): the
 * meaning, then the nested items as a list. Undefined for a state without a meaning.
 */
export function stateHint(scope: string, state: PageState, title: string): Hint | undefined {
  if (!state.meaning) return undefined;
  const [description = "", ...details] = state.meaning;
  const list = details.length > 0 ? `<ul>${details.map((item) => `<li>${inlineHtml(item)}</li>`).join("")}</ul>` : "";
  return { id: `${scope}#${state.id}`, title, html: `<p>${inlineHtml(description)}</p>${list}` };
}

/**
 * The diagram as text: its states with their meanings in the order drawn (the path, the sink, the states after it), its
 * transitions, and its note.
 */
export function stateText(diagram: PageStateDiagram, named: (state: string) => string, words: Words): TextGroup[] {
  const order = [
    ...diagram.rows.map((row) => row.state),
    ...(diagram.sink === undefined ? [] : [diagram.sink]),
    ...diagram.tail.map((entry) => entry.state),
  ];
  const states = order.flatMap((id) => diagram.states.find((state) => state.id === id) ?? []);
  const end = (state: string) => {
    if (state === diagram.start) return words.initial;
    return state === diagram.end ? words.final : named(state);
  };
  return [
    {
      heading: words.states,
      items: states.map(({ id, meaning }) => ({
        key: id,
        text: meaning ? fill(words.meaning, { state: named(id), meaning: plain(meaning.join(" ")) }) : named(id),
        children: [],
      })),
    },
    {
      heading: words.transitions,
      items: diagram.transitions.map((transition) => {
        const ends = { from: end(transition.from), to: end(transition.to) };
        const text = transition.label
          ? fill(words.labelled, { ...ends, label: transition.label })
          : fill(words.line, ends);
        return { key: transition.id, text, children: [] };
      }),
    },
    {
      heading: words.notes,
      items: diagram.note
        ? [
            {
              key: "note",
              text: fill(words.note, { state: named(diagram.sink ?? ""), text: diagram.note.text }),
              children: [],
            },
          ]
        : [],
    },
  ];
}
