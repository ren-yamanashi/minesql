import type { StateTexts } from "../c4/texts.ts";
import type { FlowGroup } from "../extract/process-flows.ts";
import type { StateTransition } from "../extract/state-diagram.ts";
import type { ProcessStateDiagram } from "../extract/states.ts";
import { type StateLayout, stateLayout } from "./state-layout.ts";

/** A state with the name the text under the diagram's heading gives it and what it says the state is, when it says. */
export interface PageState {
  id: string;
  name?: string;
  /** Markdown: the description, then each nested item. */
  meaning?: string[];
}

/** A state diagram of the page as the page walks it: the reader chooses a transition and the current state moves. */
export interface PageStateDiagram extends StateLayout {
  id: string;
  title: string;
  /** Orders the page's diagrams as the documents write them. */
  at: number;
  start: string;
  end?: string;
  states: PageState[];
  transitions: StateTransition[];
  /** The states of something else the section lists (a session's), drawn as boxes without transitions. */
  sideStates?: { title: string; states: PageState[] };
  /** A list of the section shown as text below the diagram (Markdown). */
  events?: { title: string; items: string[] };
}

/** What the texts of a new page start with for each state diagram: its heading as its title, to be laid out by hand. */
export function generatedStateTexts(groups: FlowGroup[]): Record<string, StateTexts> {
  return Object.fromEntries(
    groups
      .flatMap((group) => group.states)
      .map((state) => [state.id, { title: state.heading ?? "", path: [], sink: "" }]),
  );
}

/**
 * The mismatches between the texts of the page and its state diagrams, each of which would leave a part of the
 * section undrawn: a diagram without texts, texts for a diagram the specification does not have or the site cannot
 * draw, a diagram that cannot be laid out as its texts say, a state its section's list gives no name, a list of the
 * section that is neither its states' nor named by the texts nor drawn by a state diagram of models/ (`drawnLists`, as
 * modelStateLists gives them), an item of the other states' list that names no state, and words of `eventsInBand` no
 * item of the events starts with.
 */
export function stateTextErrors(
  groups: FlowGroup[],
  texts: Record<string, StateTexts> | undefined,
  where: string,
  drawnLists: ReadonlySet<string> = new Set(),
): string[] {
  const diagrams = groups.flatMap((group) => group.states);
  const unread = groups.flatMap((group) => group.unreadStates);
  return [
    ...Object.keys(texts ?? {})
      .filter((id) => !diagrams.some((diagram) => diagram.id === id) && !unread.some((state) => state.id === id))
      .map((id) => `${where} states: ${id} is not in the specification`),
    ...unread
      .filter((state) => texts?.[state.id] !== undefined)
      .map((state) => `${where} states: ${state.id} cannot be drawn (${state.reason})`),
    ...diagrams.flatMap((diagram) => {
      const own = texts?.[diagram.id];
      if (!own) return [`${where} states: no texts for ${diagram.id}`];
      return diagramErrors(diagram, own, drawnLists).map((error) => `${where} states ${diagram.id}: ${error}`);
    }),
  ];
}

function diagramErrors(diagram: ProcessStateDiagram, own: StateTexts, drawnLists: ReadonlySet<string>): string[] {
  const laid = stateLayout(diagram.diagram, own);
  const named = [own.sideStates, own.events];
  const owned = diagram.lists.filter((list) => ownList(diagram, list.items));
  const lists = diagram.lists.filter((list) => !owned.includes(list));
  const drawn = (list: { title: string }) => drawnLists.has(`${diagram.id}\n${list.title}`);
  const side = lists.find((list) => list.title === own.sideStates);
  const events = lists.find((list) => list.title === own.events);
  const unnamed = diagram.diagram.states.filter(
    (state) => !diagram.meanings.some((meaning) => meaning.state === state),
  );
  return [
    ...("errors" in laid ? laid.errors : []),
    ...(owned.length > 0 ? unnamed.map((state) => `${state} has no name in the list of its states`) : []),
    ...lists
      .filter((list) => !named.includes(list.title) && !drawn(list))
      .map((list) => `the list ${list.title} is not shown`),
    ...named
      .filter((title) => title !== undefined && !lists.some((list) => list.title === title))
      .map((title) => `${title} is not a list of the section`),
    ...(side?.items ?? [])
      .filter((item) => namedState(item).length === 0)
      .map((item) => `the item ${item} of ${side?.title ?? ""} names no state`),
    ...(own.eventsInBand ?? [])
      .filter((words) => !events?.items.some((item) => item.startsWith(words)))
      .map((words) => `no item of ${own.events ?? "the events"} starts with ${words}`),
  ];
}

/**
 * Whether the items are the list of the diagram's own states: each item that names a state at its head names one of
 * the diagram's.
 */
function ownList(diagram: ProcessStateDiagram, items: string[]): boolean {
  const named = items.flatMap((item) => namedState(item.split(/[:→]/)[0] ?? "").map((state) => state.id));
  return named.length > 0 && named.every((state) => diagram.diagram.states.includes(state));
}

/** The group's state diagrams laid out as the texts of the page say (stateTextErrors finds none wrong). */
export function groupStates(group: FlowGroup, texts: Record<string, StateTexts> | undefined): PageStateDiagram[] {
  return group.states.flatMap((diagram) => {
    const own = texts?.[diagram.id];
    const laid = own && stateLayout(diagram.diagram, own);
    if (!own || !laid || "errors" in laid) return [];
    const sideList = diagram.lists.find((list) => list.title === own.sideStates);
    const eventList = diagram.lists.find((list) => list.title === own.events);
    const inBand = own.eventsInBand ?? [];
    const shown = (item: string) => !inBand.some((words) => item.startsWith(words));
    return [
      {
        ...laid,
        id: diagram.id,
        title: own.title,
        at: diagram.at,
        start: diagram.diagram.start,
        ...(diagram.diagram.end === undefined ? {} : { end: diagram.diagram.end }),
        states: diagram.diagram.states.map((state) => {
          const meaning = diagram.meanings.find((candidate) => candidate.state === state);
          if (!meaning) return { id: state };
          // A state a model names has no description: its name is all the page knows of it.
          return meaning.description === ""
            ? { id: state, name: meaning.name }
            : { id: state, name: meaning.name, meaning: [meaning.description, ...meaning.details] };
        }),
        transitions: diagram.diagram.transitions,
        ...(sideList ? { sideStates: { title: sideList.title, states: sideList.items.flatMap(namedState) } } : {}),
        ...(eventList
          ? {
              events: {
                title: eventList.title,
                items: eventList.items.filter(shown),
              },
            }
          : {}),
      },
    ];
  });
}

/** A list item `名前 (`id`)`, or `名前 (`id`): 説明`, as a state. */
export function namedState(item: string): PageState[] {
  const match = /^(.+?)\s*\(`([^`]+)`\)(?::\s*(.+))?$/s.exec(item.trim());
  if (!match?.[1] || !match[2]) return [];
  return [{ id: match[2], name: match[1], ...(match[3] ? { meaning: [match[3]] } : {}) }];
}
