import { entries, isRecord, text, textList, textMapping } from "./yaml-values.ts";

/**
 * How a state diagram is drawn: its title, the states of the main path in order (`path`), the state every state of the
 * path leads to (`sink`, when there is one), and the state of the path from which on the note on `sink` holds
 * (`noteFrom`). The top-level items of the diagram's section other than the list of its states: the list of the states
 * of something else drawn as boxes (`sideStates`), and the list shown as text (`events`) without its items the drawing
 * of `sink` already says (`eventsInBand`, each item named by the words it starts with).
 */
export interface StateTexts {
  title: string;
  path: string[];
  sink?: string;
  noteFrom?: string;
  sideStates?: string;
  events?: string;
  eventsInBand?: string[];
}

/** A further diagram's own title, and its own titles and descriptions of elements, keyed by their fqns. */
export interface ViewTexts {
  title?: string;
  titles?: Record<string, string>;
  elements?: Record<string, string>;
}

const stateKeys = ["title", "path", "sink", "noteFrom", "sideStates", "events", "eventsInBand"];
const viewKeys = ["title", "titles", "elements"];

/**
 * The id of the main diagram of the page's 処理の流れ (or the ids of its main diagrams, drawn in that order), its
 * heading, and the heading of the other diagrams after it.
 */
export interface MainFlowTexts {
  id: string | string[];
  heading: string;
  restHeading: string;
}

/** The ids of the main diagrams of the page's 処理の流れ, in the order written. */
export const mainFlowIds = (main: MainFlowTexts): string[] => (typeof main.id === "string" ? [main.id] : main.id);

/** Reads the main diagram of the page's 処理の流れ, whose `id` is an id or a list of ids. */
export function mainFlowTexts(value: unknown, where: string): MainFlowTexts {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  const unknownKeys = Object.keys(value).filter((key) => !["id", "heading", "restHeading"].includes(key));
  if (unknownKeys.length > 0) throw new Error(`${where}: unknown keys ${unknownKeys.join(", ")}`);
  const id = value["id"];
  if (Array.isArray(id) && id.length === 0) throw new Error(`${where} id: an empty list`);
  return {
    id: Array.isArray(id) ? textList(id, `${where} id`) : text(id, `${where} id`),
    heading: text(value["heading"], `${where} heading`),
    restHeading: text(value["restHeading"], `${where} restHeading`),
  };
}

/** Reads how the page's state diagrams are drawn, keyed by the diagram's id. */
export function stateTexts(value: unknown, where: string): Record<string, StateTexts> {
  return entries(value, where, stateKeys, (state, at) => {
    const { sink, noteFrom, sideStates, events, eventsInBand } = state;
    return {
      title: text(state["title"], `${at} title`),
      path: textList(state["path"], `${at} path`),
      ...(sink === undefined ? {} : { sink: text(sink, `${at} sink`) }),
      ...(noteFrom === undefined ? {} : { noteFrom: text(noteFrom, `${at} noteFrom`) }),
      ...(sideStates === undefined ? {} : { sideStates: text(sideStates, `${at} sideStates`) }),
      ...(events === undefined ? {} : { events: text(events, `${at} events`) }),
      ...(eventsInBand === undefined ? {} : { eventsInBand: textList(eventsInBand, `${at} eventsInBand`) }),
    };
  });
}

/** Reads the texts of the page's views that differ from the page's, keyed by the view's id. */
export function viewTexts(value: unknown, where: string): Record<string, ViewTexts> {
  return entries(value, where, viewKeys, (view, at) => {
    const { title, titles, elements } = view;
    return {
      ...(title === undefined ? {} : { title: text(title, `${at} title`) }),
      ...(titles === undefined ? {} : { titles: textMapping(titles, `${at} titles`) }),
      ...(elements === undefined ? {} : { elements: textMapping(elements, `${at} elements`) }),
    };
  });
}
