import type { StateTexts, ViewTexts } from "./texts.ts";
import { entries, text, textList, textMapping } from "./yaml-values.ts";

const stateKeys = ["title", "path", "sink", "noteFrom", "sideStates", "events", "eventsInBand"];
const viewKeys = ["title", "titles", "elements"];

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
