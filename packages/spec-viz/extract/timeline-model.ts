import { parse } from "yaml";
import { isRecord, text } from "../c4/yaml-values.ts";

/**
 * A message from one participant to another, sent `at` a time and received `takes` later. A time is counted in the
 * time a message takes one way; only the times relative to each other count.
 */
export interface TimelineMessage {
  from: string;
  to: string;
  text: string;
  at: number;
  takes: number;
}

/** A note over every participant of its flow at a time. */
export interface TimelineNote {
  at: number;
  text: string;
}

/** One flow of messages between the participants, drawn as a column under its title. */
export interface TimelineFlow {
  title: string;
  messages: TimelineMessage[];
  notes: TimelineNote[];
}

/** Flows of messages between the same participants, drawn side by side on one axis of time. */
export interface TimelineModel {
  participants: string[];
  flows: TimelineFlow[];
}

/** The time the flow ends at: when its last message is received. */
export function flowEnd(flow: TimelineFlow): number {
  return Math.max(...flow.messages.map((message) => message.at + message.takes));
}

/**
 * A label of a flow at the time it is drawn at: a message's at halfway through its way, a note's at its time, and the
 * mark of the flow's end at that time.
 */
export interface TimelineLabel {
  time: number;
  kind: "message" | "note" | "end";
  /** The place of the message or the note in its list; 0 for the end. */
  index: number;
  /** The words of the message or the note; empty for the end. */
  text: string;
}

/** The labels of the flow in the order of their times, those at one time as `kind` lists them and as written. */
export function flowLabels(flow: TimelineFlow): TimelineLabel[] {
  return [
    ...flow.messages.map((message, index) => ({
      time: message.at + message.takes / 2,
      kind: "message" as const,
      index,
      text: message.text,
    })),
    ...flow.notes.map((note, index) => ({ time: note.at, kind: "note" as const, index, text: note.text })),
    { time: flowEnd(flow), kind: "end" as const, index: 0, text: "" },
  ].sort((a, b) => a.time - b.time);
}

/**
 * Reads the YAML of a model of flows on one axis of time (`timeline:` with `participants` and `flows`). Throws,
 * listing every mismatch: a key it does not know, fewer than two participants or one named twice, a flow titled twice
 * or without messages, a message from or to no participant or to its sender, a time before 0, a message that takes no
 * time, and two labels of a flow drawn at one time (see flowLabels).
 */
export function parseTimelineModel(source: string, where: string): TimelineModel {
  const document: unknown = parse(source);
  const value = record(isRecord(document) ? document["timeline"] : undefined, `${where} timeline`, [
    "participants",
    "flows",
  ]);
  const participants = list(value["participants"], `${where} participants`).map((entry, index) =>
    text(entry, `${where} participants ${index}`),
  );
  const flows = list(value["flows"], `${where} flows`).map((entry, index) => flow(entry, `${where} flows ${index}`));
  const errors = [
    ...(participants.length < 2 ? [`${where} participants: fewer than two`] : []),
    ...twice(participants).map((name) => `${where} participants: ${name} is named twice`),
    ...twice(flows.map((found) => found.title)).map((title) => `${where} flows: ${title} is titled twice`),
    ...flows.flatMap((found) => flowErrors(found, participants).map((error) => `${where} ${found.title}: ${error}`)),
  ];
  if (errors.length > 0) throw new Error(errors.join("\n"));
  return { participants, flows };
}

function flowErrors(found: TimelineFlow, participants: string[]): string[] {
  const labels = flowLabels(found);
  return [
    ...found.messages.flatMap((message) => {
      const at = `the message ${message.text}`;
      return [
        ...[message.from, message.to]
          .filter((name) => !participants.includes(name))
          .map((name) => `${at}: ${name} is not a participant`),
        ...(message.from === message.to ? [`${at}: sent to its sender`] : []),
        ...(message.at < 0 ? [`${at}: sent before 0`] : []),
        ...(message.takes > 0 ? [] : [`${at}: takes no time`]),
      ];
    }),
    ...found.notes.filter((note) => note.at < 0).map((note) => `the note ${note.text}: placed before 0`),
    ...labels.slice(1).flatMap((label, index) => {
      const before = labels[index];
      return before?.time === label.time ? [`${labelName(before)} and ${labelName(label)} are drawn at one time`] : [];
    }),
  ];
}

const labelName = (label: TimelineLabel) =>
  label.kind === "end" ? "the end of the flow" : `the ${label.kind} ${label.text}`;

function flow(value: unknown, where: string): TimelineFlow {
  const entry = record(value, where, ["title", "messages", "notes"]);
  const notes = entry["notes"] === undefined ? [] : list(entry["notes"], `${where} notes`);
  return {
    title: text(entry["title"], `${where} title`),
    messages: list(entry["messages"], `${where} messages`).map((found, index) =>
      message(found, `${where} messages ${index}`),
    ),
    notes: notes.map((found, index) => note(found, `${where} notes ${index}`)),
  };
}

function message(value: unknown, where: string): TimelineMessage {
  const entry = record(value, where, ["from", "to", "text", "at", "takes"]);
  return {
    from: text(entry["from"], `${where} from`),
    to: text(entry["to"], `${where} to`),
    text: text(entry["text"], `${where} text`),
    at: time(entry["at"], `${where} at`),
    takes: entry["takes"] === undefined ? 1 : time(entry["takes"], `${where} takes`),
  };
}

function note(value: unknown, where: string): TimelineNote {
  const entry = record(value, where, ["at", "text"]);
  return { at: time(entry["at"], `${where} at`), text: text(entry["text"], `${where} text`) };
}

function time(value: unknown, where: string): number {
  if (typeof value !== "number" || !Number.isFinite(value)) throw new Error(`${where}: not a number`);
  return value;
}

function record(value: unknown, where: string, keys: string[]): Record<string, unknown> {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  const unknownKeys = Object.keys(value).filter((key) => !keys.includes(key));
  if (unknownKeys.length > 0) throw new Error(`${where}: unknown keys ${unknownKeys.join(", ")}`);
  return value;
}

function list(value: unknown, where: string): unknown[] {
  if (!Array.isArray(value) || value.length === 0) throw new Error(`${where}: not a list with an entry`);
  return value;
}

function twice(values: string[]): string[] {
  return [...new Set(values.filter((value, index) => values.indexOf(value) !== index))];
}
