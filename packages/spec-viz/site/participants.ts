import type { FlowGroup } from "../extract/process-flows.ts";
import type { SequenceDiagram, SequenceNode } from "../extract/sequence-diagram.ts";

/**
 * The diagram with its participants drawn by the names `names` gives them, keyed by the names the diagram shows (the
 * others keep theirs). Participants drawn by one name are one participant, with the id and at the place of the first
 * of them, so that a message between them is one from that participant to itself; the messages, the notes and the
 * boxes name it in place of the others.
 */
export function renamedParticipants(diagram: SequenceDiagram, names: Record<string, string>): SequenceDiagram {
  const drawn = diagram.participants.map((participant) => ({
    id: participant.id,
    name: names[participant.name] ?? participant.name,
  }));
  const kept = drawn.filter((participant, index) => drawn.findIndex((one) => one.name === participant.name) === index);
  const merged = new Map(drawn.map(({ id, name }) => [id, kept.find((one) => one.name === name)?.id ?? id]));
  const into = (id: string) => merged.get(id) ?? id;
  const rename = (node: SequenceNode): SequenceNode => {
    if (node.kind === "block") {
      return { ...node, branches: node.branches.map((branch) => ({ ...branch, nodes: branch.nodes.map(rename) })) };
    }
    if (node.kind === "note") return { ...node, over: [...new Set(node.over.map(into))] };
    return { ...node, from: into(node.from), to: into(node.to) };
  };
  return {
    participants: kept,
    boxes: diagram.boxes.map((box) => ({ ...box, participants: [...new Set(box.participants.map(into))] })),
    nodes: diagram.nodes.map(rename),
  };
}

/**
 * The flow groups with the participants of the specification's sequence diagrams drawn by the names `participants`
 * gives them (see renamedParticipants), keyed by the diagram's id and by the name the diagram shows. Throws, listing
 * every mismatch: a diagram that is not a sequence diagram of the specification the groups have, and a name no
 * participant of the diagram shows.
 */
export function withParticipants(
  groups: FlowGroup[],
  participants: Record<string, Record<string, string>> | undefined,
  where: string,
): FlowGroup[] {
  const errors = Object.keys(participants ?? {})
    .filter((id) => !groups.some((group) => group.sequences.some((sequence) => sequence.id === id)))
    .map((id) => `${where} participants: ${id} is not a sequence diagram of the specification on the page`);
  const renamed = groups.map((group) => ({
    ...group,
    sequences: group.sequences.map((sequence) => {
      const names = participants?.[sequence.id];
      if (names === undefined) return sequence;
      const shown = sequence.diagram.participants.map((participant) => participant.name);
      errors.push(
        ...Object.keys(names)
          .filter((name) => !shown.includes(name))
          .map((name) => `${where} participants ${sequence.id}: ${name} is not a participant of the diagram`),
      );
      return { ...sequence, diagram: renamedParticipants(sequence.diagram, names) };
    }),
  }));
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  return renamed;
}
