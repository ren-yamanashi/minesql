import type { BadgeTexts } from "../c4/texts-yaml-parts.ts";
import type { PageFlowGroup } from "./flows.ts";
import type { PageNode, PageSequence } from "./sequences.ts";

/**
 * The sequence with each badge of `badges` put on the messages whose text is the badge's `after`, the participant
 * named by the name the diagram shows. The badges that name a message or a participant the diagram does not have.
 */
export function withBadges(
  sequence: PageSequence,
  badges: BadgeTexts[],
): { sequence: PageSequence; unmatched: string[] } {
  const ids = badges.map(
    (badge) => sequence.participants.find((participant) => participant.name === badge.participant)?.id,
  );
  const matched = new Set<number>();
  const put = (node: PageNode): PageNode => {
    if (node.kind === "block") {
      return { ...node, branches: node.branches.map((branch) => ({ ...branch, nodes: branch.nodes.map(put) })) };
    }
    if (node.kind === "note") return node;
    const own = badges.flatMap((badge, index) => {
      const participant = ids[index];
      if (participant === undefined || badge.after !== node.text.trim()) return [];
      matched.add(index);
      return [{ participant, badge: badge.badge }];
    });
    return own.length === 0 ? node : { ...node, badges: own };
  };
  return {
    sequence: { ...sequence, nodes: sequence.nodes.map(put) },
    unmatched: badges
      .filter((_, index) => !matched.has(index))
      .map((badge) => `${badge.participant} after ${badge.after}`),
  };
}

/**
 * The page's flows with the badges of the page's texts (keyed by the sequence's id) put on their sequences. Throws,
 * listing every mismatch, when the texts name a sequence the page does not draw, or a message or a participant the
 * sequence does not have.
 */
export function flowsWithBadges(
  groups: PageFlowGroup[],
  badges: Record<string, BadgeTexts[]> | undefined,
  where: string,
): PageFlowGroup[] {
  const ids = groups.flatMap((group) => (group.sequences ?? []).map((sequence) => sequence.id));
  const errors = Object.keys(badges ?? {})
    .filter((id) => !ids.includes(id))
    .map((id) => `${where} badges: ${id} is not a sequence of the page`);
  const result = groups.map((group) => {
    if (group.sequences === undefined) return group;
    const sequences = group.sequences.map((sequence) => {
      const own = badges?.[sequence.id];
      if (own === undefined) return sequence;
      const put = withBadges(sequence, own);
      errors.push(...put.unmatched.map((badge) => `${where} badges: ${sequence.id} has no message for ${badge}`));
      return put.sequence;
    });
    return { ...group, sequences };
  });
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  return result;
}
