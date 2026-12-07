import type { PhrasingContent } from "mdast";
import { Fragment } from "react";
import texts from "virtual:ui-texts";
import type { ClaimEntry } from "../../extract/claims.ts";
import { fileName, placeText, type SourcePlace, sourcePlace } from "../../site/claim-sources.ts";
import { phrasing } from "../relation/spec-markdown.tsx";
import { Decor, HiddenText } from "../ui/decor.tsx";

/** A claim, or a line under one, with the lines under it as a nested list. */
export function ClaimEntryView({ entry }: { entry: ClaimEntry }) {
  return (
    <>
      <p className="claim-text">
        <ClaimText nodes={entry.text} />
      </p>
      {entry.notes.length > 0 && (
        <ul className="claim-notes">
          {entry.notes.map((note, index) => (
            <li key={index}>
              <ClaimEntryView entry={note} />
            </li>
          ))}
        </ul>
      )}
    </>
  );
}

/** The words of a claim as the specification writes them, each link to the MySQL source with its file and lines. */
function ClaimText({ nodes }: { nodes: PhrasingContent[] }) {
  return nodes.map((node, index) => {
    const place = node.type === "link" ? sourcePlace(node.url) : undefined;
    if (node.type !== "link" || !place) return <Fragment key={index}>{phrasing([node])}</Fragment>;
    return <SourceLink key={index} url={node.url} label={node.children} place={place} />;
  });
}

/**
 * A link to the MySQL source, opened in a new tab: its words, then the file and the lines it points at. The words are
 * left out where they are the file's name alone, which the place already shows.
 */
function SourceLink({ url, label, place }: { url: string; label: PhrasingContent[]; place: SourcePlace }) {
  const named = plainText(label) !== fileName(place.file);
  return (
    <a className="source-link" href={url} target="_blank" rel="noreferrer">
      {named && <span className="source-label">{phrasing(label)}</span>}
      <code className="source-place">{withBreaks(placeText(place))}</code>
      <Decor className="source-mark">↗</Decor>
      <HiddenText>{` ${texts.claims.newTab}`}</HiddenText>
    </a>
  );
}

/**
 * The place with a place to break the line after each `/`, so that a long path breaks between names; its lines stay on
 * one line (a line would break at the `-` of `327-343`).
 */
function withBreaks(place: string) {
  const at = place.indexOf(":");
  const [path, lines] = at === -1 ? [place, ""] : [place.slice(0, at), place.slice(at)];
  const parts = path.split("/");
  return (
    <>
      {parts.map((part, index) => (
        <Fragment key={index}>
          {part}
          {index < parts.length - 1 && (
            <>
              /<wbr />
            </>
          )}
        </Fragment>
      ))}
      {lines && <span className="source-lines">{lines}</span>}
    </>
  );
}

function plainText(nodes: PhrasingContent[]): string {
  return nodes
    .map((node) => {
      if (node.type === "text" || node.type === "inlineCode") return node.value;
      return "children" in node ? plainText(node.children as PhrasingContent[]) : "";
    })
    .join("");
}
