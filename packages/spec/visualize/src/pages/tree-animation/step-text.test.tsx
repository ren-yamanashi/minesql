import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vite-plus/test";
import type { TreeStep } from "./example";
import { FlowLink } from "./step-text";

const split: TreeStep = { flow: "insert", level: 0, step: "split", ops: [] };

describe("FlowLink", () => {
  it("names the step of the flow that the change on the screen stands for", () => {
    // GIVEN: a change of the tree that is a step of the flow of the link

    // WHEN
    const markup = renderToStaticMarkup(<FlowLink flow="insert" current={split} />);

    // THEN
    expect(markup).toContain('href="#/flows?flow=insert&amp;step=split"');
  });

  it("links to the whole flow when the change on the screen is of another flow, or the tree has not changed yet", () => {
    // GIVEN: a link to a flow other than the one of the change, and a link with no change

    // WHEN
    const markups = [
      renderToStaticMarkup(<FlowLink flow="node-insert" current={split} />),
      renderToStaticMarkup(<FlowLink flow="insert" />),
    ];

    // THEN
    expect(markups[0]).toContain('href="#/flows?flow=node-insert"');
    expect(markups[1]).toContain('href="#/flows?flow=insert"');
  });
});
