import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { App } from "./app.tsx";
import "./styles/colors.css";
import "./styles/base.css";
import "./styles/motion.css";
import "./styles/focus.css";
import "./styles/viewport.css";
import "./styles/chrome.css";
import "./ui/drawer.css";
import "./styles/beside.css";
import "./styles/page.css";
import "./styles/layouts.css";
import "./styles/flows.css";
import "./styles/state-parts.css";
import "./styles/states.css";
import "./styles/state-back.css";
import "./styles/state-section.css";
import "./styles/stage.css";
import "./styles/stage-rows.css";
import "./styles/stage-loops.css";
import "./styles/stage-opens.css";
import "./styles/timeline.css";
import "./styles/relation.css";
import "./styles/relation-steps.css";
import "./styles/class-diagrams.css";
import "./styles/choices.css";
import "./styles/spec-texts.css";
import "./styles/details.css";
import "./styles/intervals.css";
import "./styles/links.css";
import "./styles/ranges.css";
import "./styles/trees.css";
import "./styles/syntax.css";
import "./styles/scenarios.css";
import "./styles/bands.css";
import "./styles/band-marks.css";
import "./styles/scenario-boxes.css";
import "./styles/joins.css";
import "./styles/references.css";
import "./styles/support.css";
import "./styles/tooltip.css";
import "./styles/transition.css";
import "./ui/ui.css";

const root = document.getElementById("root");
if (root) {
  createRoot(root).render(
    <StrictMode>
      <App />
    </StrictMode>,
  );
}
