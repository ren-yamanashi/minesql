import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { App } from "./app.tsx";
import "./styles/colors.css";
import "./styles/base.css";
import "./styles/viewport.css";
import "./styles/chrome.css";
import "./styles/beside.css";
import "./styles/page.css";
import "./styles/layouts.css";
import "./styles/flows.css";
import "./styles/stage.css";
import "./styles/relation.css";
import "./styles/tooltip.css";
import "./styles/transition.css";

const root = document.getElementById("root");
if (root) {
  createRoot(root).render(
    <StrictMode>
      <App />
    </StrictMode>,
  );
}
