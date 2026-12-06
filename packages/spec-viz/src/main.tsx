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
import "./styles/stage.css";
import "./styles/relation.css";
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
