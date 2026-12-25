import { hrefWith, useRoute } from "../../route/route";
import { useVariant, VariantSwitch } from "../../variant/variant";
import { examples } from "./examples";
import { Legend } from "./legend";
import { meta } from "./meta";
import { Player, Strip } from "./player";
import { MARKS, SPEEDS, VIEWS } from "./variants";
import "./page.css";
import "./step-text.css";
import "./tree-view.css";

export default function TreeAnimationPage() {
  const route = useRoute();
  const example = examples.find(({ id }) => id === route.params.get("example")) ?? examples[0];
  const view = useVariant(VIEWS, "view");
  const markStyle = useVariant(MARKS, "mark");
  return (
    <div className="tree-animation">
      <p className="tree-animation-question">{meta.question}</p>
      <nav className="tree-animation-examples" aria-label="例">
        {examples.map(({ id, title }) => (
          <a
            key={id}
            href={hrefWith(route, { example: id, step: undefined })}
            aria-current={id === example.id ? "true" : undefined}
          >
            {title}
          </a>
        ))}
      </nav>
      <header className="tree-animation-heading">
        <h2>木の変化の図: {example.summary}</h2>
      </header>
      <section className="tree-animation-premises" aria-label="例の前提">
        <strong>この例だけの前提</strong>
        <ul>
          {example.premises.map((premise) => (
            <li key={premise}>{premise}</li>
          ))}
        </ul>
      </section>
      <Legend markStyle={markStyle} />
      {view === "strip" ? (
        <Strip key={example.id} example={example} markStyle={markStyle} />
      ) : (
        <Player key={example.id} example={example} markStyle={markStyle} textPlace={view} />
      )}
      <footer className="tree-animation-variants">
        <VariantSwitch title="段の文の並べ方" variants={VIEWS} param="view" />
        <VariantSwitch title="変化の強調" variants={MARKS} param="mark" />
        <VariantSwitch title="再生の間隔" variants={SPEEDS} param="speed" />
      </footer>
    </div>
  );
}
