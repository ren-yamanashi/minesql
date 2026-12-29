import { formInfo, forms } from "./forms";
import { elementName, elements, type Form } from "./model";
import { countOf, type Scope } from "./scope";

type Changes = { element?: string; form?: Form };
type HrefOf = (changes: Changes) => string;

type ChipProps = { label: string; count: number; isOn: boolean; href: string };

function Chip({ label, count, isOn, href }: ChipProps) {
  const content = (
    <>
      {label} <span className="rules-chip-count">{count}</span>
    </>
  );
  if (count === 0 && !isOn) return <span className="rules-chip rules-chip-off">{content}</span>;
  return (
    <a className="rules-chip" href={href} aria-current={isOn ? "true" : undefined}>
      {content}
    </a>
  );
}

export function Filters({ scope, hrefOf }: { scope: Scope; hrefOf: HrefOf }) {
  const { element, form } = scope;
  return (
    <div className="rules-filters">
      <nav aria-label="構成要素で絞る">
        <span className="rules-filters-label">構成要素</span>
        <Chip
          label="すべて"
          count={countOf(undefined, form)}
          isOn={element === undefined}
          href={hrefOf({ element: undefined, form })}
        />
        {elements.map(({ id, name }) => (
          <Chip
            key={id}
            label={name}
            count={countOf(id, form)}
            isOn={id === element}
            href={hrefOf({ element: id, form })}
          />
        ))}
      </nav>
      <nav aria-label="規則の形で絞る">
        <span className="rules-filters-label">規則の形</span>
        <Chip
          label="すべて"
          count={countOf(element)}
          isOn={form === undefined}
          href={hrefOf({ element, form: undefined })}
        />
        {forms.map((info) => (
          <Chip
            key={info.form}
            label={info.name}
            count={countOf(element, info.form)}
            isOn={info.form === form}
            href={hrefOf({ element, form: info.form })}
          />
        ))}
      </nav>
    </div>
  );
}

export function Range({ scope }: { scope: Scope }) {
  const { element, form, matched, roots } = scope;
  const rest = matched.length - roots.length;
  return (
    <p className="rules-scope">
      <strong>
        {element === undefined ? "すべての構成要素の" : `「${elementName(element)}」の`}
        {form === undefined ? "規則" : `「${formInfo(form).name}」の規則 (${formInfo(form).question})`}
      </strong>{" "}
      {matched.length} 件のうち、詳しい規則を除いた {roots.length} 件を並べている。
      {rest > 0 && `残りの ${rest} 件は、もとになる規則を開くと「詳しい規則」に出る`}
    </p>
  );
}
