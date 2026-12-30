import React, { useState } from "react";
import { ChevronDown, Link, Check } from "lucide-react";
import Markdown from "react-markdown";
import useBrokenLinks from "@docusaurus/useBrokenLinks";
import CodeBlockContainer from "@theme/CodeBlock/Container";
import { useSignatureStyles, AnnotationTokens } from "./AnnotationTokenizer";

function CopyAnchorLink({ id }) {
  const [copied, setCopied] = useState(false);

  const handleCopy = (e) => {
    e.preventDefault();
    const url = `${window.location.origin}${window.location.pathname}#${id}`;
    navigator.clipboard.writeText(url).then(() => {
      setCopied(true);
      setTimeout(() => setCopied(false), 2000);
    });
  };

  return (
    <a
      href={`#${id}`}
      onClick={handleCopy}
      className="py-anchor-link ml-2 opacity-0 group-hover:opacity-100 transition-opacity duration-150 no-underline"
      aria-label="Copy link to section"
      title={copied ? "Copied!" : "Copy link"}
    >
      {copied ? <Check size={16} /> : <Link size={16} />}
    </a>
  );
}

export function PyModuleMember(props) {
  return (
    <>
      <hr />
      <div>{props.children}</div>
    </>
  );
}

export function PyClass(props) {
  useBrokenLinks().collectAnchor(props.id);
  return (
    <>
      <h2 id={props.id} className="anchor group">
        <div className="flex flex-row items-center gap-2">
          <code className="mb-0">class</code>
          <span className="mb-0">{props.name}</span>
          {props.sealed && (
            <span className="badge">Non-instantiable</span>
          )}
          <CopyAnchorLink id={props.id} />
        </div>
      </h2>

      {props.children}
    </>
  );
}

export function PyClassMember(props) {
  return (
    <div className="border-t-2 border-[var(--ifm-color-emphasis-200)] mt-10 pt-10">
      {props.children}
    </div>
  );
}

export function PyFunction(props) {
  useBrokenLinks().collectAnchor(props.id);
  return (
    <>
      <h2 id={props.id} className="anchor group">
        <div className="flex flex-row items-center gap-2">
          <code style={{ fontSize: '0.775em' }}>def</code>
          <span className="mb-0">{props.name}<span className="font-normal opacity-50">{" (...)"}</span></span>
          <CopyAnchorLink id={props.id} />
        </div>
      </h2>

      {props.children}
    </>
  );
}

export function PyTypeAlias(props) {
  useBrokenLinks().collectAnchor(props.id);
  const styles = useSignatureStyles();
  return (
    <>
      <h2 id={props.id} className="anchor group">
        <div className="flex flex-row items-center gap-2">
          <code style={{ fontSize: '0.775em' }}>type</code>
          <span className="mb-0">{props.name}</span>
          <CopyAnchorLink id={props.id} />
        </div>
      </h2>

      <CodeBlockContainer as="pre" tabIndex={0} className="thin-scrollbar">
        <code style={{ font: 'inherit', float: 'left', minWidth: '100%' }}>
          <span style={{ color: styles.plain.color }}>{props.name}</span>
          <span style={styles.operator}>{' = '}</span>
          <AnnotationTokens text={props.annotation} styles={styles} />
          {'\n'}
        </code>
      </CodeBlockContainer>
    </>
  );
}

// A titled, collapsible table of parameters, attributes or exceptions.
function CollapsibleSection({ title, defaultOpen = true, showType = true, children }) {
  const [isOpen, setIsOpen] = useState(defaultOpen);
  return (
    <div className="py-section">
      <div className="py-section__bar" onClick={() => setIsOpen(!isOpen)}>
        <h3 className="py-section__title">{title}</h3>
        <ChevronDown className={`transition-transform duration-200 ${isOpen ? 'rotate-180' : ''}`} />
      </div>
      <table className="py-table" hidden={!isOpen}>
        <thead>
          <tr>
            <th>Name</th>
            {showType && <th>Type</th>}
            <th>Description</th>
          </tr>
        </thead>
        <tbody>{children}</tbody>
      </table>
    </div>
  );
}

export function PyParameters({ children, title = "Parameters", defaultOpen = false, showType = true }) {
  return (
    <CollapsibleSection title={title} defaultOpen={defaultOpen} showType={showType}>
      {children}
    </CollapsibleSection>
  );
}

export function PyParameter({ name, annotation, default: defaultValue, description, showBadge = true, showType = true }) {
  const isRequired = !defaultValue || defaultValue === '';

  return (
    <tr>
      <td>
        <span className="py-table__name"><Markdown inline>{name}</Markdown></span>
        {showBadge && (
          <span className={`badge ${isRequired ? 'badge--required' : ''}`}>
            {isRequired ? 'Required' : 'Optional'}
          </span>
        )}
      </td>
      {showType && (
        <td className="py-table__type">
          {annotation && <Markdown inline>{annotation}</Markdown>}
        </td>
      )}
      <td>
        {description && <Markdown inline>{description}</Markdown>}
        {!isRequired && defaultValue && defaultValue !== 'None' && (
          <div className="py-table__default">
            Default: <code>{defaultValue}</code>
          </div>
        )}
      </td>
    </tr>
  );
}

export function PyReturns({ description }) {
  return (
    <p className="[&_p]:m-0 [&_p]:inline">
      <span className="font-semibold">Returns: </span>
      <Markdown inline>{description}</Markdown>
    </p>
  );
}

export function PyClassBase(props) {
  const bases = Array.isArray(props.bases) ? props.bases : [];
  return (
    <div>
      <p>Bases: {bases.map((b, i) => (
        <React.Fragment key={i}>
          {i > 0 && ', '}
          <code className="[&_p]:m-0 [&_p]:inline"><Markdown inline>{b.name}</Markdown></code>
        </React.Fragment>
      ))}</p>
    </div>
  );
}

export function PyAttributesList({ children, title = "Attributes" }) {
  return (
    <CollapsibleSection title={title} defaultOpen={true}>
      {children}
    </CollapsibleSection>
  );
}

export function PyAttribute({ name, type, description }) {
  return (
    <tr>
      <td><span className="py-table__name">{name}</span></td>
      <td className="py-table__type">{type && <Markdown inline>{type}</Markdown>}</td>
      <td>{description && <Markdown inline>{description}</Markdown>}</td>
    </tr>
  );
}

export function PyAttributesTable({ children, title = "Attributes" }) {
  return (
    <div className="border border-gray-200 rounded-lg overflow-hidden bg-[var(--ifm-card-background-color)]">
      <div className="bg-[var(--ifm-card-background-color)] px-6 py-3 border-b border-gray-200">
        <h3 className="text-lg font-semibold text-gray-900">{title}</h3>
      </div>
      <div className="overflow-x-auto">
        <table className="min-w-full">
          <tbody className="divide-y divide-gray-100">
            {children}
          </tbody>
        </table>
      </div>
    </div>
  );
}

export function PyAttributeRow({ name, type, description, index = 0 }) {
  const isOdd = index % 2 === 1;

  return (
    <tr className={`${isOdd ? 'bg-[var(--ifm-background-color)]' : 'bg-[var(--ifm-card-background-color)]'} transition-colors duration-150`}>
      <td className="px-6 py-4 font-mono text-sm w-1/2">
        <span className="font-semibold">
          {name}
        </span>
        {type && (
          <span className="text-gray-700"> ({type})</span>
        )}
      </td>
      <td className="px-6 py-4 text-sm text-gray-700 leading-relaxed [&_p]:m-0 [&_p]:inline">
        <Markdown inline>{description}</Markdown>
      </td>
    </tr>
  );
}
