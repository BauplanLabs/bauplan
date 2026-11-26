// Mermaid's own rules are `#svg-id .node rect`; adding the element name
// (`g.node`) out-ranks them without `!important`, so a diagram's `classDef`
// can still override anything here.
const themeCSS = `
  /* The site's paragraph margin out-ranks Mermaid's reset and adds a blank
     line under every label. */
  foreignObject p {
    margin: 0 !important;
  }

  .label, .nodeLabel, .edgeLabel, .cluster-label, text {
    font-family: Systemia, Geist, system-ui, sans-serif;
    color: var(--diagram-text);
    fill: var(--diagram-text);
  }

  g.node rect, g.node polygon, g.node circle, g.node path {
    fill: var(--diagram-node-bg);
    stroke: var(--diagram-node-border);
    stroke-width: 1px;
    rx: 4px;
    ry: 4px;
  }

  g.cluster rect {
    fill: var(--diagram-group-bg);
    stroke: var(--diagram-group-border);
    stroke-width: 1px;
    rx: 4px;
    ry: 4px;
  }
  g.cluster.iceberg rect {
    fill: transparent;
    stroke-dasharray: 4 3;
  }
  g.cluster .cluster-label span, g.cluster .cluster-label text {
    color: var(--diagram-text);
    fill: var(--diagram-text);
    font-weight: 600;
  }

  path.flowchart-link {
    stroke: var(--diagram-line);
    stroke-width: 1.5px;
  }
  marker path, .marker {
    fill: var(--diagram-line);
    stroke: var(--diagram-line);
  }
  div.labelBkg, .edgeLabels span.edgeLabel, .edgeLabels .edgeLabel p, .edgeLabels .edgeLabel rect {
    background-color: var(--diagram-edge-label-bg);
    fill: var(--diagram-edge-label-bg);
    color: var(--diagram-edge-label-text);
    font-size: 13px;
    opacity: 1;
  }

  /* A node can carry a title, a divider and a list of what it does. The
     site's article spacing for these out-ranks this, as with paragraphs. */
  .nodeLabel hr {
    margin: 8px 0 !important;
    border: 0;
    border-top: 1px solid currentColor;
    opacity: 0.35;
  }
  .nodeLabel ul {
    margin: 0 !important;
    padding: 0 !important;
    list-style: none;
    text-align: left;
  }
  .nodeLabel li {
    margin: 0 !important;
    white-space: nowrap;
  }
  .nodeLabel li::before {
    content: '- ';
  }

  /* Schema and other identifiers on arrows look like the page's inline code,
     so readers can match them to the text. Inline-block keeps the chip's
     padding inside the label's measured height. */
  .edgeLabels .edgeLabel code {
    display: inline-block;
    color: var(--diagram-code-text);
    font-size: 13px;
    line-height: 1.4;
  }

  g.node.accent rect, g.node.accent polygon {
    fill: var(--diagram-accent-bg);
    stroke: var(--diagram-accent);
    stroke-width: 1.5px;
  }
  g.node.accent .nodeLabel {
    color: var(--diagram-accent-text);
  }

  /* Tables and storage */
  g.node.data rect, g.node.data polygon, g.node.data path {
    fill: var(--diagram-data-bg);
    stroke: var(--diagram-data);
  }

  g.node.external rect, g.node.external polygon {
    fill: transparent;
    stroke-dasharray: 4 3;
  }

  g.node.muted rect, g.node.muted polygon {
    fill: transparent;
    stroke: var(--diagram-text-muted);
    stroke-dasharray: 4 3;
  }
  g.node.muted .nodeLabel {
    color: var(--diagram-text-muted);
  }

  g.node.danger rect, g.node.danger polygon {
    fill: var(--diagram-danger-bg);
    stroke: var(--diagram-danger);
    stroke-width: 2px;
  }
  g.node.danger .nodeLabel {
    color: var(--diagram-danger-text);
  }

  /* white-space: pre lets snippets indent with plain spaces. */
  g.node.code .nodeLabel {
    color: var(--diagram-snippet-text);
    font-family: 'Space Mono', ui-monospace, monospace;
    font-size: 13px;
    text-align: left;
    white-space: pre;
  }
  g.node.code .nodeLabel b {
    color: var(--diagram-text);
    font-family: Systemia, Geist, system-ui, sans-serif;
    font-size: 14px;
  }

  .commit-label {
    fill: var(--diagram-text-muted);
    font-size: 12px;
  }
  /* Commit labels can cross branch lines, so they get a node's chip to stay
     readable over them */
  .commit-label-bkg {
    fill: var(--diagram-node-bg);
    stroke: var(--diagram-node-border);
    stroke-width: 1px;
    rx: 4px;
    ry: 4px;
    opacity: 1;
  }
  g.branchLabel .label, g.branchLabel .label text {
    font-weight: 600;
  }
  line.branch {
    stroke: var(--diagram-line);
  }
${[0, 1, 2]
  .map(
    (i) => `
  path.arrow${i} { stroke: var(--diagram-git${i}); stroke-width: ${i === 0 ? "1.5px" : "3px"}; }
  path.arrow-edge${i} { stroke: var(--diagram-git${i}-edge); }
  rect.label${i} { fill: var(--diagram-git${i}); }
  g.branch-label${i} text, g.branch-label${i} tspan { fill: var(--diagram-git${i}-label); }`,
  )
  .join('')}

  /* Every commit is a Canary dot. Mermaid draws a merge as a second, inner
     circle on top of the commit; hiding it makes a merge a plain dot too */
  circle.commit:not(.commit-merge) {
    r: 7px;
    fill: var(--diagram-commit);
    stroke: var(--diagram-commit-edge);
    stroke-width: 1px;
  }
  circle.commit-merge {
    display: none;
  }
  /* Branch pipes get their outer line from a wider copy drawn underneath
     them (see gitGraphLayout.js) */
  path.arrow-edge {
    stroke-width: 5px;
    stroke-linecap: round;
    fill: none;
  }

  /* Mermaid turns each word of a commit's label into a class, so a label
     with "branch" in it would pick up the dotted branch-line style */
  circle.commit {
    stroke-dasharray: none;
  }

  /* A failed commit: a white cross on its branch's dot */
  path.commit-reverse {
    fill: none;
    stroke: var(--diagram-reverse-cross);
    stroke-width: 2.5px;
    stroke-linecap: round;
    stroke-dasharray: none;
  }

  /* A merge that didn't happen (see gitGraphLayout.js) */
  path.arrow-failed {
    fill: none;
    stroke: var(--diagram-text-muted);
    stroke-width: 2.5px;
    stroke-dasharray: 6 4;
  }
  path.commit-failed-merge {
    stroke: var(--diagram-text-muted);
    stroke-width: 3px;
    stroke-linecap: round;
  }

  /* Gantt charts */
  rect.section { fill: transparent; stroke: none; }
  rect.section0, rect.section2 { fill: var(--diagram-group-bg); }
  rect.task {
    fill: var(--diagram-node-bg);
    stroke: var(--diagram-node-border);
    stroke-width: 1px;
    rx: 6px;
    ry: 6px;
  }
  text.taskText { fill: var(--diagram-text); font-size: 14px; }
  text.sectionTitle { fill: var(--diagram-text); font-size: 14px; font-weight: 600; }
  g.tick text { fill: var(--diagram-text-muted); font-size: 13px; }
  g.tick line { stroke: var(--diagram-group-border); opacity: 0.4; }
  path.domain { stroke: none; }
  g.today { display: none; }

  /* Sequence diagrams: participants as nodes, notes as groups */
  rect.actor {
    fill: var(--diagram-node-bg);
    stroke: var(--diagram-node-border);
    stroke-width: 1px;
  }
  g text.actor > tspan {
    fill: var(--diagram-text);
  }
  line.actor-line {
    stroke: var(--diagram-line);
  }
  rect.note {
    fill: var(--diagram-group-bg);
    stroke: var(--diagram-group-border);
    stroke-width: 1px;
  }
  g text.noteText > tspan, text.noteText {
    fill: var(--diagram-text);
  }
  line.messageLine0, line.messageLine1 {
    stroke: var(--diagram-line);
    stroke-width: 1.5px;
  }
  text.messageText {
    fill: var(--diagram-text-muted);
  }
  /* Message arrowheads */
  marker[id$='-arrowhead'] path {
    fill: var(--diagram-line);
    stroke: var(--diagram-line);
  }

  g.node.title rect {
    fill: none;
    stroke: none;
  }
  g.node.title .nodeLabel {
    font-weight: 600;
  }

  g.node.spacer {
    visibility: hidden;
  }

  g.node.highlight rect, g.node.highlight polygon {
    stroke: var(--diagram-text);
    stroke-width: 2px;
  }
`;

export { themeCSS };
