import Link from "@docusaurus/Link";
import React, { useState } from "react";

// Hero diagram: an agent branches off main, its change sits on the branch,
// a reviewer merges it into the next commit, and main can roll back.
// Drawn in the brand generator's style with each colour in its brand role:
// Canary data, Seaglass pipe, Coral change in progress.

const SUMMARY =
  "An agent creates a zero-copy branch and runs its pipeline there. You review the changes, and production changes only when you merge.";
const BRANCH_TEXT =
  "An agent creates a zero-copy branch of production and runs its pipeline there. Production stays as it is.";
const MERGE_TEXT =
  "You review the changes and merge them once they meet your standards. Production changes only when you merge.";
const ROLLBACK_TEXT =
  "Every commit records the code that made it. If something slips through, roll the tables back to an earlier commit.";

const c = (name) => `var(--bp-color-${name})`;
const tint = (name, pct) => `color-mix(in srgb, var(--bp-color-${name}) ${pct}%, transparent)`;
const INK = "var(--bp-brand-ink)";
const TEXT = "var(--bp-text-primary)";

// Dark mode tints each colour over the ink ground, like coloured glass
const LIGHT = {
  main: { fill: c("canary-100"), card: c("canary-200"), edge: c("canary-600"), text: c("canary-900") },
  room: { fill: c("coral-100"), edge: c("coral-500"), text: INK },
  change: { card: c("coral-300"), edge: c("coral-600"), text: INK },
  merged: { fill: c("canary-200"), edge: c("canary-700"), text: INK },
  mergedNew: { card: c("canary-400"), edge: c("canary-700"), text: INK },
  pipe: { edge: c("seaglass-600"), core: c("seaglass-200"), run: c("seaglass-500") },
  agent: { card: c("coral-200"), edge: c("coral-500"), text: INK },
  reviewer: { fill: c("neutral-100"), edge: c("neutral-500"), text: INK },
  line: { main: c("seaglass-700"), loop: c("neutral-500") },
};

const DARK = {
  main: { fill: tint("canary-400", 14), card: tint("canary-400", 24), edge: c("canary-400"), text: TEXT },
  room: { fill: tint("coral-400", 16), edge: c("coral-400"), text: TEXT },
  change: { card: tint("coral-400", 40), edge: c("coral-400"), text: TEXT },
  merged: { fill: tint("canary-400", 20), edge: c("canary-400"), text: TEXT },
  mergedNew: { card: tint("canary-400", 35), edge: c("canary-400"), text: TEXT },
  pipe: { edge: c("seaglass-400"), core: c("seaglass-800"), run: c("seaglass-300") },
  agent: { card: tint("coral-400", 30), edge: c("coral-400"), text: TEXT },
  reviewer: { fill: tint("neutral-400", 20), edge: c("neutral-400"), text: TEXT },
  line: { main: c("seaglass-500"), loop: c("neutral-500") },
};

const cssVar = (part, key) => `--hd-${part}-${key}`;

const declarations = (values) =>
  Object.entries(values)
    .flatMap(([part, keys]) => Object.entries(keys).map(([key, value]) => `${cssVar(part, key)}: ${value};`))
    .join(" ");

const p = Object.fromEntries(
  Object.entries(LIGHT).map(([part, keys]) => [
    part,
    Object.fromEntries(Object.keys(keys).map((key) => [key, `var(${cssVar(part, key)})`])),
  ]),
);

const CORAL = [c("coral-200"), c("coral-400"), c("coral-100"), c("coral-400"), c("coral-200"), c("coral-500")];
const CANARY = [c("canary-400"), c("canary-200"), c("canary-500"), c("canary-600"), c("canary-300"), c("canary-400")];

const STYLES = `
  .hd { ${declarations(LIGHT)} }
  [data-theme='dark'] .hd { ${declarations(DARK)} }
  .hd-traveler {
    stroke-dasharray: 0.1 100;
    stroke-dashoffset: 0;
    opacity: 0;
    animation: hd-travel 6s ease-in-out infinite;
  }
  @keyframes hd-travel {
    0%, 8% { stroke-dashoffset: 0; opacity: 0; }
    12% { opacity: 1; }
    56% { opacity: 1; }
    60% { stroke-dashoffset: -100; opacity: 0; }
    100% { stroke-dashoffset: -100; opacity: 0; }
  }
  .hd-hotspot {
    transform-box: fill-box;
    transform-origin: center;
    animation: hd-hotspot 2.4s ease-out infinite;
  }
  @keyframes hd-hotspot {
    0% { transform: scale(0.6); opacity: 0.9; }
    70%, 100% { transform: scale(1.6); opacity: 0; }
  }
  @media (prefers-reduced-motion: reduce) {
    .hd-traveler { animation: none; opacity: 0; }
    .hd-hotspot { animation: none; opacity: 0.6; }
  }
`;

const mono = { fontFamily: "var(--ifm-font-family-monospace)" };

const R = 10;
const MAIN_Y = 114;
const PIPE_Y = 55;
const COMMIT1 = { x: 60, y: 92, w: 80, h: 100 };
const COMMIT2 = { x: 432, y: 74, w: 80, h: 136 };
const NEW = { x: 252, y: 28, w: 70, h: 54 };
// The agent's dot sits on main just before the fork, since the agent creates
// the branch; the merge mirrors it just before commit 2
const FORK_X = COMMIT1.x + COMMIT1.w + 30;
const AGENT_X = FORK_X - 12;
const JOIN_X = COMMIT2.x - 30;
const MERGE_X = JOIN_X + 12;
const LOOP_Y = 232;

const branchPath = `M${AGENT_X} ${MAIN_Y}
  H${FORK_X}
  A${R} ${R} 0 0 0 ${FORK_X + R} ${MAIN_Y - R}
  V${PIPE_Y + R}
  A${R} ${R} 0 0 1 ${FORK_X + 2 * R} ${PIPE_Y}
  H${NEW.x}
  M${NEW.x + NEW.w} ${PIPE_Y}
  H${JOIN_X - 2 * R}
  A${R} ${R} 0 0 1 ${JOIN_X - R} ${PIPE_Y + R}
  V${MAIN_Y - R}
  A${R} ${R} 0 0 0 ${JOIN_X} ${MAIN_Y}
  H${MERGE_X}`;

const loopPath = `M${COMMIT2.x + 40} ${COMMIT2.y + COMMIT2.h}
  V${LOOP_Y - R}
  A${R} ${R} 0 0 1 ${COMMIT2.x + 40 - R} ${LOOP_Y}
  H${COMMIT1.x + 40 + R}
  A${R} ${R} 0 0 1 ${COMMIT1.x + 40} ${LOOP_Y - R}
  V${COMMIT1.y + COMMIT1.h + 8}`;

const ZONES = [
  { id: "branch", hotspot: { x: NEW.x + NEW.w / 2, y: PIPE_Y }, box: { x: 146, y: 2, width: 280, height: 86 }, text: BRANCH_TEXT },
  { id: "merge", hotspot: { x: COMMIT2.x + COMMIT2.w / 2, y: COMMIT2.y + COMMIT2.h / 2 }, box: { x: 400, y: 2, width: 120, height: 212 }, text: MERGE_TEXT },
  { id: "rollback", hotspot: { x: 180, y: LOOP_Y }, box: { x: 90, y: 214, width: 400, height: 34 }, text: ROLLBACK_TEXT },
];

const Tooltip = ({ text }) => (
  <span
    className="pointer-events-none absolute left-1/2 top-full z-10 mt-1 w-72 -translate-x-1/2
      rounded-[var(--bp-radius-control)] px-3 py-2 text-[13px] leading-snug text-left opacity-0 transition-opacity duration-150
      group-hover:opacity-100 group-focus-visible:opacity-100
      bg-[var(--bp-text-primary)] text-[var(--docs-page)]"
  >
    {text}
  </span>
);

const Strip = ({ x, y, fills }) => (
  <g>
    {fills.map((f, i) => (
      <rect key={i} x={x + i * 7} y={y} width={7} height={5} fill={f} stroke="currentColor" strokeWidth={0.5} />
    ))}
  </g>
);

const Card = ({ x, y, w, label, fill, edge, text, strip }) => (
  <g style={{ color: edge }}>
    <rect x={x} y={y} width={w} height={30} fill={fill} stroke={edge} strokeWidth={0.75} />
    <text x={x + 7} y={y + 12} fontSize={7.5} fill={text}>
      {label}
    </text>
    <Strip x={x + 7} y={y + 18} fills={strip} />
  </g>
);

const Container = ({ box, label, fill, edge, text, children }) => (
  <g>
    <rect x={box.x} y={box.y} width={box.w} height={box.h} rx={1.5} fill={fill} stroke={edge} strokeWidth={0.75} />
    <text x={box.x + 7} y={box.y + 13} fontSize={8} letterSpacing={0.6} fill={text} style={mono}>
      {label}
    </text>
    {children}
  </g>
);

const LineLabel = ({ x, y, anchor = "start", children }) => (
  <text x={x} y={y} textAnchor={anchor} fontSize={7.5} fill="var(--bp-text-secondary)" style={mono}>
    {children}
  </text>
);

const AgentMark = ({ x, y, color }) => (
  <g stroke={color} strokeWidth={1} strokeLinecap="round">
    {[0, 45, 90, 135].map((a) => (
      <path key={a} d="M-4.5 0H4.5" transform={`translate(${x} ${y}) rotate(${a})`} />
    ))}
  </g>
);

const PersonMark = ({ x, y, color }) => (
  <g stroke={color} strokeWidth={1} fill="none">
    <circle cx={x} cy={y - 2.5} r={2} />
    <path d={`M${x - 4} ${y + 4.5}a4 4 0 0 1 8 0`} />
  </g>
);

const Tag = ({ x, y, fill, edge, text, label, Mark }) => (
  <g>
    <rect x={x - 40} y={y - 10} width={80} height={20} rx={1.5} fill={fill} stroke={edge} strokeWidth={0.75} />
    <Mark x={x - 29} y={y} color={text} />
    <text x={x - 20} y={y + 3} fontSize={8} letterSpacing={0.6} fill={text} style={mono}>
      {label}
    </text>
  </g>
);

const mainCard = (x, y, label) => (
  <Card x={x} y={y} w={66} label={label} fill={p.main.card} edge={p.main.edge} text={p.main.text} strip={CANARY} />
);

const useZones = () => {
  const [zoneId, setZoneId] = useState(null);
  const [explored, setExplored] = useState(false);
  const enter = (id) => {
    setZoneId(id);
    setExplored(true);
  };
  return { zoneId, explored, enter, leave: () => setZoneId(null) };
};

export const HeroDiagram = () => {
  const { zoneId, explored, enter, leave } = useZones();
  const tooltip = ZONES.find((z) => z.id === zoneId)?.text ?? SUMMARY;
  const part = (id) => ({
    opacity: zoneId && zoneId !== id ? 0.25 : 1,
    className: "transition-opacity duration-200",
  });

  return (
    <Link
      to="/concepts/catalog-and-branches"
      aria-label={`${SUMMARY} Learn how Git for Data works.`}
      className="hd group relative block hover:no-underline"
    >
      <svg viewBox="0 4 520 246" className="block w-full h-auto" aria-hidden="true">
        <style>{STYLES}</style>

        <g {...part("main")}>
          <path d={`M0 ${MAIN_Y}H${COMMIT1.x}`} stroke={p.line.main} strokeWidth={1} />
          <LineLabel x={8} y={MAIN_Y - 6}>
            main
          </LineLabel>
          <path d={`M${COMMIT1.x + COMMIT1.w} ${MAIN_Y}H${COMMIT2.x}`} stroke={p.line.main} strokeWidth={1} />
          <Container box={COMMIT1} label="COMMIT 1" fill={p.main.fill} edge={p.main.edge} text={p.main.text}>
            {mainCard(COMMIT1.x + 7, COMMIT1.y + 22, "Table 01")}
            {mainCard(COMMIT1.x + 7, COMMIT1.y + 58, "Table 02")}
          </Container>
        </g>

        <g {...part("branch")}>
          <path d={branchPath} stroke={p.pipe.edge} strokeWidth={5} fill="none" />
          <path d={branchPath} stroke={p.pipe.core} strokeWidth={3} fill="none" />
          <path
            d={branchPath}
            pathLength={100}
            className="hd-traveler"
            stroke={p.pipe.run}
            strokeWidth={7}
            strokeLinecap="round"
            fill="none"
          />
          <LineLabel x={FORK_X + R + 8} y={PIPE_Y + 16}>
            agent branch
          </LineLabel>
          <Tag x={AGENT_X} y={14} fill={p.agent.card} edge={p.agent.edge} text={p.agent.text} label="AI AGENT" Mark={AgentMark} />
          <path d={`M${AGENT_X} 24V${MAIN_Y}`} stroke={p.agent.edge} strokeWidth={1} />
          <circle cx={AGENT_X} cy={MAIN_Y} r={3.5} fill={p.agent.edge} />
          <Container box={NEW} label="NEW" fill={p.room.fill} edge={p.room.edge} text={p.room.text}>
            <Card
              x={NEW.x + 7}
              y={NEW.y + 18}
              w={56}
              label="Table 03"
              fill={p.change.card}
              edge={p.change.edge}
              text={p.change.text}
              strip={CORAL}
            />
          </Container>
        </g>

        <g {...part("merge")}>
          <Tag
            x={MERGE_X}
            y={14}
            fill={p.reviewer.fill}
            edge={p.reviewer.edge}
            text={p.reviewer.text}
            label="REVIEWER"
            Mark={PersonMark}
          />
          <path d={`M${MERGE_X} 24V${MAIN_Y}`} stroke={p.reviewer.edge} strokeWidth={1} />
          <circle cx={MERGE_X} cy={MAIN_Y} r={3.5} fill={p.merged.edge} />
          <LineLabel x={MERGE_X} y={MAIN_Y + 16} anchor="middle">
            merge
          </LineLabel>
          <Container box={COMMIT2} label="COMMIT 2" fill={p.merged.fill} edge={p.merged.edge} text={p.merged.text}>
            {mainCard(COMMIT2.x + 7, COMMIT2.y + 22, "Table 01")}
            {mainCard(COMMIT2.x + 7, COMMIT2.y + 58, "Table 02")}
            <Card
              x={COMMIT2.x + 7}
              y={COMMIT2.y + 94}
              w={66}
              label="Table 03"
              fill={p.mergedNew.card}
              edge={p.mergedNew.edge}
              text={p.mergedNew.text}
              strip={CANARY}
            />
          </Container>
        </g>

        <g {...part("rollback")}>
          <path d={loopPath} stroke={p.line.loop} strokeWidth={1} strokeDasharray="3 3" fill="none" />
          <path d={`M${COMMIT1.x + 40} ${COMMIT1.y + COMMIT1.h + 3}l-3.5 6h7z`} fill={p.line.loop} />
          <LineLabel x={(COMMIT1.x + COMMIT2.x) / 2 + 40} y={LOOP_Y + 13} anchor="middle">
            roll back
          </LineLabel>
        </g>

        {!explored &&
          ZONES.map(({ id, hotspot: { x, y } }, i) => (
            <circle
              key={id}
              cx={x}
              cy={y}
              r={14}
              fill="none"
              stroke="var(--bp-text-primary)"
              strokeWidth={1}
              className="hd-hotspot"
              style={{ animationDelay: `${i * 0.8}s` }}
            />
          ))}

        {ZONES.map((z) => (
          <rect key={z.id} {...z.box} fill="transparent" onMouseEnter={() => enter(z.id)} onMouseLeave={leave} />
        ))}
      </svg>
      <Tooltip text={tooltip} />
    </Link>
  );
};
