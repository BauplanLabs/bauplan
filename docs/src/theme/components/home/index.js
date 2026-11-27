import React from "react";
import {
  Layers,
  Terminal,
  Package,
  BookOpen,
  GitBranch,
  Workflow,
  Blocks,
  Zap,
} from "lucide-react";
import { useDoc } from "@docusaurus/plugin-content-docs/client";
import cards from "./cards.json";

// The card data lives in cards.json so scripts/generate-llm-docs.js can render
// the same links into the markdown version of the landing page.
const icons = {
  Layers,
  Terminal,
  Package,
  BookOpen,
  GitBranch,
  Workflow,
  Blocks,
  Zap,
};

// Cards: Paper White, 1px rule border, no shadow; the border turns Ink on hover
const cardClass = `group flex items-start p-6 rounded-[var(--bp-radius-control)]
  bg-[var(--docs-card)]
  border border-solid border-[var(--bp-line-rule)]
  transition-colors duration-200
  hover:border-[var(--bp-text-primary)]
  no-underline`;

const cardTitleClass =
  "text-[22px] leading-[28px] font-normal tracking-[-0.02em] text-[var(--bp-text-primary)]";

const cardTextClass = "text-[15px] leading-[22px] mt-2 text-[var(--bp-text-secondary)]";

// Hero: the page title and intro in the open space left of the glass-house
// illustration, which sets the grid
export const HeroIntro = ({ children }) => {
  const { metadata } = useDoc();
  return (
    <div className="home-hero lg:grid lg:grid-cols-[minmax(0,34rem)_minmax(320px,1fr)] lg:gap-12 lg:items-center">
      <div>
        <h1 className="home-hero__title">{metadata.title}</h1>
        {children}
      </div>
      <img
        className="home-hero__illustration hidden lg:block"
        src="/img/brand/glass-house.png"
        width="1120"
        height="900"
        alt=""
      />
    </div>
  );
};

export const HomePage = () => {
  const { sections, agentsCard } = cards;

  return (
    <>
      <a
        href={agentsCard.href}
        className="block no-underline text-[var(--docsearch-text-color)]"
      >
        <div className="my-16 p-8 rounded-[var(--bp-radius-control)] bg-[var(--docs-card)] border border-solid border-[var(--bp-line-rule)] hover:border-[var(--bp-text-primary)] transition-colors duration-200 cursor-pointer">
          <div className="text-[var(--docsearch-text-color)]">
            <div className="flex flex-row gap-4">
              <img
                className="w-4 h-8"
                src={agentsCard.image}
                alt={agentsCard.title}
                style={{ transform: "rotate(35deg)" }}
              />
              <h3 className={`${cardTitleClass} mb-2`}>{agentsCard.title}</h3>
            </div>
            <p className="text-[15px] leading-[22px] text-[var(--bp-text-secondary)]">{agentsCard.description}</p>
          </div>
          <span>{agentsCard.cta}</span>
        </div>
      </a>
      {sections.map((section) => (
        <React.Fragment key={section.title}>
          <h2 className="text-2xl font-bold mb-6">{section.title}</h2>
          <div className="grid md:grid-cols-2 lg:grid-cols-4 gap-6 mb-16">
            {section.cards.map((card) => {
              const Icon = icons[card.icon];
              return (
                <a key={card.href} href={card.href} className={cardClass}>
                  <Icon className="h-5 w-5 mr-4 mt-1 shrink-0 text-[var(--bp-text-primary)]" />
                  <div className="text-[var(--docsearch-text-color)]">
                    <div className={cardTitleClass}>{card.title}</div>
                    <div className={cardTextClass}>{card.description}</div>
                  </div>
                </a>
              );
            })}
          </div>
        </React.Fragment>
      ))}
    </>
  );
};
