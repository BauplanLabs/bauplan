import React from 'react';
import { useColorMode } from '@docusaurus/theme-common';

export function AdvancedBadge() {
  return <span className="badge">Advanced</span>;
}

export function CodeString({ children }) {
  const { colorMode } = useColorMode();
  // The string colour from the Prism themes
  const color = colorMode === 'dark' ? 'var(--bp-color-seaglass-500)' : 'var(--bp-color-seaglass-700)';
  return (
    <code style={{ color, background: 'none', border: 'none', padding: 0 }}>
      {children}
    </code>
  );
}
