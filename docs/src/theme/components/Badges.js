import React from 'react';
import { useColorMode } from '@docusaurus/theme-common';

export function AdvancedBadge() {
  const style = {
    backgroundColor: 'transparent',
    borderColor: 'var(--bp-line-branch)',
    color: 'var(--bp-text-primary)',
  };
  return <span className="badge" style={style}>Advanced</span>;
}

export function CodeString({ children }) {
  const { colorMode } = useColorMode();
  const color = colorMode === 'dark' ? '#ce9178' : '#a31515';
  return (
    <code style={{ color, background: 'none', border: 'none', padding: 0 }}>
      {children}
    </code>
  );
}
