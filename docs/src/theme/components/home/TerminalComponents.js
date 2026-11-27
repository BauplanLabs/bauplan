export const Terminal = ({ children }) => {
  return (
    <div className="w-full max-w-6xl bg-[var(--bp-color-seaglass-900)] border border-solid border-[var(--bp-line-rule)] rounded-[var(--bp-radius-control)] overflow-hidden">
      {/* header */}
      <div className="bg-[var(--bp-color-seaglass-800)] px-5 py-3 flex items-center gap-2">
        {/* buttons */}
        <div className="flex gap-2">
          <div className="w-3 h-3 bg-[var(--bp-color-coral-400)] rounded-full"></div>
          <div className="w-3 h-3 bg-[var(--bp-color-seaglass-500)] rounded-full"></div>
          <div className="w-3 h-3 bg-[var(--bp-color-canary-400)] rounded-full"></div>
        </div>
      </div>

      {/* content */}
      <div style={{ fontFamily: 'var(--ifm-font-family-monospace)' }} className="p-10 min-h-[400px]" >
        {children}
      </div>
    </div>
  );
};

export const BauplanAsciiArt = () => {
  return (
    <pre className="px-0 text-[var(--bp-color-logo-red-on-dark)] bg-transparent font-bold leading-tight mb-10 tracking-tight whitespace-pre text-[6px] sm:text-xs">
      {`██████╗  █████╗ ██╗   ██╗██████╗ ██╗      █████╗ ███╗   ██╗
██╔══██╗██╔══██╗██║   ██║██╔══██╗██║     ██╔══██╗████╗  ██║
██████╔╝███████║██║   ██║██████╔╝██║     ███████║██╔██╗ ██║
██╔══██╗██╔══██║██║   ██║██╔═══╝ ██║     ██╔══██║██║╚██╗██║
██████╔╝██║  ██║╚██████╔╝██║     ███████╗██║  ██║██║ ╚████║
╚═════╝ ╚═╝  ╚═╝ ╚═════╝ ╚═╝     ╚══════╝╚═╝  ╚═╝╚═╝  ╚═══╝`}
    </pre>
  );
};

export const TerminalLine = ({
  prompt = "$",
  command,
  output,
  showCursor = false,
  animated = true
}) => {
  const baseClasses = animated ? "animate-fade-in" : "";

  return (
    <div className={`mb-5 text-base ${baseClasses}`}>
      {command && (
        <div className="flex items-center">
          <span className="text-[var(--bp-color-neutral-400)] mr-4">{prompt}</span>
          <span className="text-[var(--bp-color-neutral-0)]">{command}</span>
          {showCursor && (
            <span className="inline-block w-2.5 h-5 bg-[var(--bp-color-neutral-0)] ml-1 animate-pulse"></span>
          )}
        </div>
      )}
      {output && (
        <div className="text-[var(--bp-color-seaglass-500)] whitespace-pre-line mt-1">
          {output}
        </div>
      )}
    </div>
  );
};

export const SectionTitle = ({ children }) => {
  return (
    <div style={{ fontFamily: 'var(--ifm-font-family-monospace)' }} className="text-[var(--bp-color-neutral-400)] text-sm uppercase tracking-[2px] mt-8 mb-5">
      {children}
    </div>
  );
};

export const Description = ({ children }) => {
  return (
    <div className="hidden sm:block text-[var(--bp-color-neutral-300)] text-base mb-10 leading-relaxed">
      {children}
    </div>
  );
};
