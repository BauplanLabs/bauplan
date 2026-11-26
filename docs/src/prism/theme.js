// Code block colours from the Bauplan brand tokens. Keywords Canary, function
// and class names Coral, strings Seaglass, literals Canary, comments Neutral.
// Everything else is plain text.
const makeTheme = ({ plain, background, keyword, func, string, literal, decorator, punctuation, comment }) => ({
  plain: { color: plain, backgroundColor: background },
  styles: [
    {
      types: ["keyword", "builtin", "key", "atrule", "tag", "selector"],
      style: { color: keyword },
    },
    {
      types: ["function", "class-name"],
      style: { color: func },
    },
    {
      types: ["string", "char", "attr-value", "regex", "url"],
      style: { color: string },
    },
    {
      types: ["number", "constant", "symbol", "boolean", "null"],
      style: { color: literal },
    },
    {
      types: ["decorator"],
      style: { color: decorator },
    },
    // Prism tags a decorator's @ as punctuation too, and punctuation wins, so
    // only themes that colour punctuation like decorators set it
    ...(punctuation ? [{ types: ["punctuation"], style: { color: punctuation } }] : []),
    {
      types: ["comment", "prolog", "doctype", "cdata"],
      style: { color: comment },
    },
  ],
});

export const lightTheme = makeTheme({
  plain: "#1B1616", // Ink
  background: "#FFFFFF", // Paper White
  keyword: "#6F690F", // Canary 700
  func: "#BC260A", // Coral 600
  string: "#3A6B72", // Seaglass 700
  literal: "#6F690F", // Canary 700
  decorator: "#635959", // Neutral 600
  comment: "#635959", // Neutral 600
});

export const darkTheme = makeTheme({
  plain: "#FFFFFF", // Paper White
  background: "#001F23", // Seaglass 900
  keyword: "#E9DE4D", // Canary 400
  func: "#F66C54", // Coral 400
  string: "#7DC3CC", // Seaglass 500
  literal: "#E9DE4D", // Canary 400
  decorator: "#C4BEBD", // Neutral 300
  punctuation: "#C4BEBD", // Neutral 300
  comment: "#A39B9A", // Neutral 400
});
