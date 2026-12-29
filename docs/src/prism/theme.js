// Code block colours from the Bauplan brand tokens. Keywords Coral, strings
// Seaglass, literals Canary, comments and decorators Neutral. Everything else,
// function and class names included, is plain text.
const makeTheme = ({ plain, background, keyword, string, literal, decorator, punctuation, comment }) => ({
  plain: { color: plain, backgroundColor: background },
  styles: [
    {
      types: ["keyword", "builtin", "key", "atrule", "tag", "selector"],
      style: { color: keyword },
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
  keyword: "#BC260A", // Coral 600
  string: "#3A6B72", // Seaglass 700
  literal: "#6F690F", // Canary 700
  decorator: "#635959", // Neutral 600
  comment: "#635959", // Neutral 600
});

export const darkTheme = makeTheme({
  plain: "#F7F6F5", // Mist
  background: "#1B1616", // Ink
  keyword: "#F66C54", // Coral 400
  string: "#7DC3CC", // Seaglass 500
  literal: "#C7BB19", // Canary 500
  decorator: "#C4BEBD", // Neutral 300
  punctuation: "#C4BEBD", // Neutral 300
  comment: "#A39B9A", // Neutral 400
});
