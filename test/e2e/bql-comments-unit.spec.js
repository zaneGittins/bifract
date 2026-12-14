// Unit tests for BQL comment detection in the browser. Pure logic, evaluated in Node
// with no page. The editor must read comments exactly as the server does
// (pkg/parser StripComments), or the highlighting shows a comment the server runs.
const { test, expect } = require('@playwright/test');
const fs = require('fs');
const path = require('path');

const read = (f) => fs.readFileSync(path.join(__dirname, '../../web/static', f), 'utf8');

function load() {
  const window = {};
  new Function('window', 'navigator', 'document', read('utils.js'))(window, { platform: 'Linux' }, {});
  new Function('window', 'document', 'Utils', read('syntaxHighlight.js'))(window, {}, window.Utils);
  new Function('window', 'document', 'Utils', 'BQLLang', read('autocomplete.js'))(window, {}, window.Utils, { functions: [], keywords: [], knownFields: () => [] });
  new Function('window', 'document', 'Utils', read('variables.js'))(window, {}, window.Utils);
  return window;
}

// The cases TestTrailingComments in pkg/parser checks against the server's lexer.
const STRIP = JSON.parse(fs.readFileSync(path.join(__dirname, '../../pkg/parser/testdata/comments.json'), 'utf8'));

test('comments are blanked exactly where the server blanks them', () => {
  const { Utils } = load();
  for (const c of STRIP) {
    expect(Utils.bqlStripComments(c.in), JSON.stringify(c.in)).toBe(c.want);
  }
});

test('a query ending in a comment is told apart from one that does not', () => {
  const { Utils } = load();
  expect(Utils.bqlEndsInComment('a=b //c')).toBe(true);
  expect(Utils.bqlEndsInComment('a=b //c\n')).toBe(true);
  expect(Utils.bqlEndsInComment('a=b //c\nd=e')).toBe(false);
  expect(Utils.bqlEndsInComment('a="//c"')).toBe(false);
  expect(Utils.bqlEndsInComment('url=https://x')).toBe(false);
});

// The text each class wraps, in order.
function classes(html, cls) {
  const out = [];
  const re = new RegExp(`<span class="${cls}">([^<]*)</span>`, 'g');
  let m;
  while ((m = re.exec(html))) out.push(m[1].replace(/&quot;/g, '"').replace(/&#039;/g, "'").replace(/&amp;/g, '&'));
  return out;
}

test('the highlighter greys out a trailing comment and nothing else', () => {
  const { SyntaxHighlight } = load();
  expect(classes(SyntaxHighlight.highlight('image = blah //like this'), 'hl-comment')).toEqual(['//like this']);
  const quoted = SyntaxHighlight.highlight('a="x // y" //c');
  expect(classes(quoted, 'hl-string')).toEqual(['"x // y"']);
  expect(classes(quoted, 'hl-comment')).toEqual(['//c']);
  expect(classes(SyntaxHighlight.highlight('url=https://x.com/a'), 'hl-comment')).toEqual([]);
  expect(classes(SyntaxHighlight.highlight('a=b// c'), 'hl-comment')).toEqual([]);
  // A line inside a multi-line string is the string's, whatever it starts with.
  expect(classes(SyntaxHighlight.highlight('msg="a\n// b"'), 'hl-comment')).toEqual([]);
  expect(classes(SyntaxHighlight.highlight('// why\n  // indented'), 'hl-comment')).toEqual(['// why', '// indented']);
});

test('a single line highlighted on its own reads comments by the same rule', () => {
  const { SyntaxHighlight } = load();
  const segs = SyntaxHighlight.highlightLine('* | head(5) // note');
  expect(segs.map((s) => s.t).join('')).toBe('* | head(5) // note');
  expect(segs.filter((s) => s.c === 'hl-comment').map((s) => s.t)).toEqual(['// note']);
});

test('brackets in a comment do not pair with code', () => {
  const { SyntaxHighlight } = load();
  const brackets = SyntaxHighlight._bracketSegments('groupby(a) // (note');
  expect(brackets.map((b) => b.ch)).toEqual(['(', ')']);
});

test('nothing is suggested inside a comment', () => {
  const { Autocomplete } = load();
  const at = (value) => Autocomplete._computeContext({ value, selectionStart: value.length });
  expect(at('a=b //use').kind).toBe('comment');
  expect(Autocomplete._buildItems(at('a=b //use'))).toEqual([]);
  expect(at('a=b //use\n| gro').kind).toBe('token');
  expect(at('url=https://ho').kind).not.toBe('comment');
});

test('a variable named only in a comment is not one', () => {
  const { VariableManager } = load();
  expect(VariableManager.detectNames("user=@u // see @old, don't\n| host=@h")).toEqual(['u', 'h']);
});
