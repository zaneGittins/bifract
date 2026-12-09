// The search box is a transparent textarea under a highlighted copy of its text.
// Whatever the textarea does, wrapping, scrolling and sizing, the copy has to do
// the same, or the text a person reads is not the text the caret edits.
const { test, expect } = require('@playwright/test');
const { login, openFractal } = require('./fixtures');

test.use({ viewport: { width: 1400, height: 1100 } });

// Queries whose runs have nowhere to break: a long regex, an escaped-quote list,
// a quoted list with no spaces, a base64 blob, all mixed with ordinary text.
const UNBREAKABLE = [
  'cmdline=~/' + 'C:\\\\Users\\\\[^\\\\]+\\\\AppData\\\\'.repeat(8) + '/ | count()',
  'x="' + Array.from({ length: 40 }, (_, i) => `\\"v${i}\\"`).join(',') + '" | y="after the long token" | count()',
  'user in(' + Array.from({ length: 60 }, (_, i) => `"user${i}"`).join(',') + ') | groupby(user)',
  'enc=' + 'QUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVo'.repeat(12) + ' and host="a"\n| table(host)',
];

const editor = (page) => page.locator('#queryInput');

async function setQuery(page, q) {
  await page.evaluate((q) => {
    const ta = document.getElementById('queryInput');
    ta.value = q;
    ta.dispatchEvent(new Event('input'));
  }, q);
}

// How far, in px, any character of the highlighted copy sits from where the
// textarea lays it out: its column offset, or a whole line height when it lands
// on another row. Rows are compared rather than box tops because a bold token's
// font reports a different ascent on the same baseline. The textarea's own layout
// is read from a mirror carrying its computed text styles at its content width,
// the standard way to locate text inside a textarea.
async function worstDrift(page) {
  return page.evaluate(() => {
    const ta = document.getElementById('queryInput');
    const hl = document.getElementById('queryHighlight');
    const cs = getComputedStyle(ta);
    const mirror = document.createElement('div');
    for (const p of ['fontFamily', 'fontSize', 'fontWeight', 'lineHeight', 'letterSpacing', 'tabSize',
      'whiteSpace', 'overflowWrap', 'wordBreak', 'paddingLeft', 'paddingTop']) mirror.style[p] = cs[p];
    mirror.style.cssText += ';position:absolute;visibility:hidden;left:0;top:0;box-sizing:content-box;padding-right:0;padding-bottom:0;';
    mirror.style.width = (ta.clientWidth - parseFloat(cs.paddingLeft) - parseFloat(cs.paddingRight)) + 'px';
    mirror.textContent = ta.value;
    document.body.appendChild(mirror);
    const hcs = getComputedStyle(hl);
    const lh = parseFloat(cs.lineHeight);
    const at = (el, padL, padT, idx) => {
      const walk = document.createTreeWalker(el, NodeFilter.SHOW_TEXT);
      let n, k = idx;
      while ((n = walk.nextNode())) {
        if (k < n.length) {
          const r = document.createRange();
          r.setStart(n, k); r.setEnd(n, k + 1);
          const b = r.getBoundingClientRect(), box = el.getBoundingClientRect();
          const mid = b.top + b.height / 2 - box.top - el.clientTop - padT + el.scrollTop;
          return [b.left - box.left - el.clientLeft - padL, Math.floor(mid / lh) * lh];
        }
        k -= n.length;
      }
      return null;
    };
    let worst = 0;
    for (let i = 0; i < ta.value.length; i++) {
      // A space at a wrap hangs past the line and is never drawn, so only
      // visible characters are compared.
      if (/\s/.test(ta.value[i])) continue;
      const a = at(hl, parseFloat(hcs.paddingLeft), parseFloat(hcs.paddingTop), i);
      const b = at(mirror, parseFloat(cs.paddingLeft), parseFloat(cs.paddingTop), i);
      if (!a || !b) return Infinity;
      worst = Math.max(worst, Math.abs(a[0] - b[0]), Math.abs(a[1] - b[1]));
    }
    mirror.remove();
    return worst;
  });
}

test.describe('query editor', () => {
  test.beforeEach(async ({ page }) => {
    await login(page);
    // Start from no saved height, once: a reload inside a test must keep it.
    await page.addInitScript(() => {
      if (sessionStorage.getItem('qeFresh')) return;
      sessionStorage.setItem('qeFresh', '1');
      for (const k of Object.keys(localStorage)) if (k.startsWith('bifract.queryEditorHeight')) localStorage.removeItem(k);
    });
    await openFractal(page, 'search');
    await editor(page).waitFor({ timeout: 15000 });
  });

  test('highlighted text wraps exactly where the textarea does', async ({ page }) => {
    for (const q of UNBREAKABLE) {
      await setQuery(page, q);
      expect(await worstDrift(page), q.slice(0, 40)).toBeLessThan(1);
      const overflow = await page.evaluate(() => {
        const hl = document.getElementById('queryHighlight');
        return hl.scrollWidth - hl.clientWidth;
      });
      expect(overflow, 'highlighted text runs past the right edge').toBeLessThanOrEqual(0);
    }
  });

  test('line numbers count the wrapped rows', async ({ page }) => {
    for (const q of UNBREAKABLE) {
      await setQuery(page, q);
      const { rows, textRows } = await page.evaluate(() => {
        const ta = document.getElementById('queryInput');
        const cs = getComputedStyle(ta);
        const lh = parseFloat(cs.lineHeight);
        const gutter = ta.closest('.query-input-wrapper').querySelector('.query-line-numbers');
        const prev = ta.style.height;
        ta.style.height = '0px';
        const content = ta.scrollHeight - parseFloat(cs.paddingTop) - parseFloat(cs.paddingBottom);
        ta.style.height = prev;
        return { rows: gutter.querySelectorAll('span').length, textRows: Math.round(content / lh) };
      });
      expect(rows, q.slice(0, 40)).toBe(textRows);
    }
  });

  test('a long query grows the box past the old cap and scrolls in step', async ({ page }) => {
    await setQuery(page, Array.from({ length: 80 }, (_, i) => `| x${i} := len(user) + ${i}`).join('\n'));
    const h = await editor(page).evaluate((ta) => ta.offsetHeight);
    expect(h).toBeGreaterThan(400);
    expect(h).toBeLessThanOrEqual(Math.ceil(1100 * 0.45) + 1);

    const s = await page.evaluate(() => {
      const ta = document.getElementById('queryInput');
      ta.scrollTop = ta.scrollHeight;
      ta.dispatchEvent(new Event('scroll'));
      const gutter = ta.closest('.query-input-wrapper').querySelector('.query-line-numbers');
      return { ta: ta.scrollTop, hl: document.getElementById('queryHighlight').scrollTop, gutter: gutter.scrollTop };
    });
    expect(s.ta).toBeGreaterThan(0);
    expect(s.hl).toBe(s.ta);
    expect(s.gutter).toBe(s.ta);
    expect(await worstDrift(page)).toBeLessThan(1);
  });

  test('dragging sizes the box, survives a reload, and a double-click fits it again', async ({ page }) => {
    await setQuery(page, 'user="bob"');
    const handle = page.locator('.query-resize-handle[data-target="queryInput"]');
    const box = await handle.boundingBox();
    await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
    await page.mouse.down();
    await page.mouse.move(box.x + box.width / 2, box.y + 600, { steps: 8 });
    await page.mouse.up();
    const dragged = await editor(page).evaluate((ta) => ta.offsetHeight);
    expect(dragged).toBeGreaterThan(560);
    expect(dragged).toBeLessThanOrEqual(Math.ceil(1100 * 0.8) + 1);

    await page.reload();
    await editor(page).waitFor({ timeout: 15000 });
    await expect.poll(() => editor(page).evaluate((ta) => ta.offsetHeight)).toBe(dragged);

    await page.locator('.query-resize-handle[data-target="queryInput"]').dblclick();
    await setQuery(page, 'user="bob"');
    await expect.poll(() => editor(page).evaluate((ta) => ta.offsetHeight)).toBeLessThan(60);
  });
});
