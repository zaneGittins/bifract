// Every copy goes through Utils.copy: the control that asked shows a green check
// for a moment, and a menu item, which has closed by then, gets a toast instead.
const { test, expect } = require('@playwright/test');
const { login, openFractal } = require('./fixtures');

test.use({ permissions: ['clipboard-read', 'clipboard-write'] });

const clipboard = (page) => page.evaluate(() => navigator.clipboard.readText());

// A button built like the app's, in the live page so the app's own styles apply.
async function addButton(page, html) {
  await page.evaluate((html) => {
    document.getElementById('copyProbe')?.remove();
    const b = document.createElement('button');
    b.id = 'copyProbe';
    b.className = 'btn-secondary btn-sm';
    b.innerHTML = html;
    b.addEventListener('click', () => Utils.copy('probe text', b));
    document.body.prepend(b);
  }, html);
  return page.locator('#copyProbe');
}

test.describe('Copy feedback', () => {
  test.beforeEach(async ({ page }) => {
    await login(page);
    await openFractal(page);
  });

  test('an icon button shows a green check, then its icon again', async ({ page }) => {
    const btn = await addButton(page, '<svg class="orig" width="14" height="14" viewBox="0 0 16 16"><rect x="2" y="2" width="12" height="12"/></svg>');
    await btn.hover();
    await btn.click();
    expect(await clipboard(page)).toBe('probe text');
    await expect(btn.locator('.copied-check')).toBeVisible();
    await expect(btn.locator('.orig')).toHaveCount(0);
    const { color, success } = await btn.evaluate((b) => ({
      color: getComputedStyle(b).color,
      success: (() => { const s = document.createElement('span'); s.style.color = 'var(--success)'; document.body.append(s); const c = getComputedStyle(s).color; s.remove(); return c; })(),
    }));
    expect(color, 'not green while hovered').toBe(success);
    await expect(btn.locator('.orig')).toHaveCount(1, { timeout: 4000 });
    await expect(btn).not.toHaveClass(/copied/);
  });

  test('a worded button says Copied without changing width', async ({ page }) => {
    const btn = await addButton(page, 'Copy as curl');
    const before = await btn.boundingBox();
    await btn.click();
    await expect(btn).toHaveText('Copied');
    const during = await btn.boundingBox();
    expect(during.width).toBeGreaterThanOrEqual(before.width - 0.5);
    await btn.click();
    await expect(btn).toHaveText('Copied');
    await expect(btn).toHaveText('Copy as curl', { timeout: 4000 });
  });

  test('a copy from a menu says so in a toast', async ({ page }) => {
    await page.evaluate(() => Utils.copy('menu value', 'Value copied'));
    await expect(page.locator('.toast-success').last()).toContainText('Value copied');
    expect(await clipboard(page)).toBe('menu value');
  });

  // Served over plain HTTP the clipboard API does not exist.
  test('copies without the clipboard API', async ({ page }) => {
    const btn = await addButton(page, 'Copy');
    await page.evaluate(() => {
      window.__clip = navigator.clipboard;
      Object.defineProperty(Navigator.prototype, 'clipboard', { get: () => undefined, configurable: true });
    });
    await btn.click();
    await expect(btn).toHaveText('Copied');
    const text = await page.evaluate(() => window.__clip.readText());
    expect(text).toBe('probe text');
  });

  test('the alert detail query copy confirms on its button', async ({ page }) => {
    await page.evaluate(() => {
      const panel = document.createElement('div');
      panel.innerHTML = '<button class="alert-query-copy"><svg width="13" height="13" viewBox="0 0 24 24"><rect x="9" y="9" width="13" height="13"/></svg></button>';
      document.body.prepend(panel);
      AlertDetail.bindCopy(panel, { query_string: 'event_id=4625' });
    });
    const btn = page.locator('.alert-query-copy').first();
    await btn.click();
    await expect(btn.locator('.copied-check')).toBeVisible();
    expect(await clipboard(page)).toBe('event_id=4625');
  });
});
