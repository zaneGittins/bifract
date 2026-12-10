// Fractal and prism settings show the id the API and scope header take, with a
// button that copies it and confirms with a check.
const { test, expect } = require('@playwright/test');
const { login, openFractal } = require('./fixtures');

test.use({ permissions: ['clipboard-read', 'clipboard-write'] });

async function expectCopies(page, valueSel, buttonSel, id) {
  await expect(page.locator(valueSel)).toHaveText(id);
  const btn = page.locator(buttonSel);
  await expect(btn.locator('.ic-check')).toBeHidden();
  await btn.click();
  await expect(btn).toHaveClass(/copied/);
  await expect(btn.locator('.ic-check')).toBeVisible();
  await expect(btn.locator('.ic-copy')).toBeHidden();
  expect(await page.evaluate(() => navigator.clipboard.readText())).toBe(id);
  await expect(btn).not.toHaveClass(/copied/, { timeout: 4000 });
  await expect(btn.locator('.ic-copy')).toBeVisible();
}

test.describe('Scope id in settings', () => {
  test('fractal settings copy the fractal id', async ({ page }) => {
    await login(page);
    await openFractal(page, 'manage');
    await expect(page.locator('#manageSubTabs')).toBeVisible();
    const id = await page.evaluate(() => FractalContext.currentFractal.id);
    await expectCopies(page, '#manageFractalId', '#manageFractalIdCopy', id);
  });

  test('prism settings copy the prism id', async ({ page }) => {
    await login(page);
    const res = await page.request.post('/api/v1/prisms', { data: { name: `e2e-id-copy-${Date.now()}` } });
    expect(res.ok(), 'could not create a prism').toBeTruthy();
    const prism = (await res.json()).data;
    try {
      await page.goto(`/#p/${prism.id}/manage`);
      await expect(page.locator('#prismManageSubTabs')).toBeVisible({ timeout: 15000 });
      await expectCopies(page, '#managePrismId', '#managePrismIdCopy', prism.id);
    } finally {
      await page.request.delete(`/api/v1/prisms/${prism.id}`);
    }
  });
});
