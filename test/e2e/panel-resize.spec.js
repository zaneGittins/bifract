// Side panels share one splitter: drag, arrow keys, double-click to reset, and the
// width kept across reloads. Each panel here is one a person asked to widen.
const { test, expect } = require('@playwright/test');
const { login, openFractal, openNav, openSearchOnPopulatedFractal } = require('./fixtures');

test.use({ viewport: { width: 1600, height: 1000 } });

const width = (loc) => loc.evaluate((el) => Math.round(el.getBoundingClientRect().width));

// Drags a handle sideways by dx px and lets the last frame land.
async function dragBy(page, handle, dx) {
  const box = await handle.boundingBox();
  expect(box, 'the resize handle is not on screen').toBeTruthy();
  const x = box.x + box.width / 2, y = box.y + Math.min(box.height / 2, 200);
  await page.mouse.move(x, y);
  await page.mouse.down();
  await page.mouse.move(x + dx, y, { steps: 6 });
  await page.mouse.up();
}

async function expectSeparator(handle) {
  await expect(handle).toHaveAttribute('role', 'separator');
  await expect(handle).toHaveAttribute('aria-orientation', 'vertical');
  await expect(handle).toHaveAttribute('tabindex', '0');
}

// Start every test from default widths, once: a reload inside a test must keep them.
test.beforeEach(async ({ page }) => {
  await login(page);
  await page.addInitScript(() => {
    if (sessionStorage.getItem('prFresh')) return;
    sessionStorage.setItem('prFresh', '1');
    for (const k of ['bifract.fieldsRailWidth', 'bifract.normalizerPreviewWidth', 'bifract.normalizer.railCollapsed', 'bifract.alertPanelWidth', 'logDetailPanelWidth', 'bifract-alert-rail-width']) {
      localStorage.removeItem(k);
    }
  });
});

test.describe('panel resize', () => {
  test('the fields rail widens, keeps its width, steps by key and resets', async ({ page }) => {
    await openFractal(page, 'search');
    await page.evaluate(() => RailPanel.open('fields'));
    const rail = page.locator('#fieldsRail');
    const handle = rail.locator('.panel-resizer');
    await expectSeparator(handle);
    await expect.poll(() => width(rail)).toBe(300);
    // The handle sits beside the field list, never over its scrollbar.
    const overlap = await page.evaluate(() => {
      const h = document.querySelector('#fieldsRail .panel-resizer').getBoundingClientRect();
      const b = document.getElementById('fieldsRailBody').getBoundingClientRect();
      return b.right - h.left;
    });
    expect(overlap).toBeLessThanOrEqual(0);

    await dragBy(page, handle, 180);
    await expect.poll(() => width(rail)).toBe(480);

    await page.reload();
    await page.locator('#queryInput').waitFor({ timeout: 15000 });
    await page.evaluate(() => RailPanel.open('fields'));
    await expect.poll(() => width(rail)).toBe(480);

    await handle.focus();
    await page.keyboard.press('ArrowRight');
    await expect.poll(() => width(rail)).toBe(496);
    await expect(handle).toHaveAttribute('aria-valuenow', '496');
    await page.keyboard.press('Shift+ArrowLeft');
    await expect.poll(() => width(rail)).toBe(432);

    await handle.dblclick();
    await expect.poll(() => width(rail)).toBe(300);
    expect(await page.evaluate(() => localStorage.getItem('bifract.fieldsRailWidth'))).toBeNull();
  });

  test('the normalizer preview widens and keeps its width', async ({ page }) => {
    await page.goto('/');
    await openNav(page, 'normalizers');
    await page.locator('#normalizerCreateBtn').click();
    const rail = page.locator('#normalizerRail');
    await expect(rail).toBeVisible();
    const handle = rail.locator('.panel-resizer');
    await expectSeparator(handle);

    const before = await width(rail);
    await dragBy(page, handle, -150);
    await expect.poll(() => width(rail)).toBe(before + 150);

    await page.reload();
    await openNav(page, 'normalizers');
    await page.locator('#normalizerCreateBtn').click();
    await expect.poll(() => width(rail)).toBe(before + 150);

    await page.evaluate(() => Normalizers.toggleRail());
    await expect(handle).toBeHidden();
    await page.evaluate(() => Normalizers.toggleRail());
    await handle.dblclick();
    await expect.poll(() => width(rail)).toBe(before);
  });

  test('the alert details panel widens past its old cap', async ({ page }) => {
    await openFractal(page, 'alerts');
    const row = page.locator('#alertsList tbody tr').first();
    await row.waitFor({ timeout: 15000 }).catch(() => {});
    test.skip(await row.count() === 0, 'no alerts on this stack');
    await row.click();
    const panel = page.locator('#alertDetailsPanel');
    await expect(panel).toHaveClass(/open/);
    const handle = panel.locator('.panel-resizer');
    await expectSeparator(handle);
    await expect.poll(() => width(panel)).toBe(600);
    // The panel slides in from the right edge; grab the handle once it lands.
    await expect.poll(async () => Math.round((await panel.boundingBox()).x)).toBe(1000);

    await dragBy(page, handle, -500);
    await expect.poll(() => width(panel)).toBe(1100);

    await handle.dblclick();
    await expect.poll(() => width(panel)).toBe(600);
  });

  test('the alert editor rail uses the same splitter', async ({ page }) => {
    await openFractal(page, 'alerts');
    await page.evaluate(() => Alerts.showAlertEditor());
    const rail = page.locator('#alertConfigPanel');
    await expect(rail).toBeVisible();
    const handle = page.locator('#alertPanelResizeHandle');
    await expectSeparator(handle);
    const before = await width(rail);

    await dragBy(page, handle, -100);
    await expect.poll(() => width(rail)).toBe(before + 100);
    await handle.dblclick();
    await expect.poll(() => width(rail)).toBe(before);
  });

  test('the log detail panel uses the same splitter', async ({ page }) => {
    test.skip(!(await openSearchOnPopulatedFractal(page)), 'no fractal on this stack holds logs');
    await page.locator('#resultsTable .result-row').first().click();
    const panel = page.locator('#logDetailPanel');
    await expect(panel).toHaveClass(/open/);
    const handle = panel.locator('.panel-resizer');
    await expectSeparator(handle);
    const before = await width(panel);

    await dragBy(page, handle, -120);
    await expect.poll(() => width(panel)).toBe(before + 120);
    await handle.dblclick();
    await expect.poll(() => width(panel)).toBe(before);
  });
});
