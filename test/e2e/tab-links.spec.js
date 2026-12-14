// Sub-tabs are real links, like the sidebar: the browser can open any of them in
// a new tab at the right page, while a plain click stays in place.
//
// They used to be buttons, so "Open link in new tab" and ctrl-click did nothing
// useful.
const { test, expect } = require('@playwright/test');
const { login, listFractals } = require('./fixtures');

const subTab = (page, bar, key) => page.locator(`#${bar} .alerts-sub-tab[data-subtab="${key}"]`);
const modifier = process.platform === 'darwin' ? 'Meta' : 'Control';

async function openAlerts(page) {
  await login(page);
  const [fractal] = await listFractals(page);
  await page.goto(`/#f/${fractal.id}/alerts`);
  await expect(page.locator('#alertsSubTabs')).toBeVisible({ timeout: 15000 });
  return fractal;
}

test.describe('sub-tab links', () => {
  test('every sub-tab is a link to its own page in the current fractal', async ({ page }) => {
    const fractal = await openAlerts(page);
    const f = `#f/${fractal.id}`;

    await expect(page.locator('button.alerts-sub-tab')).toHaveCount(0);
    for (const [bar, key, href] of [
      ['alertsSubTabs', 'rules', `${f}/alerts/rules`],
      ['alertsSubTabs', 'feeds', `${f}/alerts/feeds`],
      ['alertsSubTabs', 'changes', `${f}/alerts/changes`],
      ['manageSubTabs', 'access', `${f}/manage/access`],
      ['perfSubTabs', 'storage', '#performance/storage'],
      ['settingsSubTabs', 'apikeys', '#settings/apikeys'],
    ]) {
      await expect(subTab(page, bar, key)).toHaveAttribute('href', href);
    }
    await expect(page.locator('[data-investigation-subtab="notebooks"]')).toHaveAttribute('href', `${f}/notebooks`);
    await expect(page.locator('[data-investigation-subtab="evidence"]')).toHaveAttribute('href', `${f}/notebooks/evidence`);
  });

  test('a plain click switches in place and moves the URL', async ({ page }) => {
    const fractal = await openAlerts(page);
    await page.evaluate(() => { window.__sameDocument = true; });

    await subTab(page, 'alertsSubTabs', 'feeds').click();
    await expect(page).toHaveURL(new RegExp(`#f/${fractal.id}/alerts/feeds$`));
    await expect(subTab(page, 'alertsSubTabs', 'feeds')).toHaveClass(/active/);
    await expect(page.locator('#feedAlertsView')).toBeVisible();

    await subTab(page, 'alertsSubTabs', 'rules').click();
    await expect(page).toHaveURL(new RegExp(`#f/${fractal.id}/alerts/rules$`));
    await expect(subTab(page, 'alertsSubTabs', 'rules')).toHaveClass(/active/);
    await expect(page.locator('#alertsView')).toBeVisible();

    expect(await page.evaluate(() => window.__sameDocument)).toBe(true);
  });

  test('switching one bar leaves the other bars alone', async ({ page }) => {
    await openAlerts(page);
    await subTab(page, 'alertsSubTabs', 'feeds').click();
    await expect(subTab(page, 'alertsSubTabs', 'feeds')).toHaveClass(/active/);
    for (const bar of ['settingsSubTabs', 'perfSubTabs', 'manageSubTabs', 'prismManageSubTabs']) {
      await expect(page.locator(`#${bar} .alerts-sub-tab.active`), bar).toHaveCount(1);
    }
  });

  test('a modified click opens the sub-tab in a new tab', async ({ page, context }) => {
    const fractal = await openAlerts(page);
    const before = page.url();
    const [popup] = await Promise.all([
      context.waitForEvent('page'),
      subTab(page, 'alertsSubTabs', 'coverage').click({ modifiers: [modifier] }),
    ]);
    await expect(popup).toHaveURL(new RegExp(`#f/${fractal.id}/alerts/coverage$`));
    await expect(subTab(popup, 'alertsSubTabs', 'coverage')).toHaveClass(/active/, { timeout: 15000 });
    await expect(popup.locator('#attackCoverageView')).toBeVisible();

    // The original tab did not switch.
    expect(page.url()).toBe(before);
    await expect(subTab(page, 'alertsSubTabs', 'coverage')).not.toHaveClass(/active/);
  });

  test('a Rules link opens Rules even when another sub-tab was last shown', async ({ page }) => {
    const fractal = await openAlerts(page);
    await subTab(page, 'alertsSubTabs', 'policies').click();
    await expect(subTab(page, 'alertsSubTabs', 'policies')).toHaveClass(/active/);

    await page.evaluate(id => { location.hash = `#f/${id}/alerts/rules`; }, fractal.id);
    await expect(subTab(page, 'alertsSubTabs', 'rules')).toHaveClass(/active/);
    await expect(page.locator('#alertsView')).toBeVisible();

    // A bare Alerts link still reopens the sub-tab last shown.
    await subTab(page, 'alertsSubTabs', 'feeds').click();
    await page.evaluate(id => { location.hash = `#f/${id}/search`; }, fractal.id);
    await page.evaluate(id => { location.hash = `#f/${id}/alerts`; }, fractal.id);
    await expect(subTab(page, 'alertsSubTabs', 'feeds')).toHaveClass(/active/);
  });

  test('links follow the scope into a prism', async ({ page }) => {
    const fractal = await openAlerts(page);
    await expect(subTab(page, 'alertsSubTabs', 'feeds')).toHaveAttribute('href', `#f/${fractal.id}/alerts/feeds`);

    const res = await page.request.post('/api/v1/prisms', { data: { name: `e2e-tab-links-${Date.now()}` } });
    expect(res.ok(), 'could not create a prism').toBeTruthy();
    const prism = (await res.json()).data;
    try {
      await page.goto(`/#p/${prism.id}/manage`);
      await expect(page.locator('#prismManageSubTabs')).toBeVisible({ timeout: 15000 });
      await expect(subTab(page, 'prismManageSubTabs', 'members')).toHaveAttribute('href', `#p/${prism.id}/manage/members`);
      await expect(subTab(page, 'alertsSubTabs', 'feeds')).toHaveAttribute('href', `#p/${prism.id}/alerts/feeds`);
    } finally {
      await page.request.delete(`/api/v1/prisms/${prism.id}`);
    }
  });
});
