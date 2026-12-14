// Writing a match() in the real query editor: dict= offers the fractal's lookups,
// column= that lookup's key columns and include=[ its columns, each accepted with Tab.
const { test, expect } = require('@playwright/test');
const { login, openFractal, scopeHeader } = require('./fixtures');

const NAME = `ac_e2e_${Date.now()}`;
const editor = (page) => page.locator('#queryInput');
const menu = (page) => page.locator('#bqlAutocomplete');
const labels = (page) => menu(page).locator('.ac-item .ac-label');

test('match() completes the lookup name and its columns', async ({ page }) => {
  await login(page);
  await openFractal(page, 'search');
  await editor(page).waitFor({ timeout: 15000 });

  const headers = await scopeHeader(page);
  const res = await page.request.post('/api/v1/dictionaries', {
    headers,
    data: { name: NAME, description: 'autocomplete e2e', kind: 'value', key_column: 'ip', columns: [{ name: 'ip' }, { name: 'country' }, { name: 'asn' }] },
  });
  expect(res.ok(), await res.text()).toBeTruthy();
  const id = (await res.json()).data.id;

  try {
    await editor(page).click();
    await editor(page).fill('');
    await editor(page).pressSequentially(`* | match(dict=${NAME.slice(0, 7)}`);
    await expect(menu(page)).toBeVisible();
    await expect(labels(page).filter({ hasText: NAME })).toHaveCount(1);
    await expect(menu(page).locator('.ac-item', { hasText: NAME }).locator('.ac-detail')).toHaveText('value · 0 rows');
    await menu(page).locator('.ac-item', { hasText: NAME }).hover();
    await editor(page).press('Tab');
    await expect(editor(page)).toHaveValue(`* | match(dict="${NAME}"`);

    await editor(page).pressSequentially(', field=src_ip, column=');
    await expect(menu(page)).toBeVisible();
    await expect(labels(page)).toHaveText(['ip']);
    await editor(page).press('Tab');
    await expect(editor(page)).toHaveValue(`* | match(dict="${NAME}", field=src_ip, column=ip`);

    await editor(page).pressSequentially(', include=[');
    await expect(menu(page)).toBeVisible();
    await expect(labels(page)).toHaveText(['ip', 'country', 'asn']);
    await editor(page).pressSequentially('co');
    await expect(labels(page)).toHaveText(['country']);
    await editor(page).press('Tab');
    await expect(editor(page)).toHaveValue(`* | match(dict="${NAME}", field=src_ip, column=ip, include=[country`);
  } finally {
    await page.request.delete(`/api/v1/dictionaries/${id}`, { headers });
  }
});
