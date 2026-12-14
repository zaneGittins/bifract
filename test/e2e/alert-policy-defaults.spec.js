// Defaults for new alerts, set on the Policies tab.
//
// Late logs, throttle and severity used to start every alert at the same hardcoded
// values. A scope's defaults now prefill the editor and fill whatever an API caller
// leaves out, while an explicit value (zero included) still wins.
//
// Each test runs in fractals of its own, and deleting them takes the alerts with them.
const { test, expect } = require('@playwright/test');
const { login } = require('./fixtures');

async function newFractal(page, tag) {
  const res = await page.request.post('/api/v1/fractals', {
    data: { name: `e2e-defaults-${tag}-${Date.now()}-${Math.floor(Math.random() * 1e6)}`, description: 'alert defaults test' },
  });
  expect(res.ok(), 'could not create a fractal').toBeTruthy();
  const fractal = (await res.json()).data;
  return { fractal, scope: { 'X-Bifract-Scope': `fractal:${fractal.id}` } };
}

async function openPolicies(page, fractal) {
  await page.goto(`/#f/${fractal.id}/alerts`);
  await expect(page.locator('#alertsSubTabs')).toBeVisible({ timeout: 15000 });
  await page.locator('#alertsSubTabs .alerts-sub-tab[data-subtab="policies"]').click();
  const view = page.locator('#alertPoliciesView');
  await expect(view.locator('.loading:visible')).toHaveCount(0, { timeout: 15000 });
  return view;
}

async function setDefault(page, view, key, value) {
  const saved = page.waitForResponse((r) => r.url().endsWith('/api/v1/alert-defaults') && r.request().method() === 'PUT');
  const control = view.locator(`[data-default="${key}"]`);
  if (key === 'severity') {
    await control.selectOption(value);
  } else {
    await control.fill(value);
    await control.press('Tab');
  }
  expect((await saved).ok(), `saving ${key} failed`).toBeTruthy();
}

async function openNewAlert(page, fractal) {
  await page.goto(`/#f/${fractal.id}/alerts`);
  await expect(page.locator('#alertsSubTabs')).toBeVisible({ timeout: 15000 });
  await page.locator('#alertsSubTabs .alerts-sub-tab[data-subtab="rules"]').click();
  await expect(page.locator('#alertsView')).toBeVisible({ timeout: 15000 });
  await page.evaluate(() => Alerts.showAlertEditor());
  await expect(page.locator('#saveAlertBtn')).toBeVisible();
  await page.evaluate(() => Alerts._editorReady);
}

const findAlert = async (page, scope, name) => {
  const res = await page.request.get('/api/v1/alerts?limit=100', { headers: scope });
  return ((await res.json()).data || []).find((a) => a.name === name);
};

test.describe('Defaults for new alerts', () => {
  test('a default set on Policies prefills the editor and is saved', async ({ page }) => {
    await login(page);
    const { fractal, scope } = await newFractal(page, 'ui');
    try {
      const view = await openPolicies(page, fractal);
      await expect(view.getByText('Defaults for new alerts')).toBeVisible();
      await setDefault(page, view, 'max_event_lag_seconds', '600');
      await setDefault(page, view, 'severity', 'low');

      const stored = await page.request.get('/api/v1/alert-defaults', { headers: scope });
      const defaults = (await stored.json()).data;
      expect(defaults.max_event_lag_seconds).toBe(600);
      expect(defaults.severity).toBe('low');

      // The card reads them back, numbers included.
      const again = await openPolicies(page, fractal);
      await expect(again.locator('[data-default="max_event_lag_seconds"]')).toHaveValue('600');
      await expect(again.locator('[data-default="severity"]')).toHaveValue('low');

      await openNewAlert(page, fractal);
      await expect(page.locator('#editorMaxEventLag')).toHaveValue('600');
      await expect(page.locator('#editorAlertSeverity')).toHaveValue('low');
      await expect(page.locator('#editorMaxEventLagState')).toContainText('10m');

      await page.fill('#editorAlertName', 'prefilled');
      await page.fill('#editorQueryInput', 'process_name="cmd.exe"');
      await page.click('#saveAlertBtn');
      await expect(page.locator('.toast-success')).toContainText('created');

      const saved = await findAlert(page, scope, 'prefilled');
      expect(saved.max_event_lag_seconds).toBe(600);
      expect(saved.severity).toBe('low');
    } finally {
      await page.request.delete(`/api/v1/fractals/${fractal.id}`);
    }
  });

  test('the API fills omitted settings and keeps an explicit zero', async ({ page }) => {
    await login(page);
    const { fractal, scope } = await newFractal(page, 'api');
    try {
      const put = await page.request.put('/api/v1/alert-defaults', {
        headers: scope,
        data: { max_event_lag_seconds: 900, throttle_time_seconds: 3600, throttle_field: 'host' },
      });
      expect(put.ok(), 'could not set defaults').toBeTruthy();

      const omitted = await page.request.post('/api/v1/alerts', {
        headers: scope, data: { name: 'omitted', query_string: 'a=1', enabled: false },
      });
      expect(omitted.ok()).toBeTruthy();
      const explicit = await page.request.post('/api/v1/alerts', {
        headers: scope,
        data: { name: 'explicit', query_string: 'a=1', enabled: false, max_event_lag_seconds: 0, throttle_time_seconds: 0, throttle_field: '' },
      });
      expect(explicit.ok()).toBeTruthy();

      const a = await findAlert(page, scope, 'omitted');
      expect([a.max_event_lag_seconds, a.throttle_time_seconds, a.throttle_field, a.severity]).toEqual([900, 3600, 'host', 'medium']);
      const b = await findAlert(page, scope, 'explicit');
      expect([b.max_event_lag_seconds, b.throttle_time_seconds, b.throttle_field]).toEqual([0, 0, '']);

      const bad = await page.request.put('/api/v1/alert-defaults', { headers: scope, data: { max_event_lag_seconds: -1 } });
      expect(bad.status()).toBe(400);
    } finally {
      await page.request.delete(`/api/v1/fractals/${fractal.id}`);
    }
  });

  test('defaults stay in the fractal that set them', async ({ page }) => {
    await login(page);
    const one = await newFractal(page, 'one');
    const two = await newFractal(page, 'two');
    try {
      const put = await page.request.put('/api/v1/alert-defaults', { headers: one.scope, data: { max_event_lag_seconds: 300 } });
      expect(put.ok()).toBeTruthy();

      await openNewAlert(page, two.fractal);
      await expect(page.locator('#editorMaxEventLag')).toHaveValue('0');
      const other = await page.request.get('/api/v1/alert-defaults', { headers: two.scope });
      expect((await other.json()).data).toEqual({});
    } finally {
      await page.request.delete(`/api/v1/fractals/${one.fractal.id}`);
      await page.request.delete(`/api/v1/fractals/${two.fractal.id}`);
    }
  });
});
