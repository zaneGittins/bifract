// The sign-out warning and the trip through login, against the real stack. Every
// case signs in a context of its own: ending a session here must never end the
// shared one the rest of the suite runs on.
const { test, expect } = require('@playwright/test');
const { USER, PASS, populatedFractal, SEARCH_WINDOW } = require('./fixtures');

async function freshSession(browser) {
  const context = await browser.newContext({ storageState: { cookies: [], origins: [] } });
  const page = await context.newPage();
  const res = await page.request.post('/api/v1/auth/login', { data: { username: USER, password: PASS } });
  expect(res.ok(), 'login request failed').toBeTruthy();
  return { context, page, login: await res.json() };
}

async function openSearch(page, fractal) {
  await page.goto(`/go/search?q=${encodeURIComponent('* | limit(5)')}` +
    `&fractal=${encodeURIComponent(fractal.name)}&from=${SEARCH_WINDOW}`);
  await page.locator('#resultsTable .result-row').first().waitFor({ timeout: 30000 });
}

async function signInOnForm(page) {
  await page.fill('#loginUsername', USER);
  await page.fill('#loginPassword', PASS);
  await page.click('#loginBtn');
}

const sessionEnd = (page) => page.evaluate(() => window.SessionExpiry && SessionExpiry.expiresAt);

test.describe('session expiry', () => {
  test('the current user and the login response carry the session end', async ({ browser }) => {
    const { context, page, login } = await freshSession(browser);
    const res = await page.request.get('/api/v1/auth/user');
    const ends = Date.parse((await res.json()).user.session_expires_at);
    expect(ends).toBeGreaterThan(Date.now() + 30 * 60000);
    expect(Date.parse(login.user.session_expires_at)).toBe(ends);
    await context.close();
  });

  test('the warning offers a new-tab sign in that leaves this tab untouched', async ({ browser }) => {
    const { context, page } = await freshSession(browser);
    const fractal = await populatedFractal(page);
    test.skip(!fractal, 'no fractal on this stack holds logs');

    // Pretend the session ends in 30 minutes; the server's answer is otherwise real.
    let shortened = true;
    await page.route('**/api/v1/auth/user', async route => {
      const res = await route.fetch();
      const body = await res.json();
      if (shortened && body.user) {
        body.user.session_started_at = new Date(Date.now() - 23.5 * 3600000).toISOString();
        body.user.session_expires_at = new Date(Date.now() + 30 * 60000).toISOString();
      }
      await route.fulfill({ response: res, json: body });
    });
    await openSearch(page, fractal);
    const draft = '* | limit(2) // typed, not run';
    await page.locator('#queryInput').fill(draft);
    const here = page.url();

    const warning = page.locator('.toast-container .toast-warning', { hasText: 'Your session ends at' });
    await expect(warning).toHaveCount(1);
    await expect(warning.locator('.toast-action')).toHaveText('Sign in again');

    const [login] = await Promise.all([
      context.waitForEvent('page'),
      warning.locator('.toast-action').click(),
    ]);
    await login.waitForLoadState();
    // Signed in or not, the reauth page asks for credentials and names why.
    await expect(login.locator('#reauthNote')).toBeVisible();
    await expect(login.locator('#loginForm')).toBeVisible();
    expect(new URL(login.url()).hash).toBe('');
    const before = await sessionEnd(page);

    shortened = false;
    await signInOnForm(login);
    // A tab opened by script closes itself; otherwise it lands where this one is.
    await Promise.race([
      login.waitForEvent('close'),
      login.waitForURL(u => !u.pathname.endsWith('/login.html'), { timeout: 20000 }),
    ]);

    await page.bringToFront();
    await page.evaluate(() => window.dispatchEvent(new Event('focus')));
    await expect.poll(() => sessionEnd(page), { timeout: 15000 }).toBeGreaterThan(before);
    await expect(warning).toHaveCount(0);
    expect(page.url()).toBe(here);
    await expect(page.locator('#queryInput')).toHaveValue(draft);
    expect(await page.evaluate(() => fetch('/api/v1/fractals').then(r => r.status))).toBe(200);
    await context.close();
  });

  test('a session that ends mid-edit returns to the same place with the unrun query', async ({ browser }) => {
    const { context, page } = await freshSession(browser);
    const fractal = await populatedFractal(page);
    test.skip(!fractal, 'no fractal on this stack holds logs');
    await openSearch(page, fractal);
    const before = new URL(page.url());
    const draft = '* | limit(3) // typed, not run';
    await page.locator('#queryInput').fill(draft);

    // End the session underneath the page, then let any API call find out.
    await page.request.post('/api/v1/auth/logout');
    await Promise.all([
      page.waitForURL(/\/login\.html/),
      page.evaluate(() => fetch('/api/v1/fractals').then(() => null)).catch(() => {}),
    ]);
    expect(page.url(), 'the place must not ride on the login URL').not.toContain('next=');

    await signInOnForm(page);
    await expect(page.locator('#queryInput')).toHaveValue(draft, { timeout: 20000 });
    const after = new URL(page.url());
    expect(after.hash).toBe(before.hash);
    expect(after.searchParams.get('q')).toBe(before.searchParams.get('q'));
    expect(await page.evaluate(() => sessionStorage.getItem('bifract-query-draft'))).toBeNull();
    await context.close();
  });

  test('signing out from the menu and back in returns to the same place', async ({ browser }) => {
    const { context, page } = await freshSession(browser);
    const fractal = await populatedFractal(page);
    test.skip(!fractal, 'no fractal on this stack holds logs');
    await openSearch(page, fractal);
    const before = new URL(page.url());

    await page.locator('#userClickable').click();
    await page.locator('.user-menu-item.logout-item').click();
    await page.waitForURL(/\/login\.html/);
    await signInOnForm(page);
    await expect.poll(() => new URL(page.url()).hash, { timeout: 20000 }).toBe(before.hash);
    await context.close();
  });
});
