// The sign-out warning, run from the real auth.js and sessionExpiry.js against a
// stubbed page and a fake clock, no stack. Only a fake clock can show a laptop
// waking up past a deadline, which is the case wall-clock scheduling exists for.
const { test, expect } = require('@playwright/test');
const path = require('path');

const STATIC = path.join(__dirname, '..', '..', 'web', 'static');
const ORIGIN = 'http://bifract.test';
const MIN = 60000;
const HOUR = 60 * MIN;
const T0 = Date.parse('2026-12-14T12:00:00Z');

test.use({ storageState: { cookies: [], origins: [] } });

const PAGE = '<textarea id="queryInput"></textarea>';

// state is the server: its clock, the session's end, and how /auth/user answers.
async function load(page, { expiresAt, startedAt = T0 - 22 * HOUR, location = '/' } = {}) {
  const state = { now: T0, expiresAt, startedAt, username: 'analyst', status: 200, mfaPending: false };
  await page.clock.install({ time: T0 });
  await page.context().route(`${ORIGIN}/**`, route => {
    const url = new URL(route.request().url());
    if (url.pathname === '/api/v1/auth/user') {
      const headers = { date: new Date(state.now).toUTCString() };
      if (state.status !== 200) return route.fulfill({ status: state.status, headers, json: { success: false } });
      const user = { username: state.username, display_timezone: 'UTC' };
      if (state.expiresAt) {
        user.session_expires_at = new Date(state.expiresAt).toISOString();
        user.session_started_at = new Date(state.startedAt).toISOString();
      }
      if (state.mfaPending) user.mfa_required = true;
      return route.fulfill({ headers, json: { success: true, user } });
    }
    if (url.pathname.startsWith('/api/')) return route.fulfill({ status: 401, json: { success: false } });
    return route.fulfill({ contentType: 'text/html', body: PAGE });
  });
  await page.goto(ORIGIN + location);
  for (const f of ['utils.js', 'toast.js', 'timezone.js', 'auth.js', 'sessionExpiry.js']) {
    await page.addScriptTag({ path: path.join(STATIC, f) });
  }
  await page.evaluate(() => {
    Auth.showLoggedInUI = () => {};
    return Auth.checkCurrentUser();
  });
  return state;
}

// advance moves both clocks, firing each due timer at most once, like a sleep.
async function advance(page, state, ms) {
  state.now += ms;
  await page.clock.fastForward(ms);
}

const warnings = (page) => page.locator('.toast-container .toast-warning:not(.hide)');

test('warns an hour out and again at five minutes, never stacked', async ({ page }) => {
  const state = await load(page, { expiresAt: T0 + 2 * HOUR });
  await advance(page, state, HOUR - MIN);
  await expect(warnings(page)).toHaveCount(0);

  await advance(page, state, 2 * MIN);
  await expect(warnings(page)).toHaveCount(1);
  await expect(warnings(page)).toContainText('Your session ends at 14:00 UTC');
  await expect(warnings(page).locator('.toast-action')).toHaveText('Sign in again');
  const first = await warnings(page).getAttribute('data-toast-id');

  await advance(page, state, 10 * MIN);
  await expect(warnings(page)).toHaveAttribute('data-toast-id', first);

  await advance(page, state, 45 * MIN);
  await expect(warnings(page)).toHaveCount(1);
  await expect(warnings(page)).not.toHaveAttribute('data-toast-id', first);
});

test('a dismissed warning stays dismissed until the next stage', async ({ page }) => {
  const state = await load(page, { expiresAt: T0 + 30 * MIN });
  await expect(warnings(page)).toHaveCount(1);
  await warnings(page).locator('.toast-close').click();
  await advance(page, state, 10 * MIN);
  await expect(warnings(page)).toHaveCount(0);
  await advance(page, state, 16 * MIN);
  await expect(warnings(page)).toHaveCount(1);
});

test('a session of two hours or less skips the hour warning but keeps the last one', async ({ page }) => {
  const state = await load(page, { startedAt: T0, expiresAt: T0 + HOUR });
  await expect(warnings(page)).toHaveCount(0);
  await advance(page, state, 30 * MIN);
  await expect(warnings(page)).toHaveCount(0);
  await advance(page, state, 26 * MIN);
  await expect(warnings(page)).toHaveCount(1);
  await expect(warnings(page)).toContainText('Your session ends at 13:00 UTC');
});

test('a tab whose timers never fired warns as soon as it is looked at', async ({ page }) => {
  const state = await load(page, { expiresAt: T0 + 2 * HOUR });
  // The wall clock moves but no timer runs: a throttled or suspended tab.
  state.now = T0 + 90 * MIN;
  await page.clock.setSystemTime(state.now);
  await page.evaluate(() => document.dispatchEvent(new Event('visibilitychange')));
  await expect(warnings(page)).toHaveCount(1);
});

test('the expiry is read on the server clock', async ({ page }) => {
  // The browser runs two hours fast; the session still has 90 minutes.
  const state = await load(page, { expiresAt: T0 + 90 * MIN });
  state.now = T0 - 2 * HOUR;
  state.expiresAt = state.now + 90 * MIN;
  await page.evaluate(() => SessionExpiry.recheck());
  await advance(page, state, MIN);
  await expect(warnings(page)).toHaveCount(0);
});

test('sign in again opens a new tab that returns here, and this tab picks up the new session', async ({ page }) => {
  const here = '/?q=YWJj&tr=1h&f=f-1#f/f-1/search';
  const state = await load(page, { expiresAt: T0 + 30 * MIN, location: here });

  const [popup] = await Promise.all([
    page.context().waitForEvent('page'),
    warnings(page).locator('.toast-action').click(),
  ]);
  await popup.waitForURL(/login\.html/);
  const opened = new URL(popup.url());
  expect(opened.searchParams.get('reauth')).toBe('1');
  // The place travels in the fragment, so its query never reaches a request line.
  expect(new URLSearchParams(opened.hash.slice(1)).get('next')).toBe(here);
  expect(opened.search).not.toContain('YWJj');
  await expect(page).toHaveURL(ORIGIN + here);

  // A sign in that is still at its second factor changes nothing yet.
  state.mfaPending = true;
  await page.evaluate(() => window.dispatchEvent(new Event('focus')));
  await advance(page, state, MIN);
  expect(await page.evaluate(() => SessionExpiry.expiresAt)).toBe(T0 + 30 * MIN);

  state.mfaPending = false;
  state.expiresAt = state.now + 24 * HOUR;
  await page.evaluate(() => window.dispatchEvent(new Event('focus')));
  await expect.poll(() => page.evaluate(() => SessionExpiry.expiresAt)).toBe(state.expiresAt);
  await expect(warnings(page)).toHaveCount(0);
  await expect(page.locator('.toast-container .toast-success')).toContainText('Signed in again');
});

test('while a warning is up the tab re-checks without being touched', async ({ page }) => {
  const state = await load(page, { expiresAt: T0 + 30 * MIN });
  await expect(warnings(page)).toHaveCount(1);
  state.expiresAt = state.now + 24 * HOUR;
  await advance(page, state, 31000);
  await advance(page, state, 31000);
  await expect.poll(() => page.evaluate(() => SessionExpiry.expiresAt)).toBe(state.expiresAt);
  await expect(warnings(page)).toHaveCount(0);
});

test('a session that ended sends the tab to login with its place and unrun query', async ({ page }) => {
  const here = '/?q=YWJj&tr=1h&f=f-1#f/f-1/search';
  await load(page, { expiresAt: T0 + 2 * HOUR, location: here });
  await page.evaluate(() => {
    window.FractalContext = { currentFractal: { id: 'f-1' } };
    document.getElementById('queryInput').value = 'user=bob | count()';
  });
  await Promise.all([
    page.waitForURL(`${ORIGIN}/login.html`),
    page.evaluate(() => fetch('/api/v1/fractals').then(() => null)).catch(() => {}),
  ]);
  const stash = await page.evaluate(() => ({
    link: sessionStorage.getItem('bifract-pending-link'),
    draft: JSON.parse(sessionStorage.getItem('bifract-query-draft')),
    persisted: Object.keys(localStorage).filter(k => localStorage.getItem(k).includes('user=bob')),
  }));
  expect(stash.link).toBe(here);
  expect(stash.draft).toEqual({ user: 'analyst', scope: 'f-1', text: 'user=bob | count()' });
  expect(stash.persisted).toEqual([]);
});

test('a draft comes back once, in its own scope, and only to its own account', async ({ page }) => {
  await load(page, { expiresAt: T0 + 2 * HOUR });
  const out = await page.evaluate(() => {
    const key = 'bifract-query-draft';
    sessionStorage.setItem(key, JSON.stringify({ user: 'analyst', scope: 'f-1', text: 'mine' }));
    const got = [SessionExpiry.takeDraft('f-2'), SessionExpiry.takeDraft('f-1'), SessionExpiry.takeDraft('f-1')];
    sessionStorage.setItem(key, JSON.stringify({ user: 'someone-else', scope: 'f-1', text: 'theirs' }));
    got.push(SessionExpiry.takeDraft('f-1'), sessionStorage.getItem(key));
    return got;
  });
  expect(out).toEqual([null, 'mine', null, null, null]);
});

test('no session end, no warning (API key callers)', async ({ page }) => {
  const state = await load(page, { expiresAt: 0 });
  await advance(page, state, 48 * HOUR);
  await expect(warnings(page)).toHaveCount(0);
});
