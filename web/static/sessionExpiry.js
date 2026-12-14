// Warns before the session reaches its fixed end and lets the user sign in again
// in another tab, so nothing open in this one is lost. Every tick reads the wall
// clock, so sleep and background-tab timer throttling cannot make a warning late.
const SessionExpiry = {
    WARN_AT: [60 * 60000, 5 * 60000],
    // A session this short would raise the hour warning at sign in.
    SHORT_SESSION_MS: 2 * 60 * 60000,
    RECHECK_MS: 30000,
    MAX_SLEEP_MS: 60000,
    PENDING_LINK_KEY: 'bifract-pending-link',
    DRAFT_KEY: 'bifract-query-draft',

    expiresAt: 0,
    stages: [],
    skew: 0,
    _shown: 0,
    _waiting: false,
    _toastId: null,
    _timer: null,
    _lastCheck: 0,
    _checking: false,
    _started: false,

    _start() {
        if (this._started) return;
        this._started = true;
        document.addEventListener('visibilitychange', () => { if (!document.hidden) this._onReturn(); });
        window.addEventListener('focus', () => this._onReturn());
        try {
            const channel = new BroadcastChannel('bifract-session');
            channel.onmessage = (e) => { if (e.data === 'signed-in') this.recheck(); };
        } catch (e) { /* unsupported; focus covers it */ }
    },

    // update adopts the session from an /auth/user answer. dateHeader is that
    // response's Date, so the expiry is measured on the server's clock.
    update(user, dateHeader) {
        this._start();
        this._lastCheck = Date.now();
        const server = Date.parse(dateHeader || '');
        if (Number.isFinite(server)) this.skew = server - Date.now();
        const ms = Date.parse(user?.session_expires_at || '');
        if (!Number.isFinite(ms)) {
            this._reset(0);
            return;
        }
        if (ms !== this.expiresAt) {
            const renewed = this.expiresAt && ms > this.expiresAt && (this._shown || this._waiting);
            this._reset(ms);
            const started = Date.parse(user.session_started_at || '');
            const short = Number.isFinite(started) && ms - started <= this.SHORT_SESSION_MS;
            this.stages = short ? this.WARN_AT.filter(t => t < this.WARN_AT[0]) : this.WARN_AT;
            if (renewed && window.Toast) Toast.success('Signed in again', `Your session now ends ${this._label(ms, true)}.`);
        }
        this._tick();
    },

    _reset(ms) {
        clearTimeout(this._timer);
        this.expiresAt = ms;
        this._shown = 0;
        this._waiting = false;
        this._hideToast();
    },

    _remaining() {
        return this.expiresAt - (Date.now() + this.skew);
    },

    _tick() {
        clearTimeout(this._timer);
        if (!this.expiresAt) return;
        const left = this._remaining();
        if (left <= 0) {
            this.recheck();
            this._timer = setTimeout(() => this._tick(), this.RECHECK_MS);
            return;
        }
        const passed = this.stages.filter(t => left <= t);
        const stage = passed.length ? Math.min(...passed) : 0;
        if (stage && stage !== this._shown) {
            this._shown = stage;
            this._warn();
        }
        const active = this._shown || this._waiting;
        if (active && !document.hidden && Date.now() - this._lastCheck >= this.RECHECK_MS) this.recheck();

        const nextStage = Math.max(0, ...this.stages.filter(t => t < left));
        let wait = Math.min(left - nextStage, this.MAX_SLEEP_MS);
        if (active) wait = Math.min(wait, this.RECHECK_MS);
        this._timer = setTimeout(() => this._tick(), wait + 50);
    },

    _onReturn() {
        if (!this.expiresAt) return;
        if (this._shown || this._waiting) this.recheck();
        else this._tick();
    },

    // _label renders a session end in the display zone, with the date when asked.
    _label(ms, withDate) {
        if (!window.TZ) return new Date(ms).toLocaleString();
        const minute = TZ.format(ms, 'minute');
        return `${withDate ? minute : minute.slice(11)} ${TZ.abbrev(ms)}`;
    },

    _warn() {
        this._hideToast();
        if (!window.Toast) return;
        this._toastId = Toast.show('warning', `Your session ends at ${this._label(this.expiresAt)}`,
            'Sign in again in a new tab to keep working. This tab keeps its place.', {
                duration: 0,
                showProgress: false,
                action: { label: 'Sign in again', onClick: () => this.signInAgain() },
            });
    },

    _hideToast() {
        if (this._toastId !== null && window.Toast) Toast.hide(this._toastId);
        this._toastId = null;
    },

    // signInAgain opens the login page in a new tab. The cookie is shared, so
    // once that tab signs in this one is on the new session too.
    signInAgain() {
        this._waiting = true;
        const next = window.location.pathname + window.location.search + window.location.hash;
        window.open('/login.html?reauth=1#next=' + encodeURIComponent(next), '_blank', 'noopener');
        this._tick();
    },

    async recheck() {
        if (this._checking) return;
        this._checking = true;
        this._lastCheck = Date.now();
        try {
            const res = await fetch('/api/v1/auth/user', { credentials: 'include' });
            if (res.status === 401) {
                if (window.Auth) Auth.redirectToLogin();
                return;
            }
            if (!res.ok) return;
            const data = await res.json();
            const user = data && data.success ? data.user : null;
            // A sign in still finishing in another tab: keep waiting.
            if (!user || user.mfa_required || user.mfa_enrollment_required || user.force_password_change) return;
            // Someone else signed in on this browser; nothing here is theirs.
            if (window.Auth?.currentUser && user.username !== Auth.currentUser.username) {
                window.location.reload();
                return;
            }
            this.update(user, res.headers.get('Date'));
        } catch (e) {
            // Offline or mid-restart: the next tick tries again.
        } finally {
            this._checking = false;
        }
    },

    // stashReturn remembers where this tab is, and any query typed but not run,
    // for after the next sign in. sessionStorage only: it is per tab, dies with
    // it, and never reaches the server.
    stashReturn() {
        try {
            sessionStorage.setItem(this.PENDING_LINK_KEY, window.location.pathname + window.location.search + window.location.hash);
            const text = document.getElementById('queryInput')?.value || '';
            const scope = window.FractalContext?.currentFractal?.id;
            const user = window.Auth?.currentUser?.username;
            // A page that never got a user or scope has no editor state of its
            // own, and must not drop the draft an earlier trip left.
            if (!scope || !user) return;
            if (text.trim()) sessionStorage.setItem(this.DRAFT_KEY, JSON.stringify({ user, scope, text }));
            else sessionStorage.removeItem(this.DRAFT_KEY);
        } catch (e) { /* storage unavailable */ }
    },

    // takeDraft returns the stashed query for this scope once, or null. A draft
    // left by another account is dropped unread.
    takeDraft(scopeId) {
        const user = window.Auth?.currentUser?.username;
        if (!user || !scopeId) return null;
        try {
            const draft = JSON.parse(sessionStorage.getItem(this.DRAFT_KEY) || 'null');
            if (!draft) return null;
            if (draft.user !== user || typeof draft.text !== 'string') {
                sessionStorage.removeItem(this.DRAFT_KEY);
                return null;
            }
            if (draft.scope !== scopeId) return null;
            sessionStorage.removeItem(this.DRAFT_KEY);
            return draft.text;
        } catch (e) {
            return null;
        }
    },
};

window.SessionExpiry = SessionExpiry;
