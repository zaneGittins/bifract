// Carries a tab's place and unrun query through a trip to the login page.
const SessionExpiry = {
    PENDING_LINK_KEY: 'bifract-pending-link',
    DRAFT_KEY: 'bifract-query-draft',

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
