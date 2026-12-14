// In-app links carry a real href, so the browser can open them in a new tab; a
// plain left click is routed in place instead.

const Links = {
    // Sub-tab bars. route is the tab's URL segment, data-subtab unless given;
    // go switches to it in place.
    BARS: [
        { parent: 'alerts', level: 'fractal', selector: '#alertsSubTabs .alerts-sub-tab', go: s => AlertFeeds.switchSubTab(s) },
        { parent: 'notebooks', level: 'fractal', selector: '#investigationSubTabs .alerts-sub-tab',
            route: a => a.dataset.investigationSubtab === 'evidence' ? 'evidence' : '',
            go: s => App.showFractalViewTab('notebooks', s) },
        { parent: 'manage', level: 'fractal', prism: false, selector: '#manageSubTabs .alerts-sub-tab', go: s => FractalManageTab.switchSubTab(s) },
        { parent: 'manage', level: 'fractal', prism: true, selector: '#prismManageSubTabs .alerts-sub-tab', go: s => FractalManageTab.switchPrismSubTab(s) },
        { parent: 'performance', level: 'main', selector: '#perfSubTabs .alerts-sub-tab', go: s => Performance.switchSubTab(s) },
        { parent: 'settings', level: 'main', selector: '#settingsSubTabs .alerts-sub-tab', go: s => SettingsView.switchSubTab(s) },
    ],

    init() {
        document.addEventListener('click', (e) => this._onSubTabClick(e));
    },

    // True for a plain left click, after taking it from the browser. Modified and
    // middle clicks are left alone so the browser opens the href in a new tab.
    claim(e) {
        if (e.button !== 0 || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return false;
        e.preventDefault();
        return true;
    },

    href(level, tab, subPath = '') {
        return '#' + App.hashFor(level, tab, subPath);
    },

    route(bar, a) {
        return bar.route ? bar.route(a) : a.dataset.subtab;
    },

    // Called with the sidebar's refresh, which runs on every scope change.
    refresh() {
        for (const bar of this.BARS) {
            document.querySelectorAll(bar.selector).forEach(a => {
                a.href = this.href(bar.level, bar.parent, this.route(bar, a));
            });
        }
    },

    _onSubTabClick(e) {
        const a = e.target.closest('a.alerts-sub-tab');
        const bar = a && this.BARS.find(b => a.matches(b.selector));
        if (bar && this.claim(e)) bar.go(this.route(bar, a));
    },
};

window.Links = Links;
