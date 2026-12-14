// Log detail side panel.
//
// The same controller drives more than one physical panel (the search view and
// the alert editor each have their own). Each panel is registered as a "host":
// a panel root element plus its associated results-table container. All DOM
// access goes through the active host's elements rather than fixed IDs, so the
// two surfaces never collide even though both live in the DOM at once.

// Icons are parsed once and cloned per use. The fields grid builds a copy button
// per field, and re-parsing the same SVG markup for each one was a real part of
// the panel's render cost.
const _icon = (markup) => {
    const t = document.createElement('template');
    t.innerHTML = markup;
    return t.content.firstElementChild;
};
const ICON_COPY = _icon('<svg width="12" height="12" viewBox="0 0 16 16" fill="none"><rect x="5" y="2" width="8" height="10" rx="1" stroke="currentColor" stroke-width="1.3"/><path d="M3 5v8a1 1 0 001 1h6" stroke="currentColor" stroke-width="1.3" stroke-linecap="round"/></svg>');
const ICON_CONTEXT_LINK = _icon('<svg width="10" height="10" viewBox="0 0 16 16" fill="none"><path d="M7 13L3.5 9.5M3.5 9.5L7 6M3.5 9.5H10.5C11.6 9.5 12.5 8.6 12.5 7.5V3" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"/></svg>');

const LogDetail = {
    // Hidden column the server projects ingest_timestamp under (see the Go
    // ingestTimeColumn). Carried as row data, never a result column.
    INGEST_FIELD: '_ingest_timestamp',

    results: null,
    currentIndex: -1,
    isAggregated: false,
    hosts: {},
    activeHost: null,

    // Sticky field filter. The term carries across next/prev navigation and clicks
    // on other rows of the SAME result set; it resets when the panel closes or a new
    // query builds a fresh result set (see setContext/close). filterMode selects what
    // the term matches (field names, values, or both) and persists across sessions.
    filterTerm: '',
    filterMode: { fields: true, values: false },

    // The tab last chosen, so stepping through logs keeps you on it.
    activeTab: 'fields',

    // The ingest chip is built here rather than in markup: five panel headers share
    // this controller, and a sixth would otherwise silently lack it.
    _ensureIngestEl(panelEl) {
        const ts = panelEl.querySelector('.panel-timestamp');
        if (!ts) return null;
        let el = panelEl.querySelector('.panel-ingest');
        if (!el) {
            el = document.createElement('span');
            el.className = 'panel-ingest';
            ts.insertAdjacentElement('afterend', el);
        }
        return el;
    },

    // Ingest lag as a compact duration. Rounds to two units, which is as much as
    // the header has room for and as much precision as the number is worth.
    _formatLag(ms) {
        const sign = ms < 0 ? '-' : '+';
        const n = Math.abs(ms);
        if (n < 1000) return `${sign}${n}ms`;
        // Each tier rounds into the next unit before choosing a tier, so a value
        // just under a boundary reads "1h" rather than "59m 60s".
        const secs = Math.round(n / 1000);
        if (secs < 60) {
            const s = n / 1000;
            return `${sign}${s < 10 ? s.toFixed(1).replace(/\.0$/, '') : secs}s`;
        }
        const pair = (big, unit, rem, remUnit) => `${sign}${big}${unit}` + (rem ? ` ${rem}${remUnit}` : '');
        if (secs < 3600) return pair(Math.floor(secs / 60), 'm', secs % 60, 's');
        const mins = Math.round(secs / 60);
        if (mins < 1440) return pair(Math.floor(mins / 60), 'h', mins % 60, 'm');
        const hrs = Math.round(mins / 60);
        return pair(Math.floor(hrs / 24), 'd', hrs % 24, 'h');
    },

    // Resolve a host's element references from its panel root (class-based, so
    // each surface can reuse the same markup without duplicate IDs).
    _resolveHost(panelEl, opts) {
        return {
            name: opts.name,
            panel: panelEl,
            content: panelEl.querySelector('.panel-body'),
            resizeHandle: panelEl.querySelector('.panel-resizer'),
            levelBadge: panelEl.querySelector('.log-level-badge'),
            timestamp: panelEl.querySelector('.panel-timestamp'),
            ingest: this._ensureIngestEl(panelEl),
            source: panelEl.querySelector('.panel-source'),
            prevBtn: panelEl.querySelector('.panel-prev-btn'),
            nextBtn: panelEl.querySelector('.panel-next-btn'),
            searchBtn: panelEl.querySelector('.panel-search-btn'),
            pinBtn: panelEl.querySelector('.panel-pin-btn'),
            chatBtn: panelEl.querySelector('.send-to-chat-btn'),
            closeBtn: panelEl.querySelector('.close-panel-btn'),
            tableRootSel: opts.tableRoot || null,
            storageKey: opts.storageKey || 'logDetailPanelWidth',
        };
    },

    registerHost(name, panelSelector, opts = {}) {
        const panelEl = document.querySelector(panelSelector);
        if (!panelEl) return null;
        const host = this._resolveHost(panelEl, { ...opts, name });
        this.hosts[name] = host;
        this._wireHost(host);
        if (!this.activeHost) this.activeHost = host;
        return host;
    },

    _wireHost(host) {
        if (host.closeBtn) host.closeBtn.addEventListener('click', () => this.close());
        if (host.chatBtn) host.chatBtn.addEventListener('click', (e) => {
            e.stopPropagation();
            if (this.currentLogData && window.Chat) {
                this.close();
                Chat.analyzeLog(this.currentLogData);
            }
        });
        if (host.prevBtn) host.prevBtn.addEventListener('click', () => this.navigateTo(this.currentIndex - 1));
        if (host.nextBtn) host.nextBtn.addEventListener('click', () => this.navigateTo(this.currentIndex + 1));
        if (host.searchBtn) host.searchBtn.addEventListener('click', () => {
            if (window.Comments) window.Comments.searchForCurrentLog();
        });
        if (host.pinBtn) host.pinBtn.addEventListener('click', (e) => {
            e.stopPropagation();
            const logID = this.currentLogData && this.currentLogData.log_id;
            if (window.StarGutter) StarGutter.toggle(logID, this.currentLogData);
        });
        this.initResizeHandle(host);
    },

    _host(hostRef) {
        if (!hostRef) return this.activeHost || this.hosts.search;
        return (typeof hostRef === 'string') ? this.hosts[hostRef] : hostRef;
    },

    // The results-table container backing the active host. Re-resolved each call
    // because the container's contents are replaced on every re-render.
    _tableRoot() {
        const h = this.activeHost;
        if (h && h.tableRootSel) {
            const el = document.querySelector(h.tableRootSel);
            if (el) return el;
        }
        return document;
    },

    init() {
        this.filterMode = this._loadFilterMode();
        this.registerHost('search', '#logDetailPanel', { tableRoot: '#resultsTable', storageKey: 'logDetailPanelWidth' });
        this.registerHost('alert', '#alertLogDetailPanel', { tableRoot: '#queryResults', storageKey: 'alertLogDetailPanelWidth' });

        // Close on Escape key only when focus is outside the active panel
        document.addEventListener('keydown', (e) => {
            const panel = this.activeHost && this.activeHost.panel;
            if (e.key === 'Escape' && panel && panel.classList.contains('open') && !panel.contains(e.target)) {
                this.close();
            }
        });
    },

    setContext(results, index, isAggregated, hostRef) {
        // Clear the sticky filter only when switching to a different result set.
        // Clicking another row in the same table passes the same `results` array,
        // so the filter carries over; a new query builds a new array and resets it.
        if (results !== this.results) {
            this.filterTerm = '';
        }
        this.results = results;
        this.currentIndex = index;
        this.isAggregated = isAggregated;
        const host = this._host(hostRef);
        if (host) this.activeHost = host;
    },

    navigateTo(index) {
        if (!this.results || index < 0 || index >= this.results.length) return;
        this.currentIndex = index;
        const logData = this.results[index];
        let detailData = logData;
        if (logData._all_fields && typeof logData._all_fields === 'object') {
            detailData = {
                ...logData._all_fields,
                timestamp: logData.timestamp,
                log_id: logData.log_id,
                fractal_id: logData.fractal_id,
                _shard_num: logData._shard_num,
                [LogDetail.INGEST_FIELD]: logData[LogDetail.INGEST_FIELD]
            };
        }
        this._updateSelectedRow(index);
        this.show(detailData, this.isAggregated);
    },

    _updateSelectedRow(index) {
        const root = this._tableRoot();
        root.querySelectorAll('.result-row.selected').forEach(r => r.classList.remove('selected'));
        const row = root.querySelector(`.result-row[data-index="${index}"]`);
        if (row) row.classList.add('selected');
    },

    initResizeHandle(host) {
        const panel = host && host.panel;
        if (!panel) return;
        PanelResize.bind(host.resizeHandle, {
            edge: 'left', min: 320, max: () => window.innerWidth * 0.7, storageKey: host.storageKey,
            label: 'Resize log detail',
            get: () => panel.offsetWidth,
            set: (w) => panel.style.setProperty('--detail-panel-width', w + 'px'),
            clear: () => panel.style.removeProperty('--detail-panel-width'),
        });
    },

    _updateNavButtons() {
        const host = this.activeHost;
        if (!host) return;
        const prevBtn = host.prevBtn;
        const nextBtn = host.nextBtn;
        if (prevBtn) prevBtn.disabled = !this.results || this.currentIndex <= 0;
        if (nextBtn) nextBtn.disabled = !this.results || this.currentIndex >= (this.results.length - 1);
    },

    _updateHeaderContext(logData) {
        const host = this.activeHost;
        if (!host) return;
        const levelBadge = host.levelBadge;
        const tsSpan = host.timestamp;
        const srcSpan = host.source;
        const searchLogBtn = host.searchBtn;

        if (levelBadge) {
            const level = (logData.level || logData.severity || logData.log_level || '').toLowerCase();
            levelBadge.textContent = level;
            levelBadge.className = `log-level-badge${level ? ' level-' + level : ''}`;
        }

        if (tsSpan) {
            tsSpan.textContent = logData.timestamp ? TZ.format(logData.timestamp, 'full') : '';
            tsSpan.title = logData.timestamp ? TZ.title(logData.timestamp) : '';
        }

        // Ingest time sits beside the event time as the lag between them, which is
        // what the pair is read for: how late this log arrived. The absolute value
        // is on the tooltip. Absent for aggregated rows and for any query shape that
        // does not project it, in which case the chip stays hidden.
        const ingestEl = host.ingest;
        if (ingestEl) {
            const ingestTs = logData[LogDetail.INGEST_FIELD];
            const lag = (ingestTs && logData.timestamp)
                ? TZ.toEpoch(ingestTs) - TZ.toEpoch(logData.timestamp)
                : NaN;
            if (Number.isFinite(lag)) {
                ingestEl.textContent = `ingested ${this._formatLag(lag)}`;
                ingestEl.title = `Ingested ${TZ.title(ingestTs)}`;
                ingestEl.hidden = false;
            } else {
                ingestEl.textContent = '';
                ingestEl.title = '';
                ingestEl.hidden = true;
            }
        }

        if (srcSpan) {
            const src = logData.host || logData.source || logData.sourcetype || logData.computer || '';
            srcSpan.textContent = src;
        }

        // "Search for this log" moves you to the search tab and runs log_id="...".
        // That is worth a button from the alert, recall, and model panels, which
        // sit far from search. From the search panel it closes itself, throws away
        // the result set you are reading, and hands back the single row already on
        // screen, so it is offered everywhere except there.
        if (searchLogBtn) {
            const useful = logData.log_id && !this.isAggregated && host.name !== 'search';
            searchLogBtn.style.display = useful ? '' : 'none';
        }

        if (host.pinBtn) {
            const pinnable = !!logData.log_id && !this.isAggregated && window.Auth && Auth.isAuthenticated();
            host.pinBtn.style.display = pinnable ? '' : 'none';
        }
        this.syncPinState();
    },

    // The panel's star. Unlike the row gutter's it is always visible: the row
    // star is a hover accelerator, and something has to be reachable without
    // hovering. Called again whenever the rail reloads, so starring from a row
    // updates the panel without reopening it.
    syncPinState() {
        const host = this.activeHost;
        if (!host || !host.pinBtn) return;
        const logID = this.currentLogData && this.currentLogData.log_id;
        const starred = !!logID && !!window.NotebookRail && NotebookRail.hasPinned(logID);
        const label = starred ? 'Remove from the active notebook' : 'Add to the active notebook';
        host.pinBtn.classList.toggle('starred', starred);
        host.pinBtn.setAttribute('aria-pressed', String(starred));
        host.pinBtn.title = label;
        host.pinBtn.setAttribute('aria-label', label);
        if (window.StarGutter) host.pinBtn.innerHTML = StarGutter._star(starred);
    },

    async show(logData, isAggregated = false, hostRef) {
        const host = this._host(hostRef);
        if (!host || !host.panel || !host.content) return;
        this.activeHost = host;
        const panel = host.panel;
        const content = host.content;

        this.currentLogData = logData;
        this.isAggregated = isAggregated;
        content.innerHTML = '';

        // Update header context
        this._updateHeaderContext(logData);
        this._updateNavButtons();

        // Build tabs
        const tabBar = document.createElement('div');
        tabBar.className = 'log-detail-tabs';

        const fieldsTab = document.createElement('button');
        fieldsTab.className = 'log-detail-tab active';
        fieldsTab.textContent = 'Fields';
        fieldsTab.dataset.tab = 'fields';

        const jsonTab = document.createElement('button');
        jsonTab.className = 'log-detail-tab';
        jsonTab.textContent = 'JSON';
        jsonTab.dataset.tab = 'json';

        // Chain tab: the events that formed this row's matched sequence. Only
        // chain() rows carry them, so the tab appears solely for those.
        const chainEvents = Array.isArray(logData._chain_events) ? logData._chain_events : null;
        let chainTab = null;
        if (chainEvents && chainEvents.length) {
            chainTab = document.createElement('button');
            chainTab.className = 'log-detail-tab active';
            chainTab.textContent = 'Chain';
            chainTab.dataset.tab = 'chain';
            fieldsTab.classList.remove('active');
            tabBar.appendChild(chainTab);
        }

        tabBar.appendChild(fieldsTab);
        tabBar.appendChild(jsonTab);

        // Comments tab (only for authenticated, non-aggregated)
        let commentsTab = null;
        if (!isAggregated && window.Auth && window.Auth.isAuthenticated() && logData.log_id) {
            commentsTab = document.createElement('button');
            commentsTab.className = 'log-detail-tab';
            commentsTab.textContent = 'Comments';
            commentsTab.dataset.tab = 'comments';
            tabBar.appendChild(commentsTab);
        }

        content.appendChild(tabBar);

        // Chain tab content
        if (chainTab) {
            const chainPane = document.createElement('div');
            chainPane.className = 'log-detail-tab-content active';
            chainPane.dataset.tab = 'chain';
            this._renderChainPane(chainPane, chainEvents, logData);
            content.appendChild(chainPane);
        }

        // Fields tab content
        const fieldsPane = document.createElement('div');
        fieldsPane.className = 'log-detail-tab-content' + (chainTab ? '' : ' active');
        fieldsPane.dataset.tab = 'fields';

        const searchContainer = document.createElement('div');
        searchContainer.className = 'log-detail-search';
        const searchInput = document.createElement('input');
        searchInput.type = 'text';
        searchInput.placeholder = 'Filter fields...';
        searchInput.className = 'log-detail-search-input';
        searchInput.value = this.filterTerm || '';
        searchInput.addEventListener('input', (e) => {
            this.filterTerm = e.target.value;
            this.filterFields(e.target.value);
        });
        searchContainer.appendChild(searchInput);

        // F/V mode toggles: match field names, values, or both. At least one stays on.
        const toggles = document.createElement('div');
        toggles.className = 'log-detail-filter-toggles';
        toggles.appendChild(this._makeModeToggle('fields', 'F', 'Match field names'));
        toggles.appendChild(this._makeModeToggle('values', 'V', 'Match field values'));
        searchContainer.appendChild(toggles);

        fieldsPane.appendChild(searchContainer);

        const fieldsContainer = document.createElement('div');
        fieldsContainer.className = 'log-fields-container';
        fieldsPane.appendChild(fieldsContainer);
        content.appendChild(fieldsPane);

        // JSON tab content, rendered on first activation.
        const jsonPane = document.createElement('div');
        jsonPane.className = 'log-detail-tab-content';
        jsonPane.dataset.tab = 'json';
        content.appendChild(jsonPane);

        // Comments tab content
        if (commentsTab) {
            const commentsPane = document.createElement('div');
            commentsPane.className = 'log-detail-tab-content';
            commentsPane.dataset.tab = 'comments';
            content.appendChild(commentsPane);
        }

        // Settles once a lazy fields fetch is done; the JSON tab waits on it.
        let fieldsReady = null;

        // Tab switching
        tabBar.addEventListener('click', (e) => {
            const tab = e.target.closest('.log-detail-tab');
            if (!tab) return;
            const target = tab.dataset.tab;
            if (target !== 'chain') this.activeTab = target;
            tabBar.querySelectorAll('.log-detail-tab').forEach(t => t.classList.remove('active'));
            tab.classList.add('active');
            content.querySelectorAll('.log-detail-tab-content').forEach(p => p.classList.remove('active'));
            const pane = content.querySelector(`.log-detail-tab-content[data-tab="${target}"]`);
            if (pane) pane.classList.add('active');

            // Lazy-render comments pane on first activation
            if (target === 'comments' && pane && !pane.dataset.loaded) {
                pane.dataset.loaded = '1';
                if (window.Comments) window.Comments.renderInTab(pane, logData);
            }
            if (target === 'json' && pane && !pane.dataset.loaded) {
                pane.dataset.loaded = '1';
                this.renderJsonPane(logData, pane, {
                    fieldsReady,
                    testActions: host.name === 'alert' && !isAggregated && !!window.AlertTests,
                });
            }
        });

        // If fields weren't included in the query result, fetch them lazily.
        const hasFields = logData.fields && typeof logData.fields === 'object' && Object.keys(logData.fields).length > 0;
        const hasAllFields = logData._all_fields && typeof logData._all_fields === 'object' && Object.keys(logData._all_fields).length > 0;
        if (!hasFields && !hasAllFields && logData.log_id) {
            fieldsReady = this._lazyLoadFields(logData, fieldsContainer);
        } else {
            this.renderFields(logData, fieldsContainer, this.filterTerm || '');
        }

        // A chain row opens on its chain; any other keeps the tab last chosen.
        if (!chainTab && this.activeTab !== 'fields') {
            tabBar.querySelector(`.log-detail-tab[data-tab="${this.activeTab}"]`)?.click();
        }

        panel.classList.add('open');

        // On width-constrained viewports the detail panel and the left rail
        // compete for the center table, so they are mutually exclusive there:
        // opening a log's detail collapses the rail. Wide screens keep both.
        if (panel.id === 'logDetailPanel' && window.RailPanel && RailPanel.isOpen && window.innerWidth < RailPanel.narrowViewport) {
            RailPanel.close();
        }
    },

    _renderFieldsSkeleton(container) {
        const widths = [
            [45, 70], [30, 85], [55, 55], [35, 90], [50, 65], [40, 75], [60, 50]
        ];
        container.innerHTML = widths.map(([nw, vw]) =>
            `<div class="log-field-skeleton">` +
            `<div class="skeleton-bar skeleton-name" style="width:${nw}%"></div>` +
            `<div class="skeleton-bar skeleton-value" style="width:${vw}%"></div>` +
            `</div>`
        ).join('');
    },

    async _lazyLoadFields(logData, fieldsContainer) {
        this._renderFieldsSkeleton(fieldsContainer);
        try {
            const params = new URLSearchParams({
                log_id: logData.log_id,
                fractal_id: logData.fractal_id,
                timestamp: logData.timestamp,
                shard_num: logData._shard_num,
            });
            const resp = await fetch(`/api/v1/logs/fields?${params}`);
            if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
            const data = await resp.json();
            if (data.success && data.fields) {
                logData.fields = data.fields;
                // Shapes that reach the panel through this fetch (aggregated rows, a
                // pgr() subquery source) never carried the projected column, so the
                // header is filled in from here.
                if (data.ingest_timestamp) {
                    logData[LogDetail.INGEST_FIELD] = data.ingest_timestamp;
                    this._updateHeaderContext(logData);
                }
                this.currentLogData = logData;
                this.renderFields(logData, fieldsContainer, this.filterTerm || '');
            } else {
                fieldsContainer.innerHTML = '<div class="fields-loading">No fields available.</div>';
            }
        } catch (e) {
            fieldsContainer.innerHTML = '<div class="fields-loading">Failed to load fields.</div>';
        }
    },

    // Renders the matched sequence as a compact, ordered step list. Each step is a
    // navigator into the full log rather than a second copy of it: clicking one
    // loads that event into this panel, so the Fields/JSON tabs stay canonical.
    _renderChainPane(pane, events, parentRow) {
        // Preview shows only the fields the query filtered on, capped to stay compact.
        // Clicking a step opens its full log, so nothing is lost.
        const MAX_PREVIEW_FIELDS = 5;
        const chainFields = Array.isArray(parentRow && parentRow._chain_fields) ? parentRow._chain_fields : [];

        const header = document.createElement('div');
        header.className = 'chain-pane-header';
        const total = parentRow && parentRow.chain_count;
        header.textContent = events.length + ' step sequence'
            + (total && Number(total) > 1 ? ` · ${total} occurrences, first shown` : '');
        pane.appendChild(header);

        const list = document.createElement('ol');
        list.className = 'chain-step-list';

        events.forEach(ev => {
            let parsed = {};
            try { parsed = JSON.parse(ev.norm_log || '{}'); } catch (e) { parsed = {}; }

            const item = document.createElement('li');
            item.className = 'chain-step-item';

            const badge = document.createElement('span');
            badge.className = 'chain-step-badge';
            badge.textContent = ev.step;

            const body = document.createElement('div');
            body.className = 'chain-step-body';

            const head = document.createElement('div');
            head.className = 'chain-step-head';
            const ts = document.createElement('span');
            ts.className = 'chain-step-ts';
            ts.textContent = ev.timestamp ? TZ.format(ev.timestamp, 'full') : '';
            ts.title = ev.timestamp ? TZ.title(ev.timestamp) : '';
            head.appendChild(ts);
            body.appendChild(head);

            const shown = chainFields.filter(k =>
                parsed[k] !== undefined && parsed[k] !== null && parsed[k] !== '');

            const kv = document.createElement('div');
            kv.className = 'chain-step-fields';
            shown.slice(0, MAX_PREVIEW_FIELDS).forEach(k => {
                const span = document.createElement('span');
                span.className = 'chain-step-kv';
                const label = document.createElement('em');
                label.textContent = k;
                span.appendChild(label);
                span.appendChild(document.createTextNode(String(parsed[k])));
                kv.appendChild(span);
            });
            if (shown.length > MAX_PREVIEW_FIELDS) {
                const more = document.createElement('span');
                more.className = 'chain-step-more';
                more.textContent = `+${shown.length - MAX_PREVIEW_FIELDS} more`;
                kv.appendChild(more);
            }
            body.appendChild(kv);

            item.appendChild(badge);
            item.appendChild(body);

            // Load this step's full log into the panel. norm_log is already here,
            // so Fields renders without a round trip.
            item.addEventListener('click', () => {
                this.show({
                    log_id: ev.log_id,
                    timestamp: ev.timestamp,
                    norm_log: ev.norm_log,
                    fields: parsed,
                });
            });

            list.appendChild(item);
        });

        pane.appendChild(list);
    },

    // Whether a row already holds its whole event. A projection only does once the
    // detail lookup has filled in its fields.
    _holdsEvent(row) {
        const filled = v => v && typeof v === 'object' && Object.keys(v).length > 0;
        return filled(row.fields) || filled(row._all_fields)
            || (typeof row.norm_log === 'string' && row.norm_log.trim() !== '');
    },

    // The JSON tab: the normalized event as rules see it, which is also exactly what
    // Copy event copies and what alert tests take. The pre-normalization original is
    // tucked beneath it, fetched only when asked for.
    async renderJsonPane(logData, pane, { fieldsReady = null, testActions = false } = {}) {
        pane.innerHTML = '';
        if (fieldsReady && !this._holdsEvent(logData)) {
            pane.innerHTML = '<div class="fields-loading">Loading...</div>';
            await fieldsReady;
            if (!pane.isConnected) return;
            pane.innerHTML = '';
            if (!this._holdsEvent(logData)) {
                pane.innerHTML = '<div class="fields-loading">Failed to load the event.</div>';
                return;
            }
        }

        const event = Utils.normalizedEvent(logData);
        const json = event ? JSON.stringify(event, null, 2) : '';

        const toolbar = document.createElement('div');
        toolbar.className = 'log-json-toolbar';
        if (testActions && event) toolbar.appendChild(this._testActions(event));

        const copyBtn = document.createElement('button');
        copyBtn.type = 'button';
        copyBtn.className = 'log-json-copy';
        copyBtn.title = 'Copy the normalized event, ready to paste into an alert test';
        copyBtn.appendChild(ICON_COPY.cloneNode(true));
        copyBtn.appendChild(document.createTextNode('Copy event'));
        copyBtn.disabled = !event;
        copyBtn.addEventListener('click', (e) => {
            e.stopPropagation();
            Utils.copy(json, copyBtn);
        });
        toolbar.appendChild(copyBtn);
        pane.appendChild(toolbar);

        const body = document.createElement('div');
        body.className = 'log-json-body';
        if (event) {
            body.appendChild(this._jsonPre(json));
        } else {
            body.innerHTML = '<div class="fields-loading">No fields.</div>';
        }
        pane.appendChild(body);

        if (logData.log_id && logData.fractal_id && logData.timestamp) {
            pane.appendChild(this._originalSection(logData));
        }
    },

    _jsonPre(text) {
        const pre = document.createElement('pre');
        if (window.QueryExecutor && QueryExecutor.highlightJSON) {
            pre.innerHTML = QueryExecutor.highlightJSON(text);
        } else {
            pre.textContent = text;
        }
        return pre;
    },

    // Should match / should not match, for the alert editor's panel. Pressing the
    // active one takes the event back out of the tests.
    _testActions(event) {
        const group = document.createElement('div');
        group.className = 'log-json-tests';
        group.setAttribute('role', 'group');
        group.setAttribute('aria-label', 'Alert test');
        group._event = event;
        for (const [expect, label] of [[AlertTests.EXPECT_MATCH, 'Should match'], [AlertTests.EXPECT_NO_MATCH, 'Should not match']]) {
            const btn = document.createElement('button');
            btn.type = 'button';
            btn.className = 'log-json-test-btn';
            btn.dataset.expect = expect;
            btn.textContent = label;
            btn.addEventListener('click', (e) => {
                e.stopPropagation();
                AlertTests.toggleEvent(event, expect);
            });
            group.appendChild(btn);
        }
        this._paintTestActions(group);
        return group;
    },

    _paintTestActions(group) {
        const entry = window.AlertTests ? AlertTests.testFor(group._event) : null;
        group.querySelectorAll('.log-json-test-btn').forEach(btn => {
            const on = !!entry && entry.expectation === btn.dataset.expect;
            btn.classList.toggle('active', on);
            btn.setAttribute('aria-pressed', String(on));
            btn.title = on
                ? `In test "${entry.name}". Click to remove it.`
                : `Add as a test this alert ${btn.dataset.expect === AlertTests.EXPECT_MATCH ? 'should' : 'should not'} match`;
        });
    },

    // Called when the alert test corpus changes, so a gutter click shows here too.
    syncTestActions() {
        document.querySelectorAll('.log-json-tests').forEach(g => this._paintTestActions(g));
    },

    _originalSection(logData) {
        const wrap = document.createElement('div');
        wrap.className = 'log-original';

        const toggle = document.createElement('button');
        toggle.type = 'button';
        toggle.className = 'log-original-toggle';
        toggle.textContent = 'View original as ingested';
        toggle.setAttribute('aria-expanded', 'false');

        const body = document.createElement('div');
        body.className = 'log-original-body';
        body.hidden = true;

        toggle.addEventListener('click', () => {
            const open = body.hidden;
            body.hidden = !open;
            toggle.textContent = open ? 'Hide original' : 'View original as ingested';
            toggle.setAttribute('aria-expanded', String(open));
            if (open && !body.dataset.loaded) this._loadOriginal(logData, body);
        });

        wrap.appendChild(toggle);
        wrap.appendChild(body);
        return wrap;
    },

    async _loadOriginal(logData, body) {
        body.dataset.loaded = '1';
        body.innerHTML = '<div class="fields-loading">Loading...</div>';
        let raw = null;
        try {
            const params = new URLSearchParams({
                log_id: logData.log_id,
                fractal_id: logData.fractal_id,
                timestamp: logData.timestamp,
            });
            const resp = await fetch(`/api/v1/logs/raw?${params}`);
            const data = resp.ok ? await resp.json() : null;
            if (data && data.success) raw = data.raw_log || '';
        } catch (e) {
            raw = null;
        }

        body.innerHTML = '';
        const note = document.createElement('div');
        note.className = 'log-original-note';
        if (raw === null) {
            delete body.dataset.loaded;
            note.textContent = 'Failed to load the original log.';
            body.appendChild(note);
            return;
        }
        if (!raw) {
            note.textContent = 'The original is kept for 7 days and is no longer available. The normalized event above is kept.';
            body.appendChild(note);
            return;
        }
        note.textContent = 'Pre-normalization payload, kept for 7 days. For debugging ingest and normalizers; alert tests take the normalized event above.';
        body.appendChild(note);

        let text = raw;
        try { text = JSON.stringify(JSON.parse(raw), null, 2); } catch (e) { /* not JSON: show as is */ }
        const block = document.createElement('div');
        block.className = 'log-original-content';
        const pre = text === raw ? document.createElement('pre') : this._jsonPre(text);
        if (text === raw) pre.textContent = raw;
        block.appendChild(pre);

        const copyBtn = document.createElement('button');
        copyBtn.type = 'button';
        copyBtn.className = 'raw-log-copy-btn';
        copyBtn.title = 'Copy original';
        copyBtn.appendChild(ICON_COPY.cloneNode(true));
        copyBtn.addEventListener('click', (e) => {
            e.stopPropagation();
            Utils.copy(raw, copyBtn);
        });
        block.appendChild(copyBtn);
        body.appendChild(block);
    },

    renderFields(logData, container, filterTerm = '') {
        const flattenedData = {};

        if (logData.timestamp) {
            flattenedData.timestamp = logData.timestamp;
        }

        if (logData.fields && typeof logData.fields === 'object') {
            Object.assign(flattenedData, logData.fields);
        }

        if (logData._all_fields && typeof logData._all_fields === 'object') {
            Object.assign(flattenedData, logData._all_fields);
        }

        for (const key of Object.keys(logData)) {
            // _chain_ts / _chain_events back the Chain tab; they are internal keys,
            // not log fields. norm_log is the JSON tab.
            if (key.startsWith('_chain_')) continue;
            if (key === LogDetail.INGEST_FIELD) continue;
            if (key !== 'fields' && key !== '_all_fields' && key !== 'timestamp' && key !== 'raw_log' && key !== 'norm_log') {
                flattenedData[key] = logData[key];
            }
        }

        // Held on the container rather than on the controller: the delegated click
        // handler and the filter both read it, and two panels can be open at once.
        container._logFields = flattenedData;

        // Wired here rather than at the call site because the commented-logs and
        // notebook views render fields into their own containers too. Guarded so a
        // re-render does not stack handlers.
        if (!container._fieldActionsWired) {
            container._fieldActionsWired = true;
            container.addEventListener('click', (e) => this._onFieldAction(e, container));
        }

        const sortedFields = Object.keys(flattenedData).sort((a, b) => {
            if (a === 'timestamp') return -1;
            if (b === 'timestamp') return 1;
            return a.localeCompare(b);
        });

        // Only the main search table can take added columns.
        const QE = window.QueryExecutor;
        const searchPanel = this.hosts.search && this.hosts.search.panel;
        const columnable = !!(QE && QE.canAddColumns() && searchPanel && searchPanel.contains(container));
        const tableRow = this.results ? this.results[this.currentIndex] : null;

        // Built off-document and attached in one go: appending each row straight to
        // the live container cost a layout per field.
        const frag = document.createDocumentFragment();

        sortedFields.forEach(key => {
            const value = flattenedData[key];
            // Skip empty fields: JSON schema type-hint sub-columns materialize as "" even
            // when the log did not contain them, so they are noise in the detail grid.
            if ((value === '' || value === null || value === undefined) && key !== 'timestamp') {
                return;
            }

            const fieldDiv = document.createElement('div');
            fieldDiv.className = 'log-field';
            fieldDiv.dataset.fieldName = key;

            const nameDiv = document.createElement('div');
            nameDiv.className = 'log-field-name';
            nameDiv.textContent = key;

            const valueDiv = document.createElement('div');
            valueDiv.className = 'log-field-value';

            if (typeof value === 'object' && value !== null) {
                valueDiv.classList.add('json');
                const pre = document.createElement('pre');
                pre.textContent = JSON.stringify(value, null, 2);
                valueDiv.appendChild(pre);
                valueDiv.appendChild(this._copyButton('log-field-copy-btn json-copy-btn'));
            } else {
                const row = document.createElement('div');
                row.className = 'log-field-value-row';

                const isTimestamp = key === 'timestamp' && value;
                const textSpan = document.createElement('span');
                textSpan.className = 'log-field-value-text';
                textSpan.textContent = String((isTimestamp ? TZ.format(value, 'full') : value) || '-');
                if (isTimestamp) textSpan.title = TZ.title(value);

                const actions = document.createElement('span');
                actions.className = 'log-field-actions';

                const filterInBtn = this._actionButton('filter-in', 'Filter in', 'fs-action-btn fs-filter-in');
                filterInBtn.textContent = '+';
                const filterOutBtn = this._actionButton('filter-out', 'Filter out', 'fs-action-btn fs-filter-out');
                filterOutBtn.textContent = '\u2212';

                actions.appendChild(filterInBtn);
                actions.appendChild(filterOutBtn);
                if (columnable && QE.canShowColumn(tableRow, key)) actions.appendChild(this._columnButton(QE.hasColumn(key)));
                actions.appendChild(this._copyButton('log-field-copy-btn'));

                row.appendChild(textSpan);
                row.appendChild(actions);
                valueDiv.appendChild(row);
            }

            fieldDiv.appendChild(nameDiv);
            fieldDiv.appendChild(valueDiv);

            // Context link icons
            if (window.ContextLinks && typeof value !== 'object') {
                const strValue = String(value || '');
                const matchingLinks = ContextLinks.getMatchingLinks(key, strValue);
                if (matchingLinks.length > 0) {
                    const linksContainer = document.createElement('div');
                    linksContainer.className = 'context-links-icons';
                    matchingLinks.forEach((link, i) => {
                        const btn = this._actionButton('context-link', link.short_name, 'context-link-icon');
                        btn.dataset.linkIndex = String(i);
                        btn.appendChild(ICON_CONTEXT_LINK.cloneNode(true));
                        btn.appendChild(document.createTextNode(link.short_name));
                        linksContainer.appendChild(btn);
                    });
                    fieldDiv.appendChild(linksContainer);
                }
            }

            frag.appendChild(fieldDiv);
        });

        container.replaceChildren(frag);
        this._applyFilter(container, filterTerm);
    },

    // Buttons carry only their action; one delegated listener on the grid reads it.
    _actionButton(act, title, className) {
        const btn = document.createElement('button');
        btn.className = className;
        btn.title = title;
        btn.dataset.act = act;
        return btn;
    },

    _columnButton(on) {
        const btn = this._actionButton('column', '', 'fs-action-btn log-field-col-btn');
        if (window.FieldStats) btn.innerHTML = FieldStats.COLUMN_ICON;
        this._setColumnButton(btn, on);
        return btn;
    },

    _setColumnButton(btn, on) {
        btn.classList.toggle('active', on);
        btn.title = on ? 'Remove column' : 'Add as column';
        btn.setAttribute('aria-pressed', String(on));
    },

    // Columns change from the rail, the header and this panel; keep its buttons
    // in step with the table whichever one did it.
    refreshColumnButtons() {
        const panel = this.hosts.search && this.hosts.search.panel;
        if (!panel || !window.QueryExecutor) return;
        panel.querySelectorAll('.log-field').forEach(el => {
            const btn = el.querySelector('.log-field-col-btn');
            if (btn) this._setColumnButton(btn, QueryExecutor.hasColumn(el.dataset.fieldName));
        });
    },

    _copyButton(className) {
        const btn = this._actionButton('copy', 'Copy value', className);
        btn.appendChild(ICON_COPY.cloneNode(true));
        return btn;
    },

    // One handler for the whole fields grid. A button per action per field meant
    // roughly 180 listeners on a typical event, all wired on every panel open.
    _onFieldAction(e, container) {
        const btn = e.target.closest('[data-act]');
        if (!btn || !container.contains(btn)) return;
        e.stopPropagation();
        const fieldEl = btn.closest('.log-field');
        if (!fieldEl) return;
        const key = fieldEl.dataset.fieldName;
        const value = (container._logFields || {})[key];

        switch (btn.dataset.act) {
            case 'filter-in':
                if (window.FieldStats) FieldStats.addFilter(key, String(value), false);
                break;
            case 'filter-out':
                if (window.FieldStats) FieldStats.addFilter(key, String(value), true);
                break;
            case 'copy':
                Utils.copy(this._copyTextFor(key, value), btn);
                break;
            case 'column':
                if (!window.QueryExecutor) break;
                QueryExecutor.toggleColumn(key);
                this._updateSelectedRow(this.currentIndex);
                break;
            case 'context-link': {
                if (!window.ContextLinks) break;
                const strValue = String(value || '');
                const link = ContextLinks.getMatchingLinks(key, strValue)[Number(btn.dataset.linkIndex)];
                if (link) ContextLinks.openLink(link, strValue);
                break;
            }
        }
    },

    // Copying a timestamp yields the zone-qualified form: an unlabelled wall clock
    // pasted into a ticket is how zone mistakes propagate.
    _copyTextFor(key, value) {
        if (typeof value === 'object' && value !== null) return JSON.stringify(value, null, 2);
        const shown = (key === 'timestamp' && value) ? TZ.format(value, 'full') : value;
        return String(shown || '');
    },

    _fieldMatches(key, value, term) {
        if (this.filterMode.fields && key.toLowerCase().includes(term)) return true;
        if (this.filterMode.values) {
            const valStr = (typeof value === 'object' && value !== null)
                ? JSON.stringify(value)
                : String(value);
            if (valStr.toLowerCase().includes(term)) return true;
        }
        return false;
    },

    // Show and hide rows that are already rendered. Filtering used to rebuild every
    // node on each keystroke, though the rows never change, only which of them show.
    _applyFilter(container, filterTerm) {
        const data = container._logFields || {};
        const term = (filterTerm || '').toLowerCase();
        let lastVisible = null;
        container.querySelectorAll('.log-field').forEach(el => {
            const key = el.dataset.fieldName;
            const visible = !term || this._fieldMatches(key, data[key], term);
            el.hidden = !visible;
            el.classList.remove('is-last-visible');
            if (visible) lastVisible = el;
        });
        // :last-child can land on a hidden row, which leaves the last visible one
        // carrying a trailing divider.
        if (lastVisible) lastVisible.classList.add('is-last-visible');
    },

    filterFields(filterTerm) {
        const scope = (this.activeHost && this.activeHost.content) || document;
        const container = scope.querySelector('.log-fields-container');
        if (!container) return;
        this._applyFilter(container, filterTerm);
    },

    _makeModeToggle(mode, label, title) {
        const btn = document.createElement('button');
        btn.type = 'button';
        btn.className = 'log-detail-mode-toggle' + (this.filterMode[mode] ? ' active' : '');
        btn.textContent = label;
        btn.title = title;
        btn.addEventListener('click', () => {
            const other = mode === 'fields' ? 'values' : 'fields';
            // Never allow both modes off: block turning off the last active one.
            if (this.filterMode[mode] && !this.filterMode[other]) return;
            this.filterMode[mode] = !this.filterMode[mode];
            btn.classList.toggle('active', this.filterMode[mode]);
            this._saveFilterMode();
            this.filterFields(this.filterTerm || '');
        });
        return btn;
    },

    _loadFilterMode() {
        const fallback = { fields: true, values: false };
        try {
            const raw = localStorage.getItem('logDetailFilterMode');
            if (!raw) return fallback;
            const parsed = JSON.parse(raw);
            // Guard against a corrupt/both-off value that would match nothing.
            if (typeof parsed.fields === 'boolean' && typeof parsed.values === 'boolean'
                && (parsed.fields || parsed.values)) {
                return { fields: parsed.fields, values: parsed.values };
            }
        } catch (e) { /* ignore */ }
        return fallback;
    },

    _saveFilterMode() {
        try {
            localStorage.setItem('logDetailFilterMode', JSON.stringify(this.filterMode));
        } catch (e) { /* ignore */ }
    },

    close() {
        // Close every registered panel and clear selection in each backing
        // table. This is called both from in-view close buttons and from global
        // resets (fractal switch, navigation), so it must never depend on which
        // host happens to be active.
        Object.values(this.hosts).forEach(host => {
            if (host.panel) host.panel.classList.remove('open');
            if (host.tableRootSel) {
                const root = document.querySelector(host.tableRootSel);
                if (root) root.querySelectorAll('.result-row.selected').forEach(r => r.classList.remove('selected'));
            }
        });

        this.results = null;
        this.currentIndex = -1;
        this.filterTerm = '';
    }
};

// Make globally available
window.LogDetail = LogDetail;
