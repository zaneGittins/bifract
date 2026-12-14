// Utility functions
const Utils = {
    // Keyboard shortcuts use Cmd on Apple platforms and Ctrl elsewhere.
    isMac: /Mac|iPhone|iPad/.test(navigator.platform),

    // Columns the server attaches to a result row for the detail panel's benefit
    // rather than for display: they are excluded from field_order, so they must
    // also be excluded wherever a column list is derived from row keys instead.
    HIDDEN_ROW_FIELDS: ['_ingest_timestamp'],

    // Filter a derived column list down to what a user should see or pick from.
    visibleFields(names) {
        return (names || []).filter(n => !Utils.HIDDEN_ROW_FIELDS.includes(n));
    },

    // Storage bookkeeping a row carries beside its event. log_id and fractal_id are
    // assigned at insert, so an event that kept them would be tied to the row it was
    // copied from; _normalizer is the detail lookup's synthetic stamp.
    EVENT_BOOKKEEPING: new Set(['log_id', 'fractal_id', 'ingest_timestamp', '_ingest_timestamp',
        'norm_log', 'raw_log', 'normalizer', '_normalizer', '_shard_num', 'fields', '_all_fields']),

    // The normalized event a result row holds: the fields BQL and alert rules match
    // on, in the shape alert tests take. Loaded fields win, then the norm_log blob; a
    // projection (table(), groupby()) has neither, so its own columns are the event.
    // Keys are sorted with timestamp first so display and copy read the same. Nested
    // values pass through: the server flattens them as it does on ingest.
    normalizedEvent(row) {
        if (!row || typeof row !== 'object') return null;
        const isObj = v => v && typeof v === 'object' && !Array.isArray(v);

        let fields = isObj(row.fields) && Object.keys(row.fields).length ? row.fields
            : isObj(row._all_fields) && Object.keys(row._all_fields).length ? row._all_fields
            : null;
        if (!fields && typeof row.norm_log === 'string' && row.norm_log.trim()) {
            try {
                const parsed = JSON.parse(row.norm_log);
                if (isObj(parsed)) fields = parsed;
            } catch (e) { /* fall through to the row */ }
        }
        if (!fields) fields = row;

        const out = {};
        const keys = Object.keys(fields).sort((a, b) =>
            a === 'timestamp' ? -1 : b === 'timestamp' ? 1 : a.localeCompare(b));
        for (const k of keys) {
            const v = fields[k];
            if (Utils.EVENT_BOOKKEEPING.has(k) || k.startsWith('_chain_')) continue;
            if (v === null || v === undefined || v === '') continue;
            out[k] = v;
        }
        // Rules that order events (chain) read the event's own time.
        if (row.timestamp && !out.timestamp) return { timestamp: row.timestamp, ...out };
        return Object.keys(out).length ? out : null;
    },

    formatDateTimeLocal(date) {
        const year = date.getFullYear();
        const month = String(date.getMonth() + 1).padStart(2, '0');
        const day = String(date.getDate()).padStart(2, '0');
        const hours = String(date.getHours()).padStart(2, '0');
        const minutes = String(date.getMinutes()).padStart(2, '0');
        return `${year}-${month}-${day} ${hours}:${minutes}`;
    },

    // Absolute timestamp in the user's display zone. A bare ClickHouse string
    // carries no zone and is UTC; TZ.toEpoch knows that, the native Date parser
    // does not.
    formatTimestamp(ts, style) {
        if (!ts) return '-';
        return TZ.format(ts, style || 'datetime') || '-';
    },

    // Hover text for a rendered timestamp: the zone it is shown in, plus the
    // UTC value when they differ.
    timestampTitle(ts) {
        return ts ? TZ.title(ts) : '';
    },

    // Compact relative age: "just now", "45s ago", "3m ago", "2d ago".
    // Accepts an ISO string, a Date, or epoch milliseconds. Returns '' for a
    // missing or unparseable value so callers choose their own fallback.
    timeAgo(when) {
        if (when === null || when === undefined || when === '') return '';
        const t = TZ.toEpoch(when);
        if (!Number.isFinite(t)) return '';

        const s = Math.max(0, Math.floor((Date.now() - t) / 1000));
        if (s < 10) return 'just now';
        if (s < 60) return `${s}s ago`;
        const m = Math.floor(s / 60);
        if (m < 60) return `${m}m ago`;
        const h = Math.floor(m / 60);
        if (h < 24) return `${h}h ago`;
        return `${Math.floor(h / 24)}d ago`;
    },

    getCurrentUTC() {
        return TZ.format(Date.now(), 'time');
    },

    respondJSON(w, status, data) {
        // Helper for potential future use
        return JSON.stringify(data);
    },

    // Debounce function to limit the rate of function calls
    debounce(func, wait) {
        let timeout;
        return function executedFunction(...args) {
            const later = () => {
                clearTimeout(timeout);
                func(...args);
            };
            clearTimeout(timeout);
            timeout = setTimeout(later, wait);
        };
    },

    // Only http(s) URLs may become links; javascript: and data: would run script.
    isHttpUrl(url) {
        return /^https?:\/\//i.test(url || '');
    },

    // Escape HTML to prevent XSS
    escapeHtml(text) {
        if (text === null || text === undefined) return '';
        text = String(text);
        const map = {
            '&': '&amp;',
            '<': '&lt;',
            '>': '&gt;',
            '"': '&quot;',
            "'": '&#039;'
        };
        return text.replace(/[&<>"']/g, function(m) { return map[m]; });
    },

    // Escape for the inside of a double-quoted BQL string; the lexer reads backslash as an escape.
    bqlEscape(text) {
        return String(text == null ? '' : text).replace(/\\/g, '\\\\').replace(/"/g, '\\"');
    },

    bqlQuote(text) {
        return '"' + this.bqlEscape(text) + '"';
    },

    // The [start, end) offsets of each // comment in a query, read as the server reads
    // them (pkg/parser StripComments): a // that begins the query or follows whitespace,
    // outside a string or regex, runs to the end of its line.
    bqlComments(text) {
        const s = String(text == null ? '' : text);
        const spans = [];
        if (!s.includes('//')) return spans;
        const isSpace = (c) => /\s/.test(c);
        const startsWord = (c) => /[\p{L}\p{Nd}_]/u.test(c);
        const inWord = (c) => /[\p{L}\p{Nd}_.*-]/u.test(c);
        // Whether the last token ends an operand, after which a '/' divides.
        let operand = false;
        let i = 0;
        while (i < s.length) {
            const c = s[i];
            if (isSpace(c)) {
                i++;
            } else if (c === '/' && s[i + 1] === '/' && (i === 0 || isSpace(s[i - 1]))) {
                const start = i;
                while (i < s.length && s[i] !== '\n' && s[i] !== '\r') i++;
                spans.push([start, i]);
            } else if (c === '"' || c === "'") {
                for (i++; i < s.length && s[i] !== c; i++) if (s[i] === '\\') i++;
                i++;
                operand = false;
            } else if (c === '/') {
                if (s[i + 1] === '/') i += 2;
                else if (operand) i++;
                else {
                    let inClass = false;
                    for (i++; i < s.length; i++) {
                        if (s[i] === '\\') i++;
                        else if (s[i] === '[') inClass = true;
                        else if (s[i] === ']') inClass = false;
                        else if (s[i] === '/' && !inClass) break;
                    }
                    for (i++; i < s.length && 'igm'.includes(s[i]); i++);
                }
                operand = false;
            } else if (startsWord(c)) {
                const from = i;
                while (i < s.length && inWord(s[i])) i++;
                operand = !/^(and|or|not)$/i.test(s.slice(from, i));
            } else {
                operand = c === ')' || c === ']' || c === ':';
                i++;
            }
        }
        return spans;
    },

    // The query with each comment blanked to spaces, so every offset still lines up.
    bqlStripComments(text) {
        let s = String(text == null ? '' : text);
        for (const [a, b] of this.bqlComments(s).reverse()) s = s.slice(0, a) + ' '.repeat(b - a) + s.slice(b);
        return s;
    },

    // Whether the query's last text is a comment, which would swallow anything appended
    // on the same line.
    bqlEndsInComment(text) {
        const s = String(text == null ? '' : text);
        const spans = this.bqlComments(s);
        return spans.length > 0 && spans[spans.length - 1][1] >= s.trimEnd().length;
    },

    // Escape for use in HTML attributes (data-*, title, etc.)
    escapeAttr(text) {
        if (typeof text !== 'string') return '';
        return text.replace(/&/g, '&amp;')
                   .replace(/"/g, '&quot;')
                   .replace(/'/g, '&#039;')
                   .replace(/</g, '&lt;')
                   .replace(/>/g, '&gt;');
    },

    // A byte count in binary units, such as "112.8 MB".
    formatBytes(bytes) {
        const units = ['B', 'KB', 'MB', 'GB', 'TB'];
        let n = Number(bytes) || 0, i = 0;
        while (n >= 1024 && i < units.length - 1) { n /= 1024; i++; }
        return `${i ? n.toFixed(1) : n} ${units[i]}`;
    },

    // Deterministic per-tag color from a fixed palette. The same tag string
    // always maps to the same color, used for notebook section tags and alert
    // labels so chips are visually distinguishable and consistent app-wide.
    tagColorFor(tag) {
        // Shares the chart series palette so a label and a series of the same
        // name read as one colour language. Resolved lazily: pages that load
        // utils.js without charts.js (login) never call this.
        const palette = (window.BifractCharts && window.BifractCharts.SERIES_COLORS) || ['#9465d0'];
        let h = 0;
        const s = String(tag || '');
        for (let i = 0; i < s.length; i++) h = (h * 31 + s.charCodeAt(i)) >>> 0;
        return palette[h % palette.length];
    },

    // A list's search and filters have nothing to act on while it is empty. Hide
    // them, but not the toolbar, which also carries the page's actions.
    hideToolbarFilters(toolbarId, hidden) {
        document.getElementById(toolbarId)
            ?.querySelectorAll('.admin-search, .inline-perm-toggle')
            .forEach(el => { el.hidden = hidden; });
    },

    // Escape for a JS string literal inside an inline handler attribute. Every
    // character that means something to either the HTML or the JS layer becomes
    // a \uNNNN escape, so entity decoding cannot reintroduce a quote.
    escapeJs(text) {
        if (text === null || text === undefined) return '';
        return String(text).replace(/[\\'"&<>\n\r\u2028\u2029`]/g,
            c => '\\u' + c.charCodeAt(0).toString(16).padStart(4, '0'));
    },

    // A user-supplied colour for a style attribute: #rrggbb or the fallback.
    safeColor(color, fallback = '#8b5cf6') {
        return /^#[0-9a-f]{6}$/i.test(color || '') ? color : fallback;
    },

    // Render a subset of markdown suitable for comments.
    // Supports: bold, italic, strikethrough, inline code, code blocks,
    // bullet/numbered lists, and links. Headings and images are excluded.
    renderCommentMarkdown(text) {
        if (typeof text !== 'string' || !text) return '';
        if (window.marked && window.DOMPurify) {
            try {
                const renderer = new marked.Renderer();
                // Strip headings - render as plain bold text instead
                renderer.heading = function({ text }) {
                    return `<p><strong>${text}</strong></p>`;
                };
                // Strip images
                renderer.image = function() {
                    return '';
                };
                // Strip horizontal rules
                renderer.hr = function() {
                    return '';
                };
                // Strip tables
                renderer.table = function() {
                    return '';
                };
                // Open links in new tab
                renderer.link = function({ href, text }) {
                    const escaped = Utils.escapeAttr(href || '');
                    return `<a href="${escaped}" target="_blank" rel="noopener">${text}</a>`;
                };
                const html = marked.parse(text, {
                    renderer,
                    breaks: true,
                    gfm: true,
                    headerIds: false,
                    mangle: false,
                });
                return DOMPurify.sanitize(html, {
                    ALLOWED_TAGS: [
                        'p', 'br', 'strong', 'b', 'em', 'i', 'del', 's',
                        'code', 'pre', 'a', 'ul', 'ol', 'li', 'blockquote',
                    ],
                    ALLOWED_ATTR: ['href', 'target', 'rel'],
                });
            } catch (e) {
                // Fall through to escaped plaintext
            }
        }
        return Utils.escapeHtml(text).replace(/\n/g, '<br>');
    },

    // Show notification toast
    showNotification(message, type = 'info') {
        // Remove existing notifications
        const existing = document.querySelectorAll('.notification-toast');
        existing.forEach(el => el.remove());

        // Create notification element
        const notification = document.createElement('div');
        notification.className = `notification-toast ${type}`;
        notification.textContent = message;

        // Add to page
        document.body.appendChild(notification);

        // Auto-remove after 4 seconds
        setTimeout(() => {
            if (notification.parentNode) {
                notification.remove();
            }
        }, 4000);
    },

    // Highlights YAML line by line. Text inside a block scalar (| or >) stays text, and
    // a # starts a comment only outside quotes and after whitespace, as in YAML itself.
    highlightYAML(yamlText) {
        if (typeof yamlText !== 'string') return yamlText;
        const span = (cls, text) => text ? `<span class="yaml-${cls}">${this.escapeHtml(text)}</span>` : '';
        const value = (text) => {
            const t = text.trim();
            if (!t) return this.escapeHtml(text);
            const lead = text.slice(0, text.indexOf(t));
            const trail = text.slice(lead.length + t.length);
            let cls = 'string';
            if (/^[|>][-+]?\d*$/.test(t) || /^(true|false|null|~)$/i.test(t)) cls = 'keyword';
            else if (/^-?\d+(\.\d+)?$/.test(t)) cls = 'number';
            return lead + span(cls, t) + trail;
        };
        // Splits a value from a trailing comment.
        const splitComment = (text) => {
            let i = text.length - text.trimStart().length;
            const quote = text[i] === '"' || text[i] === "'" ? text[i] : null;
            if (quote) {
                for (i++; i < text.length; i++) {
                    if (quote === '"' && text[i] === '\\') { i++; continue; }
                    if (text[i] === quote) {
                        if (quote === "'" && text[i + 1] === "'") { i++; continue; }
                        break;
                    }
                }
            }
            for (; i < text.length; i++) {
                if (text[i] === '#' && (i === 0 || /\s/.test(text[i - 1]))) return [text.slice(0, i), text.slice(i)];
            }
            return [text, ''];
        };

        // Finds a mapping key: quoted, or plain up to the first colon followed by
        // whitespace, without a comment before it. Returns [whole, key, gap].
        const keyOf = (text) => {
            let end;
            if (text[0] === '"' || text[0] === "'") {
                const q = text.match(/^("(?:[^"\\]|\\.)*"|'(?:[^']|'')*')/);
                if (!q) return null;
                end = q[1].length;
                while (text[end] === ' ') end++;
                if (text[end] !== ':') return null;
            } else {
                if (!text || /^[\s#]/.test(text)) return null;
                end = text.search(/:(?=\s|$)/);
                if (end <= 0 || /\s#/.test(text.slice(0, end))) return null;
            }
            if (!/^(\s|$)/.test(text.slice(end + 1))) return null;
            const key = text.slice(0, end).trimEnd();
            return [text.slice(0, end + 1), key, text.slice(key.length, end)];
        };

        let block = null; // column of the key that opened a block scalar
        return yamlText.split('\n').map(line => {
            const indent = line.length - line.trimStart().length;
            if (block !== null) {
                if (line.trim() === '' || indent > block) return span('string', line);
                block = null;
            }
            let out = this.escapeHtml(line.slice(0, indent));
            let rest = line.slice(indent);
            let m;
            while ((m = rest.match(/^-( +|$)/))) {
                out += span('list', '-') + m[1];
                rest = rest.slice(m[0].length);
            }
            const keyColumn = line.length - rest.length;
            m = keyOf(rest);
            if (m) {
                out += span('key', m[1]) + m[2] + ':';
                rest = rest.slice(m[0].length);
            }
            const [val, comment] = splitComment(rest);
            if (/^\s*[|>][-+]?\d*\s*$/.test(val)) block = m ? keyColumn : indent;
            return out + value(val) + span('comment', comment);
        }).join('\n');
    },

    // Setup YAML syntax highlighting on an element
    setupYAMLHighlighting(textareaElement) {
        if (!textareaElement) return;

        // Create a preview div for syntax highlighting
        const preview = document.createElement('div');
        preview.className = 'yaml-preview';
        preview.style.cssText = `
            position: absolute;
            top: 0;
            left: 0;
            width: 100%;
            height: 100%;
            padding: ${textareaElement.style.padding || '0.625rem 0.875rem'};
            margin: 0;
            border: none;
            font-family: ${textareaElement.style.fontFamily || 'Monaco, Menlo, Ubuntu Mono, monospace'};
            font-size: ${textareaElement.style.fontSize || '0.8125rem'};
            line-height: ${textareaElement.style.lineHeight || '1.5'};
            white-space: pre-wrap;
            word-wrap: break-word;
            color: transparent;
            background: transparent;
            pointer-events: none;
            z-index: 1;
            overflow: hidden;
        `;

        // Create wrapper
        const wrapper = document.createElement('div');
        wrapper.className = 'yaml-editor-wrapper';
        wrapper.style.cssText = 'position: relative; display: inline-block; width: 100%;';

        // Style the textarea
        textareaElement.style.cssText += `
            position: relative;
            z-index: 2;
            background: transparent;
            color: var(--text-primary);
        `;

        // Insert wrapper
        textareaElement.parentNode.insertBefore(wrapper, textareaElement);
        wrapper.appendChild(preview);
        wrapper.appendChild(textareaElement);

        // Update highlighting
        const updateHighlighting = () => {
            const highlighted = this.highlightYAML(textareaElement.value);
            preview.innerHTML = highlighted;
        };

        // Sync scrolling
        const syncScroll = () => {
            preview.scrollTop = textareaElement.scrollTop;
            preview.scrollLeft = textareaElement.scrollLeft;
        };

        // Event listeners
        textareaElement.addEventListener('input', updateHighlighting);
        textareaElement.addEventListener('scroll', syncScroll);

        // Initial highlighting
        updateHighlighting();

        return wrapper;
    },

    // Message from a failed API response. The API answers errors as
    // {success:false, error, code}; a few endpoints outside that contract
    // (ingest, OIDC) still answer plain text, so fall back to the body.
    async errorMessage(response, fallback) {
        const body = await response.text();
        try {
            const parsed = JSON.parse(body);
            if (parsed && typeof parsed.error === 'string' && parsed.error) return parsed.error;
        } catch (_) { /* not JSON: use the raw body below */ }
        // A proxy's error page is markup, not a reason.
        const text = body.trim();
        return (!text.startsWith('<') && text) || fallback || `Request failed (${response.status})`;
    },

    // Machine-readable classification of a failed response, or '' when the
    // Result rows as plain objects, columns on screen first and everything else after.
    // A projected row carries the rest of its event in _all_fields; the projection wins,
    // since that is what the query asked for.
    //
    // expandNormLog unpacks the normalized event that an unprojected row carries as a
    // JSON string, so the output is the event's own fields rather than one escaped blob.
    resultsToObjects(results, fieldOrder, { expandNormLog = false } = {}) {
        const order = fieldOrder || [];
        return (results || []).map(row => {
            let flat = row;
            if (row._all_fields && typeof row._all_fields === 'object') {
                const { _all_fields, ...projected } = row;
                flat = { ..._all_fields, ...projected };
            }
            if (expandNormLog && typeof flat.norm_log === 'string' && flat.norm_log.trim()) {
                try {
                    const parsed = JSON.parse(flat.norm_log);
                    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
                        const { norm_log, ...rest } = flat;
                        flat = { ...parsed, ...rest };
                    }
                } catch (_) {
                    // Not JSON after all; the column stays as it is.
                }
            }
            const out = {};
            for (const f of order) if (f in flat) out[f] = flat[f];
            for (const k of Object.keys(flat)) if (!(k in out)) out[k] = flat[k];
            return out;
        });
    },

    // Copies text, reporting whether it worked. The clipboard API needs a secure
    // context, so a page served over plain HTTP copies through a hidden textarea.
    async copyText(text) {
        try {
            if (navigator.clipboard) {
                await navigator.clipboard.writeText(text);
                return true;
            }
        } catch (_) { /* refused: try the textarea */ }
        const focused = document.activeElement;
        const ta = document.createElement('textarea');
        ta.value = text;
        ta.setAttribute('readonly', '');
        ta.style.cssText = 'position:fixed;top:0;left:0;opacity:0;pointer-events:none;';
        document.body.appendChild(ta);
        ta.select();
        let ok = false;
        try { ok = document.execCommand('copy'); } catch (_) { ok = false; }
        ta.remove();
        focused?.focus?.({ preventScroll: true });
        return ok;
    },

    // Every copy in the app goes through here. target is the control that asked,
    // which turns into a green check for a moment, or, for a menu item that has
    // already closed, the message of a toast saying it is done.
    async copy(text, target) {
        if (!(await this.copyText(String(text ?? '')))) {
            window.Toast?.error('Copy failed', 'Select the text and copy it manually');
            return false;
        }
        if (target instanceof Element && target.isConnected) this.flashCopied(target);
        else window.Toast?.success('Copied', typeof target === 'string' ? target : '');
        return true;
    },

    // Shows a green check, with "Copied" on a control that had words, in place of
    // the control's content, then puts the content back.
    flashCopied(el) {
        let saved = el._copiedRestore;
        if (saved) {
            clearTimeout(saved.timer);
        } else {
            const icon = el.querySelector('svg');
            const size = Math.round(icon?.getBoundingClientRect().width) || 13;
            const worded = el.textContent.trim() !== '';
            saved = { nodes: [...el.childNodes], minWidth: el.style.minWidth };
            if (worded) el.style.minWidth = el.getBoundingClientRect().width + 'px';
            el.innerHTML = `<svg class="copied-check" width="${size}" height="${size}" viewBox="0 0 16 16" fill="none" aria-hidden="true">`
                + '<path d="M3 8.5L6.5 12L13 4" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/></svg>'
                + (worded ? '<span>Copied</span>' : '');
            el.classList.add('copied');
            el._copiedRestore = saved;
        }
        saved.timer = setTimeout(() => {
            el.replaceChildren(...saved.nodes);
            el.style.minWidth = saved.minWidth;
            el.classList.remove('copied');
            delete el._copiedRestore;
        }, 1500);
    },

    // endpoint predates the error contract.
    async errorCode(response) {
        try {
            const parsed = JSON.parse(await response.text());
            return (parsed && parsed.code) || '';
        } catch (_) {
            return '';
        }
    },

    // Measure the space actually left below a scroll box and publish it as
    // --fit-height, which its stylesheet reads: `max-height: var(--fit-height, <fallback>)`.
    //
    // A fixed budget (calc(100vh - 300px)) has to guess how much chrome sits above
    // the box, and wherever the guess runs high the box stops short of the bottom
    // bar. The fixed time bar and the page's own bottom padding come off the total:
    // sizing past them puts the box underneath them and gives the page a scrollbar
    // it does not need. Publishing a variable rather than an inline max-height
    // leaves the cascade intact, so a rule that opts out (a mobile breakpoint, an
    // embedded panel) still wins.
    fitBelow(el, minHeight = 240) {
        if (!el) return 0;
        const bar = document.querySelector('.time-bar');
        const container = el.closest('.container');
        const pad = container ? parseFloat(getComputedStyle(container).paddingBottom) || 0 : 0;
        const barHeight = bar && getComputedStyle(bar).position === 'fixed' ? bar.offsetHeight : 0;
        const available = window.innerHeight - el.getBoundingClientRect().top - barHeight - pad;
        const height = Math.max(minHeight, Math.min(Math.round(available), window.innerHeight));

        // Only write on a real change: these run from a ResizeObserver watching the
        // same element, and rewriting the value it just read restarts the cycle.
        const current = parseFloat(el.style.getPropertyValue('--fit-height'));
        if (!Number.isFinite(current) || Math.abs(current - height) > 1) {
            el.style.setProperty('--fit-height', height + 'px');
        }
        return height;
    }
};

// Make globally available
window.Utils = Utils;

const KebabMenu = {
    init() {
        document.addEventListener('click', e => {
            if (e.target.matches('.kebab-item') || !e.target.closest('.kebab-wrapper')) {
                document.querySelectorAll('.kebab-wrapper.open').forEach(w => w.classList.remove('open'));
            }
        });
        document.addEventListener('scroll', () => {
            document.querySelectorAll('.kebab-wrapper.open').forEach(w => w.classList.remove('open'));
        }, true);
    },
    _position(wrapper, btn) {
        const menu = wrapper.querySelector('.kebab-menu');
        const rect = btn.getBoundingClientRect();
        menu.style.top = (rect.bottom + 4) + 'px';
        menu.style.left = (rect.right - menu.offsetWidth) + 'px';
    },
    toggle(event, btn) {
        event.stopPropagation();
        const wrapper = btn.closest('.kebab-wrapper');
        const isOpen = wrapper.classList.contains('open');
        document.querySelectorAll('.kebab-wrapper.open').forEach(w => w.classList.remove('open'));
        if (!isOpen) {
            wrapper.classList.add('open');
            requestAnimationFrame(() => KebabMenu._position(wrapper, btn));
        }
    }
};
window.KebabMenu = KebabMenu;
