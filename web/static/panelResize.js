// One splitter for every resizable side panel: drag (mouse, touch or pen), arrow
// keys, double-click to reset, and the width kept per panel. A panel only says how
// it reads and applies a width; how the gesture behaves is decided here, once.
//
// opts:
//   edge        'left' for a handle on the left edge of a panel docked right (drag
//               left to widen), 'right' for the right edge of a panel docked left
//   set(w)      apply a width in px
//   clear()     drop back to the panel's own default width
//   get()       current width; defaults to the handle's parent width
//   min, max    bounds in px; max may be a function, read at drag time
//   storageKey  where the width is kept, if anywhere
//   label       accessible name
const PanelResize = {
    STEP: 16,
    STEP_LARGE: 64,

    bind(handle, opts) {
        if (!handle || handle.dataset.resizeBound) return;
        handle.dataset.resizeBound = '1';

        const edge = opts.edge || 'left';
        const min = opts.min || 200;
        const max = () => Math.max(min, typeof opts.max === 'function' ? opts.max() : (opts.max || window.innerWidth * 0.8));
        const clamp = (w) => Math.round(Math.max(min, Math.min(max(), w)));
        const measure = opts.get || (() => handle.parentElement ? handle.parentElement.offsetWidth : min);
        // The width last applied, read back instead of measured: a panel that
        // animates its width would report a stale one mid-transition.
        let current = null;
        const get = () => current != null ? current : measure();
        // Widening is leftward for a panel docked right, rightward for one docked left.
        const sign = edge === 'left' ? -1 : 1;

        handle.classList.add('panel-resizer');
        handle.dataset.edge = edge;
        handle.setAttribute('role', 'separator');
        handle.setAttribute('aria-orientation', 'vertical');
        handle.setAttribute('aria-label', opts.label || 'Resize panel');
        handle.tabIndex = 0;
        handle.title = 'Drag to resize, double-click to reset';

        const describe = (w) => {
            handle.setAttribute('aria-valuemin', String(min));
            handle.setAttribute('aria-valuemax', String(Math.round(max())));
            handle.setAttribute('aria-valuenow', String(Math.round(w)));
        };
        const apply = (w) => {
            current = w;
            opts.set(w);
            describe(w);
        };
        const save = (w) => {
            if (opts.storageKey) localStorage.setItem(opts.storageKey, String(w));
        };

        const saved = opts.storageKey ? parseFloat(localStorage.getItem(opts.storageKey)) : NaN;
        if (Number.isFinite(saved)) apply(clamp(saved));

        let startX = 0, startW = 0, pending = null, frame = 0;
        const flush = () => {
            frame = 0;
            if (pending != null) apply(pending);
        };
        const onMove = (e) => {
            pending = clamp(startW + sign * (e.clientX - startX));
            if (!frame) frame = requestAnimationFrame(flush);
        };
        const onUp = (e) => {
            handle.releasePointerCapture?.(e.pointerId);
            handle.removeEventListener('pointermove', onMove);
            handle.removeEventListener('pointerup', onUp);
            handle.removeEventListener('pointercancel', onUp);
            if (frame) cancelAnimationFrame(frame);
            flush();
            handle.classList.remove('dragging');
            document.body.classList.remove('panel-resizing');
            if (pending != null) save(pending);
        };

        handle.addEventListener('pointerdown', (e) => {
            if (e.button !== 0) return;
            e.preventDefault();
            startX = e.clientX;
            startW = get();
            pending = null;
            handle.setPointerCapture?.(e.pointerId);
            handle.classList.add('dragging');
            document.body.classList.add('panel-resizing');
            handle.addEventListener('pointermove', onMove);
            handle.addEventListener('pointerup', onUp);
            handle.addEventListener('pointercancel', onUp);
        });

        handle.addEventListener('dblclick', () => {
            if (opts.storageKey) localStorage.removeItem(opts.storageKey);
            current = null;
            if (opts.clear) opts.clear();
            describe(get());
        });

        handle.addEventListener('keydown', (e) => {
            const step = e.shiftKey ? this.STEP_LARGE : this.STEP;
            let w = null;
            if (e.key === 'ArrowLeft') w = get() - sign * step;
            else if (e.key === 'ArrowRight') w = get() + sign * step;
            else if (e.key === 'Home') w = min;
            else if (e.key === 'End') w = max();
            if (w == null) return;
            e.preventDefault();
            w = clamp(w);
            apply(w);
            save(w);
        });

        describe(get());
    },
};

window.PanelResize = PanelResize;
