// @part pdf-tools — PDF Tools page: merge, rotate, compress and sign PDFs
// ============================================================
// PDF TOOLS (2.53.0)
// ------------------------------------------------------------
// Everything runs on this device: the files are read in the browser, merged
// with pdf-lib (vendor/pdf-lib.min.js, @cantoo/pdf-lib) and handed back as a
// download. Nothing is uploaded and nothing is stored, so the page is open to
// every active account (no access area). Only the export itself is recorded
// in the Export log (who, when, file name, page count — never the content).
//
// Libraries load on first use only: pdf-lib when merging, PDF.js
// (vendor/pdfjs, loadPdfJs() in js/learning.js) for the page thumbnails.
//
// Plan (phases, signatures, compress): https://claude.ai/artifact/5Jx6fYcj5c7w92tedgrRwm

const PT_MAX_FILES = 30;
const PT_MAX_BYTES = 50 * 1024 * 1024;   // all files together; a phone's memory is the limit
const PT_MAX_PAGES = 300;
const PT_IMG_MAX_PX = 2480;               // longest side of a photo page (~A4 at 300 dpi)
const PT_A4 = [595.28, 841.89];           // points
const PT_IMG_MARGIN = 24;                 // points around a photo on its page

let _ptFiles = [];     // { id, name, size, kind: 'pdf'|'img', bytes: Uint8Array, pages, locked, error }
let _ptPages = [];     // output order: { key, fileId, index, rot }
let _ptSeq = 0;
let _ptBusy = false;
const _ptThumbs = new Map();   // page key → <canvas>/<img>, kept across re-renders
let _ptThumbQueue = Promise.resolve();
let _ptDragKey = null;

let _pdfLibLoading = null;
function loadPdfLib() {
    if (window.PDFLib) return Promise.resolve(window.PDFLib);
    if (!_pdfLibLoading) _pdfLibLoading = new Promise((resolve, reject) => {
        const s = document.createElement('script');
        s.src = 'vendor/pdf-lib.min.js';
        s.onload = () => window.PDFLib ? resolve(window.PDFLib) : reject(new Error('pdf-lib missing'));
        s.onerror = () => { _pdfLibLoading = null; reject(new Error('pdf-lib failed to load')); };
        document.head.appendChild(s);
    });
    return _pdfLibLoading;
}

function ptFormatSize(n) {
    if (n < 1024) return `${n} B`;
    if (n < 1024 * 1024) return `${Math.round(n / 1024)} KB`;
    return `${(n / 1024 / 1024).toFixed(1)} MB`;
}
function _ptKind(file) {
    const n = String(file.name || '').toLowerCase();
    if (file.type === 'application/pdf' || n.endsWith('.pdf')) return 'pdf';
    if (/^image\/(jpeg|png|webp)$/.test(file.type) || /\.(jpe?g|png|webp)$/.test(n)) return 'img';
    return '';
}

function renderPdfToolsView() {
    const grid = document.getElementById('ptPages');
    const info = document.getElementById('ptMergeInfo');
    const files = document.getElementById('ptFiles');
    const go = document.getElementById('ptMergeBtn');
    const clear = document.getElementById('ptClearBtn');
    const rotAll = document.getElementById('ptRotateAllBtn');
    if (rotAll) rotAll.disabled = _ptBusy || !_ptPages.length;
    if (!grid || !info) return;
    const total = _ptFiles.reduce((s, f) => s + f.size, 0);
    info.textContent = _ptFiles.length
        ? `${_ptFiles.length} file${_ptFiles.length === 1 ? '' : 's'} · ${_ptPages.length} page${_ptPages.length === 1 ? '' : 's'} · ${ptFormatSize(total)}`
        : 'No files yet. Add PDFs or photos (JPG, PNG) — up to 30 files, 50 MB in total.';
    if (go) go.disabled = _ptBusy || !_ptPages.length;
    if (clear) clear.disabled = _ptBusy || !_ptFiles.length;
    if (files) {
        files.innerHTML = _ptFiles.map(f => `<li class="pt-file${f.locked || f.error ? ' pt-file--bad' : ''}">
            <span class="pt-file__name">${escapeHtml(f.name)}</span>
            <span class="pt-file__meta">${f.locked ? 'Password-protected — cannot be merged'
                : f.error ? escapeHtml(f.error)
                : f.pages == null ? 'Reading…'
                : `${f.pages} page${f.pages === 1 ? '' : 's'} · ${ptFormatSize(f.size)}`}</span>
            <button type="button" class="btn btn-secondary btn-sm" onclick="ptRemoveFile('${f.id}')" ${_ptBusy ? 'disabled' : ''}
                aria-label="Remove ${escapeHtml(f.name)}">Remove</button></li>`).join('');
    }
    const names = new Map(_ptFiles.map(f => [f.id, f.name]));
    grid.innerHTML = _ptPages.map((p, i) => `<li class="pt-page" draggable="${_ptBusy ? 'false' : 'true'}" data-key="${p.key}">
        <div class="pt-page__thumb" data-rot="${p.rot}"></div>
        <div class="pt-page__cap"><b>${i + 1}</b> <span title="${escapeHtml(names.get(p.fileId) || '')}">${escapeHtml(names.get(p.fileId) || '')}</span>
            ${_ptFiles.find(f => f.id === p.fileId && f.kind === 'pdf') ? `<span class="pt-page__no">p. ${p.index + 1}</span>` : ''}</div>
        <div class="pt-page__tools">
            <button type="button" class="btn-icon" onclick="ptMovePage('${p.key}', -1)" ${i === 0 || _ptBusy ? 'disabled' : ''} aria-label="Move page ${i + 1} earlier" title="Move earlier"><i class="fas fa-arrow-left" aria-hidden="true"></i></button>
            <button type="button" class="btn-icon" onclick="ptMovePage('${p.key}', 1)" ${i === _ptPages.length - 1 || _ptBusy ? 'disabled' : ''} aria-label="Move page ${i + 1} later" title="Move later"><i class="fas fa-arrow-right" aria-hidden="true"></i></button>
            <button type="button" class="btn-icon" onclick="ptRotatePage('${p.key}')" ${_ptBusy ? 'disabled' : ''} aria-label="Rotate page ${i + 1}" title="Rotate"><i class="fas fa-rotate-right" aria-hidden="true"></i></button>
            <button type="button" class="btn-icon" onclick="ptRemovePage('${p.key}')" ${_ptBusy ? 'disabled' : ''} aria-label="Remove page ${i + 1}" title="Remove page"><i class="fas fa-trash" aria-hidden="true"></i></button>
        </div></li>`).join('');
    grid.querySelectorAll('.pt-page').forEach(li => {
        const t = _ptThumbs.get(li.dataset.key);
        if (t) li.querySelector('.pt-page__thumb').appendChild(t);
    });
}

// ---- adding files ----
function ptPickFiles() { const el = document.getElementById('ptMergeInput'); if (el) el.click(); }
async function ptAddFiles(list) {
    if (_ptBusy) return;
    const incoming = [...(list || [])];
    const inp = document.getElementById('ptMergeInput');
    if (inp) inp.value = '';
    let size = _ptFiles.reduce((s, f) => s + f.size, 0);
    const skipped = [];
    const added = [];
    for (const file of incoming) {
        const kind = _ptKind(file);
        if (!kind) { skipped.push(`${file.name} (not a PDF or photo)`); continue; }
        if (_ptFiles.length + added.length >= PT_MAX_FILES) { skipped.push(`${file.name} (more than ${PT_MAX_FILES} files)`); continue; }
        if (size + file.size > PT_MAX_BYTES) { skipped.push(`${file.name} (over 50 MB in total)`); continue; }
        size += file.size;
        added.push({ id: `f${++_ptSeq}`, name: file.name || 'file', size: file.size, kind, file, pages: null });
    }
    if (skipped.length) showToast(`Not added: ${skipped.join(', ')}`, 'warning');
    if (!added.length) return;
    _ptFiles.push(...added);
    renderPdfToolsView();
    for (const f of added) await _ptReadFile(f);
    renderPdfToolsView();
}
async function _ptReadFile(f) {
    try {
        f.bytes = new Uint8Array(await f.file.arrayBuffer());
    } catch (e) {
        f.error = 'Could not read the file'; f.pages = 0; return;
    } finally { delete f.file; }
    if (f.kind === 'img') {
        f.pages = 1;
        _ptAddPages(f, 1);
        const img = new Image();
        img.alt = '';
        img.src = URL.createObjectURL(new Blob([f.bytes]));
        img.onload = img.onerror = () => URL.revokeObjectURL(img.src);
        _ptThumbs.set(`${f.id}:0`, img);
        return;
    }
    let doc = null;
    try {
        const lib = await loadPdfJs();
        doc = await lib.getDocument({ data: f.bytes.slice(), isEvalSupported: false }).promise;
    } catch (e) {
        if (e && e.name === 'PasswordException') { f.locked = true; f.pages = 0; return; }
        // PDF.js could not open it; pdf-lib may still merge it, but then there are no thumbnails.
        try {
            const { PDFDocument } = await loadPdfLib();
            const d = await _ptLoadSource(PDFDocument, f.bytes);
            f.pages = d.getPageCount();
        } catch (e2) {
            f.error = 'Not a readable PDF'; f.pages = 0; return;
        }
    }
    if (doc) f.pages = doc.numPages;
    const room = PT_MAX_PAGES - _ptPages.length;
    if (f.pages > room) {
        showToast(`${f.name}: only the first ${Math.max(0, room)} pages were added (at most ${PT_MAX_PAGES} pages in one file)`, 'warning');
    }
    _ptAddPages(f, Math.min(f.pages, Math.max(0, room)));
    renderPdfToolsView();
    if (doc) _ptQueueThumbs(f, doc);
}
function _ptAddPages(f, n) {
    for (let i = 0; i < n; i++) _ptPages.push({ key: `${f.id}:${i}`, fileId: f.id, index: i, rot: 0 });
}
// Thumbnails one page at a time, so a long PDF never holds many canvases in the making.
function _ptQueueThumbs(f, doc) {
    _ptThumbQueue = _ptThumbQueue.then(async () => {
        for (let i = 0; i < f.pages; i++) {
            const key = `${f.id}:${i}`;
            if (!_ptFiles.includes(f)) break;
            if (!_ptPages.some(p => p.key === key)) continue;
            try {
                const page = await doc.getPage(i + 1);
                const vp1 = page.getViewport({ scale: 1 });
                const vp = page.getViewport({ scale: 150 / Math.max(vp1.width, vp1.height) });
                const c = document.createElement('canvas');
                c.width = Math.ceil(vp.width); c.height = Math.ceil(vp.height);
                await page.render({ canvasContext: c.getContext('2d'), viewport: vp }).promise;
                page.cleanup();
                _ptThumbs.set(key, c);
                const slot = document.querySelector(`.pt-page[data-key="${key}"] .pt-page__thumb`);
                if (slot && !slot.firstChild) slot.appendChild(c);
            } catch (_) { /* a page without a thumbnail still merges */ }
        }
        try { await doc.destroy(); } catch (_) {}
    });
}

// ---- arranging ----
function ptMovePage(key, dir) {
    const i = _ptPages.findIndex(p => p.key === key);
    const j = i + dir;
    if (_ptBusy || i < 0 || j < 0 || j >= _ptPages.length) return;
    [_ptPages[i], _ptPages[j]] = [_ptPages[j], _ptPages[i]];
    renderPdfToolsView();
    const btn = document.querySelector(`.pt-page[data-key="${key}"] button[aria-label^="Move page ${j + 1} ${dir < 0 ? 'earlier' : 'later'}"]`);
    if (btn && !btn.disabled) btn.focus();
}
function ptRotatePage(key) {
    const p = _ptPages.find(x => x.key === key);
    if (!p || _ptBusy) return;
    p.rot = (p.rot + 90) % 360;
    const slot = document.querySelector(`.pt-page[data-key="${key}"] .pt-page__thumb`);
    if (slot) slot.dataset.rot = String(p.rot);
}
// Every page a quarter turn clockwise (the Rotate tool on one file).
function ptRotateAll() {
    if (_ptBusy || !_ptPages.length) return;
    _ptPages.forEach(p => { p.rot = (p.rot + 90) % 360; });
    document.querySelectorAll('.pt-page').forEach(li => {
        const p = _ptPages.find(x => x.key === li.dataset.key);
        const slot = li.querySelector('.pt-page__thumb');
        if (p && slot) slot.dataset.rot = String(p.rot);
    });
}
function ptRemovePage(key) {
    if (_ptBusy) return;
    _ptPages = _ptPages.filter(p => p.key !== key);
    _ptThumbs.delete(key);
    renderPdfToolsView();
}
function ptRemoveFile(id) {
    if (_ptBusy) return;
    _ptFiles = _ptFiles.filter(f => f.id !== id);
    _ptPages = _ptPages.filter(p => p.fileId !== id);
    [..._ptThumbs.keys()].forEach(k => { if (k.startsWith(`${id}:`)) _ptThumbs.delete(k); });
    renderPdfToolsView();
}
function ptClear() {
    if (_ptBusy) return;
    _ptFiles = []; _ptPages = []; _ptThumbs.clear();
    renderPdfToolsView();
}
// Drag and drop: files onto the drop zone, pages within the grid.
function _ptInitDnD() {
    const zone = document.getElementById('ptDrop');
    const grid = document.getElementById('ptPages');
    if (!zone || !grid || zone.dataset.ready) return;
    zone.dataset.ready = '1';
    const isFiles = e => e.dataTransfer && [...(e.dataTransfer.types || [])].includes('Files');
    ['dragenter', 'dragover'].forEach(ev => zone.addEventListener(ev, e => {
        if (!isFiles(e)) return;
        e.preventDefault(); zone.classList.add('pt-drop--over');
    }));
    ['dragleave', 'drop'].forEach(ev => zone.addEventListener(ev, () => zone.classList.remove('pt-drop--over')));
    zone.addEventListener('drop', e => {
        if (!isFiles(e)) return;
        e.preventDefault();
        ptAddFiles(e.dataTransfer.files);
    });
    grid.addEventListener('dragstart', e => {
        const li = e.target.closest && e.target.closest('.pt-page');
        if (!li || _ptBusy) return;
        _ptDragKey = li.dataset.key;
        e.dataTransfer.effectAllowed = 'move';
        try { e.dataTransfer.setData('text/plain', _ptDragKey); } catch (_) {}
        li.classList.add('pt-page--drag');
    });
    grid.addEventListener('dragover', e => { if (_ptDragKey) e.preventDefault(); });
    grid.addEventListener('drop', e => {
        if (!_ptDragKey) return;
        e.preventDefault();
        const li = e.target.closest && e.target.closest('.pt-page');
        const from = _ptPages.findIndex(p => p.key === _ptDragKey);
        let to = li ? _ptPages.findIndex(p => p.key === li.dataset.key) : _ptPages.length - 1;
        _ptDragKey = null;
        if (from < 0 || to < 0 || from === to) { renderPdfToolsView(); return; }
        const [moved] = _ptPages.splice(from, 1);
        _ptPages.splice(to, 0, moved);
        renderPdfToolsView();
    });
    grid.addEventListener('dragend', () => { _ptDragKey = null; grid.querySelectorAll('.pt-page--drag').forEach(x => x.classList.remove('pt-page--drag')); });
}

// ---- merging ----
// A PDF with only an owner password (no password to open it — common for
// scanned or official documents) opens with an empty password.
async function _ptLoadSource(PDFDocument, bytes) {
    try { return await PDFDocument.load(bytes, { updateMetadata: false }); }
    catch (e) {
        if (e && /encrypted/i.test(e.message || '')) return PDFDocument.load(bytes, { updateMetadata: false, password: '' });
        throw e;
    }
}
// A photo as JPEG, turned the way the phone held it (EXIF) and no larger than
// PT_IMG_MAX_PX, on white (a transparent PNG would otherwise turn black).
async function _ptPhotoJpeg(bytes) {
    const blob = new Blob([bytes]);
    let bmp;
    try { bmp = await createImageBitmap(blob, { imageOrientation: 'from-image' }); }
    catch (_) { bmp = await createImageBitmap(blob); }
    const k = Math.min(1, PT_IMG_MAX_PX / Math.max(bmp.width, bmp.height));
    const c = document.createElement('canvas');
    c.width = Math.max(1, Math.round(bmp.width * k)); c.height = Math.max(1, Math.round(bmp.height * k));
    const ctx = c.getContext('2d');
    ctx.fillStyle = '#fff'; ctx.fillRect(0, 0, c.width, c.height);
    ctx.drawImage(bmp, 0, 0, c.width, c.height);
    if (bmp.close) bmp.close();
    const out = await new Promise(r => c.toBlob(r, 'image/jpeg', 0.85));
    if (!out) throw new Error('photo not converted');
    return new Uint8Array(await out.arrayBuffer());
}
// Builds the merged PDF from the pages in their order. Returns { bytes, pages }.
async function ptBuildMergedPdf() {
    const { PDFDocument, degrees } = await loadPdfLib();
    const out = await PDFDocument.create();
    const sources = new Map();
    for (const p of _ptPages) {
        const f = _ptFiles.find(x => x.id === p.fileId);
        if (!f || f.locked || f.error || !f.bytes) continue;
        if (f.kind === 'pdf') {
            if (!sources.has(f.id)) sources.set(f.id, await _ptLoadSource(PDFDocument, f.bytes));
            const [pg] = await out.copyPages(sources.get(f.id), [p.index]);
            pg.setRotation(degrees(((pg.getRotation().angle || 0) + p.rot) % 360));
            out.addPage(pg);
        } else {
            const img = await out.embedJpg(await _ptPhotoJpeg(f.bytes));
            const wide = img.width > img.height;
            const [W, H] = wide ? [PT_A4[1], PT_A4[0]] : PT_A4;
            const k = Math.min((W - 2 * PT_IMG_MARGIN) / img.width, (H - 2 * PT_IMG_MARGIN) / img.height);
            const w = img.width * k, h = img.height * k;
            const pg = out.addPage([W, H]);
            pg.drawImage(img, { x: (W - w) / 2, y: (H - h) / 2, width: w, height: h });
            if (p.rot) pg.setRotation(degrees(p.rot));
        }
    }
    const pages = out.getPageCount();
    if (!pages) throw Object.assign(new Error('nothing to merge'), { code: 'empty' });
    out.setProducer('OT Dashboard');
    out.setCreator(`OT Dashboard ${typeof APP_VERSION === 'string' ? APP_VERSION : ''}`.trim());
    return { bytes: await out.save(), pages };
}
async function ptMerge() {
    if (_ptBusy || !_ptPages.length) return;
    _ptBusy = true;
    const btn = document.getElementById('ptMergeBtn');
    renderPdfToolsView();
    if (btn) btn.textContent = 'Making PDF…';
    try {
        const { bytes, pages } = await ptBuildMergedPdf();
        // One source file = the Rotate/arrange tool; several = Merge.
        const used = new Set(_ptPages.map(p => p.fileId));
        const tool = used.size > 1 ? 'Merge' : 'Rotate';
        const file = otFileName(`PDF-${tool}`, { ext: 'pdf' });
        const url = URL.createObjectURL(new Blob([bytes], { type: 'application/pdf' }));
        const a = document.createElement('a');
        a.href = url; a.download = file;
        document.body.appendChild(a); a.click(); a.remove();
        setTimeout(() => URL.revokeObjectURL(url), 60000);
        recordExport({ area: `PDF Tools - ${tool}`, file, rows: pages, filtered: false });
        showToast(`${file} — ${pages} page${pages === 1 ? '' : 's'}, ${ptFormatSize(bytes.length)}`, 'success');
    } catch (e) {
        const msg = e && e.code === 'empty' ? 'There is no page that can be merged.'
            : /failed to load|missing/.test((e && e.message) || '') ? 'The PDF tool did not load. Check the signal and try again.'
            : 'The PDF could not be made. One of the files may be damaged.';
        showToast(msg, 'error');
        if (typeof reportClientError === 'function') reportClientError('warn', `PDF merge failed: ${(e && e.message) || e}`, '', '');
    } finally {
        _ptBusy = false;
        if (btn) btn.textContent = 'Download PDF';
        renderPdfToolsView();
    }
}

// ---- tabs ----
let _ptTool = 'merge';
function ptShowTool(tool) {
    _ptTool = ['merge', 'compress', 'sign'].includes(tool) ? tool : 'merge';
    ['merge', 'compress', 'sign'].forEach(t => {
        const tab = document.getElementById(`ptTab-${t}`), panel = document.getElementById(`ptPanel-${t}`);
        if (tab) tab.setAttribute('aria-selected', String(t === _ptTool));
        if (panel) panel.hidden = t !== _ptTool;
    });
    if (_ptTool === 'sign' && _ptEd) _ptSignDrawPage();
}
// One PDF picked for Compress or Sign: read into memory, size-checked.
async function _ptReadOne(list, hintId) {
    const file = list && list[0];
    if (!file) return null;
    if (_ptKind(file) !== 'pdf') { showToast('Choose a PDF file', 'warning'); return null; }
    if (file.size > PT_MAX_BYTES) { showToast('This PDF is over 50 MB — too big to handle on this device', 'warning'); return null; }
    const hint = document.getElementById(hintId);
    if (hint) hint.textContent = `${file.name} · ${ptFormatSize(file.size)}`;
    return { name: file.name || 'file.pdf', size: file.size, bytes: new Uint8Array(await file.arrayBuffer()) };
}
function _ptDownload(bytes, file) {
    const url = URL.createObjectURL(new Blob([bytes], { type: 'application/pdf' }));
    const a = document.createElement('a');
    a.href = url; a.download = file;
    document.body.appendChild(a); a.click(); a.remove();
    setTimeout(() => URL.revokeObjectURL(url), 60000);
}
function _ptFailMessage(e) {
    if (e && e.name === 'PasswordException') return 'This PDF is password-protected. Remove the password first.';
    if (/failed to load|missing/.test((e && e.message) || '')) return 'The PDF tool did not load. Check the signal and try again.';
    return 'The PDF could not be read. It may be damaged.';
}

// ---- compress ----
// Light: pdf-lib writes the file again with object streams (keeps text; small
// gain). Strong: every page drawn by PDF.js and put back as a JPEG, page size
// unchanged. The result is offered only when it is smaller than the original.
let _ptCmp = null;      // { name, size, bytes }
let _ptCmpOut = null;   // { bytes, file, pages }
async function ptCompressPick(list) {
    if (_ptBusy) return;
    _ptCmp = await _ptReadOne(list, 'ptCompressFile');
    _ptCmpOut = null;
    const inp = document.getElementById('ptCompressInput'); if (inp) inp.value = '';
    _ptCompressUi(_ptCmp ? '' : null);
}
function _ptCompressUi(msg) {
    const btn = document.getElementById('ptCompressBtn'), dl = document.getElementById('ptCompressDl'), info = document.getElementById('ptCompressInfo');
    if (btn) btn.disabled = _ptBusy || !_ptCmp;
    // One main button at a time: Compress, then Download once there is a smaller copy.
    if (btn) { btn.classList.toggle('btn-primary', !_ptCmpOut); btn.classList.toggle('btn-secondary', !!_ptCmpOut); }
    if (dl) dl.hidden = !_ptCmpOut;
    if (info && msg != null) info.textContent = msg;
}
function ptCompressMode() {
    const r = document.querySelector('input[name="ptCompressMode"]:checked');
    return r && r.value === 'strong' ? 'strong' : 'light';
}
async function ptCompressBytes(bytes, mode, dpi, onPage) {
    const { PDFDocument } = await loadPdfLib();
    if (mode !== 'strong') {
        const doc = await _ptLoadSource(PDFDocument, bytes);
        return { bytes: await doc.save({ useObjectStreams: true }), pages: doc.getPageCount() };
    }
    const lib = await loadPdfJs();
    const src = await lib.getDocument({ data: bytes.slice(), isEvalSupported: false }).promise;
    const out = await PDFDocument.create();
    const scale = (Number(dpi) || 150) / 72;
    try {
        for (let i = 1; i <= src.numPages; i++) {
            const page = await src.getPage(i);
            const vp1 = page.getViewport({ scale: 1 });
            const vp = page.getViewport({ scale });
            const c = document.createElement('canvas');
            c.width = Math.ceil(vp.width); c.height = Math.ceil(vp.height);
            const ctx = c.getContext('2d');
            ctx.fillStyle = '#fff'; ctx.fillRect(0, 0, c.width, c.height);
            await page.render({ canvasContext: ctx, viewport: vp }).promise;
            page.cleanup();
            const blob = await new Promise(r => c.toBlob(r, 'image/jpeg', 0.7));
            c.width = c.height = 0;   // hand the memory back before the next page
            const img = await out.embedJpg(new Uint8Array(await blob.arrayBuffer()));
            const pg = out.addPage([vp1.width, vp1.height]);
            pg.drawImage(img, { x: 0, y: 0, width: vp1.width, height: vp1.height });
            if (onPage) onPage(i, src.numPages);
        }
    } finally { try { await src.destroy(); } catch (_) {} }
    out.setProducer('OT Dashboard');
    return { bytes: await out.save(), pages: out.getPageCount() };
}
async function ptCompress() {
    if (_ptBusy || !_ptCmp) return;
    _ptBusy = true; _ptCmpOut = null;
    const mode = ptCompressMode();
    const dpi = (document.getElementById('ptCompressDpi') || {}).value || 150;
    _ptCompressUi('Compressing…');
    try {
        const r = await ptCompressBytes(_ptCmp.bytes, mode, dpi, (i, n) => _ptCompressUi(`Compressing… page ${i} of ${n}`));
        const before = _ptCmp.size, after = r.bytes.length;
        if (after >= before) {
            _ptCompressUi(`${mode === 'light' ? 'Light' : 'Strong'} mode made it ${ptFormatSize(after)} — not smaller than the original (${ptFormatSize(before)}). Keep the original${mode === 'light' ? ', or try Strong' : ''}.`);
        } else {
            _ptCmpOut = { bytes: r.bytes, pages: r.pages, file: otFileName('PDF-Compress', { ext: 'pdf' }) };
            _ptCompressUi(`${ptFormatSize(before)} → ${ptFormatSize(after)} (${Math.round(100 - after / before * 100)}% smaller)${mode === 'strong' ? '. The text in this copy can no longer be copied or searched.' : '.'}`);
        }
    } catch (e) {
        _ptCompressUi(_ptFailMessage(e));
        if (typeof reportClientError === 'function') reportClientError('warn', `PDF compress failed: ${(e && e.message) || e}`, '', '');
    } finally { _ptBusy = false; _ptCompressUi(); }
}
function ptCompressDownload() {
    if (!_ptCmpOut) return;
    _ptDownload(_ptCmpOut.bytes, _ptCmpOut.file);
    recordExport({ area: 'PDF Tools - Compress', file: _ptCmpOut.file, rows: _ptCmpOut.pages, filtered: false });
}

// ---- edit & sign ----
// One PDF, marks placed on a page preview: a signature (drawn on the pad or
// from a picture), a line of text, a picture, or a white box. Marks are kept
// as fractions of the page as shown (top-left origin) and turned into PDF
// points only when the file is written, which also handles rotated pages.
//
// A white box only COVERS what is under it: the text is still in the file and
// can be copied out. "Remove for good" turns each page that has a white box
// into a picture with the box burnt in — the only way to really remove it in
// the browser — and that page's text can then no longer be copied or searched.
let _ptEd = null;         // { name, size, bytes, pages, doc (PDF.js) }
let _ptEdPage = 1;
let _ptEdMarks = [];      // { page, type: 'img'|'white', fx, fy, fw, fh, url, aspect, what }
let _ptEdMode = 'sig';    // what a tap on the page adds: sig | text | img | white
let _ptEdWidth = 0.25;    // new picture marks: share of the page width
let _ptPadInk = false;
let _ptPadImg = null;     // a signature taken from a picture
let _ptSigUrlCache = null;
let _ptEdPicture = null;  // { url, aspect } for the Picture mode
let _ptEdSel = -1;        // the selected mark (index): the Size slider and the corner grip act on it
let _ptInk = '#000000';   // signature ink (2.53.1: black by default)
const PT_BURN_DPI = 200;

async function ptSignPick(list) {
    if (_ptBusy) return;
    const f = await _ptReadOne(list, 'ptSignFile');
    const inp = document.getElementById('ptSignInput'); if (inp) inp.value = '';
    if (!f) return;
    if (_ptEd && _ptEd.doc) { try { await _ptEd.doc.destroy(); } catch (_) {} }
    _ptEd = null; _ptEdMarks = []; _ptEdPage = 1; _ptEdSel = -1;
    try {
        const lib = await loadPdfJs();
        f.doc = await lib.getDocument({ data: f.bytes.slice(), isEvalSupported: false }).promise;
        f.pages = f.doc.numPages;
    } catch (e) {
        showToast(_ptFailMessage(e), 'error');
        _ptSignUi();
        return;
    }
    _ptEd = f;
    document.getElementById('ptSignWork').hidden = false;
    _ptPadInit();
    await _ptSignDrawPage();
}
function ptEditMode(mode) {
    _ptEdMode = ['sig', 'text', 'img', 'white'].includes(mode) ? mode : 'sig';
    document.querySelectorAll('#ptEditModes [data-mode]').forEach(b => b.setAttribute('aria-pressed', String(b.dataset.mode === _ptEdMode)));
    document.querySelectorAll('[data-for-mode]').forEach(el => { el.hidden = !el.dataset.forMode.split(' ').includes(_ptEdMode); });
    _ptSignUi();
}
function _ptSignUi() {
    const ok = !!_ptEd;
    const n = _ptEdMarks.length;
    const set = (id, dis) => { const el = document.getElementById(id); if (el) el.disabled = dis; };
    set('ptSignBtn', _ptBusy || !ok || !n);
    set('ptSignUndo', _ptBusy || !n);
    set('ptSignPrev', !ok || _ptEdPage <= 1);
    set('ptSignNext', !ok || _ptEdPage >= (ok ? _ptEd.pages : 1));
    const no = document.getElementById('ptSignPageNo');
    if (no) no.textContent = ok ? `Page ${_ptEdPage} of ${_ptEd.pages}` : '';
    const whites = _ptEdMarks.filter(m => m.type === 'white').length;
    const burn = document.getElementById('ptEditBurnRow');
    if (burn) burn.hidden = !whites;
    const info = document.getElementById('ptSignInfo');
    if (info) info.textContent = !ok ? ''
        : _ptEdMode === 'white' ? 'Drag over the part to cover. A white box only covers it — tick "Remove for good" below to really remove it.'
        : n ? `${n} item${n === 1 ? '' : 's'} placed. Drag an item to move it, drag its corner (or use Size) to make it bigger or smaller, × to remove it.`
        : _ptEdMode === 'sig' ? 'Draw your signature, then tap the page where it should go.'
        : _ptEdMode === 'text' ? 'Type the text, then tap the page where it should go.'
        : 'Choose a picture, then tap the page where it should go.';
}
let _ptEdRenderGen = 0;
async function _ptSignDrawPage() {
    const box = document.getElementById('ptSignPreview');
    if (!box || !_ptEd) { _ptSignUi(); return; }
    const gen = ++_ptEdRenderGen;
    const page = await _ptEd.doc.getPage(_ptEdPage);
    const vp1 = page.getViewport({ scale: 1 });
    const want = Math.min(900, Math.max(320, (box.parentElement && box.parentElement.clientWidth) || 600));
    const vp = page.getViewport({ scale: want / vp1.width * (window.devicePixelRatio > 1 ? 1.5 : 1) });
    const c = document.createElement('canvas');
    c.width = Math.ceil(vp.width); c.height = Math.ceil(vp.height);
    c.style.width = `${want}px`;
    await page.render({ canvasContext: c.getContext('2d'), viewport: vp }).promise;
    if (gen !== _ptEdRenderGen) return;
    box.innerHTML = '';
    box.appendChild(c);
    _ptSignDrawMarks();
    _ptSignUi();
}
function _ptSignDrawMarks() {
    const box = document.getElementById('ptSignPreview');
    if (!box) return;
    box.querySelectorAll('.pt-mark').forEach(m => m.remove());
    _ptEdMarks.forEach((m, i) => {
        if (m.page !== _ptEdPage) return;
        const el = document.createElement('div');
        el.className = `pt-mark${m.type === 'white' ? ' pt-mark--white' : ''}${i === _ptEdSel ? ' pt-mark--sel' : ''}`;
        el.style.left = `${m.fx * 100}%`; el.style.top = `${m.fy * 100}%`; el.style.width = `${m.fw * 100}%`;
        if (m.type === 'white') el.style.height = `${m.fh * 100}%`;
        el.dataset.i = String(i);
        el.innerHTML = `${m.type === 'white' ? '' : `<img alt="${escapeHtml(m.what || 'Item')}" src="${m.url}">`}<button type="button" aria-label="Remove this ${m.type === 'white' ? 'white box' : escapeHtml(m.what || 'item')}" title="Remove"><i class="fas fa-xmark" aria-hidden="true"></i></button><span class="pt-mark__grip" title="Drag to make it bigger or smaller"></span>`;
        box.appendChild(el);
    });
}
function ptSignGo(d) {
    if (!_ptEd) return;
    const n = Math.min(_ptEd.pages, Math.max(1, _ptEdPage + d));
    if (n === _ptEdPage) return;
    _ptEdPage = n;
    _ptSignDrawPage();
}
// Preview width / height, to keep a picture's height in step with its width.
function _ptEdBoxRatio() {
    const box = document.getElementById('ptSignPreview');
    const r = box && box.getBoundingClientRect();
    return r && r.height ? r.width / r.height : 595 / 842;
}
// A picture mark at a new width (share of the page width), kept on the page.
function _ptEdSetWidth(m, fw) {
    m.fw = Math.min(1 - m.fx, Math.max(0.03, fw));
    m.fh = m.fw * m.aspect * _ptEdBoxRatio();
    if (m.fy + m.fh > 1) m.fy = Math.max(0, 1 - m.fh);
}
function _ptEdSelect(i) {
    _ptEdSel = i;
    const m = _ptEdMarks[i];
    const sl = document.getElementById('ptSignSize');
    if (m && m.type === 'img' && sl) sl.value = String(Math.round(m.fw * 100));
}
// The slider sets the size of new signatures and pictures, and of the selected one.
function ptSignResize(v) {
    _ptEdWidth = Math.min(0.9, Math.max(0.03, Number(v) / 100 || 0.25));
    const m = _ptEdMarks[_ptEdSel];
    if (m && m.page === _ptEdPage && m.type === 'img') _ptEdSetWidth(m, _ptEdWidth);
    _ptSignDrawMarks();
}
// Ink colour for the pad; what is already drawn takes the new colour too.
function ptSignInk(color) {
    _ptInk = /^#[0-9a-f]{6}$/i.test(color || '') ? color : '#000000';
    const pad = document.getElementById('ptSignPad');
    if (!pad) return;
    const ctx = pad.getContext('2d');
    ctx.strokeStyle = _ptInk; ctx.fillStyle = _ptInk;
    if (!_ptPadInk || _ptPadImg) return;
    const d = ctx.getImageData(0, 0, pad.width, pad.height), px = d.data;
    const r = parseInt(_ptInk.slice(1, 3), 16), g = parseInt(_ptInk.slice(3, 5), 16), b = parseInt(_ptInk.slice(5, 7), 16);
    for (let i = 0; i < px.length; i += 4) if (px[i + 3]) { px[i] = r; px[i + 1] = g; px[i + 2] = b; }
    ctx.putImageData(d, 0, 0);
    _ptSigUrlCache = null;
}
function ptSignUndo() {
    if (!_ptEdMarks.length) return;
    const m = _ptEdMarks.pop();
    if (_ptEdSel >= _ptEdMarks.length) _ptEdSel = -1;
    if (m.page !== _ptEdPage) { _ptEdPage = m.page; _ptSignDrawPage(); return; }
    _ptSignDrawMarks(); _ptSignUi();
}

// The pad and the page. Pointer events cover mouse, pen and finger alike.
function _ptPadInit() {
    const pad = document.getElementById('ptSignPad');
    if (!pad || pad.dataset.ready) return;
    pad.dataset.ready = '1';
    const ctx = pad.getContext('2d');
    ctx.lineWidth = 3.2; ctx.lineCap = 'round'; ctx.lineJoin = 'round'; ctx.strokeStyle = _ptInk;
    let drawing = false, last = null;
    const at = e => { const r = pad.getBoundingClientRect(); return [(e.clientX - r.left) * pad.width / r.width, (e.clientY - r.top) * pad.height / r.height]; };
    pad.addEventListener('pointerdown', e => {
        if (_ptPadImg) { _ptPadImg = null; ctx.clearRect(0, 0, pad.width, pad.height); }
        drawing = true; last = at(e);
        try { pad.setPointerCapture(e.pointerId); } catch (_) {}
        ctx.beginPath(); ctx.arc(last[0], last[1], ctx.lineWidth / 2, 0, Math.PI * 2); ctx.fillStyle = ctx.strokeStyle; ctx.fill();
        _ptPadInk = true; _ptSigUrlCache = null;
        e.preventDefault();
    });
    pad.addEventListener('pointermove', e => {
        if (!drawing) return;
        const p = at(e);
        ctx.beginPath(); ctx.moveTo(last[0], last[1]); ctx.lineTo(p[0], p[1]); ctx.stroke();
        last = p; e.preventDefault();
    });
    const end = () => { if (drawing) { drawing = false; _ptSigUrlCache = null; } };
    pad.addEventListener('pointerup', end); pad.addEventListener('pointercancel', end); pad.addEventListener('pointerleave', end);

    const box = document.getElementById('ptSignPreview');
    let drag = null, sweep = null;
    const frac = e => { const r = box.getBoundingClientRect(); return [(e.clientX - r.left) / r.width, (e.clientY - r.top) / r.height]; };
    box.addEventListener('pointerdown', e => {
        if (e.target.closest('.pt-mark button')) {
            const i = Number(e.target.closest('.pt-mark').dataset.i);
            _ptEdMarks.splice(i, 1);
            if (_ptEdSel === i) _ptEdSel = -1; else if (_ptEdSel > i) _ptEdSel--;
            _ptSignDrawMarks(); _ptSignUi(); e.preventDefault(); return;
        }
        const mk = e.target.closest('.pt-mark');
        const [x, y] = frac(e);
        if (mk) {
            const i = Number(mk.dataset.i);
            const m = _ptEdMarks[i];
            if (i !== _ptEdSel) {
                _ptEdSelect(i);
                box.querySelectorAll('.pt-mark--sel').forEach(el => el.classList.remove('pt-mark--sel'));
                mk.classList.add('pt-mark--sel');
            }
            // The corner grip resizes; anywhere else on the item moves it.
            drag = { m, el: mk, dx: x - m.fx, dy: y - m.fy, resize: !!e.target.closest('.pt-mark__grip') };
            try { mk.setPointerCapture(e.pointerId); } catch (_) {}
            e.preventDefault(); return;
        }
        if (_ptEdMode === 'white') {
            const m = { page: _ptEdPage, type: 'white', fx: x, fy: y, fw: 0, fh: 0 };
            sweep = { m, x0: x, y0: y };
            _ptEdMarks.push(m);
            try { box.setPointerCapture(e.pointerId); } catch (_) {}
            _ptSignDrawMarks();
            e.preventDefault(); return;
        }
        ptSignPlace(x, y);
    });
    box.addEventListener('pointermove', e => {
        const [x, y] = frac(e).map(v => Math.min(1, Math.max(0, v)));
        if (sweep) {
            const m = sweep.m;
            m.fx = Math.min(sweep.x0, x); m.fy = Math.min(sweep.y0, y);
            m.fw = Math.abs(x - sweep.x0); m.fh = Math.abs(y - sweep.y0);
            const el = box.querySelector(`.pt-mark[data-i="${_ptEdMarks.indexOf(m)}"]`);
            if (el) { el.style.left = `${m.fx * 100}%`; el.style.top = `${m.fy * 100}%`; el.style.width = `${m.fw * 100}%`; el.style.height = `${m.fh * 100}%`; }
            return;
        }
        if (!drag) return;
        const m = drag.m;
        if (drag.resize) {
            if (m.type === 'white') { m.fw = Math.max(0.01, x - m.fx); m.fh = Math.max(0.005, y - m.fy); drag.el.style.height = `${m.fh * 100}%`; }
            else { _ptEdSetWidth(m, x - m.fx); _ptEdSelect(_ptEdMarks.indexOf(m)); }
            drag.el.style.width = `${m.fw * 100}%`;
            return;
        }
        m.fx = Math.min(1 - m.fw, Math.max(0, x - drag.dx));
        m.fy = Math.min(1 - (m.fh || 0.02), Math.max(0, y - drag.dy));
        drag.el.style.left = `${m.fx * 100}%`; drag.el.style.top = `${m.fy * 100}%`;
    });
    ['pointerup', 'pointercancel'].forEach(ev => box.addEventListener(ev, () => {
        if (sweep) {
            // A tap without a drag (or a sliver) gives nothing; a white box is at least a few points.
            if (sweep.m.fw < 0.01 || sweep.m.fh < 0.005) _ptEdMarks.splice(_ptEdMarks.indexOf(sweep.m), 1);
            else _ptEdSel = _ptEdMarks.indexOf(sweep.m);
            sweep = null; _ptSignDrawMarks(); _ptSignUi();
        }
        drag = null;
    }));
}
function ptPadClear() {
    const pad = document.getElementById('ptSignPad');
    if (pad) pad.getContext('2d').clearRect(0, 0, pad.width, pad.height);
    _ptPadInk = false; _ptPadImg = null; _ptSigUrlCache = null;
}
async function ptPadImage(list) {
    const file = list && list[0];
    if (!file) return;
    if (!/^image\/(png|jpeg)$/.test(file.type)) { showToast('Choose a PNG or JPG picture of the signature', 'warning'); return; }
    try {
        const bmp = await createImageBitmap(file);
        const pad = document.getElementById('ptSignPad');
        const k = Math.min(pad.width / bmp.width, pad.height / bmp.height);
        const ctx = pad.getContext('2d');
        ctx.clearRect(0, 0, pad.width, pad.height);
        ctx.drawImage(bmp, (pad.width - bmp.width * k) / 2, (pad.height - bmp.height * k) / 2, bmp.width * k, bmp.height * k);
        if (bmp.close) bmp.close();
        _ptPadImg = pad; _ptPadInk = true; _ptSigUrlCache = null;
    } catch (_) { showToast('That picture could not be opened', 'error'); }
}
// The pad's ink, trimmed, as a PNG (transparent background), with the name
// and date under it when asked. A white background of an uploaded picture is
// made transparent so it does not cover the page's lines.
function ptSignatureCanvas() {
    const pad = document.getElementById('ptSignPad');
    if (!pad || !_ptPadInk) return null;
    const w = pad.width, h = pad.height;
    const data = pad.getContext('2d').getImageData(0, 0, w, h);
    let x0 = w, y0 = h, x1 = -1, y1 = -1;
    const px = data.data;
    for (let y = 0; y < h; y++) for (let x = 0; x < w; x++) {
        const i = (y * w + x) * 4;
        if (px[i + 3] > 16 && !(px[i] > 235 && px[i + 1] > 235 && px[i + 2] > 235)) {
            if (x < x0) x0 = x;
            if (x > x1) x1 = x;
            if (y < y0) y0 = y;
            if (y > y1) y1 = y;
        } else px[i + 3] = 0;
    }
    if (x1 < 0) return null;
    const m = 6;
    x0 = Math.max(0, x0 - m); y0 = Math.max(0, y0 - m); x1 = Math.min(w - 1, x1 + m); y1 = Math.min(h - 1, y1 + m);
    const tmp = document.createElement('canvas'); tmp.width = w; tmp.height = h;
    tmp.getContext('2d').putImageData(data, 0, 0);
    const sw = x1 - x0 + 1, sh = y1 - y0 + 1;
    const stamp = (document.getElementById('ptSignStamp') || {}).checked;
    const who = typeof exportActor === 'function' ? exportActor().name : '';
    const when = typeof toLocalDateTime === 'function' ? toLocalDateTime(Date.now()) : new Date().toLocaleString();
    const lines = stamp ? [who, when].filter(Boolean) : [];
    const fs = Math.max(14, Math.round(sh * 0.16));
    const outW = Math.max(sw, lines.length ? 260 : 0);
    const out = document.createElement('canvas');
    out.width = outW * 2; out.height = (sh + lines.length * (fs + 4) + (lines.length ? 4 : 0)) * 2;
    const ctx = out.getContext('2d');
    ctx.scale(2, 2);
    ctx.drawImage(tmp, x0, y0, sw, sh, (outW - sw) / 2, 0, sw, sh);
    ctx.fillStyle = '#101828'; ctx.textAlign = 'center'; ctx.textBaseline = 'top';
    ctx.font = `${fs}px "Open Sans", Arial, sans-serif`;
    lines.forEach((t, i) => ctx.fillText(String(t).slice(0, 60), outW / 2, sh + 4 + i * (fs + 4)));
    return out;
}
// A line of text as a picture (so any character prints, and rotated pages
// need nothing special). It cannot be copied out of the PDF afterwards.
function ptTextCanvas(text, size, color) {
    const t = String(text || '').trim().slice(0, 200);
    if (!t) return null;
    const px = (Number(size) || 12) * 4;   // 4 px per point: sharp when printed
    const c = document.createElement('canvas');
    const ctx = c.getContext('2d');
    const font = `${px}px "Open Sans", Arial, sans-serif`;
    ctx.font = font;
    c.width = Math.ceil(ctx.measureText(t).width + px * 0.4); c.height = Math.ceil(px * 1.35);
    ctx.font = font; ctx.fillStyle = color || '#101828'; ctx.textBaseline = 'middle';
    ctx.fillText(t, px * 0.2, c.height / 2);
    return c;
}
async function ptEditPicture(list) {
    const file = list && list[0];
    if (!file) return;
    if (!/^image\/(png|jpeg)$/.test(file.type)) { showToast('Choose a PNG or JPG picture', 'warning'); return; }
    try {
        const bmp = await createImageBitmap(file, { imageOrientation: 'from-image' });
        const k = Math.min(1, 1600 / Math.max(bmp.width, bmp.height));
        const c = document.createElement('canvas');
        c.width = Math.round(bmp.width * k); c.height = Math.round(bmp.height * k);
        c.getContext('2d').drawImage(bmp, 0, 0, c.width, c.height);
        if (bmp.close) bmp.close();
        _ptEdPicture = { url: c.toDataURL('image/png'), aspect: c.height / c.width };
        const name = document.getElementById('ptEditPicName'); if (name) name.textContent = file.name;
    } catch (_) { showToast('That picture could not be opened', 'error'); }
}
// What a tap adds, as { url, aspect, what, fw } — or null with the reason shown.
function _ptEdNewImage(previewW) {
    if (_ptEdMode === 'sig') {
        if (!_ptSigUrlCache) { const c = ptSignatureCanvas(); _ptSigUrlCache = c ? { url: c.toDataURL('image/png'), aspect: c.height / c.width } : null; }
        if (!_ptSigUrlCache) { showToast('Draw your signature first', 'warning'); return null; }
        return { ..._ptSigUrlCache, what: 'signature', fw: _ptEdWidth };
    }
    if (_ptEdMode === 'text') {
        const size = Number((document.getElementById('ptEditTextSize') || {}).value) || 12;
        const c = ptTextCanvas((document.getElementById('ptEditText') || {}).value, size, (document.getElementById('ptEditTextColor') || {}).value);
        if (!c) { showToast('Type the text first', 'warning'); return null; }
        // Text keeps its point size: its width on the page is its width in points.
        const pageW = (_ptEdPageWidthPt || 595);
        return { url: c.toDataURL('image/png'), aspect: c.height / c.width, what: 'text', fw: Math.min(1, c.width / 4 / pageW) };
    }
    if (_ptEdMode === 'img') {
        if (!_ptEdPicture) { showToast('Choose a picture first', 'warning'); return null; }
        return { ..._ptEdPicture, what: 'picture', fw: _ptEdWidth };
    }
    return null;
}
let _ptEdPageWidthPt = 595;
async function _ptEdMeasure() {
    try {
        const page = await _ptEd.doc.getPage(_ptEdPage);
        _ptEdPageWidthPt = page.getViewport({ scale: 1 }).width;
    } catch (_) { /* keep the last width */ }
}
async function ptSignPlace(fx, fy) {
    if (!_ptEd) return;
    if (_ptEdMode === 'text') await _ptEdMeasure();
    const box = document.getElementById('ptSignPreview');
    const r = box.getBoundingClientRect();
    const n = _ptEdNewImage(r.width);
    if (!n) return;
    const fh = n.fw * n.aspect * (r.width / (r.height || 1));
    _ptEdMarks.push({ page: _ptEdPage, type: 'img', url: n.url, aspect: n.aspect, what: n.what, fw: n.fw, fh,
        fx: Math.min(1 - n.fw, Math.max(0, fx - n.fw / 2)), fy: Math.min(1 - fh, Math.max(0, fy - fh / 2)) });
    _ptEdSelect(_ptEdMarks.length - 1);
    _ptSignDrawMarks(); _ptSignUi();
}
// Display box (top-left origin, in points) → where pdf-lib draws the item
// (its bottom-left corner in PDF user space) and by how much it turns it, for
// a page shown rotated by `rot` degrees. W/H: the page's unrotated size.
function ptSignPlacement(rot, W, H, du, dv, sw, sh) {
    const b = dv + sh;   // display y of the item's bottom edge
    switch (((rot % 360) + 360) % 360) {
        case 90:  return { x: b, y: du, angle: 90 };
        case 180: return { x: W - du, y: b, angle: 180 };
        case 270: return { x: W - b, y: H - du, angle: 270 };
        default:  return { x: du, y: H - b, angle: 0 };
    }
}
function _ptDataUrlBytes(url) {
    const bin = atob(url.split(',')[1]);
    const u8 = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) u8[i] = bin.charCodeAt(i);
    return u8;
}
// The page as PDF.js shows it, white boxes burnt in, as a JPEG.
async function _ptBurnPage(pageNo, whites) {
    const page = await _ptEd.doc.getPage(pageNo);
    const vp1 = page.getViewport({ scale: 1 });
    const vp = page.getViewport({ scale: PT_BURN_DPI / 72 });
    const c = document.createElement('canvas');
    c.width = Math.ceil(vp.width); c.height = Math.ceil(vp.height);
    const ctx = c.getContext('2d');
    ctx.fillStyle = '#fff'; ctx.fillRect(0, 0, c.width, c.height);
    await page.render({ canvasContext: ctx, viewport: vp }).promise;
    page.cleanup();
    ctx.fillStyle = '#fff';
    whites.forEach(m => ctx.fillRect(m.fx * c.width, m.fy * c.height, m.fw * c.width, m.fh * c.height));
    const blob = await new Promise(r => c.toBlob(r, 'image/jpeg', 0.85));
    c.width = c.height = 0;
    return { jpg: new Uint8Array(await blob.arrayBuffer()), w: vp1.width, h: vp1.height };
}
async function ptSignBuild(opts) {
    const burn = !!(opts && opts.burn);
    const { PDFDocument, degrees, rgb } = await loadPdfLib();
    const doc = await _ptLoadSource(PDFDocument, _ptEd.bytes);
    const images = new Map();
    const byPage = new Map();
    _ptEdMarks.forEach(m => { if (!byPage.has(m.page)) byPage.set(m.page, []); byPage.get(m.page).push(m); });
    const burnt = [];
    for (const [pageNo, marks] of byPage) {
        let pg = doc.getPage(pageNo - 1);
        const whites = marks.filter(m => m.type === 'white');
        if (burn && whites.length) {
            // Replace the page with its picture: what was under the boxes is gone from the file.
            const b = await _ptBurnPage(pageNo, whites);
            const img = await doc.embedJpg(b.jpg);
            doc.removePage(pageNo - 1);
            pg = doc.insertPage(pageNo - 1, [b.w, b.h]);
            pg.drawImage(img, { x: 0, y: 0, width: b.w, height: b.h });
            burnt.push(pageNo);
        }
        const box = pg.getCropBox();
        const rot = pg.getRotation().angle || 0;
        const turned = rot % 180 !== 0;
        const Wd = turned ? box.height : box.width, Hd = turned ? box.width : box.height;
        for (const m of marks) {
            if (m.type === 'white') {
                if (burnt.includes(pageNo)) continue;
                const sw = m.fw * Wd, sh = m.fh * Hd;
                const p = ptSignPlacement(rot, box.width, box.height, m.fx * Wd, m.fy * Hd, sw, sh);
                pg.drawRectangle({ x: box.x + p.x, y: box.y + p.y, width: sw, height: sh, color: rgb(1, 1, 1), rotate: degrees(p.angle) });
                continue;
            }
            if (!images.has(m.url)) images.set(m.url, await doc.embedPng(_ptDataUrlBytes(m.url)));
            const sw = m.fw * Wd, sh = sw * m.aspect;
            const p = ptSignPlacement(rot, box.width, box.height, m.fx * Wd, m.fy * Hd, sw, sh);
            pg.drawImage(images.get(m.url), { x: box.x + p.x, y: box.y + p.y, width: sw, height: sh, rotate: degrees(p.angle) });
        }
    }
    return { bytes: await doc.save(), pages: doc.getPageCount(), burnt };
}
async function ptSignSave() {
    if (_ptBusy || !_ptEd || !_ptEdMarks.length) return;
    const burn = !!(document.getElementById('ptEditBurn') || {}).checked && _ptEdMarks.some(m => m.type === 'white');
    _ptBusy = true; _ptSignUi();
    try {
        const r = await ptSignBuild({ burn });
        const signed = _ptEdMarks.some(m => m.what === 'signature');
        const file = otFileName(signed ? 'PDF-Sign' : 'PDF-Edit', { ext: 'pdf' });
        _ptDownload(r.bytes, file);
        recordExport({ area: `PDF Tools - ${signed ? 'Sign' : 'Edit'}`, file, rows: _ptEdMarks.length, filtered: false });
        showToast(`${file} — ${_ptEdMarks.length} item${_ptEdMarks.length === 1 ? '' : 's'}${r.burnt.length ? `; page ${r.burnt.join(', ')} turned into a picture` : ''}`, 'success');
    } catch (e) {
        showToast(_ptFailMessage(e), 'error');
        if (typeof reportClientError === 'function') reportClientError('warn', `PDF edit failed: ${(e && e.message) || e}`, '', '');
    } finally { _ptBusy = false; _ptSignUi(); }
}

document.addEventListener('DOMContentLoaded', _ptInitDnD);

__otPartLoaded('pdf-tools');
