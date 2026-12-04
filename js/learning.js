// @part learning — Learning Center: PDFs and videos for the team
// ============================================================
// LEARNING CENTER (2.12.0) — PDFs first
// ------------------------------------------------------------
// Manuals, SOPs and guides. Every active account reads; 'learning' edit adds
// and removes material. A PDF is either uploaded — on the Spark plan stored
// in Firestore as base64 pieces (learningFiles/<fileId>__<n>), so it is only
// readable signed in — or a link (a Google Drive file opens inside the page).
// file.storage says where an upload lives: 'firestore' now; 'storage' is the
// slot for Cloud Storage once the project is on Blaze (loadLearningPdfBytes).
// PDFs are drawn with PDF.js (vendor/pdfjs), loaded on first use, because
// phones (Android) do not show a PDF inside a page. E-books (EPUB, MOBI,
// AZW3 — 2.12.2) are shown with foliate-js (vendor/foliate), whose book
// frames are sandboxed without scripts, so a book cannot run code here.
// ============================================================
let learningItems = [];
let cloudLearningUnsub = null;
let cloudModels3dUnsub = null;   // 2.44.0: 3D Models (models3d.js)
let cloudBastUnsub = null;       // 2.46.0: BAST (bast.js)
let _lcCategory = '';
const LEARN_DEFAULT_CATEGORIES = ['Precision Agriculture', 'Heavy Equipment', 'Safety (K3)', 'Dashboard How-to', 'General'];
const LEARN_MAX_BYTES = 15 * 1024 * 1024;       // files kept in Firestore pieces (Spark fallback)
const LEARN_CLOUD_MAX = { doc: 100 * 1024 * 1024, video: 500 * 1024 * 1024 };   // 2.13.0: Cloud Storage
const LEARN_CHUNK_BYTES = 700 * 1024;          // base64 of this stays under Firestore's 1 MiB per document
const _lcBytesCache = new Map();               // fileId -> Uint8Array, this session

function learnCategories() { return masterListActive('learnCategory') ? masterLists.learnCategory.slice() : LEARN_DEFAULT_CATEGORIES.slice(); }
function canEditLearning() { return hasAccess('learning', 'edit'); }
function applyLearningSnapshot(docs) {
    learningItems = (docs || []).slice().sort((a, b) => (b.updatedAt || b.createdAt || 0) - (a.updatedAt || a.createdAt || 0));
    if (currentView === 'learning') renderLearningView();
}
// The kind of an uploaded file, from its first bytes (not its name).
function detectLearnFormat(bytes, name) {
    const head = s => String.fromCharCode(...bytes.subarray(s.start, s.end));
    if (head({ start: 0, end: 5 }) === '%PDF-') return 'pdf';
    if (head({ start: 0, end: 4 }) === 'PK\u0003\u0004' && /\.epub$/i.test(name || '')) return 'epub';
    if (bytes.length > 68 && head({ start: 60, end: 68 }) === 'BOOKMOBI') return 'mobi';
    // 2.13.0: MP4 / MOV ("ftyp" box) and WebM (EBML header).
    if (bytes.length > 12 && head({ start: 4, end: 8 }) === 'ftyp' && /\.(mp4|m4v|mov)$/i.test(name || '')) return 'video';
    if (bytes.length > 4 && bytes[0] === 0x1A && bytes[1] === 0x45 && bytes[2] === 0xDF && bytes[3] === 0xA3 && /\.webm$/i.test(name || '')) return 'video';
    return '';
}
function learnVideoMime(name) {
    return /\.webm$/i.test(name) ? 'video/webm' : /\.mov$/i.test(name) ? 'video/quicktime' : 'video/mp4';
}
const LEARN_FORMAT_LABEL = { pdf: 'PDF', epub: 'EPUB', mobi: 'MOBI', video: 'Video' };
// 2.43.0: only a known format — the value lands in a class name and picks the reader.
function learnFormatOf(item) { const f = item && item.file && item.file.format; return Object.prototype.hasOwnProperty.call(LEARN_FORMAT_LABEL, f) ? f : 'pdf'; }
function lcFmtSize(n) {
    n = Number(n) || 0;
    return n >= 1048576 ? `${(n / 1048576).toFixed(1)} MB` : `${Math.max(1, Math.round(n / 1024))} KB`;
}
// "https://drive.google.com/file/d/<id>/view?usp=…" -> its embeddable preview.
function driveFileId(url) {
    const m = String(url || '').match(/^https:\/\/drive\.google\.com\/(?:file\/d\/|open\?id=)([A-Za-z0-9_-]{10,})/);
    return m ? m[1] : '';
}

function renderLearningView() {
    const cats = learnCategories();
    const inUse = [...new Set(learningItems.map(i => i.category).filter(Boolean))];
    const all = [...new Set(cats.concat(inUse))];
    if (_lcCategory && !all.includes(_lcCategory)) _lcCategory = '';
    const catBox = document.getElementById('lcCats');
    if (catBox) catBox.innerHTML = ['', ...all].map(c => {
        const n = c ? learningItems.filter(i => i.category === c).length : learningItems.length;
        return `<button type="button" class="lc-cat" aria-pressed="${c === _lcCategory}" onclick="_lcCategory = ${jsArg(c)}; renderLearningView()">${escapeHtml(c || 'All')} <span>${n}</span></button>`;
    }).join('');
    const q = (document.getElementById('lcSearch')?.value || '').toLowerCase().trim();
    const rows = learningItems.filter(i => (!_lcCategory || i.category === _lcCategory)
        && (!q || `${i.title} ${i.description || ''} ${i.category || ''}`.toLowerCase().includes(q)));
    const cnt = document.getElementById('lcCount');
    if (cnt) cnt.textContent = `${rows.length} material${rows.length === 1 ? '' : 's'}`;
    const grid = document.getElementById('lcGrid');
    if (!grid) return;
    if (!rows.length) {
        grid.innerHTML = `<p class="lc-empty">${learningItems.length ? 'Nothing matches.'
            : `No material yet.${canEditLearning() ? ' Use <strong>Add material</strong> to upload the first PDF.' : ''}`}</p>`;
        return;
    }
    const week = Date.now() - 7 * 86400000;
    const canEdit = canEditLearning();
    grid.innerHTML = rows.map(i => {
        const up = i.source === 'upload';
        const fmt = LEARN_FORMAT_LABEL[learnFormatOf(i)] || 'PDF';
        const meta = up ? `${fmt} · ${lcFmtSize(i.file && i.file.size)}` : (driveFileId(i.url) ? 'Google Drive' : 'Link');
        return `<article class="lc-item">
            <button type="button" class="lc-item__open" onclick="openLearningItem(${jsArg(i.id)})" aria-label="Open ${escapeHtml(i.title)}">
                <span class="lc-item__icon lc-item__icon--${up ? learnFormatOf(i) : 'link'}" aria-hidden="true">${up ? fmt : '↗'}</span>
                <span class="lc-item__body">
                    <span class="lc-item__cat">${escapeHtml(i.category || 'General')}${(i.createdAt || 0) > week ? ' <span class="lc-new">New</span>' : ''}</span>
                    <strong class="lc-item__title">${escapeHtml(i.title)}</strong>
                    ${i.description ? `<span class="lc-item__desc">${escapeHtml(i.description)}</span>` : ''}
                    <span class="lc-item__meta">${escapeHtml(meta)}${i.createdBy ? ' · ' + escapeHtml(shortActor(i.createdBy)) : ''}</span>
                </span>
            </button>
            ${canEdit ? `<div class="lc-item__acts">
                <button type="button" class="btn btn-secondary btn-sm" onclick="openLearningViews(${jsArg(i.id)})" title="Who opened this material">Seen by</button>
                <button type="button" class="btn btn-secondary btn-sm" onclick="editLearningItem(${jsArg(i.id)})">Edit</button>
                <button type="button" class="btn btn-secondary btn-sm" onclick="deleteLearningItem(${jsArg(i.id)})" aria-label="Delete ${escapeHtml(i.title)}">Delete</button>
            </div>` : ''}
        </article>`;
    }).join('');
}

// ---- Add / edit ----
function _lcFillCategories(keep) {
    const sel = document.getElementById('lcCategory');
    const list = learnCategories();
    if (keep && !list.includes(keep)) list.push(keep);
    sel.innerHTML = list.map(c => `<option value="${escapeHtml(c)}">${escapeHtml(c)}</option>`).join('');
    sel.value = keep || _lcCategory || list[0] || '';
}
function _lcSource() { return document.querySelector('input[name="lcSource"]:checked')?.value || 'upload'; }
function syncLearningSource() {
    const up = _lcSource() === 'upload';
    // style.display, not [hidden]: .form-group sets its own display.
    document.getElementById('lcUploadGroup').style.display = up ? '' : 'none';
    document.getElementById('lcLinkGroup').style.display = up ? 'none' : '';
}
// Categories are the master list 'learnCategory' (Master lists -> Learning
// Categories); this opens that tab straight from the page or the form.
function manageLearningCategories() {
    if (!canEditMasterList('learnCategory')) { showToast('You do not have edit access to the Learning Center', 'warning'); return; }
    if (document.getElementById('lcModal').classList.contains('open')) closeLearningForm(true);
    openMasterLists('learnCategory');
}
function syncLearningFileInfo() {
    const f = document.getElementById('lcFile').files[0];
    const id = document.getElementById('lcId').value;
    const cur = id && learningItems.find(x => x.id === id);
    document.getElementById('lcFileInfo').textContent = f ? `${f.name} · ${lcFmtSize(f.size)}`
        : cur && cur.source === 'upload' && cur.file ? `Current file: ${cur.file.name} · ${lcFmtSize(cur.file.size)} — choose a file only to replace it` : '';
}
function _lcProgress(pct, text) {
    const box = document.getElementById('lcProgress');
    box.hidden = pct == null;
    if (pct == null) return;
    document.getElementById('lcProgressBar').style.width = `${Math.round(pct)}%`;
    document.getElementById('lcProgressText').textContent = text || '';
}
function showAddLearningForm() {
    if (!requireEdit('learning')) return;
    document.getElementById('lcForm').reset();
    document.getElementById('lcId').value = '';
    document.getElementById('lcModalTitle').textContent = 'Add material';
    _lcFillCategories('');
    syncLearningSource(); syncLearningFileInfo(); _lcProgress(null);
    document.getElementById('lcModal').classList.add('open');
}
function editLearningItem(id) {
    if (!requireEdit('learning')) return;
    const i = learningItems.find(x => x.id === id);
    if (!i) return;
    document.getElementById('lcForm').reset();
    document.getElementById('lcId').value = id;
    document.getElementById('lcModalTitle').textContent = 'Edit material';
    document.getElementById('lcTitle').value = i.title || '';
    document.getElementById('lcDesc').value = i.description || '';
    document.getElementById('lcUrl').value = i.url || '';
    _lcFillCategories(i.category || '');
    document.querySelector(`input[name="lcSource"][value="${i.source === 'link' ? 'link' : 'upload'}"]`).checked = true;
    syncLearningSource(); syncLearningFileInfo(); _lcProgress(null);
    document.getElementById('lcModal').classList.add('open');
}
function closeLearningForm(force) {
    if (!force && document.getElementById('lcSaveBtn').disabled) return;   // upload running
    document.getElementById('lcModal').classList.remove('open');
}
function _bytesToBase64(bytes) {
    let s = '';
    for (let i = 0; i < bytes.length; i += 0x8000) s += String.fromCharCode.apply(null, bytes.subarray(i, i + 0x8000));
    return btoa(s);
}
async function saveLearningItem(event) {
    if (event) event.preventDefault();
    if (!requireEdit('learning')) return;
    const id = document.getElementById('lcId').value;
    const existing = id ? learningItems.find(x => x.id === id) : null;
    const title = _toolNorm(document.getElementById('lcTitle').value);
    if (!title) { showToast('Give the material a title', 'warning'); return; }
    const source = _lcSource();
    const rec = {
        ...(existing || {}),
        id: id || 'lc_' + generateId(),
        title,
        category: document.getElementById('lcCategory').value || 'General',
        description: (document.getElementById('lcDesc').value || '').trim(),
        source,
        updatedAt: Date.now(),
        createdAt: existing ? (existing.createdAt || Date.now()) : Date.now(),
        createdBy: existing ? (existing.createdBy || '') : ((currentUser && currentUser.email) || '')
    };
    const file = document.getElementById('lcFile').files[0];
    let oldChunks = null;
    if (source === 'link') {
        const url = (document.getElementById('lcUrl').value || '').trim();
        if (!/^https:\/\/\S+$/i.test(url)) { showToast('Paste a link that starts with https://', 'warning'); return; }
        rec.url = url;
        if (existing && existing.file) oldChunks = existing.file;
        delete rec.file;
    } else {
        rec.url = '';
        if (!file && !(existing && existing.file)) { showToast('Choose a file', 'warning'); return; }
        if (file) {
            if (!/\.(pdf|epub|mobi|azw3?|mp4|m4v|mov|webm)$/i.test(file.name)) { showToast('Only PDF, EPUB, MOBI, AZW3 or video (MP4, MOV, WebM) files', 'warning'); return; }
            const btn = document.getElementById('lcSaveBtn');
            btn.disabled = true;
            try {
                const format = detectLearnFormat(new Uint8Array(await file.slice(0, 128).arrayBuffer()), file.name);
                if (!format) { showToast('That file is not a valid PDF, EPUB, MOBI/AZW3 or MP4/MOV/WebM video', 'warning'); return; }
                const limit = LEARN_CLOUD_MAX[format === 'video' ? 'video' : 'doc'];
                if (file.size > limit) { showToast(`That file is ${lcFmtSize(file.size)} — the limit is ${lcFmtSize(limit)}. Put it on Google Drive and use Link.`, 'warning'); return; }
                const fileId = 'f_' + generateId();
                // 2.13.0: Cloud Storage first. Should it refuse (not set up,
                // rules not published), a file small enough still goes into
                // Firestore pieces as before.
                let cloudErr = null;
                if (window.cloud && window.cloud.uploadLearningFile) {
                    const safe = file.name.replace(/[^\w.\-]+/g, '_').slice(-80) || 'file';
                    const path = `learning/${fileId}/${safe}`;
                    const contentType = format === 'video' ? learnVideoMime(file.name) : (LEARN_MIME[format] || 'application/octet-stream');
                    try {
                        _lcProgress(0, 'Uploading 0%…');
                        await window.cloud.uploadLearningFile(path, file, contentType,
                            f => _lcProgress(f * 100, `Uploading ${Math.round(f * 100)}% of ${lcFmtSize(file.size)}…`));
                        if (existing && existing.file) oldChunks = existing.file;
                        rec.file = { id: fileId, name: file.name, size: file.size, storage: 'cloud', path, format, contentType };
                    } catch (err) { cloudErr = err; console.warn('[learning] Cloud Storage upload failed:', err); }
                } else cloudErr = new Error('Cloud Storage not available');
                if (cloudErr && (format === 'video' || file.size > LEARN_MAX_BYTES)) {
                    showToast(/unauthorized|permission/i.test(String(cloudErr.code || cloudErr.message))
                        ? 'Refused by Cloud Storage — publish storage.rules and check your Learning Center access'
                        : 'Upload failed — check the signal and try again (Cloud Storage must be set up for videos and files over 15 MB)', 'error');
                    _lcProgress(null);
                    return;
                }
                if (cloudErr) {
                const bytes = new Uint8Array(await file.arrayBuffer());
                const chunks = Math.ceil(bytes.length / LEARN_CHUNK_BYTES);
                for (let n = 0; n < chunks; n++) {
                    _lcProgress(n / chunks * 100, `Uploading ${n + 1} of ${chunks}…`);
                    await window.cloud.saveLearningChunk(fileId, n, _bytesToBase64(bytes.subarray(n * LEARN_CHUNK_BYTES, (n + 1) * LEARN_CHUNK_BYTES)));
                }
                _lcBytesCache.set(fileId, bytes);
                if (existing && existing.file) oldChunks = existing.file;
                rec.file = { id: fileId, name: file.name, size: bytes.length, chunks, storage: 'firestore', format };
                }
                _lcProgress(100, 'Saving…');
            } catch (err) {
                console.error('[learning] upload failed:', err);
                showToast(err && err.code === 'permission-denied'
                    ? 'Refused by the server — publish the latest firestore.rules (Learning Center) and check your access'
                    : 'Upload failed — check the signal and try again', 'error');
                _lcProgress(null);
                return;
            } finally {
                btn.disabled = false;
            }
        }
    }
    try {
        await window.cloud.saveLearningItem(rec);
    } catch (err) {
        console.error('[learning] save failed:', err);
        showToast(err && err.code === 'permission-denied' ? 'Refused by the server — publish the latest firestore.rules (Learning Center)' : 'Failed to save the material', 'error');
        return;
    }
    if (oldChunks) _lcDropFile(oldChunks).catch(e => console.warn('[learning] old file not removed:', e));
    const i = learningItems.findIndex(x => x.id === rec.id);
    if (i >= 0) learningItems[i] = rec; else learningItems.unshift(rec);
    logEvent({ action: existing ? 'update' : 'create', unitName: `[Learning] ${rec.title}`, field: 'Material', before: '', after: rec.source === 'upload' ? (rec.file && rec.file.name) || 'PDF' : rec.url });
    _lcProgress(null);
    closeLearningForm(true);
    renderLearningView();
    showToast(existing ? 'Material updated' : 'Material added', 'success');
}
// Removes a stored file, wherever it lives.
async function _lcDropFile(f) {
    if (!f || !f.id) return;
    if (f.storage === 'firestore') return window.cloud.deleteLearningChunks(f.id, f.chunks || 0);
    if (f.storage === 'cloud' && f.path && window.cloud.deleteLearningFile) return window.cloud.deleteLearningFile(f.path);
}
async function deleteLearningItem(id) {
    if (!requireEdit('learning')) return;
    const i = learningItems.find(x => x.id === id);
    if (!i || !confirm(`Delete "${i.title}" from the Learning Center?`)) return;
    try {
        await window.cloud.deleteLearningItem(id);
        if (i.file) await _lcDropFile(i.file).catch(e => console.warn('[learning] file not removed:', e));
        learningItems = learningItems.filter(x => x.id !== id);
        logEvent({ action: 'delete', unitName: `[Learning] ${i.title}`, field: 'Material', before: i.title, after: '' });
        renderLearningView();
        showToast('Material deleted', 'success');
    } catch (err) {
        console.error('[learning] delete failed:', err);
        showToast('Failed to delete the material', 'error');
    }
}

// ---- Reading ----
let _lcDoc = null, _lcScale = 1, _lcBytes = null, _lcName = '', _lcRenderGen = 0, _lcUrl = '';
// Where an uploaded PDF's bytes come from. 'storage' is filled in when the
// project moves to Blaze and files go to Cloud Storage.
async function loadLearningPdfBytes(item, onProgress) {
    const f = item.file || {};
    if (_lcBytesCache.has(f.id)) return _lcBytesCache.get(f.id);
    if (f.storage === 'cloud') return _lcFetchCloud(f, onProgress);
    if (f.storage !== 'firestore') throw new Error('This file is stored somewhere this version cannot read yet');
    let done = 0;
    const parts = await Promise.all(Array.from({ length: f.chunks || 0 }, (_, n) =>
        window.cloud.getLearningChunk(f.id, n).then(b64 => { done++; if (onProgress) onProgress(done / f.chunks); return b64; })));
    if (parts.some(p => p == null)) throw new Error('Part of the file is missing');
    const pieces = parts.map(b64 => { const s = atob(b64); const a = new Uint8Array(s.length); for (let i = 0; i < s.length; i++) a[i] = s.charCodeAt(i); return a; });
    const out = new Uint8Array(pieces.reduce((n, p) => n + p.length, 0));
    let o = 0; pieces.forEach(p => { out.set(p, o); o += p.length; });
    _lcBytesCache.set(f.id, out);
    return out;
}
// 2.13.0: a Cloud Storage file, read through its download URL. Reading the
// bytes needs the bucket's CORS set for this site; without it the error says
// so and the viewer offers the file in a new tab instead.
async function _lcFetchCloud(f, onProgress) {
    const url = await window.cloud.learningFileUrl(f.path);
    _lcUrl = url;
    let res;
    try { res = await fetch(url); }
    catch (err) { const e = new Error('Blocked reading the file (CORS)'); e.code = 'lc/cors'; e.url = url; throw e; }
    if (!res.ok) { const e = new Error(`HTTP ${res.status}`); e.url = url; throw e; }
    const total = Number(res.headers.get('content-length')) || f.size || 0;
    let out;
    if (res.body && res.body.getReader && total) {
        const reader = res.body.getReader();
        out = new Uint8Array(total);
        let at = 0;
        for (;;) {
            const { done, value } = await reader.read();
            if (done) break;
            if (at + value.length > out.length) { const bigger = new Uint8Array(Math.max(out.length * 2, at + value.length)); bigger.set(out); out = bigger; }
            out.set(value, at); at += value.length;
            if (onProgress) onProgress(Math.min(1, at / total));
        }
        out = out.subarray(0, at);
    } else out = new Uint8Array(await res.arrayBuffer());
    _lcBytesCache.set(f.id, out);
    return out;
}
function _lcOpenFailHtml(err, what) {
    const url = (err && err.url) || _lcUrl;
    return `<p class="lc-loading">Could not open this ${what}${navigator.onLine ? '' : ' — it needs a signal the first time'}.${
        url ? `<br><a class="btn btn-secondary btn-sm lc-openext" href="${escapeHtml(url)}" target="_blank" rel="noopener">Open the file in a new tab</a>` : ''}</p>`;
}
let _pdfjsLoading = null;
function loadPdfJs() {
    if (window.pdfjsLib) return Promise.resolve(window.pdfjsLib);
    if (!_pdfjsLoading) _pdfjsLoading = new Promise((resolve, reject) => {
        const s = document.createElement('script');
        s.src = 'vendor/pdfjs/pdf.min.js';
        s.onload = () => {
            if (!window.pdfjsLib) { reject(new Error('PDF.js missing')); return; }
            window.pdfjsLib.GlobalWorkerOptions.workerSrc = 'vendor/pdfjs/pdf.worker.min.js';
            resolve(window.pdfjsLib);
        };
        s.onerror = () => { _pdfjsLoading = null; reject(new Error('PDF.js failed to load')); };
        document.head.appendChild(s);
    });
    return _pdfjsLoading;
}
// mode: 'pdf' (zoom), 'book' (pages + text size), or '' (Drive preview).
function _lcSetTools(mode) {
    ['lcZoomOut', 'lcZoomIn', 'lcZoomLabel'].forEach(id => { document.getElementById(id).hidden = !mode || mode === 'video'; });
    document.getElementById('lcDownload').hidden = !mode;
    ['lcPrev', 'lcNext'].forEach(id => { document.getElementById(id).hidden = mode !== 'book'; });
    document.getElementById('lcZoomOut').title = mode === 'book' ? 'Smaller text' : 'Zoom out';
    document.getElementById('lcZoomIn').title = mode === 'book' ? 'Larger text' : 'Zoom in';
    document.getElementById('lcZoomOut').textContent = mode === 'book' ? 'A−' : '−';
    document.getElementById('lcZoomIn').textContent = mode === 'book' ? 'A+' : '+';
}
async function openLearningItem(id) {
    const i = learningItems.find(x => x.id === id);
    if (!i) return;
    // 2.19.0: who opened what, for training records.
    if (window.cloud && window.cloud.recordLearningView) {
        const who = { name: (currentUserDoc && currentUserDoc.displayName) || (currentUser && currentUser.displayName) || '', email: (currentUser && currentUser.email) || '' };
        window.cloud.recordLearningView(id, who).catch(err => console.warn('[learning] view not recorded:', err && err.code));
    }
    if (i.source === 'link') {
        const fid = driveFileId(i.url);
        if (!fid) { window.open(i.url, '_blank', 'noopener'); return; }
        document.getElementById('lcViewerTitle').textContent = i.title;
        _lcSetTools('');
        document.getElementById('lcViewerBody').innerHTML = `<iframe class="lc-frame" src="https://drive.google.com/file/d/${encodeURIComponent(fid)}/preview" title="${escapeHtml(i.title)}" allow="autoplay"></iframe>
            <p class="lc-hint">Not showing? <a href="${escapeHtml(i.url)}" target="_blank" rel="noopener">Open it in Google Drive</a> — the file must be shared with your Google account or "anyone with the link".</p>`;
        document.getElementById('lcViewer').classList.add('open');
        return;
    }
    const gen = ++_lcRenderGen;
    _lcDoc = null; _lcBytes = null; _lcBook = null; _lcUrl = ''; _lcName = (i.file && i.file.name) || `${i.title}.pdf`;
    document.getElementById('lcViewerTitle').textContent = i.title;
    document.getElementById('lcZoomLabel').textContent = '';
    _lcFont = 100;
    _lcSetTools('');
    if (learnFormatOf(i) === 'video') { openLearningVideo(i, gen); return; }
    if (learnFormatOf(i) !== 'pdf') { openLearningBook(i, gen); return; }
    const body = document.getElementById('lcViewerBody');
    body.innerHTML = '<p class="lc-loading" id="lcLoading">Opening…</p>';
    document.getElementById('lcViewer').classList.add('open');
    try {
        const [lib, bytes] = await Promise.all([loadPdfJs(), loadLearningPdfBytes(i, p => {
            const el = document.getElementById('lcLoading'); if (el) el.textContent = `Loading ${Math.round(p * 100)}%…`;
        })]);
        if (gen !== _lcRenderGen) return;
        _lcBytes = bytes;
        // A copy: PDF.js takes ownership of the buffer it is given.
        _lcDoc = await lib.getDocument({ data: bytes.slice(), isEvalSupported: false, disableFontFace: false }).promise;
        if (gen !== _lcRenderGen) return;
        const first = await _lcDoc.getPage(1);
        const vw = first.getViewport({ scale: 1 }).width;
        _lcScale = Math.max(0.5, Math.min(2, (body.clientWidth - 24) / vw));
        _lcSetTools('pdf');
        await _lcRender(gen);
    } catch (err) {
        console.error('[learning] open failed:', err);
        if (gen === _lcRenderGen) body.innerHTML = _lcOpenFailHtml(err, 'PDF');
    }
}
async function _lcRender(gen) {
    const body = document.getElementById('lcViewerBody');
    document.getElementById('lcZoomLabel').textContent = `${Math.round(_lcScale * 100)}%`;
    body.innerHTML = '';
    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    for (let n = 1; n <= _lcDoc.numPages; n++) {
        if (gen !== _lcRenderGen) return;
        const page = await _lcDoc.getPage(n);
        const vp = page.getViewport({ scale: _lcScale });
        const canvas = document.createElement('canvas');
        canvas.className = 'lc-page';
        canvas.width = Math.floor(vp.width * dpr); canvas.height = Math.floor(vp.height * dpr);
        canvas.style.width = `${Math.floor(vp.width)}px`; canvas.style.height = `${Math.floor(vp.height)}px`;
        canvas.setAttribute('aria-label', `Page ${n} of ${_lcDoc.numPages}`);
        body.appendChild(canvas);
        await page.render({ canvasContext: canvas.getContext('2d'), viewport: vp, transform: dpr !== 1 ? [dpr, 0, 0, dpr, 0, 0] : null }).promise;
    }
}
// ---- Who opened a material (2.19.0) ----
// Learning editors see who opened it and when; the Super Admin also sees the
// active accounts that have not opened it yet.
async function openLearningViews(id) {
    const i = learningItems.find(x => x.id === id);
    if (!i || !canEditLearning()) return;
    if (isOwner()) ensureUsersSubscription();
    document.getElementById('lcViewsTitle').textContent = i.title;
    const box = document.getElementById('lcViewsList');
    box.innerHTML = '<p class="lc-loading">Loading…</p>';
    document.getElementById('lcViewsModal').classList.add('open');
    let views = [];
    try { views = window.cloud && window.cloud.listLearningViews ? await window.cloud.listLearningViews(id) : []; }
    catch (err) { box.innerHTML = `<p class="lc-loading">Could not load${err && err.code === 'permission-denied' ? ' — publish the latest firestore.rules' : ''}.</p>`; return; }
    const seen = new Set(views.map(v => v.uid));
    const notYet = isOwner() ? (allUsers || []).filter(u => u.status === 'active' && !seen.has(u.uid)) : [];
    const row = v => `<li class="lcv-row"><span class="lcv-row__who"><strong>${escapeHtml(v.name || v.email || v.uid)}</strong>${v.name && v.email ? `<small>${escapeHtml(v.email)}</small>` : ''}</span>
        <span class="lcv-row__when">${escapeHtml(toLocalDateTime(v.lastAt || 0))}${v.count > 1 ? ` · ${v.count}×` : ''}<small>first ${escapeHtml(toLocalDateTime(v.firstAt || 0))}</small></span></li>`;
    box.innerHTML = `<h4 class="notif-title">Opened · ${views.length}</h4>
        ${views.length ? `<ul class="lcv-list">${views.map(row).join('')}</ul>` : '<p class="notif-desc">Nobody has opened it yet.</p>'}
        ${isOwner() ? `<h4 class="notif-title" style="margin-top:14px">Not opened yet · ${notYet.length}</h4>
            ${notYet.length ? `<ul class="lcv-list">${notYet.map(u => `<li class="lcv-row"><span class="lcv-row__who"><strong>${escapeHtml(u.displayName || u.email || u.uid)}</strong>${u.displayName && u.email ? `<small>${escapeHtml(u.email)}</small>` : ''}</span></li>`).join('')}</ul>` : '<p class="notif-desc">Everyone has opened it.</p>'}` : ''}`;
}
function closeLearningViews() { document.getElementById('lcViewsModal').classList.remove('open'); }

// ---- E-books: EPUB / MOBI / AZW3 with foliate-js (2.12.2) ----
let _lcBook = null, _lcFont = 100;
const LEARN_MIME = { pdf: 'application/pdf', epub: 'application/epub+zip', mobi: 'application/x-mobipocket-ebook' };
function _lcBookCss() {
    return `html { color-scheme: light; } body { font-size: ${_lcFont}% !important; line-height: 1.55; }
        img, svg { max-width: 100%; height: auto; }`;
}
function lcSafeExternal(href) { return typeof href === 'string' && /^https?:\/\/[^\s]+$/i.test(href.trim()); }
async function openLearningBook(item, gen) {
    const body = document.getElementById('lcViewerBody');
    body.innerHTML = '<p class="lc-loading" id="lcLoading">Opening…</p>';
    document.getElementById('lcViewer').classList.add('open');
    try {
        // import() in a classic script resolves against the SCRIPT's URL, not the page's;
        // anchored to the page so it keeps working from js/ once this code is a part.
        const [, bytes] = await Promise.all([import(new URL('vendor/foliate/view.js', document.baseURI).href), loadLearningPdfBytes(item, p => {
            const el = document.getElementById('lcLoading'); if (el) el.textContent = `Loading ${Math.round(p * 100)}%…`;
        })]);
        if (gen !== _lcRenderGen) return;
        _lcBytes = bytes;
        body.innerHTML = '';
        body.classList.add('lc-viewer__body--book');
        const view = document.createElement('foliate-view');
        view.className = 'lc-book';
        // 2.43.0: a link inside the book opens only as a web page (http/https), in a
        // separate tab that cannot reach this one. A javascript: link used to run here.
        view.addEventListener('external-link', e => {
            e.preventDefault();
            const href = e.detail && e.detail.href;
            if (lcSafeExternal(href)) window.open(href, '_blank', 'noopener,noreferrer');
        });
        body.appendChild(view);
        await view.open(new File([bytes], (item.file && item.file.name) || 'book.epub', { type: LEARN_MIME[learnFormatOf(item)] || '' }));
        if (gen !== _lcRenderGen) return;
        _lcBook = view;
        view.renderer.setAttribute('flow', 'paginated');
        view.renderer.setAttribute('max-inline-size', '720px');
        view.renderer.setStyles?.(_lcBookCss());
        view.addEventListener('relocate', e => {
            const f = e.detail && typeof e.detail.fraction === 'number' ? e.detail.fraction : null;
            if (f != null) document.getElementById('lcZoomLabel').textContent = `${Math.round(f * 100)}%`;
        });
        document.getElementById('lcZoomLabel').textContent = '0%';
        _lcSetTools('book');
        await view.renderer.next();
    } catch (err) {
        console.error('[learning] e-book open failed:', err);
        if (gen === _lcRenderGen) body.innerHTML = err && err.url ? _lcOpenFailHtml(err, 'e-book')
            : `<p class="lc-loading">Could not open this e-book${navigator.onLine ? ' — it may be protected (DRM) or damaged' : ' — it needs a signal the first time'}.</p>`;
    }
}
// ---- Video (2.13.0): streamed straight from Cloud Storage ----
async function openLearningVideo(item, gen) {
    const body = document.getElementById('lcViewerBody');
    body.innerHTML = '<p class="lc-loading">Opening…</p>';
    document.getElementById('lcViewer').classList.add('open');
    try {
        const url = await window.cloud.learningFileUrl(item.file.path);
        if (gen !== _lcRenderGen) return;
        _lcUrl = url;
        body.innerHTML = '';
        body.classList.add('lc-viewer__body--video');
        const v = document.createElement('video');
        v.className = 'lc-video';
        v.controls = true; v.playsInline = true; v.preload = 'metadata';
        v.setAttribute('controlsList', 'nodownload');
        v.src = url;
        v.addEventListener('error', () => { if (gen === _lcRenderGen) body.innerHTML = _lcOpenFailHtml({ url }, 'video — this browser may not play its format'); });
        body.appendChild(v);
        _lcSetTools('video');
    } catch (err) {
        console.error('[learning] video open failed:', err);
        if (gen === _lcRenderGen) body.innerHTML = `<p class="lc-loading">Could not open this video${navigator.onLine ? ' — check your access' : ' — it needs a signal'}.</p>`;
    }
}
function lcTurn(dir) {
    if (!_lcBook) return;
    if (dir < 0) _lcBook.goLeft(); else _lcBook.goRight();
}
document.addEventListener('keydown', e => {
    if (!_lcBook || !document.getElementById('lcViewer').classList.contains('open')) return;
    if (e.key === 'ArrowLeft') { e.preventDefault(); lcTurn(-1); }
    else if (e.key === 'ArrowRight') { e.preventDefault(); lcTurn(1); }
});
function lcZoom(dir) {
    if (_lcBook) {
        _lcFont = Math.max(70, Math.min(200, _lcFont + dir * 10));
        const book = _lcBook, at = book.lastLocation && book.lastLocation.cfi;
        book.renderer.setStyles?.(_lcBookCss());
        // The pages are re-laid out, but the scroll is left between two of
        // them: go back to where the reader was, on a page boundary.
        if (at) setTimeout(() => { if (_lcBook === book) book.goTo(at).catch(() => {}); }, 250);
        return;
    }
    if (!_lcDoc) return;
    _lcScale = Math.max(0.5, Math.min(3, Math.round((_lcScale + dir * 0.25) * 100) / 100));
    _lcRender(++_lcRenderGen);
}
function lcDownload() {
    if (!_lcBytes && _lcUrl) { window.open(_lcUrl, '_blank', 'noopener'); return; }
    if (!_lcBytes) return;
    const url = URL.createObjectURL(new Blob([_lcBytes], { type: 'application/octet-stream' }));
    const a = document.createElement('a');
    a.href = url; a.download = _lcName; a.click();
    setTimeout(() => URL.revokeObjectURL(url), 2000);
}
function closeLearningViewer() {
    _lcRenderGen++;
    if (_lcDoc) { try { _lcDoc.destroy(); } catch (_) {} }
    if (_lcBook) { try { _lcBook.close?.(); } catch (_) {} }
    _lcDoc = null; _lcBook = null;
    document.getElementById('lcViewerBody').classList.remove('lc-viewer__body--book', 'lc-viewer__body--video');
    _lcUrl = '';
    document.getElementById('lcViewer').classList.remove('open');
    document.getElementById('lcViewerBody').innerHTML = '';
}

__otPartLoaded('learning');
