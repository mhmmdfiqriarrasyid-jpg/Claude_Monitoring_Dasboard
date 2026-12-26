// @part paddocks — Paddocks: one list per company, picked in every Daily Report line
// ============================================================
// PADDOCKS (2.10.0)
// ------------------------------------------------------------
// One list per company (PT), picked from in every Daily Report line, so the
// team chooses "JAGF-1-A-001" instead of typing it. Kept under Master lists
// by whoever manages team members; filled by hand or from the paddock Excel
// (one sheet per company, a "Paddock ID (PID)" column).
// ============================================================
const PADDOCK_MAX = 3000;
const PADDOCK_SHOW = 300;            // rows drawn at once in the editor
let _pdCompany = '';                 // editor: the company shown
let _pdSearch = '';
let _pdImport = null;                // editor: a parsed file waiting to be saved

function canViewPaddocks() { return hasAccess('teamMembers', 'view'); }
function canEditPaddocks() { return hasAccess('teamMembers', 'edit'); }
function paddockKey(company) {
    return _simKey(company).slice(0, 60) || 'company';
}
function normPid(v) { return _toolNorm(v).toUpperCase(); }
function _normPaddockItems(items) {
    const seen = new Map();
    (Array.isArray(items) ? items : []).forEach(it => {
        const pid = normPid(it && it.pid);
        if (!pid) return;
        const prev = seen.get(pid);
        const lu = _toolNorm(it.landuse);
        const ha = Number(it.ha) || 0;
        if (!prev) seen.set(pid, { pid, landuse: lu, ha });
        else {
            if (lu && !prev.landuse.split(', ').includes(lu)) prev.landuse = prev.landuse ? `${prev.landuse}, ${lu}` : lu;
            prev.ha += ha;
        }
    });
    return [...seen.values()].sort((a, b) => a.pid.localeCompare(b.pid));
}
function applyPaddocksSnapshot(docs) {
    paddockLists = withPendingEdits('paddocks', (docs || []).filter(d => d && d.company).map(d => ({
        id: d.id, company: _toolNorm(d.company), items: _normPaddockItems(d.items)
    }))).map(l => ({ id: l.id, company: l.company, items: _normPaddockItems(l.items) })).sort((a, b) => a.company.localeCompare(b.company));
    populatePaddockList();
    if (document.getElementById('masterListsModal')?.classList.contains('open') && _mlKind === 'paddock') renderMasterLists();
    if (document.getElementById('workLogModal')?.classList.contains('open')) renderWorkLogJobs();
}
function paddockCount() { return paddockLists.reduce((n, l) => n + l.items.length, 0); }
// The list of a company: same name ignoring case and punctuation.
function paddockListFor(company) {
    const k = _simKey(company);
    return k ? paddockLists.find(l => _simKey(l.company) === k) || null : null;
}
// The paddocks a report line may name: the member's company, or every
// company when that one has no list.
function paddockChoices(company) {
    const own = paddockListFor(company);
    if (own && own.items.length) return own.items;
    return paddockLists.flatMap(l => l.items);
}
function findPaddock(pid, company) {
    const p = normPid(pid);
    if (!p) return null;
    return paddockChoices(company).find(it => it.pid === p) || null;
}
function populatePaddockList(company) {
    const dl = document.getElementById('paddockList');
    if (!dl) return;
    const items = paddockLists.length ? paddockChoices(company) : allPaddocks().map(pid => ({ pid }));
    dl.innerHTML = items.map(it => `<option value="${escapeHtml(it.pid)}">${it.landuse ? escapeHtml(it.landuse) : ''}</option>`).join('');
}

// ---- Editor (a tab of Master lists) ----
function renderPaddockPanel() {
    const host = document.getElementById('mlPaddocks');
    if (!host) return;
    const canEdit = canEditPaddocks();
    if (_pdImport) { renderPaddockImport(host); return; }
    if (_pdCompany && !paddockListFor(_pdCompany)) _pdCompany = '';
    if (!_pdCompany && paddockLists.length) _pdCompany = paddockLists[0].company;
    const list = paddockListFor(_pdCompany);
    host.innerHTML = `
        <p class="ml-intro">One list per company. A Daily Report picks its paddocks from the member's company${paddockLists.length ? '' : ' — none yet, so paddocks are typed freely'}.
            ${canEdit ? 'Import the paddock Excel (one sheet per company, with a <strong>Paddock ID (PID)</strong> column) or add them one by one.' : ''}</p>
        ${canEdit ? `<div class="pd-actions">
            <button type="button" class="btn btn-primary btn-sm" onclick="document.getElementById('pdImportInput').click()">
                <i class="fas fa-file-import" aria-hidden="true"></i> Import Excel / CSV</button>
        </div>` : ''}
        ${paddockLists.length ? `
        <div class="pd-bar">
            <label class="adm-select"><span class="adm-select__label">Company</span>
                <select id="pdCompany" onchange="_pdCompany = this.value; renderPaddockPanel()">
                    ${paddockLists.map(l => `<option value="${escapeHtml(l.company)}"${l.company === _pdCompany ? ' selected' : ''}>${escapeHtml(l.company)} (${l.items.length})</option>`).join('')}
                </select></label>
            <label class="adm-search"><i class="fas fa-search" aria-hidden="true"></i><span class="adm-sr">Search paddocks</span>
                <input type="search" id="pdSearch" value="${escapeHtml(_pdSearch)}" placeholder="Search PID or landuse" oninput="_pdSearch = this.value; renderPaddockRows()"></label>
        </div>
        ${canEdit ? `<form class="category-add-form ml-add" onsubmit="event.preventDefault(); addPaddock()">
            <input type="text" class="form-input" id="pdNewPid" aria-label="New paddock ID" placeholder="New paddock ID, e.g. JAGF-1-A-001" maxlength="40" autocomplete="off">
            <button type="submit" class="btn btn-primary btn-sm"><i class="fas fa-plus" aria-hidden="true"></i> Add</button>
        </form>` : ''}
        <div id="pdRows"></div>
        ${canEdit && list ? `<button type="button" class="btn btn-secondary btn-sm pd-delete" onclick="deletePaddockList(${jsArg(list.company)})">
            <i class="fas fa-trash" aria-hidden="true" style="color:var(--danger)"></i> Delete the ${escapeHtml(list.company)} list</button>` : ''}
        ` : `<p class="category-empty">No paddock list yet.</p>`}`;
    renderPaddockRows();
}
function renderPaddockRows() {
    const box = document.getElementById('pdRows');
    if (!box) return;
    const list = paddockListFor(_pdCompany);
    const q = _pdSearch.toLowerCase().trim();
    const rows = list ? list.items.filter(it => !q || it.pid.toLowerCase().includes(q) || (it.landuse || '').toLowerCase().includes(q)) : [];
    const canEdit = canEditPaddocks();
    const fmtHa = n => n ? n.toLocaleString('en-US', { maximumFractionDigits: 2 }) + ' ha' : '';
    box.innerHTML = `<p class="pd-count">${rows.length} paddock${rows.length === 1 ? '' : 's'}${q ? ' match' : ''}${rows.length > PADDOCK_SHOW ? ` — showing the first ${PADDOCK_SHOW}, search to narrow down` : ''}</p>
        <ul class="categories-list ml-list pd-list">${rows.slice(0, PADDOCK_SHOW).map(it => `<li class="category-item ml-item">
            <span class="category-item__name"><strong>${escapeHtml(it.pid)}</strong> <small class="ml-used">${escapeHtml([it.landuse, fmtHa(it.ha)].filter(Boolean).join(' · '))}</small></span>
            ${canEdit ? `<span class="row-actions row-actions--labeled">
                <button type="button" class="btn btn-secondary btn-sm row-actions__icon" title="Remove" aria-label="Remove ${escapeHtml(it.pid)}"
                    onclick="removePaddock(${jsArg(it.pid)})"><i class="fas fa-trash" style="color:var(--danger)"></i></button></span>` : ''}
        </li>`).join('') || '<li class="category-empty">Nothing matches.</li>'}</ul>`;
}

// replace: the list becomes exactly these items (an import with Replace). Otherwise only the
// paddocks added or removed are sent, so those of another device stay (2.55.4).
function _savePaddockList(company, items, what, replace) {
    company = _toolNorm(company);
    const cur = paddockListFor(company);
    const rec = { id: paddockKey(company), company, items: _normPaddockItems(items),
        updatedAt: Date.now(), updatedBy: (currentUser && currentUser.email) || '' };
    if (rec.items.length > PADDOCK_MAX) { showToast(`A company can hold at most ${PADDOCK_MAX} paddocks`, 'warning'); return false; }
    let sent = null;
    if (cur && !replace) {
        const has = (l, it) => l.some(x => x.pid === it.pid);
        const meta = { id: cur.id, company: cur.company };
        sent = saveEdit('paddocks', { ...meta, items: cur.items.filter(it => !has(rec.items, it)) },
            { ...meta, items: rec.items.filter(it => !has(cur.items, it)), updatedAt: rec.updatedAt, updatedBy: rec.updatedBy }, { ...meta, items: cur.items }, 'savePaddockList').promise;
        rec.id = cur.id; company = cur.company;
    } else dropPendingEdits('paddocks', cur ? cur.id : rec.id);
    const before = paddockLists;
    const others = paddockLists.filter(l => l.id !== rec.id && _simKey(l.company) !== _simKey(company));
    paddockLists = others.concat([{ id: rec.id, company, items: rec.items }]).sort((a, b) => a.company.localeCompare(b.company));
    populatePaddockList();
    cloudWrite(
        { action: 'update', unitName: `[Master] Paddocks`, field: company, before: '', after: what },
        sent || cloudCall('savePaddockList', rec),
        null,
        err => {
            console.error('[paddocks] save failed:', err);
            if (!sent) paddockLists = before;   // an edit: the server's list is already back on screen
            populatePaddockList();
            if (_mlKind === 'paddock') renderMasterLists();
            showToast(pendingEditRefusal(err) || (err && err.code === 'permission-denied'
                ? 'Refused by the server — publish the latest firestore.rules (Paddocks) and check your access'
                : 'Failed to save the paddock list — change reverted'), 'error');
        }
    );
    return true;
}
function addPaddock() {
    if (!canEditPaddocks()) return;
    const list = paddockListFor(_pdCompany);
    const input = document.getElementById('pdNewPid');
    const pid = normPid(input && input.value);
    if (!list || !pid) { showToast('Type a paddock ID', 'warning'); return; }
    if (list.items.some(it => it.pid === pid)) { showToast(`${pid} is already in the list`, 'info'); return; }
    if (_savePaddockList(list.company, list.items.concat([{ pid }]), `Added ${pid}`)) {
        showToast(`${pid} added to ${list.company}`, 'success');
        renderPaddockPanel();
        document.getElementById('pdNewPid')?.focus();
    }
}
function removePaddock(pid) {
    const list = paddockListFor(_pdCompany);
    if (!list || !canEditPaddocks()) return;
    if (!confirm(`Remove ${pid} from the ${list.company} list?\n\nReports that name it keep it.`)) return;
    if (_savePaddockList(list.company, list.items.filter(it => it.pid !== pid), `Removed ${pid}`)) renderPaddockPanel();
}
function deletePaddockList(company) {
    const list = paddockListFor(company);
    if (!list || !canEditPaddocks()) return;
    if (!confirm(`Delete the whole paddock list of ${list.company} (${list.items.length} paddocks)?\n\nReports that name them keep them.`)) return;
    const before = paddockLists;
    dropPendingEdits('paddocks', list.id);
    paddockLists = paddockLists.filter(l => l !== list);
    _pdCompany = '';
    populatePaddockList();
    renderMasterLists();
    cloudWrite({ action: 'delete', unitName: '[Master] Paddocks', field: list.company, before: `${list.items.length} paddocks`, after: '' },
        cloudCall('deletePaddockList', list.id), 'Paddock list deleted',
        err => { console.error('[paddocks] delete failed:', err); paddockLists = before; renderMasterLists(); showToast('Failed to delete the paddock list', 'error'); });
}

// ---- Import: an Excel workbook (one sheet per company) or a CSV ----
// The company of a sheet named "GPA": a company called "PT. GPA", or one
// whose initials are G-P-A ("PT. Global Papua Abadi").
function companyForSheet(sheet) {
    const k = _simKey(sheet);
    if (!k) return '';
    const initials = c => _toolNorm(c).replace(/^pt\.?\s+/i, '').split(/[\s.]+/).filter(Boolean).map(w => w[0]).join('').toLowerCase();
    const names = [...new Set(companySuggestions().concat(paddockLists.map(l => l.company)))];
    return names.find(c => _simKey(c) === k)
        || names.find(c => _toolNorm(c).toLowerCase().split(/[^a-z0-9]+/).includes(k))
        || names.find(c => initials(c) === k) || '';
}
// Rows → paddocks: the header row is the one naming the paddock ID.
function paddocksFromRows(rows) {
    const cell = v => String(v == null ? '' : v).trim();
    const h = rows.findIndex(r => (r || []).some(c => /paddock\s*id|^pid$/i.test(cell(c))));
    if (h < 0) return null;
    const head = rows[h].map(c => cell(c).toLowerCase());
    const col = re => head.findIndex(c => re.test(c));
    const cPid = col(/paddock\s*id|^pid$/), cLu = col(/land\s*use/), cHa = col(/luas|^ha\b|area/);
    return _normPaddockItems(rows.slice(h + 1).map(r => ({
        pid: cell(r[cPid]), landuse: cLu >= 0 ? cell(r[cLu]) : '', ha: cHa >= 0 ? Number(String(r[cHa]).replace(',', '.')) || 0 : 0
    })).filter(it => /^[A-Za-z0-9]+(-[A-Za-z0-9]+)+$/.test(it.pid)));
}
let _xlsxLoading = null;
function loadSheetJs() {
    if (window.XLSX) return Promise.resolve(window.XLSX);
    if (!_xlsxLoading) {
        // 2.47.4: a weak signal no longer leaves the import silent — say it is loading, and give up
        // with a clear message after 30 s (the reader is kept on the device after the first time).
        let slow = setTimeout(() => { if (typeof showToast === 'function') showToast('Loading the Excel reader…', 'info'); }, 1200);
        _xlsxLoading = new Promise((resolve, reject) => {
            const s = document.createElement('script');
            const fail = msg => { clearTimeout(slow); clearTimeout(t); _xlsxLoading = null; s.remove(); reject(Object.assign(new Error(msg), { code: 'xlsx/load' })); };
            const t = setTimeout(() => fail('Weak connection — the Excel reader did not load. Try again.'), 30000);
            s.src = 'vendor/xlsx.full.min.js';   // xlsx@0.20.3, self-hosted (vendor/README.md)
            s.onload = () => { clearTimeout(slow); clearTimeout(t); window.XLSX ? resolve(window.XLSX) : fail('The Excel reader is damaged — reload the page.'); };
            s.onerror = () => fail('No connection — the Excel reader did not load. Try again.');
            document.head.appendChild(s);
        });
    }
    return _xlsxLoading;
}
async function importPaddockFile(event) {
    const file = event.target.files && event.target.files[0];
    event.target.value = '';
    if (!file || !canEditPaddocks()) return;
    try {
        let sheets = [];
        if (/\.csv$/i.test(file.name)) {
            const rows = await new Promise((res, rej) => Papa.parse(file, { skipEmptyLines: true, complete: r => res(r.data), error: rej }));
            sheets = [{ name: file.name.replace(/\.[^.]+$/, ''), rows }];
        } else {
            const XLSX = await loadSheetJs();
            const wb = XLSX.read(await file.arrayBuffer(), { type: 'array' });
            sheets = wb.SheetNames.map(n => ({ name: n, rows: XLSX.utils.sheet_to_json(wb.Sheets[n], { header: 1, raw: true, defval: '' }) }));
        }
        const found = sheets.map(sh => ({ sheet: sh.name, items: paddocksFromRows(sh.rows) })).filter(x => x.items && x.items.length);
        if (!found.length) { showToast('No "Paddock ID (PID)" column found in the file', 'warning'); return; }
        _pdImport = found.map(x => ({ ...x, company: companyForSheet(x.sheet) || (paddockListFor(x.sheet) ? x.sheet : ''), mode: 'replace' }));
        renderMasterLists();
    } catch (err) {
        console.error('[paddocks] import failed:', err);
        showToast(navigator.onLine ? 'Could not read that file' : 'Reading Excel needs a signal the first time — or save the sheet as CSV', 'error');
    }
}
function renderPaddockImport(host) {
    host.innerHTML = `
        <p class="ml-intro">Found in the file — pick the company of each sheet, then save. <em>Replace</em> makes the list exactly the file; <em>Add</em> keeps paddocks already in the list.</p>
        <div class="pd-import">${_pdImport.map((x, i) => {
            const cur = paddockListFor(x.company);
            return `<div class="pd-import__row">
                <div><strong>${escapeHtml(x.sheet)}</strong><span class="adm-sub">${x.items.length} paddocks · ${escapeHtml(x.items.slice(0, 3).map(it => it.pid).join(', '))}…</span></div>
                <label class="form-group"><span class="form-label">Company</span>
                    <input class="form-input" list="companyList" value="${escapeHtml(x.company)}" maxlength="120" placeholder="Skip this sheet"
                        oninput="_pdImport[${i}].company = this.value" onchange="renderMasterLists()"></label>
                <label class="form-group"><span class="form-label">${cur ? `Now ${cur.items.length} in the list` : 'New list'}</span>
                    <select class="form-select" onchange="_pdImport[${i}].mode = this.value">
                        <option value="replace"${x.mode === 'replace' ? ' selected' : ''}>Replace</option>
                        <option value="add"${x.mode === 'add' ? ' selected' : ''}>Add</option></select></label>
            </div>`;
        }).join('')}</div>
        <div class="pd-actions">
            <button type="button" class="btn btn-secondary btn-sm" onclick="_pdImport = null; renderMasterLists()">Cancel</button>
            <button type="button" class="btn btn-primary btn-sm" onclick="savePaddockImport()">Save paddocks</button>
        </div>`;
}
function savePaddockImport() {
    if (!_pdImport || !canEditPaddocks()) return;
    const picks = _pdImport.filter(x => _toolNorm(x.company));
    if (!picks.length) { showToast('Pick a company for at least one sheet', 'warning'); return; }
    for (const x of picks) {
        const r = checkMasterValue('company', x.company);
        if (!r.ok) { showToast(`Company "${x.company}" ${masterNotInList('company')}`, 'warning'); return; }
        x.company = r.value;
    }
    let n = 0;
    for (const x of picks) {
        const cur = paddockListFor(x.company);
        const items = x.mode === 'add' && cur ? cur.items.concat(x.items.filter(it => !cur.items.some(c => c.pid === it.pid))) : x.items;
        if (!_savePaddockList(x.company, items, `Imported ${x.items.length} from ${x.sheet} (${x.mode})`, x.mode !== 'add')) return;
        n += x.items.length;
        _pdCompany = x.company;
    }
    _pdImport = null;
    showToast(`${n} paddocks saved for ${picks.map(x => x.company).join(', ')}`, 'success');
    renderMasterLists();
}

__otPartLoaded('paddocks');
