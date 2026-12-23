// @part implements — Implements: CRUD, storage, render, modal
// ============================================================
// IMPLEMENTS — CRUD, storage, render, modal
// ============================================================

const IMPLEMENT_FIELDS = [
    { key: 'profileName',        inputId: 'implProfileName',        label: 'Profile Name' },
    { key: 'brand',              inputId: 'implBrand',              label: 'Brand' },
    { key: 'equipmentType',      inputId: 'implEquipmentType',      label: 'Type of Equipment' },
    { key: 'group',              inputId: 'implGroup',              label: 'Implement Group' },
    { key: 'code',               inputId: 'implCode',               label: 'Code' },
    { key: 'lateralOffset',      inputId: 'implLateralOffset',      label: 'Lateral Offset' },
    { key: 'centerOfRotation',   inputId: 'implCenterOfRotation',   label: 'Center of Rotation' },
    { key: 'rearConnection',     inputId: 'implRearConnection',     label: 'Rear Connection' },
    { key: 'operation',          inputId: 'implOperation',          label: 'Operation' },
    { key: 'workingWidth',       inputId: 'implWorkingWidth',       label: 'Working Width' },
    { key: 'workPoint',          inputId: 'implWorkPoint',          label: 'Work Point' },
    { key: 'workRecording',      inputId: 'implWorkRecording',      label: 'Work Recording' },
    { key: 'connectingType',     inputId: 'implConnectingType',     label: 'Connecting Type' },
    { key: 'implementReceiver',  inputId: 'implImplementReceiver',  label: 'Implement Receiver' }
];

function generateImplementId() {
    return 'imp_' + Date.now() + '_' + Math.random().toString(36).substr(2, 5);
}

// ---- Chart of Account dynamic list ----
function renderChartOfAccountsInputs(values) {
    const container = document.getElementById('implChartOfAccountsList');
    if (!container) return;
    // 2.54.0: with a COA list the codes are picked from it (js/coa.js); without one, typed as before.
    const pick = typeof coaReady === 'function' && coaReady();
    container.dataset.mode = pick ? 'pick' : 'text';
    document.getElementById('implCoaPicker').hidden = !pick;
    document.getElementById('implCoaAddBtn').hidden = pick;
    if (pick) { renderCoaPicker(values); return; }
    const list = (Array.isArray(values) && values.length) ? values : [''];
    container.innerHTML = list.map(v => `
        <div class="coa-row">
            <input type="text" class="form-input coa-input" value="${escapeHtml(v)}" placeholder="e.g. 5100-001 Spare Parts">
            <button type="button" class="btn btn-secondary coa-remove" onclick="removeChartOfAccountRow(this)" title="Remove">
                <i class="fas fa-xmark"></i>
            </button>
        </div>
    `).join('');
}

function addChartOfAccountRow() {
    const container = document.getElementById('implChartOfAccountsList');
    if (!container) return;
    const row = document.createElement('div');
    row.className = 'coa-row';
    row.innerHTML = `
        <input type="text" class="form-input coa-input" placeholder="e.g. 5100-001 Spare Parts">
        <button type="button" class="btn btn-secondary coa-remove" onclick="removeChartOfAccountRow(this)" title="Remove">
            <i class="fas fa-xmark"></i>
        </button>
    `;
    container.appendChild(row);
    row.querySelector('input').focus();
}

function removeChartOfAccountRow(btn) {
    const row = btn.closest('.coa-row');
    if (row) row.remove();
    // Always keep at least one empty row so the UI never looks empty.
    const container = document.getElementById('implChartOfAccountsList');
    if (container && container.children.length === 0) {
        renderChartOfAccountsInputs(['']);
    }
}

function collectChartOfAccounts() {
    if (document.getElementById('implChartOfAccountsList')?.dataset.mode === 'pick') return _coaPick.slice();
    return Array.from(document.querySelectorAll('#implChartOfAccountsList .coa-input'))
        .map(i => i.value.trim())
        .filter(Boolean);
}

// ---- Storage ----
function loadImplements() {
    // Agricultural only: not for a heavy-equipment-only account.
    if (!unitScopeAllows('tractor')) { globalImplements = []; updateImplementCount(); return false; }
    try {
        const raw = localStorage.getItem(IMPLEMENTS_STORAGE_KEY);
        globalImplements = raw ? JSON.parse(raw) : [];
    } catch (e) {
        globalImplements = [];
    }
    updateImplementCount();
    return globalImplements.length > 0;
}

function saveImplements() {
    try {
        localStorage.setItem(IMPLEMENTS_STORAGE_KEY, JSON.stringify(globalImplements));
    } catch (e) {
        showToast('Storage is full. Implement not saved.', 'error');
    }
}

function updateImplementCount() {
    const el = document.getElementById('implementCount');
    const n = globalImplements.length;
    if (el) el.textContent = `${n} ${n === 1 ? 'profile' : 'profiles'}`;
}

// ---- Tractors per implement type (Unit Database) ----
// Keys match the Unit Database's implement filter (toolKeyOf): the type in
// lower case, or TOOL_NONE for tractors with no implement.
let _implUseAll = false;
const IMPL_USE_LIMIT = 11;

function implementUseRows() {
    const known = _knownImplementBrands();
    const map = new Map();
    let none = 0;
    const tractors = unitsOfGroup(globalData, 'tractor');
    tractors.forEach(u => {
        const t = toolPartsOf(u, 'tractor', known).type;
        if (!t) { none++; return; }
        const k = t.toLowerCase();
        const cur = map.get(k) || { key: k, spell: new Map(), count: 0 };
        cur.count++;
        cur.spell.set(t, (cur.spell.get(t) || 0) + 1);
        map.set(k, cur);
    });
    const rows = [...map.values()].map(r => ({ key: r.key, count: r.count, label: _pickLabel(r.spell) }))
        .sort((a, b) => b.count - a.count || a.label.localeCompare(b.label));
    return { rows, none, total: tractors.length };
}

function toggleImplementUseAll() {
    _implUseAll = !_implUseAll;
    renderImplementUseTiles();
}

function renderImplementUseTiles() {
    const sec = document.getElementById('implUseSection');
    const box = document.getElementById('implUseTiles');
    if (!sec || !box) return;
    const { rows, none, total } = implementUseRows();
    sec.hidden = !total;
    if (!total) { box.innerHTML = ''; return; }
    // A tile opens Units filtered to those tractors — for whoever may open Units.
    const canOpen = canViewView('editUnits');
    const cut = rows.length > IMPL_USE_LIMIT + 1 && !_implUseAll;
    const tile = (key, n, label, extra) => {
        const inner = `<span class="fp-use__n">${n}</span><span class="fp-use__label">${escapeHtml(label)}</span>`;
        return canOpen
            ? `<button type="button" class="fp-use__tile${extra}" aria-label="${escapeHtml(label)}: ${n} ${n === 1 ? 'tractor' : 'tractors'}, show them in Units"
                onclick="openUnitsForImplement(${jsArg(key)})">${inner}</button>`
            : `<div class="fp-use__tile${extra}">${inner}</div>`;
    };
    box.innerHTML = (cut ? rows.slice(0, IMPL_USE_LIMIT) : rows).map(r => tile(r.key, r.count, r.label, '')).join('')
        + (none ? tile(TOOL_NONE, none, 'No implement set', ' fp-use__tile--warn') : '')
        + (rows.length > IMPL_USE_LIMIT + 1 ? `<button type="button" class="fp-use__tile fp-use__tile--more" aria-expanded="${_implUseAll}" onclick="toggleImplementUseAll()">${
            _implUseAll ? 'Show fewer' : `+${rows.length - IMPL_USE_LIMIT} more types`}</button>` : '');
}

function openUnitsForImplement(key) {
    navigateTo('editUnits');
    if (currentView !== 'editUnits') return;   // no access to Units
    switchEditUnitsGroup('tractor', { persist: false });
    setEditToolFilter(key);
}

// Unit snapshots change the tractor counts.
document.addEventListener('ot:data', () => { if (currentView === 'implements') { renderImplementUseTiles(); if (!_implOwnEdit) renderImplementOwned(); } });

// ---- Actual implements per PT (2.21.0) ----
// Each implement profile records how many units every PT owns (owned:
// { site: n }). Against that, the tractors at the PT that use the profile:
// owned − on tractor = free (in the yard). A negative "free" means more
// tractors use it than were entered — the count needs updating.
function implSites() {
    const set = new Map();
    const add = v => { v = _toolNorm(v); if (v && !set.has(v.toLowerCase())) set.set(v.toLowerCase(), v); };
    (masterListActive('site') ? masterLists.site : unitsOfGroup(globalData, 'tractor').map(u => u.site)).forEach(add);
    globalImplements.forEach(d => Object.keys(d.owned || {}).forEach(add));
    return [...set.values()].sort((a, b) => a.localeCompare(b));
}
// "PT. Global Papua Abadi" → "GPA", the way the teams write it.
function siteShort(s) {
    const words = _toolNorm(s).replace(/^PT\.?\s+/i, '').split(/\s+/).filter(Boolean);
    return words.length > 1 ? words.map(w => w[0].toUpperCase()).join('') : (words[0] || s || '');
}
function ownedOf(d, site) {
    const o = d && d.owned && typeof d.owned === 'object' ? d.owned : {};
    const k = Object.keys(o).find(x => x.toLowerCase() === _toolNorm(site).toLowerCase());
    const n = k ? Number(o[k]) : 0;
    return Number.isFinite(n) && n > 0 ? Math.floor(n) : 0;
}
// 2.21.1: one row per type AND brand ("Offset Harrow — Grizzly" and
// "Offset Harrow — Baldan" are counted apart).
function implementOwnedRows(opts) {
    const all = !!(opts && opts.all);   // 2.26.0: every profile's type + brand, for filling in
    const sites = implSites();
    const byType = new Map();
    const typeSpell = new Map();   // one spelling per type, the first seen
    const row = (t, b) => {
        if (!typeSpell.has(t.toLowerCase())) typeSpell.set(t.toLowerCase(), t);
        const k = `${t.toLowerCase()}|${(b || '').toLowerCase()}`;
        if (!byType.has(k)) byType.set(k, { key: k, label: typeSpell.get(t.toLowerCase()), brand: b || '', ids: [], per: Object.fromEntries(sites.map(s => [s, { owned: 0, attached: 0 }])) });
        return byType.get(k);
    };
    globalImplements.forEach(d => {
        const t = _toolNorm(d.equipmentType) || _toolNorm(d.profileName);
        if (!t) return;
        const r = row(t, _toolNorm(d.brand));
        r.ids.push(d.id);
        sites.forEach(s => { r.per[s].owned += ownedOf(d, s); });
    });
    unitsOfGroup(globalData, 'tractor').forEach(u => {
        if (!u.implement) return;
        const rec = findImplementRecord(u.implement);
        const parts = rec ? null : toolPartsOf(u, 'tractor', _knownImplementBrands());
        const t = rec ? (_toolNorm(rec.equipmentType) || _toolNorm(rec.profileName)) : parts.type;
        const b = rec ? _toolNorm(rec.brand) : _toolNorm(parts.brand);
        const s = sites.find(x => x.toLowerCase() === _toolNorm(u.site).toLowerCase());
        if (!t || !s) return;
        row(t, b).per[s].attached += 1;
    });
    const rows = [...byType.values()].filter(r => (all && r.ids.length) || sites.some(s => r.per[s].owned || r.per[s].attached))
        .sort((a, b) => a.label.toLowerCase().localeCompare(b.label.toLowerCase()) || a.brand.localeCompare(b.brand));
    return { sites, rows };
}
// 2.26.0: the Implements page has two tabs, Profiles and Actual per PT.
let implementTab = 'profiles';
let _implOwnEdit = false;
function switchImplementTab(tab) {
    if (_implOwnEdit && tab !== 'actual' && !confirm('Leave without saving the counts?')) return;
    if (tab !== 'actual') _implOwnEdit = false;
    implementTab = tab === 'actual' ? 'actual' : 'profiles';
    try { sessionStorage.setItem('ot.implTab', implementTab); } catch (_) {}
    document.querySelectorAll('#viewImplements .impl-tab').forEach(btn => {
        const on = btn.dataset.tab === implementTab;
        btn.classList.toggle('active', on);
        btn.setAttribute('aria-selected', on ? 'true' : 'false');
    });
    const show = (id, on) => { const el = document.getElementById(id); if (el) el.style.display = on ? '' : 'none'; };
    show('implProfilesPanel', implementTab === 'profiles');
    show('implActualPanel', implementTab === 'actual');
    renderImplementOwned();
}
function startImplementOwnedEdit() {
    if (!requireEdit('implements')) return;
    _implOwnEdit = true;
    renderImplementOwned();
    document.querySelector('#implOwnTable input')?.focus();
}
function cancelImplementOwnedEdit() {
    _implOwnEdit = false;
    renderImplementOwned();
}
// Free follows what is typed, before anything is saved.
function _implOwnLive(input) {
    const tr = input.closest('tr');
    const n = Math.max(0, Math.min(9999, parseInt(input.value, 10) || 0));
    const cell = tr && tr.querySelector(`td[data-free="${CSS.escape(input.dataset.site)}"]`);
    if (cell) {
        const free = n - Number(cell.dataset.attached || 0);
        cell.textContent = free;
        cell.classList.toggle('impl-own__bad', free < 0);
    }
    const tot = tr && tr.querySelector('td[data-total]');
    if (tot) tot.innerHTML = `<b>${[...tr.querySelectorAll('input[data-site]')].reduce((a, el) => a + Math.max(0, parseInt(el.value, 10) || 0), 0)}</b>`;
}
// One count per type + brand per PT. It is kept on the row's first profile;
// any other profile of the same type + brand has that PT's count cleared, so
// the row adds up to what was typed.
function saveImplementOwnedEdit() {
    if (!requireEdit('implements')) return;
    const { rows } = implementOwnedRows({ all: true });
    const byKey = new Map(rows.map(r => [r.key, r]));
    const changed = new Map();   // id -> { before, owned }
    const ownedOfId = id => {
        if (!changed.has(id)) {
            const d = globalImplements.find(x => x.id === id);
            changed.set(id, { d, before: { ...(d.owned || {}) }, owned: { ...(d.owned || {}) } });
        }
        return changed.get(id).owned;
    };
    const setSite = (o, site, n) => {
        Object.keys(o).forEach(k => { if (k.toLowerCase() === site.toLowerCase()) delete o[k]; });
        if (n) o[site] = n;
    };
    document.querySelectorAll('#implOwnTable input[data-site]').forEach(el => {
        const r = byKey.get(el.dataset.row);
        if (!r || !r.ids.length) return;
        const site = el.dataset.site;
        const n = Math.max(0, Math.min(9999, parseInt(el.value, 10) || 0));
        if (n === r.per[site].owned) return;
        r.ids.forEach((id, i) => setSite(ownedOfId(id), site, i === 0 ? n : 0));
    });
    const ownTxt = o => Object.entries(o || {}).map(([s, n]) => `${siteShort(s)} ${n}`).join(', ') || '—';
    let n = 0;
    changed.forEach(({ d, before, owned }) => {
        if (ownTxt(before) === ownTxt(owned)) return;
        const idx = globalImplements.indexOf(d);
        if (idx < 0) return;
        globalImplements[idx] = { ...d, owned, updatedAt: Date.now() };
        cloudPushImplement(globalImplements[idx]);
        logEvent({ action: 'update', unitId: d.id, unitName: `[Implement] ${d.profileName}`, field: 'Actual units',
                   before: ownTxt(before), after: ownTxt(owned) });
        n++;
    });
    if (n) saveImplements();
    _implOwnEdit = false;
    renderImplementOwned();
    showToast(n ? `Counts saved (${n} implement profile${n === 1 ? '' : 's'})` : 'No count changed', n ? 'success' : 'info');
}
function renderImplementOwned() {
    const sec = document.getElementById('implOwnSection');
    if (!sec) return;
    const canEdit = hasAccess('implements', 'edit');
    if (!canEdit) _implOwnEdit = false;
    const edit = _implOwnEdit;
    const { sites, rows } = implementOwnedRows({ all: edit });
    const bad = rows.filter(r => sites.some(s => r.per[s].owned - r.per[s].attached < 0)).length;
    const pill = document.getElementById('implActualBad');
    if (pill) { pill.style.display = bad ? '' : 'none'; pill.textContent = bad; }
    // style.display, not hidden: .btn sets its own display.
    const btn = (id, on) => { const el = document.getElementById(id); if (el) el.style.display = on ? '' : 'none'; };
    btn('implOwnEditBtn', canEdit && !edit && sites.length);
    btn('implOwnCancelBtn', edit);
    btn('implOwnSaveBtn', edit);
    const help = document.getElementById('implOwnHelp');
    if (help) {
        help.hidden = !edit;
        help.innerHTML = edit ? 'Type how many units of each implement every PT owns, then <b>Save counts</b>. '
            + 'Every implement profile is listed; a type that tractors use but has no profile yet needs one first (<b>Profiles → Add implement</b>).' : '';
    }
    if (!sites.length) {
        document.getElementById('implOwnCards').innerHTML = '';
        document.getElementById('implOwnTable').innerHTML = '<tbody><tr><td class="fp-muted" style="text-align:center;padding:16px">Add the PTs first (Master lists → Sites).</td></tr></tbody>';
        return;
    }
    const tot = s => rows.reduce((a, r) => ({ owned: a.owned + r.per[s].owned, attached: a.attached + r.per[s].attached }), { owned: 0, attached: 0 });
    document.getElementById('implOwnCards').innerHTML = sites.map(s => {
        const t = tot(s), free = t.owned - t.attached;
        return `<div class="impl-own__card"><span class="impl-own__site" title="${escapeHtml(s)}">${escapeHtml(s)}</span>
            <span class="impl-own__n">${t.owned}</span><span class="impl-own__lbl">implements owned</span>
            <span class="impl-own__split"><b>${t.attached}</b> on tractor · <b class="${free < 0 ? 'impl-own__bad' : ''}">${free}</b> free</span></div>`;
    }).join('');
    const head = `<thead><tr><th rowspan="2">Implement type</th><th rowspan="2">Brand</th>${sites.map(s => `<th colspan="3" class="impl-own__sitehead" title="${escapeHtml(s)}">${escapeHtml(siteShort(s))}</th>`).join('')}<th rowspan="2" class="num">Total owned</th></tr>
        <tr>${sites.map(() => '<th class="num">Owned</th><th class="num">On tractor</th><th class="num">Free</th>').join('')}</tr></thead>`;
    const body = rows.length ? rows.map(r => `<tr${edit && !r.ids.length ? ' class="impl-own__noprof"' : ''}><td>${escapeHtml(r.label)}${edit && !r.ids.length ? ' <span class="fp-muted" title="Add an implement profile for this type and brand to enter its count">· no profile</span>' : ''}</td><td class="fp-muted">${escapeHtml(r.brand || '—')}</td>${sites.map(s => {
        const p = r.per[s], free = p.owned - p.attached;
        const owned = edit && r.ids.length
            ? `<input class="form-input impl-own__in" type="number" min="0" max="9999" step="1" inputmode="numeric" data-row="${escapeHtml(r.key)}" data-site="${escapeHtml(s)}"
                   value="${p.owned || ''}" placeholder="0" aria-label="${escapeHtml(r.label)} ${escapeHtml(r.brand)} owned at ${escapeHtml(s)}" oninput="_implOwnLive(this)">`
            : p.owned;
        return `<td class="num">${owned}</td><td class="num">${p.attached}</td><td class="num${free < 0 ? ' impl-own__bad' : ''}" data-free="${escapeHtml(s)}" data-attached="${p.attached}" title="${free < 0 ? 'More tractors use it than the units entered — update the count' : ''}">${free}</td>`;
    }).join('')}<td class="num" data-total><b>${sites.reduce((n, s) => n + r.per[s].owned, 0)}</b></td></tr>`).join('')
        : `<tr><td colspan="${sites.length * 3 + 3}" class="fp-muted" style="text-align:center;padding:16px">${canEdit
            ? 'No actual units entered yet — press <b>Fill in counts</b>.' : 'No actual units entered yet.'}</td></tr>`;
    document.getElementById('implOwnTable').innerHTML = head + `<tbody>${body}</tbody>`;
}
function renderImplementOwnedInputs(imp) {
    const box = document.getElementById('implOwnedBox');
    if (!box) return;
    const sites = implSites();
    box.innerHTML = sites.length ? sites.map((s, i) => `<label class="impl-owned__f"><span>${escapeHtml(s)}</span>
        <input class="form-input" type="number" min="0" max="9999" step="1" inputmode="numeric" id="implOwned_${i}" data-site="${escapeHtml(s)}" value="${imp ? ownedOf(imp, s) || '' : ''}" placeholder="0"></label>`).join('')
        : '<span class="fp-muted">Add the PTs first (Master lists → Sites).</span>';
}
function collectImplementOwned() {
    const out = {};
    document.querySelectorAll('#implOwnedBox input[data-site]').forEach(el => {
        const n = Math.max(0, Math.min(9999, parseInt(el.value, 10) || 0));
        if (n) out[el.dataset.site] = n;
    });
    return out;
}

// Equipment types in the Implements list, for the Type filter.
// 2.10.7: the Group filter lists the groups in use (and the master list).
function populateImplementGroupFilter() {
    const sel = document.getElementById('implementGroupFilter');
    if (!sel) return;
    const byKey = new Map();
    (masterLists.implGroup || []).concat(globalImplements.map(d => d.group)).forEach(g => {
        g = _toolNorm(g);
        if (g && !byKey.has(g.toLowerCase())) byKey.set(g.toLowerCase(), g);
    });
    const cur = sel.value;
    sel.innerHTML = '<option value="">All groups</option>' + [...byKey.entries()]
        .sort((a, b) => a[1].localeCompare(b[1]))
        .map(([k, g]) => `<option value="${escapeHtml(k)}">${escapeHtml(g)}</option>`).join('')
        + (globalImplements.some(d => !_toolNorm(d.group)) ? '<option value="__none__">No group yet</option>' : '');
    sel.value = byKey.has(cur) || cur === '__none__' ? cur : '';
}
function populateImplementTypeFilter() {
    const sel = document.getElementById('implementTypeFilter');
    if (!sel) return;
    const byKey = new Map();
    globalImplements.forEach(d => {
        const t = _toolNorm(d.equipmentType);
        if (t && !byKey.has(t.toLowerCase())) byKey.set(t.toLowerCase(), t);
    });
    const cur = sel.value;
    sel.innerHTML = '<option value="">All types</option>' + [...byKey.entries()]
        .sort((a, b) => a[1].localeCompare(b[1]))
        .map(([k, t]) => `<option value="${escapeHtml(k)}">${escapeHtml(t)}</option>`).join('');
    sel.value = byKey.has(cur) ? cur : '';
}

// ---- Render ----
function renderImplementsTable() {
    if (currentView === 'coa' && typeof renderCoaView === 'function') renderCoaView();
    updateImplementCount();
    renderImplementUseTiles();
    if (!_implOwnEdit) renderImplementOwned();   // typed counts survive a redraw
    populateImplementTypeFilter();
    populateImplementGroupFilter();
    // A re-render (search, filter, a cloud snapshot) draws fresh, unticked
    // rows — so the selection is dropped with them. Re-reading the OLD boxes
    // here kept "Delete selected" armed for rows no longer on screen.
    document.querySelectorAll('.impl-check').forEach(cb => { cb.checked = false; });
    selectedImplementIds.clear();
    updateSelectedImplementCount();

    const selectAllBox = document.getElementById('selectAllImpl');
    if (selectAllBox) selectAllBox.checked = false;

    const query = (document.getElementById('implementSearch')?.value || '').toLowerCase().trim();
    const typeVal = document.getElementById('implementTypeFilter')?.value || '';
    const groupVal = document.getElementById('implementGroupFilter')?.value || '';
    const rows = globalImplements.filter(d =>
        (!typeVal || _toolNorm(d.equipmentType).toLowerCase() === typeVal)
        && (!groupVal || (groupVal === '__none__' ? !_toolNorm(d.group) : _toolNorm(d.group).toLowerCase() === groupVal))
        && (!query || `${d.profileName} ${d.brand || ''} ${d.equipmentType} ${d.group || ''} ${d.code || ''} ${d.operation} ${d.connectingType} ${d.workingWidth}`
            .toLowerCase().includes(query)));
    const shown = document.getElementById('implementShown');
    if (shown) shown.textContent = rows.length === globalImplements.length ? '' : `${rows.length} of ${globalImplements.length}`;

    const tbody = document.getElementById('implementBody');
    if (!tbody) return;

    if (rows.length === 0) {
        tbody.innerHTML = `<tr><td colspan="13" style="text-align:center;padding:24px;color:var(--text-secondary)">${
            query || typeVal || groupVal ? 'No implements match your search'
                  : 'No implements yet. Click <strong>Add implement</strong> to get started.'
        }</td></tr>`;
        return;
    }

    tbody.innerHTML = rows.map((d, i) => {
        const coaList = (Array.isArray(d.chartOfAccounts) ? d.chartOfAccounts.filter(Boolean) : []).map(coaText);
        let coaCell;
        if (!coaList.length) {
            coaCell = '<span style="color:var(--text-light);font-size:11px">—</span>';
        } else if (coaList.length === 1) {
            coaCell = `<span class="badge badge-cat" style="font-size:10px">${escapeHtml(coaList[0])}</span>`;
        } else {
            const first = `<span class="badge badge-cat" style="font-size:10px">${escapeHtml(coaList[0])}</span>`;
            const rest = coaList.slice(1).map(c => `<span class="badge badge-cat" style="font-size:10px;margin:2px 0">${escapeHtml(c)}</span>`).join('');
            coaCell = `<div class="coa-cell">${first}<span class="coa-more" onclick="this.parentElement.classList.toggle('open');event.stopPropagation()">+${coaList.length - 1} more</span><div class="coa-dropdown">${rest}</div></div>`;
        }
        return `
        <tr>
            <td class="col-check"><input type="checkbox" class="impl-check" data-id="${escapeHtml(d.id)}" onchange="updateSelectedImplementCount()"></td>
            <td>${i + 1}</td>
            <td data-label="Profile Name"><strong>${escapeHtml(d.profileName)}</strong>${typeof m3ImplementChip === 'function' ? m3ImplementChip(d) : ''}</td>
            <td data-label="Brand" class="fp-muted">${escapeHtml(d.brand || '') || '—'}</td>
            <td data-label="Equipment Type">${_toolNorm(d.equipmentType) ? `<span class="fp-chip fp-chip--neutral">${escapeHtml(_toolNorm(d.equipmentType))}</span>` : '<span class="fp-muted">—</span>'}</td>
            <td data-label="Implement Group">${_toolNorm(d.group) ? `<span class="fp-chip impl-group-chip">${escapeHtml(_toolNorm(d.group))}</span>` : '<span class="fp-muted">—</span>'}</td>
            <td data-label="Code">${escapeHtml(d.code || '')}</td>
            <td data-label="Working Width">${escapeHtml(d.workingWidth)}</td>
            <td data-label="Units" class="impl-units-cell">${(() => {
                const parts = implSites().map(s => [s, ownedOf(d, s)]).filter(x => x[1]);
                return parts.length ? parts.map(([s, n]) => `<span class="fp-chip fp-chip--neutral" title="${escapeHtml(s)}">${escapeHtml(siteShort(s))} ${n}</span>`).join(' ') : '<span class="fp-muted">—</span>';
            })()}</td>
            <td data-label="Operation">${escapeHtml(d.operation)}</td>
            <td data-label="Connecting Type">${escapeHtml(d.connectingType)}</td>
            <td data-label="Chart of Account" style="max-width:240px;white-space:nowrap">${coaCell}</td>
            <td class="col-actions">
                <div class="row-actions">
                    <button class="btn btn-secondary" title="Edit" aria-label="Edit ${escapeHtml(d.profileName || 'implement')}" onclick="editImplement(${jsArg(d.id)})"><i class="fas fa-pen" aria-hidden="true"></i></button>
                    <button class="btn btn-secondary" title="Delete" aria-label="Delete ${escapeHtml(d.profileName || 'implement')}" onclick="deleteImplement(${jsArg(d.id)})"><i class="fas fa-trash" style="color:var(--danger)" aria-hidden="true"></i></button>
                </div>
            </td>
        </tr>`;
    }).join('');
}

// ---- Selection ----
function toggleSelectAllImplements() {
    const checked = document.getElementById('selectAllImpl').checked;
    document.querySelectorAll('.impl-check').forEach(cb => { cb.checked = checked; });
    updateSelectedImplementCount();
}

function updateSelectedImplementCount() {
    selectedImplementIds.clear();
    document.querySelectorAll('.impl-check:checked').forEach(cb => selectedImplementIds.add(cb.dataset.id));
    const count = selectedImplementIds.size;
    const countEl = document.getElementById('selectedImplCount');
    const btn = document.getElementById('btnDeleteSelectedImpl');
    if (countEl) countEl.textContent = count;
    if (btn) btn.style.display = count > 0 ? '' : 'none';
    const gb = document.getElementById('btnGroupSelectedImpl');
    if (gb) gb.style.display = count > 0 && hasAccess('implements', 'edit') ? '' : 'none';
    const gc = document.getElementById('groupImplCount');
    if (gc) gc.textContent = count;
}

// Puts the ticked implements in one group at once (2.10.7).
function setGroupForSelectedImplements() {
    if (!requireEdit('implements')) return;
    const imps = globalImplements.filter(d => selectedImplementIds.has(d.id));
    if (!imps.length) return;
    const choices = masterListActive('implGroup') ? masterLists.implGroup : [...masterUsage('implGroup').keys()].sort((a, b) => a.localeCompare(b));
    const raw = prompt(`Group for ${imps.length} implement(s)` + (choices.length ? `:\n\n${choices.join('\n')}\n\nType one of the groups above` : '') + ' (leave empty to clear):', '');
    if (raw == null) return;
    const r = checkMasterValue('implGroup', raw);
    if (!r.ok) { showToast(`Implement Group "${r.value}" ${masterNotInList('implGroup')}`, 'warning'); return; }
    imps.forEach(imp => {
        const idx = globalImplements.findIndex(d => d.id === imp.id);
        if (_toolNorm(imp.group) === r.value) return;
        globalImplements[idx] = { ...imp, group: r.value, updatedAt: Date.now() };
        cloudPushImplement(globalImplements[idx]);
        logEvent({ action: 'update', unitId: imp.id, unitName: `[Implement] ${imp.profileName || ''}`, field: 'Implement Group', before: imp.group || '', after: r.value });
    });
    saveImplements();
    renderImplementsTable();
    showToast(r.value ? `${imps.length} implement(s) put in "${r.value}"` : `Group cleared on ${imps.length} implement(s)`, 'success');
}

// ---- Modal: Add / Edit ----
function showAddImplementForm() {
    if (!requireEdit('implements')) return;
    document.getElementById('implementModalTitle').textContent = 'Add Implement';
    document.getElementById('editImplementId').value = '';
    document.getElementById('implementForm').reset();
    renderChartOfAccountsInputs(['']);
    renderImplementOwnedInputs(null);
    populateMasterDatalists();
    document.getElementById('implementModal').classList.add('open');
}

function editImplement(id) {
    if (!requireEdit('implements')) return;
    const imp = globalImplements.find(d => d.id === id);
    if (!imp) return;

    document.getElementById('implementModalTitle').textContent = 'Edit Implement';
    document.getElementById('editImplementId').value = id;
    IMPLEMENT_FIELDS.forEach(f => {
        const el = document.getElementById(f.inputId);
        if (el) el.value = imp[f.key] || '';
    });
    renderChartOfAccountsInputs(imp.chartOfAccounts || ['']);
    renderImplementOwnedInputs(imp);
    populateMasterDatalists();
    document.getElementById('implementModal').classList.add('open');
}

function saveImplement(event) {
    event.preventDefault();
    if (!requireEdit('implements')) return;

    const id = document.getElementById('editImplementId').value;
    const data = {};
    IMPLEMENT_FIELDS.forEach(f => {
        const el = document.getElementById(f.inputId);
        data[f.key] = el ? el.value.trim() : '';
    });
    if (document.getElementById('implChartOfAccountsList')?.dataset.mode === 'pick' && document.getElementById('implCoaSearch').value.trim()) {
        showToast('Pick the Chart of Account from the results, or clear the search', 'warning');
        document.getElementById('implCoaSearch').focus();
        return;
    }
    data.chartOfAccounts = collectChartOfAccounts();
    data.owned = collectImplementOwned();
    {
        const prev = id ? (globalImplements.find(d => d.id === id) || {}).brand : null;
        const r = checkMasterValue('brand', data.brand, prev);
        if (!r.ok) {
            showToast(`Brand "${r.value}" ${masterNotInList('brand')}`, 'warning');
            const el = document.getElementById('implBrand');
            if (el) el.focus();
            return;
        }
        data.brand = r.value;
    }
    {
        const prev = id ? (globalImplements.find(d => d.id === id) || {}).group : null;
        const r = checkMasterValue('implGroup', data.group, prev);
        if (!r.ok) {
            showToast(`Implement Group "${r.value}" ${masterNotInList('implGroup')}`, 'warning');
            document.getElementById('implGroup')?.focus();
            return;
        }
        data.group = r.value;
    }

    if (id) {
        // Update existing
        const idx = globalImplements.findIndex(d => d.id === id);
        if (idx !== -1) {
            const before = { ...globalImplements[idx] };
            // Units name an implement by its "Type — Brand" label. Found
            // BEFORE the record changes: afterwards their text no longer
            // resolves to it, and they would read as off-list.
            const oldRec = globalImplements[idx];
            const followers = (_toolNorm(before.equipmentType) !== _toolNorm(data.equipmentType) || _toolNorm(before.brand) !== _toolNorm(data.brand))
                ? unitsOfGroup(globalData, 'tractor').filter(u => u.implement && findImplementRecord(u.implement) === oldRec) : [];
            globalImplements[idx] = { ...before, ...data, updatedAt: Date.now() };
            saveImplements();
            cloudPushImplement(globalImplements[idx]);
            if (followers.length && hasAccess('editUnits', 'edit')) {
                const label = implementOptionLabel(globalImplements[idx]);
                updateUnitsBatch(new Map(followers.map(u => [u.id, { implement: label }])));
            }
            const moved = _toolNorm(before.equipmentType) !== _toolNorm(data.equipmentType)
                ? _carryLicenseRequirement(before.equipmentType, data.equipmentType) : '';
            if (followers.length || moved) showToast([followers.length ? `${followers.length} unit(s) now use the new name` : '', moved].filter(Boolean).join(' · '), 'info');
            // Audit log per changed field
            IMPLEMENT_FIELDS.forEach(f => {
                if (before[f.key] !== data[f.key]) {
                    logEvent({
                        action: 'update',
                        unitId: id,
                        unitName: `[Implement] ${data.profileName}`,
                        field: f.label,
                        before: before[f.key],
                        after: data[f.key]
                    });
                }
            });
            const ownTxt = o => Object.entries(o || {}).map(([s, n]) => `${siteShort(s)} ${n}`).join(', ') || '—';
            if (ownTxt(before.owned) !== ownTxt(data.owned)) {
                logEvent({ action: 'update', unitId: id, unitName: `[Implement] ${data.profileName}`, field: 'Actual units',
                           before: ownTxt(before.owned), after: ownTxt(data.owned) });
            }
            const beforeCoa = JSON.stringify(before.chartOfAccounts || []);
            const afterCoa = JSON.stringify(data.chartOfAccounts);
            if (beforeCoa !== afterCoa) {
                logEvent({
                    action: 'update',
                    unitId: id,
                    unitName: `[Implement] ${data.profileName}`,
                    field: 'Chart of Account',
                    before: (before.chartOfAccounts || []).join(', '),
                    after: data.chartOfAccounts.join(', ')
                });
            }
            showToast(`Implement "${data.profileName}" updated`, 'success');
        }
    } else {
        // Create new
        const newImp = {
            id: generateImplementId(),
            ...data,
            createdAt: Date.now(),
            updatedAt: Date.now()
        };
        globalImplements.push(newImp);
        saveImplements();
        cloudPushImplement(newImp);
        logEvent({
            action: 'add',
            unitId: newImp.id,
            unitName: `[Implement] ${newImp.profileName}`,
            after: newImp.equipmentType || newImp.profileName
        });
        showToast(`Implement "${newImp.profileName}" added`, 'success');
    }

    closeImplementModal();
    renderImplementsTable();
}

function closeImplementModal() {
    document.getElementById('implementModal').classList.remove('open');
}

// ---- Delete ----
function deleteImplement(id) {
    if (!requireEdit('implements')) return;
    const imp = globalImplements.find(d => d.id === id);
    if (!imp) return;
    if (!confirm(`Delete implement "${imp.profileName}"?`)) return;

    globalImplements = globalImplements.filter(d => d.id !== id);
    saveImplements();
    cloudDeleteImplement(id);
    logEvent({
        action: 'delete',
        unitId: imp.id,
        unitName: `[Implement] ${imp.profileName}`,
        before: imp.equipmentType || imp.profileName
    });
    renderImplementsTable();
    showToast(`Implement "${imp.profileName}" deleted`, 'success');
}

function deleteSelectedImplements() {
    if (!requireEdit('implements')) return;
    const count = selectedImplementIds.size;
    if (count === 0) return;
    if (!confirm(`Delete ${count} selected implement(s)?`)) return;

    const idSet = new Set(selectedImplementIds);
    const removed = globalImplements.filter(d => idSet.has(d.id));
    globalImplements = globalImplements.filter(d => !idSet.has(d.id));
    saveImplements();
    removed.forEach(imp => cloudDeleteImplement(imp.id));
    removed.forEach(imp => logEvent({
        action: 'delete',
        unitId: imp.id,
        unitName: `[Implement] ${imp.profileName}`,
        before: imp.equipmentType || imp.profileName
    }));
    renderImplementsTable();
    showToast(`${count} implement(s) deleted`, 'success');
}

// ---- Implements CSV: export / template / import ----
// Header aliases accepted on import (besides the canonical label).
function _implementColAliases(field) {
    const map = {
        equipmentType: ['Type of Equipment', 'Equipment Type'],
        profileName:   ['Profile Name', 'Profile'],
        workingWidth:  ['Working Width'],
        connectingType:['Connecting Type']
    };
    return map[field.key] || [field.label];
}

async function exportImplementsCSV() {
    if (!canCsv('export')) return;
    if (globalImplements.length === 0) { showToast('No implements to export', 'warning'); return; }
    const sites = implSites();
    const headers = ['No', ...IMPLEMENT_FIELDS.map(f => f.label), 'Chart of Account', ...sites.map(s => `Units ${s}`)];
    const rows = globalImplements.map((d, i) => [
        i + 1,
        ...IMPLEMENT_FIELDS.map(f => d[f.key] || ''),
        (Array.isArray(d.chartOfAccounts) ? d.chartOfAccounts.filter(Boolean) : []).map(coaText).join('; '),
        ...sites.map(s => ownedOf(d, s))
    ]);
    if (!await exportXlsx(otFileName('Implements'), headers, rows, 'Implements', { area: 'Implements' })) return;
    showToast(`${globalImplements.length} implement(s) exported to Excel`, 'success');
}

function downloadImplementTemplate() {
    if (!canCsv('export')) return;
    const headers = ['No', ...IMPLEMENT_FIELDS.map(f => f.label), 'Chart of Account'];
    // One example row (No is ignored on import).
    const sample = [1, 'JNR Leopard E 10.0', 'John Deere', 'Scooping', 'IMP-001', '0 m', '1.2 m', '0.8 m',
        'Tillage', '3', 'Center', 'Manual', 'Drawbar', 'iGrade',
        coaReady() ? coaCurrent.active.slice(0, 2).map(coaText).join('; ') : '159361_Scooping; 159201_Offset Harrow'];
    return exportXlsx('OT_Template_Implements-Import.xlsx', headers, [sample], 'Implements', { area: 'Implements (import template)', rows: 0 });
}

function handleImplementCSVImport(file) {
    if (!canCsv('full')) return;
    if (!requireEdit('implements')) return;
    showLoading(true);
    parseTableFile(file, {
        header: true,
        skipEmptyLines: true,
        complete: result => {
            const added = [];
            let rejected = 0;
            let duplicates = 0;
            let badBrand = 0;
            let oldCoa = 0;   // rows whose COA is not in the COA list: kept as text, marked old format
            // Profile name + code identify an implement. Without this,
            // re-importing an export doubled the whole list.
            const implKey = o => `${String(o.profileName || '').trim().toLowerCase()}|${String(o.code || '').trim().toLowerCase()}`;
            const seenImpl = new Set(globalImplements.map(implKey));
            result.data.forEach(row => {
                const obj = { id: generateImplementId() };
                IMPLEMENT_FIELDS.forEach(f => {
                    obj[f.key] = (getValAny(row, _implementColAliases(f)) || '').toString().trim();
                });
                if (!obj.profileName) { rejected++; return; }
                if (obj.brand) {
                    const r = checkMasterValue('brand', obj.brand, null);
                    if (!r.ok) { badBrand++; return; }
                    obj.brand = r.value;
                }
                if (seenImpl.has(implKey(obj))) { duplicates++; return; }
                seenImpl.add(implKey(obj));
                const coaRaw = (getValAny(row, ['Chart of Account', 'Chart of Accounts', 'COA']) || '').toString();
                obj.chartOfAccounts = [...new Set(coaRaw.split(/[;\n]/).map(s => s.trim()).filter(Boolean).map(s => coaCodeOf(s) || s))];
                if (coaReady() && obj.chartOfAccounts.some(c => !coaHas(c))) oldCoa++;
                obj.createdAt = Date.now();
                obj.updatedAt = Date.now();
                added.push(obj);
            });

            if (added.length > 0) {
                globalImplements.push(...added);
                saveImplements();
                if (!suppressCloudWrites && window.cloud?.isReady) {
                    // A rejected import used to survive only on the importer's
                    // device: the rows rendered as normal implements, existed
                    // nowhere else, and vanished on the next snapshot with no
                    // explanation. Roll the rows back out and say so instead.
                    const addedIds = new Set(added.map(o => o.id));
                    window.cloud.saveImplements(added).catch(err => {
                        globalImplements = globalImplements.filter(o => !addedIds.has(o.id));
                        saveImplements();
                        renderImplementsTable();
                        cloudWriteFailed(err, {
                            what: `import of ${added.length} implement(s)`,
                            label: '[Implement] Import CSV',
                            resync: resyncImplements
                        });
                    });
                }
                logEvent({ action: 'add', unitName: '[Implement] Import CSV', after: `${added.length} implement(s)` });
                renderImplementsTable();
            }

            showLoading(false);
            const msg = `Implement import: ${added.length} added` + (rejected ? `, ${rejected} skipped (Profile Name empty)` : '')
                + (duplicates ? `, ${duplicates} skipped (Profile Name + Code already exist)` : '')
                + (badBrand ? `, ${badBrand} skipped (brand not in the Brand list)` : '')
                + (oldCoa ? `, ${oldCoa} with a COA that is not in the COA list (kept as old format)` : '');
            showToast(msg, added.length ? 'success' : 'warning');
        },
        error: err => {
            showToast('Failed to read CSV: ' + err.message, 'error');
            showLoading(false);
        }
    });
}

__otPartLoaded('implements');
