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

// ---- Tractors per implement (Unit Database) ----
// Tractors are counted by type + brand, the key the Unit Database filters on,
// so the number shown here is the number of units its link opens.
function implementUseKey(d) {
    const type = _toolNorm(d.equipmentType), brand = type ? _toolNorm(d.brand) : '';
    return (type || _toolNorm(d.profileName)).toLowerCase() + TOOL_SEP + brand.toLowerCase();
}
function implementUseCounts() {
    const known = _knownImplementBrands(), use = new Map();
    unitsOfGroup(globalData, 'tractor').forEach(u => {
        const k = _toolFullKey(u, 'tractor', known);
        use.set(k, (use.get(k) || 0) + 1);
    });
    return use;
}
function renderImplementNoneSet(use) {
    const n = use.get(TOOL_NONE) || 0;
    document.getElementById('implNoneSet').hidden = !n;
    document.getElementById('implNoneSetText').textContent = `${n} ${n === 1 ? 'tractor has' : 'tractors have'} no implement set`;
    document.getElementById('implNoneSetBtn').hidden = !canViewView('editUnits');
}

function openUnitsForImplement(key) {
    navigateTo('editUnits');
    if (currentView !== 'editUnits') return;   // no access to Units
    switchEditUnitsGroup('tractor', { persist: false });
    editToolFilter = '';   // setEditToolFilter switches a filter that is already on back off
    setEditToolFilter(key);
}

// Unit snapshots change the tractor counts.
document.addEventListener('ot:data', () => { if (currentView === 'implements') { renderImplementDetail(); if (!_implOwnEdit) renderImplementOwned(); } });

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
        cloudPushImplement(globalImplements[idx], d);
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
    const body = rows.length ? rows.map(r => `<tr${edit && !r.ids.length ? ' class="impl-own__noprof"' : ''}><td data-brand="${escapeHtml(r.brand || '')}">${escapeHtml(r.label)}${edit && !r.ids.length ? ' <span class="fp-muted" title="Add an implement profile for this type and brand to enter its count">· no profile</span>' : ''}</td><td class="fp-muted">${escapeHtml(r.brand || '—')}</td>${sites.map(s => {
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

// ---- Render: Group › Implement › detail (2.55.0, like the COA page) ----
// Pick a group, then an implement; everything known about it stands on the
// right. Narrow cards get the two picks as selects.
let _implGroupSel = '';   // '' = all groups, IMPL_NO_GROUP, or a group in lower case
let _implSel = '';        // id of the implement shown
const IMPL_NO_GROUP = '__none__';
function _implGroupKey(d) { return _toolNorm(d.group).toLowerCase() || IMPL_NO_GROUP; }
function _implSearchHit(d, q) {
    return !q || [d.profileName, d.brand, d.equipmentType, d.group, d.code, d.operation, d.connectingType, d.workingWidth,
        ...(d.chartOfAccounts || []).map(coaText)].join(' ').toLowerCase().includes(q);
}

function renderImplementsTable() {
    if (currentView === 'coa' && typeof renderCoaView === 'function') renderCoaView();
    updateImplementCount();
    if (!_implOwnEdit) renderImplementOwned();   // typed counts survive a redraw

    const q = (document.getElementById('implementSearch')?.value || '').toLowerCase().trim();
    const hits = globalImplements.filter(d => _implSearchHit(d, q))
        .sort((a, b) => String(a.profileName || '').localeCompare(String(b.profileName || '')));
    const groups = new Map();
    hits.forEach(d => {
        const k = _implGroupKey(d);
        const g = groups.get(k) || { key: k, label: _toolNorm(d.group) || 'No group yet', n: 0 };
        g.n++;
        groups.set(k, g);
    });
    // A pick that is no longer there falls back: the group to all, the implement to the first one.
    if (!groups.has(_implGroupSel)) _implGroupSel = '';
    const rows = _implGroupSel ? hits.filter(d => _implGroupKey(d) === _implGroupSel) : hits;
    if (!rows.some(d => d.id === _implSel)) _implSel = rows.length ? rows[0].id : '';

    document.getElementById('implementShown').textContent = `${hits.length} implement${hits.length === 1 ? '' : 's'}`;
    const none = document.getElementById('implNone');
    none.hidden = !!hits.length;
    none.innerHTML = globalImplements.length ? 'No implements match your search.'
        : `No implements yet.${hasAccess('implements', 'edit') ? ' Click <strong>Add implement</strong> to get started.' : ''}`;
    ['implPicks', 'implBrowse'].forEach(id => { document.getElementById(id).hidden = !hits.length; });

    const cols = [{ key: '', label: 'All groups', n: hits.length }, ...[...groups.values()].sort((a, b) =>
        (a.key === IMPL_NO_GROUP) - (b.key === IMPL_NO_GROUP) || a.label.localeCompare(b.label))];
    document.getElementById('implGroups').innerHTML = cols.map(g => `
        <button type="button" class="coa-col__item" data-impl-group="${escapeHtml(g.key)}" aria-pressed="${g.key === _implGroupSel}" onclick="pickImplementGroup(${jsArg(g.key)})"><span class="coa-col__name">${escapeHtml(g.label)}</span><small>${g.n}</small></button>`).join('');
    document.getElementById('implementGroupFilter').innerHTML = cols.map(g =>
        `<option value="${escapeHtml(g.key)}"${g.key === _implGroupSel ? ' selected' : ''}>${escapeHtml(g.label)} (${g.n})</option>`).join('');
    document.getElementById('implementPick').innerHTML = rows.map(d =>
        `<option value="${escapeHtml(d.id)}"${d.id === _implSel ? ' selected' : ''}>${escapeHtml([d.profileName, d.code].filter(Boolean).join(' · ') || '—')}</option>`).join('');
    if (!hasAccess('implements', 'edit')) selectedImplementIds.clear();
    // A tick stays while its row is listed. One that is no longer on screen is dropped, so "Delete
    // selected" never holds an implement nobody can see.
    document.getElementById('implList').innerHTML = rows.map(d => `
        <div class="impl-row"><span class="col-check"><input type="checkbox" class="impl-check" data-id="${escapeHtml(d.id)}" aria-label="Select ${escapeHtml(d.profileName || 'implement')}"${selectedImplementIds.has(d.id) ? ' checked' : ''} onchange="updateSelectedImplementCount()"></span>
            <button type="button" class="coa-col__item" data-impl-id="${escapeHtml(d.id)}" aria-pressed="${d.id === _implSel}" onclick="pickImplement(${jsArg(d.id)})"><span class="coa-col__name">${escapeHtml(d.profileName || '—')}${d.brand ? `<span class="impl-row__brand">${escapeHtml(d.brand)}</span>` : ''}</span><small>${escapeHtml(d.code || '')}</small></button></div>`).join('');
    updateSelectedImplementCount();
    renderImplementDetail();
}

function renderImplementDetail() {
    const box = document.getElementById('implDetail');
    if (!box) return;
    const use = implementUseCounts();
    renderImplementNoneSet(use);
    const d = globalImplements.find(x => x.id === _implSel);
    if (!d) { box.innerHTML = ''; return; }
    const row = (label, value) => `<div><dt>${escapeHtml(label)}</dt><dd>${escapeHtml(value || '') || '<span class="fp-muted">—</span>'}</dd></div>`;
    const name = escapeHtml(d.profileName || 'implement');
    const owned = implSites().map(s => [s, ownedOf(d, s)]).filter(x => x[1]);
    const key = implementUseKey(d), n = use.get(key) || 0;
    const useText = n ? `${n} ${n === 1 ? 'tractor uses' : 'tractors use'} this` : 'No tractor uses this';
    const coa = [...new Set((Array.isArray(d.chartOfAccounts) ? d.chartOfAccounts : []).filter(Boolean))].map(c => {
        const chip = !coaReady() ? '' : !coaHas(c) ? 'Old format' : coaCurrent.inactive.includes(c) ? 'Inactive' : '';
        return `<li>${coaHas(c) ? `<strong class="coa-code">${escapeHtml(c)}</strong> ${escapeHtml(coaName(coaCurrent, c, 'o'))}` : escapeHtml(c)}${chip ? ` <span class="fp-chip fp-chip--neutral">${chip}</span>` : ''}</li>`;
    }).join('');
    box.innerHTML = `
        <div class="impl-det__head">
            <div class="impl-det__name">
                <h2>${escapeHtml(d.profileName || '—')}${typeof m3ImplementChip === 'function' ? m3ImplementChip(d) : ''}</h2>
                <span>${escapeHtml([d.brand, _toolNorm(d.equipmentType)].filter(Boolean).join(' · '))}</span>
            </div>
            ${hasAccess('implements', 'edit') ? `<div class="row-actions row-actions--labeled">
                <button type="button" class="btn btn-secondary" aria-label="Edit ${name}" onclick="editImplement(${jsArg(d.id)})"><i class="fas fa-pen" aria-hidden="true"></i> Edit</button>
                <button type="button" class="btn btn-secondary impl-det__del" aria-label="Delete ${name}" onclick="deleteImplement(${jsArg(d.id)})"><i class="fas fa-trash" aria-hidden="true"></i> Delete</button>
            </div>` : ''}
        </div>
        <h3>Specification</h3>
        <dl class="impl-det__list">${IMPLEMENT_FIELDS.filter(f => !['profileName', 'brand', 'equipmentType'].includes(f.key))
            .map(f => row(f.key === 'group' ? 'Group' : f.label, f.key === 'group' ? _toolNorm(d.group) : d[f.key])).join('')}</dl>
        <h3>Units and tractors</h3>
        ${owned.length ? `<dl class="impl-det__list impl-det__owned">${owned.map(([s, c]) => row(s, `${c} owned`)).join('')}</dl>` : '<p class="fp-muted">No actual units entered yet</p>'}
        <p class="impl-det__use">${n && canViewView('editUnits')
            ? `<button type="button" onclick="openUnitsForImplement(${jsArg(key)})">${useText}, show in Units</button>` : escapeHtml(useText)}</p>
        <h3>Chart of account</h3>
        ${coa ? `<ul class="impl-det__coa">${coa}</ul>` : '<p class="fp-muted">No code picked yet</p>'}`;
}

function pickImplementGroup(key) {
    _implGroupSel = key;
    _implSel = '';
    _implRedrawKeepFocus('implementGroupFilter', 'implGroup', key);
}
function pickImplement(id) {
    _implSel = id;
    _implRedrawKeepFocus('implementPick', 'implId', id);
}
// The lists are drawn again: give the keyboard its place back.
function _implRedrawKeepFocus(selectId, data, value) {
    const inSelect = document.activeElement && document.activeElement.id === selectId;
    renderImplementsTable();
    const el = inSelect ? document.getElementById(selectId)
        : [...document.querySelectorAll('#implBrowse .coa-col__item')].find(b => b.dataset[data] === value);
    if (el) el.focus({ preventScroll: true });
}
// After saving: show that implement, also when it moved to another group or the search hides it.
function showImplementInList(d) {
    const search = document.getElementById('implementSearch');
    if (search && !_implSearchHit(d, search.value.toLowerCase().trim())) search.value = '';
    if (_implGroupSel) _implGroupSel = _implGroupKey(d);
    _implSel = d.id;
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
        cloudPushImplement(globalImplements[idx], imp);
        logEvent({ action: 'update', unitId: imp.id, unitName: `[Implement] ${imp.profileName || ''}`, field: 'Implement Group', before: imp.group || '', after: r.value });
    });
    saveImplements();
    selectedImplementIds.clear();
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

let _implFormBase = null;   // the implement as it was when its form opened
function editImplement(id) {
    if (!requireEdit('implements')) return;
    const imp = globalImplements.find(d => d.id === id);
    if (!imp) return;

    _implFormBase = imp;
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
            // 2.55.4: only what this form changed; a field changed elsewhere since it opened stays.
            const base = _implFormBase && _implFormBase.id === id ? _implFormBase : before;
            // A PT the form does not show (no longer in the Sites list) keeps its count.
            const shown = [...document.querySelectorAll('#implOwnedBox input[data-site]')].map(el => el.dataset.site.toLowerCase());
            Object.entries(base.owned || {}).forEach(([s, n]) => { if (!shown.includes(s.toLowerCase())) data.owned[s] = n; });
            const merged = mergeFormEdit(base, data, before);
            Object.keys(data).forEach(k => { data[k] = merged[k] === undefined ? (k === 'owned' ? {} : '') : merged[k]; });
            // Units name an implement by its "Type — Brand" label. Found
            // BEFORE the record changes: afterwards their text no longer
            // resolves to it, and they would read as off-list.
            const oldRec = globalImplements[idx];
            const followers = (_toolNorm(before.equipmentType) !== _toolNorm(data.equipmentType) || _toolNorm(before.brand) !== _toolNorm(data.brand))
                ? unitsOfGroup(globalData, 'tractor').filter(u => u.implement && findImplementRecord(u.implement) === oldRec) : [];
            globalImplements[idx] = { ...before, ...data, updatedAt: Date.now() };
            saveImplements();
            cloudPushImplement(globalImplements[idx], before);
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

    const saved = id ? globalImplements.find(d => d.id === id) : globalImplements[globalImplements.length - 1];
    if (saved) showImplementInList(saved);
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
