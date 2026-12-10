// @part unit-profile — Unit profile (Profil Unit)
// ============================================================
// UNIT PROFILE (Profil Unit) — one panel with everything about a unit
// ============================================================

function closeUnitProfile() {
    document.getElementById('unitProfileModal').classList.remove('open');
}

// ---- Global unit search (topbar) — jumps straight to a unit's profile ----
function closeGlobalSearch() {
    const box = document.getElementById('globalSearchResults');
    if (box) { box.innerHTML = ''; box.style.display = 'none'; }
    document.body.classList.remove('gsearch-open');
}

function renderGlobalSearchResults() {
    const input = document.getElementById('globalSearch');
    const box = document.getElementById('globalSearchResults');
    if (!input || !box) return;
    const q = input.value.toLowerCase().trim();
    if (!q) { closeGlobalSearch(); return; }
    const hits = globalData.filter(u => (isHeavy(u)
        ? `${u.name} ${u.sn} ${u.brand || ''} ${u.model} ${u.site} ${u.machineType || ''} ${u.assetCode || ''}`
        : `${u.name} ${u.sn} ${u.model} ${u.site}`).toLowerCase().includes(q)).slice(0, 8);
    if (!hits.length) {
        box.innerHTML = '<div class="global-search__empty">No matching units</div>';
        // 'block', not '': the stylesheet hides the box by default, so
        // clearing the inline style kept every result invisible.
        box.style.display = 'block';
        document.body.classList.add('gsearch-open');
        return;
    }
    // Buttons, so Tab and the arrow keys reach every result, not only the first.
    box.innerHTML = hits.map(u => `
        <button type="button" class="global-search__item" onclick="openUnitFromSearch(${jsArg(u.id)})">
            <span class="global-search__name">${escapeHtml(u.name || '(unnamed)')}</span>
            <span class="global-search__meta"><span class="mono">${escapeHtml(u.sn || '')}</span>${u.site ? ' · ' + escapeHtml(u.site) : ''}${isHeavy(u) ? ' · ' + escapeHtml(UNIT_GROUPS.heavy.shortLabel) : ''}</span>
        </button>`).join('');
    box.style.display = 'block';
    document.body.classList.add('gsearch-open');
}

function openUnitFromSearch(id) {
    closeGlobalSearch();
    const input = document.getElementById('globalSearch');
    if (input) input.value = '';
    showUnitProfile(id);
}

function showUnitProfile(id) {
    const u = globalData.find(d => d.id === id);
    if (!u) { showToast(unitOutsideScope(id) ? 'This unit is outside your access (or no longer exists)' : 'Unit not found', 'warning'); return; }
    document.getElementById('unitProfileModal').dataset.unitId = id;

    document.getElementById('unitProfileTitle').textContent = u.name || u.sn || 'Unit Profile';
    const profSub = document.getElementById('unitProfileSub');
    if (profSub) profSub.textContent = [isHeavy(u) ? [u.brand, u.model].filter(Boolean).join(' ') : u.model, u.site].filter(Boolean).join(' · ');
    document.getElementById('unitProfileEditBtn').onclick = () => { closeUnitProfile(); editUnit(id); };
    document.getElementById('unitProfileHistoryBtn').onclick = () => showHistory(id);
    if (typeof m3SetUnitButton === 'function') m3SetUnitButton(u);   // 2.44.0: its 3D model, when one shows it

    const snLc = (u.sn || '').toLowerCase();
    const dash = '<span style="color:var(--text-light)">—</span>';
    const val = v => v ? escapeHtml(v) : dash;

    // When the unit's implement text matches a record in the Implements
    // database, show its key specs under the value.
    const impMatch = matchImplementForUnit(u.implement);
    const impDetail = impMatch
        ? [impMatch.brand, impMatch.code, impMatch.workingWidth ? `WW ${impMatch.workingWidth}` : '']
            .filter(Boolean).map(escapeHtml).join(' · ')
        : '';
    const impVal = u.implement
        ? `<span style="text-align:right">${escapeHtml(u.implement)}${impDetail ? `<div style="font-size:11px;color:var(--text-light);margin-top:2px">${impDetail}</div>` : ''}</span>`
        : dash;

    const heavyUnit = isHeavy(u);
    const snCell = u.sn ? `<span style="font-family:var(--font-mono);font-size:12px">${escapeHtml(u.sn)}</span>` : dash;
    const catCell = u.userCategory ? `<span class="badge badge-cat" style="font-size:10px">${escapeHtml(u.userCategory)}</span>` : dash;
    const identity = (heavyUnit ? [
        ['Group', `<span class="badge badge-cat" style="font-size:10px">${escapeHtml(UNIT_GROUPS.heavy.label)}</span>`],
        ['Brand', val(u.brand)],
        ['Model', val(u.model)],
        ['Serial Number', snCell],
        ['Machine Type', val(u.machineType)],
        ['Asset No.', val(u.assetCode)],
        ['Work Tool', val(u.workTool)],
        ['Site', val(u.site)],
        ['Year Received', val(u.yearReceived)],
        ['User Category', catCell]
    ] : [
        ['Model', val(u.model)],
        ['Serial Number', u.sn ? `<span style="font-family:var(--font-mono);font-size:12px">${escapeHtml(u.sn)}</span>` : dash],
        ['Implement', impVal],
        ['Site', val(u.site)],
        ['Year Received', val(u.yearReceived)],
        ['User Category', u.userCategory ? `<span class="badge badge-cat" style="font-size:10px">${escapeHtml(u.userCategory)}</span>` : dash]
    ]).map(([l, v]) => `<div class="profile-row"><dt class="profile-row__label">${l}</dt><dd>${v}</dd></div>`).join('');

    const statusBadge = isGood(u.status)
        ? '<span class="badge badge-good"><i class="fas fa-check"></i> Good</span>'
        : `<span class="badge badge-breakdown"><i class="fas fa-xmark"></i> ${escapeHtml(u.status || 'Breakdown')}</span>`;
    // The unit's own group's components: an excavator used to show four red
    // John Deere chips it never had.
    const compRow = groupDef(unitGroupOf(u)).components.map(c => {
        const label = c.label;
        const good = isGood(u[c.key]), na = isNotInstalled(u[c.key]);
        const state = good ? 'Good' : (clean(u[c.key]) ? escapeHtml(clean(u[c.key])) : 'Not set');
        return `<div class="profile-comp ${good ? 'ok' : na ? 'na' : 'bad'}"><i class="fas fa-${good ? 'circle-check' : na ? 'circle-minus' : 'circle-xmark'}" aria-hidden="true"></i> ${label}<span class="profile-comp__state">${state}</span></div>`;
    }).join('');
    const dmg = globalDamages
        .filter(r => r.unitId === id || (snLc && (r.sn || '').toLowerCase() === snLc))
        .sort((a, b) => (b.date || '').localeCompare(a.date || ''));
    // A unit in breakdown leads with why, for how long, and a way to its open
    // damage records (design F callout).
    const downFor = !isGood(u.status) && u.breakdownStartedAt ? `Down ${formatDuration(Date.now() - u.breakdownStartedAt)}` : '';
    const openDmg = dmg.filter(r => !r.resolved).length;
    const dmgLink = openDmg && hasAccess('damage', 'view')
        ? `<button type="button" class="profile-note__link" onclick="closeUnitProfile(); goDecision(${jsArg(`damage:${unitGroupOf(u)}:unit:${id}`)})">${
            openDmg === 1 ? 'Open damage record' : `Open ${openDmg} damage records`}</button>` : '';
    const bdReason = !isGood(u.status)
        ? `<div class="profile-note profile-note--bad"><i class="fas fa-triangle-exclamation" aria-hidden="true"></i>
            <div><strong>${escapeHtml(u.status || 'Breakdown')}${u.breakdownReason ? ' — ' + escapeHtml(u.breakdownReason) : ''}</strong>${downFor ? `<span class="profile-note__sub">${downFor}</span>` : ''}${dmgLink}</div></div>` : '';
    const stray = strayGroupFields(u);
    const strayNote = stray.length
        ? `<div class="profile-note"><i class="fas fa-triangle-exclamation"></i> This unit carries ${stray.length} field(s) belonging to another group — see Decision Inbox → Data Check.</div>` : '';

    const licenses = ['gps', 'display'].map(kind => {
        const label = kind === 'gps' ? 'GPS License' : 'Display License';
        const end = licenseExpiryEnd(u, kind);
        return `<div class="profile-row profile-row--lic"><span class="profile-row__label">${label}</span>
            <span style="display:flex;gap:8px;align-items:center;flex-wrap:wrap;justify-content:flex-end">${licenseTypeBadge(u, kind)} ${licenseBadgeFor(u, kind)}${end ? ` <span style="font-size:11.5px;color:var(--text-secondary)">exp ${escapeHtml(end)}</span>` : ''}</span></div>`;
    }).join('');

    const dmgHtml = dmg.length ? dmg.map(r => `
        <div class="profile-item">
            <span class="profile-item__date">${escapeHtml(r.date || '')}</span>
            <span class="badge badge-breakdown" style="font-size:10px">${escapeHtml(damageTypeLabel(r.damageType))}</span>
            ${r.component ? `<span class="badge badge-cat" style="font-size:10px">${escapeHtml(r.component)}</span>` : ''}
            <span class="profile-item__text" title="${escapeHtml(r.description || '')}">${escapeHtml((r.description || '').slice(0, 60))}</span>
            ${damageHasPhoto(r) || damageHasAfterPhoto(r) ? damagePhotoButtons(r) : ''}
        </div>`).join('')
        : '<div class="profile-empty">No damage records yet.</div>';

    const dist = globalLicenseStock
        .filter(r => r.txnType === 'OUT' && (r.unitId === id || (snLc && (r.sn || '').toLowerCase() === snLc)))
        .sort((a, b) => (b.date || '').localeCompare(a.date || ''));
    const distHtml = dist.length ? dist.map(r => `
        <div class="profile-item">
            <span class="profile-item__date">${escapeHtml(r.date || '')}</span>
            <span class="badge badge-good" style="font-size:10px">${escapeHtml(r.licenseType || '')}</span>
            <span style="font-size:12px">× ${Number(r.qty) || 0}</span>
            ${r.note ? `<span class="profile-item__text" title="${escapeHtml(r.note)}">${escapeHtml(r.note.slice(0, 40))}</span>` : ''}
        </div>`).join('')
        : '<div class="profile-empty">No license distributions yet.</div>';

    const hist = u.downtimeHistory || [];
    const downParts = hist.slice(-5).reverse().map(iv =>
        `<div class="profile-item"><span class="profile-item__date">${new Date(iv.start).toLocaleDateString()}</span><span style="font-size:12px">${formatDuration(iv.durationMs)}</span></div>`);
    if (u.breakdownStartedAt) {
        downParts.unshift(`<div class="profile-item"><span class="badge badge-breakdown" style="font-size:10px">In breakdown</span><span style="font-size:12px">${formatDuration(Date.now() - u.breakdownStartedAt)}</span></div>`);
    }
    const downHtml = downParts.length ? downParts.join('') : '<div class="profile-empty">No downtime history.</div>';

    // Who has worked on this machine — newest first, capped like the other lists.
    const work = workLogsForUnit(u.id, u.sn);
    const workHtml = work.length ? work.slice(0, 8).map(w => `
        <div class="profile-item">
            <span class="profile-item__date">${escapeHtml(w.date || '')}</span>
            <span style="font-size:12px"><strong>${escapeHtml(memberNameOf(w))}</strong></span>
            <span style="font-size:12px;color:var(--text-light)">${escapeHtml(formatMinutes(workLogMinutes(w)))}</span>
            ${w.task ? `<span class="profile-item__text" title="${escapeHtml(w.task)}">${escapeHtml(w.task.slice(0, 40))}</span>` : ''}
        </div>`).join('')
        : '<div class="profile-empty">No work reports for this unit yet.</div>';

    // Devices from the warehouse currently fitted to this machine.
    const fitted = devicesForUnit(u.id);
    const fittedHtml = fitted.length ? fitted.map(d => `
        <div class="profile-item">
            <span class="badge badge-cat" style="font-size:10px">${escapeHtml(d.type || 'Device')}</span>
            <span style="font-family:monospace;font-size:12px">${escapeHtml(d.sn || '')}</span>
            ${d.note ? `<span class="profile-item__text" title="${escapeHtml(d.note)}">${escapeHtml(d.note.slice(0, 30))}</span>` : ''}
        </div>`).join('')
        : '<div class="profile-empty">No warehouse devices registered to this unit.</div>';

    // Design F: status and parts first (with the breakdown callout), then
    // licences, then the identity as a two-column list; the record lists
    // follow as cards.
    document.getElementById('unitProfileBody').innerHTML = `
        <div class="profile-grid">
            <div class="profile-section profile-section--status">
                <div class="profile-section__title">Status</div>
                ${bdReason || `<div class="profile-status">${statusBadge}</div>`}
                <div class="profile-section__title profile-section__title--sub">${heavyUnit ? 'Components' : 'Parts'}</div>
                <div class="profile-comps">${compRow}</div>
                ${strayNote}
                ${heavyUnit ? '' : `<div class="profile-section__title profile-section__title--sub">Licenses</div>
                ${licenses}`}
            </div>
            <div class="profile-section profile-section--identity">
                <div class="profile-section__title">Identity</div>
                <dl class="profile-dl">${identity}</dl>
                ${u.remarks ? `<div class="profile-note">${escapeHtml(u.remarks)}</div>` : ''}
            </div>
            <div class="profile-section">
                <div class="profile-section__title">Damage History (${dmg.length})</div>
                <div class="profile-list">${dmgHtml}</div>
            </div>
            ${heavyUnit ? '' : `<div class="profile-section">
                <div class="profile-section__title">License Distribution (${dist.length})</div>
                <div class="profile-list">${distHtml}</div>
            </div>`}
            <div class="profile-section">
                <div class="profile-section__title">Attachments</div>
                <div class="profile-attach">${renderAttachCell(u)}</div>
            </div>
            <div class="profile-section">
                <div class="profile-section__title">Downtime</div>
                <div class="profile-list">${downHtml}</div>
            </div>
            <div class="profile-section">
                <div class="profile-section__title">Team Work (${work.length})</div>
                <div class="profile-list">${workHtml}</div>
            </div>
            <div class="profile-section">
                <div class="profile-section__title">Installed Devices (${fitted.length})</div>
                <div class="profile-list">${fittedHtml}</div>
            </div>
            ${typeof unitJobsProfileHtml === 'function' ? unitJobsProfileHtml(u) : ''}
        </div>`;

    document.getElementById('unitProfileModal').classList.add('open');
}

// ---- Storage ----
function loadDamages() {
    try {
        const raw = localStorage.getItem(DAMAGE_STORAGE_KEY);
        applyUnitScopeToData({ damages: raw ? JSON.parse(raw) : [] });
    } catch (e) {
        applyUnitScopeToData({ damages: [] });
    }
    updateDamageCount();
    return globalDamages.length > 0;
}

function saveDamages() {
    if (isUnitScoped()) return;
    try {
        localStorage.setItem(DAMAGE_STORAGE_KEY, JSON.stringify(globalDamages));
        checkStorageUsage(); // photos are the main storage driver
    } catch (e) {
        showToast('Storage is full. Damage record not saved.', 'error');
    }
}

function updateDamageCount() {
    const el = document.getElementById('damageCount');
    if (el) el.textContent = `${globalDamages.length} damage records`;
}

// Apply the current search + type filter and sort newest-first. Shared by the
// table renderer and the CSV export so both stay in sync.
// Kerusakan opens per equipment group from the sidebar. '' = both.
let damageGroup = '';

// A record follows its live unit; one whose unit is gone keeps the group it
// was stamped with (heavy records carry unitGroup:'heavy', tractor ones none).
function damageGroupOfRecord(d) {
    const u = liveUnitFor(d);
    if (u) return unitGroupOf(u);
    return d && d.unitGroup === 'heavy' ? 'heavy' : 'tractor';
}

function setDamageGroup(g) {
    const sc = effectiveUnitScope();
    if (sc === 'tractor' || sc === 'heavy') g = sc;
    damageGroup = (g === 'tractor' || g === 'heavy') ? g : '';
    const sel = document.getElementById('damageGroupFilter');
    if (sel && sel.value !== damageGroup) sel.value = damageGroup;
    if (currentView === 'damage') { populateDamageUnitSelect(); renderDamageTable(); }
    markActiveNav();
}

// One unit's records, opened from its "N open damage" chip or Data Check —
// matched by the live unit, as the chip counts them, not by search text (a
// corrected SN, or SN1 also matching SN10). Typing a search drops it.
let damageUnitFilter = '';
function clearDamageUnitFilter() {
    damageUnitFilter = '';
    renderDamageTable();
}

// The Repair filter: '' any, 'open', 'repaired'.
function damageRepairMatch(d, val) {
    if (val === 'open') return !d.resolved;
    if (val === 'repaired') return !!d.resolved;
    return true;
}

// opts.anyRepair leaves the Repair filter out — the summary tiles count both
// sides of it.
function getFilteredDamages(opts) {
    const query = (document.getElementById('damageSearch')?.value || '').toLowerCase().trim();
    const typeVal = (document.getElementById('damageTypeFilter')?.value || '');
    const repairVal = opts && opts.anyRepair ? '' : (document.getElementById('damageRepairFilter')?.value || '');

    let rows = [...globalDamages];
    if (damageUnitFilter) rows = rows.filter(d => (liveUnitFor(d) || {}).id === damageUnitFilter);
    if (damageGroup) rows = rows.filter(d => damageGroupOfRecord(d) === damageGroup);
    if (typeVal) rows = rows.filter(d => d.damageType === typeVal);
    if (repairVal) rows = rows.filter(d => damageRepairMatch(d, repairVal));
    if (query) rows = rows.filter(d => {
        const lu = liveUnitFor(d);
        return `${lu ? (lu.name || '') + ' ' + (lu.sn || '') : ''} ${d.unitName} ${d.sn} ${d.site} ${d.damageType} ${d.component} ${d.description}`
            .toLowerCase().includes(query);
    });

    rows.sort((a, b) => {
        const da = a.date || '', db = b.date || '';
        if (da !== db) return da < db ? 1 : -1;          // date desc
        return (b.createdAt || 0) - (a.createdAt || 0);   // tie-break newest-first
    });
    return rows;
}

// ---- Unit picker ----
// Single source of truth for how a unit is shown/typed in the damage picker.
function damageUnitLabel(u) {
    return `${u.name || '(no name)'}${u.sn ? ' — ' + u.sn : ''}`;
}

// Fill the searchable datalist behind the #dmgUnit input. With selectedId, also
// pre-fill the input with that unit's label (used when editing).
function populateDamageUnitSelect(selectedId) {
    const input = document.getElementById('dmgUnit');
    const list = document.getElementById('dmgUnitList');
    if (!input || !list) return;
    // Opened from one group's menu, the suggestions are that group's units.
    // Typing any other unit still works — this narrows the list, not the form.
    const units = [...globalData]
        .filter(u => !damageGroup || unitGroupOf(u) === damageGroup || u.id === selectedId)
        .sort((a, b) => (a.name || '').localeCompare(b.name || ''));
    list.innerHTML = units.map(u =>
        `<option value="${escapeHtml(damageUnitLabel(u))}"></option>`
    ).join('');
    if (selectedId) {
        const u = globalData.find(x => x.id === selectedId);
        input.value = u ? damageUnitLabel(u) : '';
    } else {
        input.value = '';
    }
}

// Resolve the free-typed picker text back to a unit: exact label match first,
// then fall back to matching the serial number after the "—" separator.
function resolveDamageUnit(val) {
    val = (val || '').trim();
    if (!val) return null;
    const lc = val.toLowerCase();

    // 1. Full "Nama — SN" label, as offered by the datalist.
    let u = globalData.find(x => damageUnitLabel(x).toLowerCase() === lc);
    // 2. Serial number after the "—" separator (partially typed label).
    if (!u && val.includes('—')) {
        const sn = val.split('—').pop().trim().toLowerCase();
        if (sn) u = globalData.find(x => (x.sn || '').toLowerCase() === sn);
    }
    // 3/4. Plain nickname or plain serial number — the field's own hint says
    // "ketik nama atau SN", so accept either on its own.
    if (!u) u = globalData.find(x => (x.name || '').toLowerCase() === lc);
    if (!u) u = globalData.find(x => (x.sn || '').toLowerCase() === lc);
    return u || null;
}

// Find the CURRENT unit for a saved record (damage / license distribution) so
// renames in the unit database reflect everywhere. Matches by unitId first,
// then by serial number; returns null if the unit no longer exists (caller
// falls back to the stored snapshot).
function liveUnitFor(rec) {
    if (!rec) return null;
    if (rec.unitId) {
        const u = globalData.find(x => x.id === rec.unitId);
        if (u) return u;
    }
    if (rec.sn) {
        const sn = (rec.sn || '').toLowerCase();
        const u = globalData.find(x => (x.sn || '').toLowerCase() === sn);
        if (u) return u;
    }
    return null;
}

// On a heavy unit: what this open record holds, and whether the unit agrees.
function damageUnitChip(d, unit) {
    if (d.resolved || !unit || !isHeavy(unit)) return '';
    const field = damageHeldField(d, unit);
    if (!field) return '';
    const what = field === 'status' ? 'Unit' : damageFieldLabel(field);
    return isBrokenValue(field === 'status' ? unit.status : unit[field])
        ? `<span class="dmg-unit-chip dmg-unit-chip--down" title="Held in Breakdown by this damage">${escapeHtml(what)}: Breakdown</span>`
        : `<span class="dmg-unit-chip dmg-unit-chip--off" title="The unit is Good while this damage is still open — see Data Check">${escapeHtml(what)} is Good</span>`;
}

// Open damage records per unit, counted once per render of a unit table
// (a per-row search over every record made a table of hundreds slow).
let _openDmgIdx = null;
function openDamageCountFor(unit) {
    if (!_openDmgIdx) {
        _openDmgIdx = new Map();
        (globalDamages || []).forEach(d => {
            if (d.resolved) return;
            const u = liveUnitFor(d);
            if (u) _openDmgIdx.set(u.id, (_openDmgIdx.get(u.id) || 0) + 1);
        });
    }
    return _openDmgIdx.get(unit.id) || 0;
}
// The Unit Database's "N open damage" chips, updated without rebuilding the
// table (a rebuild drops the ticked rows an open Bulk Edit works on).
function refreshOpenDamageChips() {
    _openDmgIdx = null;
    document.querySelectorAll('#editBody .inline-edit[data-field="name"][data-id]').forEach(el => {
        const unit = globalData.find(u => u.id === el.dataset.id);
        const td = el.closest('td');
        if (!unit || !td) return;
        td.querySelectorAll('.dmg-open-chip').forEach(c => c.remove());
        const html = openDamageChipFor(unit);
        if (html) td.insertAdjacentHTML('beforeend', html);
    });
}

function openDamageChipFor(unit) {
    if (!unit || !isHeavy(unit) || !hasAccess('damage', 'view')) return '';
    const n = openDamageCountFor(unit);
    if (!n) return '';
    return ` <button type="button" class="dmg-open-chip" title="Open damage records on this unit — open Damage"
        onclick="event.stopPropagation(); goDecision(${jsArg('damage:heavy:unit:' + unit.id)})"><i class="fas fa-screwdriver-wrench"></i> ${n} open damage</button>`;
}

// ---- Render ----
// "23 Oct" this year, "23 Oct 2025" before it. The ISO date stays in the
// cell's title, the CSV and the forms.
function damageDayLabel(iso) {
    const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(iso || '');
    if (!m) return iso || '';
    const label = `${+m[3]} ${MONTH_NAMES[+m[2] - 1]}`;
    return m[1] === toISODate().slice(0, 4) ? label : `${label} ${m[1]}`;
}

// Chip colour per stored damage type (the words come from damageTypeLabel).
const DAMAGE_TYPE_CHIP = { Mekanis: 'mech', Software: 'soft', 'Device Precision': 'device' };
// The row's "⋯" actions button, and the one whose menu is open now.
const DAMAGE_MORE_ICON = '<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="5" cy="12" r="1"></circle><circle cx="12" cy="12" r="1"></circle><circle cx="19" cy="12" r="1"></circle></svg>';
let _dmgMenuBtn = null;

// The four tiles over the table, from the records in the current group,
// search, type and unit filter. Repair time counts whole days from the
// damage date to the repair date — both are calendar dates, no hours.
function renderDamageKpis(rows) {
    const set = (id, v) => { const el = document.getElementById(id); if (el) el.textContent = v; };
    const isDay = v => /^\d{4}-\d{2}-\d{2}$/.test(v || '');
    const month = toISODate().slice(0, 7);
    let open = 0, down = 0, doneMonth = 0, days = 0, timed = 0;
    rows.forEach(d => {
        if (!d.resolved) {
            open++;
            // Holding its unit (or one of its components) in Breakdown now.
            const u = liveUnitFor(d);
            const f = damageHeldField(d, u);
            if (f && isBrokenValue(f === 'status' ? u.status : u[f])) down++;
            return;
        }
        if (String(d.resolvedAt || '').slice(0, 7) === month) doneMonth++;
        if (isDay(d.date) && isDay(d.resolvedAt) && d.resolvedAt >= d.date) {
            days += (Date.parse(d.resolvedAt) - Date.parse(d.date)) / 86400000;
            timed++;
        }
    });
    set('dmgKpiOpen', open);
    set('dmgKpiDown', down);
    set('dmgKpiRepaired', doneMonth);
    set('dmgKpiRepairedLabel', `Repaired in ${new Date().toLocaleString('en-US', { month: 'long' })}`);
    let avg = '—';
    if (timed) {
        const v = days / timed;
        const r = v < 10 ? Math.round(v * 10) / 10 : Math.round(v);
        avg = r === 0 ? 'Same day' : `${r} ${r === 1 ? 'day' : 'days'}`;
    }
    set('dmgKpiAvg', avg);
    const tile = document.getElementById('dmgKpiAvgTile');
    if (tile) tile.title = timed
        ? `From the damage date to the repair date, over ${timed} repaired record${timed === 1 ? '' : 's'}`
        : 'No repaired record with both dates yet';
}

function renderDamageTable() {
    renderPrecisionFixBanner();
    populateDamageTypeOptions();
    closeDamageMenu();
    updateDamageCount();
    // A re-render (search, filter, a cloud snapshot) draws fresh, unticked
    // rows — so the selection is dropped with them. Re-reading the OLD boxes
    // here kept "Delete selected" armed for rows no longer on screen.
    document.querySelectorAll('.damage-check').forEach(cb => { cb.checked = false; });
    selectedDamageIds.clear();
    updateSelectedDamageCount();

    const selectAllBox = document.getElementById('selectAllDamage');
    if (selectAllBox) selectAllBox.checked = false;

    // The tiles count both sides of the Repair filter; the table applies it.
    const base = getFilteredDamages({ anyRepair: true });
    renderDamageKpis(base);
    const repairVal = document.getElementById('damageRepairFilter')?.value || '';
    const rows = repairVal ? base.filter(d => damageRepairMatch(d, repairVal)) : base;
    const tbody = document.getElementById('damageBody');
    if (!tbody) return;
    const unitChip = document.getElementById('damageUnitFilterChip');
    if (unitChip) {
        const fu = damageUnitFilter ? globalData.find(u => u.id === damageUnitFilter) : null;
        unitChip.hidden = !damageUnitFilter;
        unitChip.innerHTML = damageUnitFilter
            ? `Unit: ${escapeHtml(fu ? fu.name || fu.sn || '' : '—')} <i class="fas fa-xmark" aria-hidden="true"></i>` : '';
    }

    const hasFilter = (document.getElementById('damageSearch')?.value || '') ||
                      (document.getElementById('damageTypeFilter')?.value || '') || repairVal || damageUnitFilter;

    // "14 damage records", or "Showing 3 of 14 records" of the group shown.
    const countEl = document.getElementById('damageCount');
    if (countEl && hasFilter) {
        const all = damageGroup ? globalDamages.filter(d => damageGroupOfRecord(d) === damageGroup).length : globalDamages.length;
        countEl.textContent = `Showing ${rows.length} of ${all} records`;
    } else if (countEl) {
        countEl.textContent = `${rows.length} damage record${rows.length === 1 ? '' : 's'}`;
    }

    if (rows.length === 0) {
        tbody.innerHTML = `<tr><td colspan="8" class="dmg-empty">${
            hasFilter ? 'No damage records match the filter'
                      : 'No damage records yet. Click <strong>Report damage</strong> to get started.'
        }</td></tr>`;
        return;
    }

    tbody.innerHTML = rows.map((d, i) => {
        const lu = liveUnitFor(d);
        const uName = lu ? (lu.name || '') : (d.unitName || '');
        const uSn   = lu ? (lu.sn || '')   : (d.sn || '');
        const uSite = lu ? (lu.site || '') : (d.site || '');
        const id = jsArg(d.id);
        const meta = [uSite, uSn].filter(Boolean).map(escapeHtml).join(' · ');
        // A unit still in the database opens its profile; a deleted one is
        // just its stored name.
        const unitName = lu
            ? `<button type="button" class="dmg-unit__name dmg-unit__link" title="View unit profile" onclick="showUnitProfile(${jsArg(lu.id)})">${escapeHtml(uName || uSn) || '—'}</button>`
            : `<span class="dmg-unit__name">${escapeHtml(uName || uSn) || '—'}</span>`;
        const desc = d.description || '';
        const what = (d.component ? `<span class="dmg-what__comp">${escapeHtml(d.component)}</span>` : '')
            + (desc ? `<span class="dmg-what__desc" title="${escapeHtml(desc)}">${escapeHtml(desc)}</span>` : '');
        const repair = d.resolved
            ? `<span class="dmg-state badge dmg-state--done"${d.resolvedAt ? ` title="Repaired ${escapeHtml(d.resolvedAt)}"` : ''}><span class="dmg-state__dot" aria-hidden="true"></span>Repaired${
                d.resolvedAt ? ` <span class="dmg-state__when">${escapeHtml(damageDayLabel(d.resolvedAt))}</span>` : ''}</span>`
            : `<span class="dmg-state badge dmg-state--open"><span class="dmg-state__dot" aria-hidden="true"></span>Open</span>${damageUnitChip(d, lu)}`;
        const who = escapeHtml(`${uName || uSn || 'unit'}, ${d.date || ''}`);
        // Row actions: one "⋯" menu on a desktop row (design F), the same
        // buttons laid out in the card on a phone. Every one needs edit access.
        const act = (cls, icon, text, call, title) =>
            `<button type="button" class="dmg-menu__item${cls}"${title ? ` title="${title}"` : ''} onclick="closeDamageMenu();${call}(${id})"><i class="fas ${icon}" aria-hidden="true"></i><span class="dmg-menu__text">${text}</span></button>`;
        const actions = (d.resolved
                ? act(' dmg-menu__item--main', 'fa-rotate-left', 'Reopen', 'reopenDamage', 'Reopen — the repair did not hold')
                : act(' dmg-menu__item--main', 'fa-wrench', 'Mark as repaired', 'openDamageRepair', 'Mark as done &amp; restore unit status'))
            + act(' dmg-menu__item--icon', 'fa-pen', 'Edit', 'editDamage', '')
            + act(' dmg-menu__item--icon dmg-menu__item--danger', 'fa-trash', 'Delete', 'deleteDamage', '');
        return `
        <tr class="${d.resolved ? 'dmg-row dmg-row--done' : 'dmg-row'}">
            <td class="col-check"><input type="checkbox" class="damage-check" data-id="${escapeHtml(d.id)}" aria-label="Select damage record: ${who}" onchange="updateSelectedDamageCount()"></td>
            <td data-label="Date" class="dmg-date"><span title="${escapeHtml(d.date || '')}">${escapeHtml(damageDayLabel(d.date))}</span>${queuedTag('damages', d.id)}</td>
            <td data-label="Unit" class="dmg-unit">${unitName}${meta ? `<span class="dmg-unit__meta">${meta}</span>` : ''}</td>
            <td data-label="Type" class="dmg-type-cell"><span class="dmg-type badge dmg-type--${DAMAGE_TYPE_CHIP[d.damageType] || 'other'}">${escapeHtml(damageTypeLabel(d.damageType)) || '—'}</span></td>
            <td data-label="What happened" class="dmg-what">${what || '<span class="dmg-none">—</span>'}</td>
            <td data-label="Photos" class="dmg-photos">${damagePhotoButtons(d, { addAfter: true })}</td>
            <td data-label="Repair" class="dmg-repair-cell">${repair}</td>
            <td class="col-actions dmg-act-cell">
                <div class="dmg-actions editonly--damage">
                    <button type="button" class="dmg-more" aria-expanded="false" aria-controls="dmgMenu${i}"
                        aria-label="Actions for the damage on ${who}" title="Actions" onclick="toggleDamageMenu(this, event)">${DAMAGE_MORE_ICON}</button>
                    <div class="dmg-menu" id="dmgMenu${i}">${actions}</div>
                </div>
            </td>
        </tr>`;
    }).join('');
}

// ---- Row actions menu ----
// The "⋯" button on a desktop row opens its menu fixed to the screen, so the
// table's own scroll box does not clip it near the bottom. One is open at a
// time; Escape, a click or focus elsewhere, scrolling and a re-render close
// it. On a phone the button is hidden and the menu's buttons sit in the card.
// (DAMAGE_MORE_ICON and _dmgMenuBtn are declared with the render helpers.)

// Opened from the keyboard (Enter / Space: a click with no pointer detail),
// the first item takes the focus; a mouse click leaves it on the button.
function toggleDamageMenu(btn, ev) {
    const wasOpen = _dmgMenuBtn === btn;
    closeDamageMenu();
    const menu = btn && btn.nextElementSibling;
    if (wasOpen || !menu) return;
    _dmgMenuBtn = btn;
    btn.setAttribute('aria-expanded', 'true');
    menu.classList.add('is-open');
    const r = btn.getBoundingClientRect();
    const h = menu.offsetHeight, w = menu.offsetWidth;
    const below = r.bottom + 4 + h <= window.innerHeight - 8;
    menu.style.top = `${Math.max(8, below ? r.bottom + 4 : r.top - 4 - h)}px`;
    menu.style.left = `${Math.max(8, Math.min(r.right - w, window.innerWidth - w - 8))}px`;
    const first = menu.querySelector('button');
    if (first && !(ev && ev.detail > 0)) first.focus({ preventScroll: true });
}

function closeDamageMenu(refocus) {
    const btn = _dmgMenuBtn;
    if (!btn) return;
    _dmgMenuBtn = null;
    btn.setAttribute('aria-expanded', 'false');
    const menu = btn.nextElementSibling;
    if (menu) {
        menu.classList.remove('is-open');
        menu.style.top = '';
        menu.style.left = '';
    }
    if (refocus && btn.isConnected) btn.focus();
}

document.addEventListener('click', e => {
    if (_dmgMenuBtn && !_dmgMenuBtn.parentElement.contains(e.target)) closeDamageMenu();
});
document.addEventListener('focusin', e => {
    if (_dmgMenuBtn && !_dmgMenuBtn.parentElement.contains(e.target)) closeDamageMenu();
});
// Fixed to the screen, so it would float away from its row.
window.addEventListener('scroll', () => closeDamageMenu(), true);
window.addEventListener('resize', () => closeDamageMenu());
document.addEventListener('keydown', e => {
    if (!_dmgMenuBtn) return;
    const items = [..._dmgMenuBtn.nextElementSibling.querySelectorAll('button')];
    const at = items.indexOf(document.activeElement);
    if (e.key === 'Escape') {
        // Only the menu: the global handler would close a dialog as well.
        e.stopImmediatePropagation();
        closeDamageMenu(true);
    } else if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
        e.preventDefault();
        const step = e.key === 'ArrowDown' ? 1 : -1;
        items[(at + step + items.length) % items.length].focus({ preventScroll: true });
    } else if (e.key === 'Home' || e.key === 'End') {
        e.preventDefault();
        items[e.key === 'Home' ? 0 : items.length - 1].focus({ preventScroll: true });
    }
});

// The Repair filter starts at "Any" each time Damage is opened. A link from
// another page (an "N open damage" chip, Data Check) means "show this unit's
// records", and a "Repaired" left over from last time would hide them.
let _dmgLastView = '';
document.addEventListener('ot:view', e => {
    const view = e.detail && e.detail.view;
    if (view === 'damage' && _dmgLastView !== 'damage') {
        const sel = document.getElementById('damageRepairFilter');
        if (sel && sel.value) { sel.value = ''; renderDamageTable(); }
    }
    _dmgLastView = view;
});

// ---- Selection ----
function toggleSelectAllDamages() {
    const checked = document.getElementById('selectAllDamage').checked;
    // 2.42.0: only the rows on screen — never those still behind "Show more" (tables.js).
    document.querySelectorAll('.damage-check').forEach(cb => { cb.checked = checked && !cb.closest('tr.tw-hide'); });
    updateSelectedDamageCount();
}

function updateSelectedDamageCount() {
    selectedDamageIds.clear();
    document.querySelectorAll('.damage-check:checked').forEach(cb => selectedDamageIds.add(cb.dataset.id));
    const count = selectedDamageIds.size;
    const countEl = document.getElementById('selectedDamageCount');
    const btn = document.getElementById('btnDeleteSelectedDamage');
    if (countEl) countEl.textContent = count;
    if (btn) btn.style.display = count > 0 ? '' : 'none';
}

// ---- Component sub-field ----
// The component list applies to every damage type (mechanical, software,
// device precision), so the field stays visible; it is always optional.
// Built-in types first, then the owner's extra ones (Master Lists → Damage
// Types). A record keeps a type that has since left the list.
function damageTypeChoices(keep) {
    const list = DAMAGE_TYPES.concat((masterLists.damageType || []).filter(t => !DAMAGE_TYPES.includes(t)));
    if (keep && !list.includes(keep)) list.push(keep);
    return list;
}
function populateDamageTypeOptions(keep) {
    const form = document.getElementById('dmgType');
    if (form) {
        const cur = keep !== undefined ? keep : form.value;
        form.innerHTML = '<option value="">Select type…</option>' + damageTypeChoices(cur).map(t =>
            `<option value="${escapeHtml(t)}">${escapeHtml(damageTypeLabel(t))}</option>`).join('');
        form.value = cur || '';
    }
    const filter = document.getElementById('damageTypeFilter');
    if (filter) {
        const cur = filter.value;
        const used = [...new Set(globalDamages.map(d => d.damageType).filter(Boolean))];
        const opts = damageTypeChoices().concat(used.filter(t => !damageTypeChoices().includes(t)));
        filter.innerHTML = '<option value="">All types</option>' + opts.map(t =>
            `<option value="${escapeHtml(t)}">${escapeHtml(t === 'Device Precision' ? 'Device precision' : damageTypeLabel(t))}</option>`).join('');
        filter.value = opts.includes(cur) ? cur : '';
    }
}

function onDamageTypeChange() {
    const group = document.getElementById('dmgComponentGroup');
    if (group) group.style.display = '';
}

// ---- Modal: Add / Edit ----
function showAddDamageForm() {
    if (!requireEdit('damage')) return;
    document.getElementById('damageModalTitle').textContent = 'Report damage';
    document.getElementById('editDamageId').value = '';
    document.getElementById('damageForm').reset();
    document.getElementById('dmgDate').value = toISODate();
    populateDamageUnitSelect();
    renderDamageComponentOptions();
    populateDamageTypeOptions('');
    onDamageTypeChange();
    _dmgFormGen++;
    _dmgPhotoBusy = 0;
    _dmgPhotoData = '';
    _dmgPhotoDirty = false;
    _dmgPhotoLoading = false;
    // A new record is open, not repaired — its After photo comes with
    // "Mark done", so the slot is shown only when editing.
    _dmgAfterData = '';
    _dmgAfterDirty = false;
    _dmgAfterLoading = false;
    showDamageAfterSlot(false);
    setDamagePhotoPreview();
    const bdGroup = document.getElementById('dmgSetBreakdownGroup');
    if (bdGroup) bdGroup.style.display = '';
    // 2.15.4: a new open record always sets Breakdown (the box is hidden).
    const bdBox = document.getElementById('dmgSetBreakdown');
    if (bdBox) bdBox.checked = true;
    const bdLabel = document.querySelector('label[for="dmgSetBreakdown"]');
    if (bdLabel) bdLabel.style.display = 'none';
    const rep = document.getElementById('dmgAlreadyRepairedRow');
    if (rep) rep.style.display = '';
    onDamageAlreadyRepairedChange();
    document.getElementById('damageModal').classList.add('open');
}

// A damage that is fixed already is recorded as done and never puts the unit
// into Breakdown, so the "set Breakdown" box does not apply to it.
function onDamageAlreadyRepairedChange() {
    const on = !!document.getElementById('dmgAlreadyRepaired')?.checked;
    const date = document.getElementById('dmgRepairedDate');
    if (date) {
        date.disabled = !on;
        if (on && !date.value) date.value = toISODate();
    }
    const bd = document.getElementById('dmgSetBreakdown');
    if (bd) bd.disabled = on;
}

function editDamage(id) {
    if (!requireEdit('damage')) return;
    const rec = globalDamages.find(d => d.id === id);
    if (!rec) return;

    document.getElementById('damageModalTitle').textContent = 'Edit damage';
    document.getElementById('editDamageId').value = id;
    document.getElementById('dmgDate').value = rec.date || '';
    // Prefer the current unit (by id or serial) so a renamed unit shows its new
    // name; fall back to the stored snapshot if the unit was deleted.
    const liveDmg = liveUnitFor(rec);
    populateDamageUnitSelect(liveDmg ? liveDmg.id : rec.unitId);
    const dmgUnitInput = document.getElementById('dmgUnit');
    if (dmgUnitInput && !dmgUnitInput.value) {
        dmgUnitInput.value = `${rec.unitName || ''}${rec.sn ? ' — ' + rec.sn : ''}`;
    }
    populateDamageTypeOptions(rec.damageType || '');
    renderDamageComponentOptions();
    // Keep a component that was deleted from the list still selectable here.
    const compSel = document.getElementById('dmgComponent');
    if (rec.component && !Array.from(compSel.options).some(o => o.value === rec.component)) {
        compSel.insertAdjacentHTML('beforeend', `<option value="${escapeHtml(rec.component)}">${escapeHtml(rec.component)}</option>`);
    }
    compSel.value = rec.component || '';
    document.getElementById('dmgDescription').value = rec.description || '';
    onDamageTypeChange();
    _dmgFormGen++;
    _dmgPhotoBusy = 0;
    _dmgPhotoData = rec.photo || '';
    _dmgPhotoDirty = false;
    _dmgPhotoLoading = !_dmgPhotoData && damageHasPhoto(rec);
    _dmgAfterData = '';
    _dmgAfterDirty = false;
    _dmgAfterLoading = damageHasAfterPhoto(rec);
    showDamageAfterSlot(true);
    setDamagePhotoPreview();
    // An open record that says what it holds can be linked or unlinked here;
    // older records and repaired ones keep their link as it is.
    const bdGroup = document.getElementById('dmgSetBreakdownGroup');
    const linkable = !rec.resolved && Object.prototype.hasOwnProperty.call(rec, 'drove');
    if (bdGroup) bdGroup.style.display = linkable ? '' : 'none';
    const bd = document.getElementById('dmgSetBreakdown');
    // 2.15.4: Breakdown is automatic for NEW records. An existing record
    // keeps what it holds, so fixing a typo never changes the unit; the box
    // shows (only) for an open record that holds nothing, to link it.
    if (bd) { bd.checked = linkable && !!rec.drove; bd.disabled = false; }
    const bdLabel = document.querySelector('label[for="dmgSetBreakdown"]');
    if (bdLabel) bdLabel.style.display = linkable && !rec.drove ? '' : 'none';
    const rep = document.getElementById('dmgAlreadyRepairedRow');
    if (rep) rep.style.display = 'none';
    const repBox = document.getElementById('dmgAlreadyRepaired');
    if (repBox) repBox.checked = false;
    document.getElementById('damageModal').classList.add('open');

    if (_dmgPhotoLoading) loadDamageSlot('before', id);
    if (_dmgAfterLoading) loadDamageSlot('after', id);
}

// The photos live in documents of their own, so they arrive after the form
// does. A result is dropped once the form was closed or opened again (for
// this record or another), and never overwrites a photo the user already
// changed in that slot — their choice must not be undone by a fetch they
// started before making it.
function loadDamageSlot(side, id) {
    const gen = _dmgFormGen;
    const after = side === 'after';
    const current = () => gen === _dmgFormGen && document.getElementById('damageModal').classList.contains('open');
    (after ? loadDamageAfterPhoto : loadDamagePhoto)(id).then(photo => {
        if (!current()) return;
        if (after) { _dmgAfterLoading = false; if (!_dmgAfterDirty) _dmgAfterData = photo; }
        else { _dmgPhotoLoading = false; if (!_dmgPhotoDirty) _dmgPhotoData = photo; }
        setDamagePhotoPreview(side);
    }).catch(err => {
        console.error(`[damage] ${side} photo load failed:`, err);
        if (!current()) return;
        if (after) _dmgAfterLoading = false; else _dmgPhotoLoading = false;
        setDamagePhotoPreview(side);
        showToast(`Existing ${after ? 'After ' : ''}photo failed to load — it is still saved`, 'warning');
    });
}

function showDamageAfterSlot(show) {
    const g = document.getElementById('dmgAfterGroup');
    if (g) g.style.display = show ? '' : 'none';
}

function saveDamage(event) {
    event.preventDefault();
    if (!requireEdit('damage')) return;
    if (_dmgPhotoBusy > 0) { showToast('The photo is still being processed — save again in a moment', 'warning'); return; }
    // Refused before anything is written, so the record never says it has an
    // After photo that was not sent.
    const afterBlock = _dmgAfterDirty && document.getElementById('editDamageId').value ? damageAfterPhotoBlocker() : '';
    if (afterBlock) { showToast(afterBlock, 'warning'); return; }

    const id = document.getElementById('editDamageId').value;
    const unit = resolveDamageUnit(document.getElementById('dmgUnit').value);
    if (!unit) { showToast('Pick a unit from the list (type a name or SN)', 'warning'); return; }

    // A component of the other group is refused in both directions: GPS on an
    // excavator would flip a field it does not own, Camera AI on a tractor
    // would do the same the other way. Editing only the text of a legacy record
    // that is already like that stays allowed.
    const comp = document.getElementById('dmgComponent').value;
    const old = id ? globalDamages.find(d => d.id === id) : null;
    const moved = !old || comp !== (old.component || '') || ((liveUnitFor(old) || {}).id !== unit.id);
    if (comp && moved && componentGroupConflict(comp, unit)) {
        const own = groupDef(unitGroupOf(unit)).shortLabel;
        showToast(`Component "${comp}" does not belong to ${own} — pick a ${own} component`, 'warning');
        return;
    }

    const type = document.getElementById('dmgType').value;
    // Setting a COMPONENT to Breakdown needs to know which group's components
    // the unit has. For a unit whose group is unreadable nobody knows, so
    // refuse before the record is saved rather than save it half-linked.
    if (!id && !document.getElementById('dmgAlreadyRepaired')?.checked && hasUnreadableGroup(unit)
        && document.getElementById('dmgSetBreakdown')?.checked) {
        const f = damageTargetField(type, comp, unit);
        if (f && f !== DAMAGE_DRIVES_NOTHING && (TRACTOR_ONLY_FIELDS.includes(f) || HEAVY_ONLY_FIELDS.includes(f))) {
            showToast(`This unit's group ("${plainText(unit.unitGroup)}") is not recognised — set it first via Check Data`, 'warning');
            return;
        }
    }
    const data = {
        date: document.getElementById('dmgDate').value,
        unitId: unit.id,
        unitName: unit.name || '',
        sn: unit.sn || '',
        site: unit.site || '',
        damageType: type,
        component: document.getElementById('dmgComponent').value,
        description: document.getElementById('dmgDescription').value.trim(),
        // Only the flag lives on the record; the image goes to damagePhotos.
        hasPhoto: _dmgPhotoDirty ? !!_dmgPhotoData
                                 : damageHasPhoto(globalDamages.find(d => d.id === id))
    };
    // Untouched photos are left exactly as they are — not re-read, not
    // rewritten, not cleared. Writing photo:'' unconditionally would wipe a
    // legacy inline photo that has not been migrated yet, on a save that only
    // meant to fix a typo.
    if (_dmgPhotoDirty) data.photo = '';
    // Same for the After photo: the flag changes only when that slot did.
    if (_dmgAfterDirty && id) data.hasAfterPhoto = !!_dmgAfterData;
    // The unit's group, on every record (v167): accounts limited to one group
    // read only records that carry theirs. Restamped when a record moves.
    data.unitGroup = hasUnreadableGroup(unit) ? '' : unitGroupOf(unit);
    // What an edit does to the unit(s): give back what it held, take hold of
    // the new place. Worked out before anything is written.
    const link = id ? _planDamageEdit(old, data, unit) : null;
    if (link) Object.assign(data, link.recFields);
    // "Already repaired on …": a record of damage that is fixed already. It
    // never touches the unit — adding it open and marking it done would log a
    // breakdown of a few seconds that never happened.
    const repairedOn = !id && document.getElementById('dmgAlreadyRepaired')?.checked
        ? (document.getElementById('dmgRepairedDate').value || '') : '';
    if (!id && document.getElementById('dmgAlreadyRepaired')?.checked) {
        if (!repairedOn) { showToast('Fill in the date it was repaired', 'warning'); return; }
        if (repairedOn < data.date) { showToast('The repair date is before the damage date', 'warning'); return; }
        if (repairedOn > toISODate()) { showToast('The repair date is in the future', 'warning'); return; }
    }

    // Kept in case the server refuses the save — see rememberUnsent.
    const snap = _snapDamage();
    const unsentLabel = `damage record — ${data.unitName || data.sn || 'unit'}, ${data.date}`;
    const onFail = err => rememberUnsent(unsentLabel, err, () => _reopenDamage(snap));
    const idx = id ? globalDamages.findIndex(d => d.id === id) : -1;
    const savedId = id || generateDamageId();
    // A photo being added or replaced goes out BEFORE the record. Writes from
    // one phone reach the server in order, so no other device sees the record
    // change (and drop its copy of the photo) before the new photo is there,
    // and the record's "waiting to send" mark stays on until the photo is
    // through too. A removal goes AFTER, so the record never points at a
    // photo that is already gone.
    if (!id || idx !== -1) {
        if (_dmgPhotoDirty && _dmgPhotoData) sendDamageBeforePhoto(savedId, _dmgPhotoData);
        if (_dmgAfterDirty && id && _dmgAfterData) sendDamageAfterPhoto({ id, ...data }, _dmgAfterData);
    }
    if (id) {
        if (idx !== -1) {
            globalDamages[idx] = { ...globalDamages[idx], ...data, updatedAt: Date.now() };
            saveDamages();
            cloudPushDamage(globalDamages[idx], onFail);
            logEvent({
                action: 'update',
                unitId: unit.id,
                unitName: `[Damage] ${data.unitName}`,
                field: data.damageType + (data.component ? ` / ${data.component}` : ''),
                after: data.date
            });
            showToast('Damage record updated', 'success');
            _runDamageEdit(globalDamages[idx], link, unit);
        }
    } else {
        const newRec = { id: savedId, ...data, resolved: !!repairedOn, resolvedAt: repairedOn, createdAt: Date.now(), updatedAt: Date.now() };
        // What this record holds in Breakdown, if anything: 'status', a
        // component field, or ''. "Mark done" gives back exactly that — it
        // used to restore the unit's status even for a record that never set
        // it, clearing somebody else's breakdown and its reason.
        const setBd = !repairedOn && !!document.getElementById('dmgSetBreakdown')?.checked;
        const plan = setBd ? planDamageHold(newRec, unit) : null;
        newRec.drove = plan ? plan.field : '';
        // Left unticked on purpose: Data Check does not ask about it later.
        if (!setBd && !repairedOn) newRec.noHold = true;
        globalDamages.push(newRec);
        saveDamages();
        cloudPushDamage(newRec, onFail);
        logEvent({
            action: 'add',
            unitId: unit.id,
            unitName: `[Damage] ${data.unitName}`,
            field: data.damageType + (data.component ? ` / ${data.component}` : ''),
            after: data.date
        });
        if (repairedOn) logEvent({ action: 'update', unitId: unit.id, unitName: `[Damage] ${data.unitName}`,
                                   field: 'Repair', before: '', after: `Done (${repairedOn})` });
        showToast(repairedOn ? `Damage record added as repaired on ${repairedOn}` : 'Damage record added', 'success');

        // The record goes out first; then the unit (or the component) is put
        // into Breakdown so the dashboard and downtime tracking reflect it.
        if (plan && plan.fields && !_applyDamageLink(unit.id, plan.fields, _unlinkOnRefused(newRec.id, plan.field, unit.name || unit.sn))) {
            newRec.drove = '';
            saveDamages();
            cloudPushDamage(newRec);
            showToast(`"${unit.name || unit.sn}" was not set to Breakdown — this record is not linked to it`, 'warning');
        } else if (plan) {
            showDamageHoldToast(plan, unit, data.component);
        }
    }

    if (!id || idx !== -1) {
        if (_dmgPhotoDirty && !_dmgPhotoData) sendDamageBeforePhoto(savedId, '');
        if (_dmgAfterDirty && id && !_dmgAfterData) sendDamageAfterPhoto({ id, ...data }, '');
    }

    closeDamageModal(true);
    renderDamageTable();
}

// Editing an open record that says what it holds. The "set Breakdown" box is
// shown, ticked when it holds something. Moving the record to another unit,
// naming another place, or unticking gives back what it held; ticking, or the
// new place, takes hold. Older records (no drove) and repaired ones keep
// today's rule: moved to another unit, they hold nothing.
function _planDamageEdit(prev, data, unit) {
    const none = { recFields: {}, release: null, hold: null, reason: null };
    if (!prev) return none;
    const oldUnit = liveUnitFor(prev);
    if (prev.resolved) {
        return prev.drove && (oldUnit || {}).id !== unit.id ? { ...none, recFields: { drove: '' } } : none;
    }
    const draft = { ...prev, ...data };
    const t = damageTargetField(draft.damageType, draft.component, unit);
    const newField = t === DAMAGE_DRIVES_NOTHING ? '' : (t || 'status');
    if (!Object.prototype.hasOwnProperty.call(prev, 'drove')) {
        // An older record, read through the mapping. Same place: it stays as
        // it is. Moved, or naming another place: ask about the old place as
        // marking it done would, then it holds the new place like any record.
        const oldField = damageHeldField(prev, oldUnit);
        if (oldUnit && oldUnit.id === unit.id && oldField === newField) return none;
        let release = null;
        if (oldUnit && oldField) {
            const others = openDamageHolders(oldUnit, oldField, new Set([prev.id])).length;
            if (others) release = { unit: oldUnit, field: oldField };
            else if (isBrokenValue(oldField === 'status' ? oldUnit.status : oldUnit[oldField])
                && confirm(`Also restore the unit ${oldField === 'status' ? 'status' : 'component ' + (prev.component || oldField)} of "${oldUnit.name || oldUnit.sn}" to Good?\n\n`
                    + 'This older record does not say whether it put the unit into Breakdown. Cancel = leave the unit as is.')) {
                release = { unit: oldUnit, field: oldField };
            }
        }
        const hold = planDamageHold(draft, unit);
        return { recFields: { drove: hold.field, noHold: false }, release, hold, reason: null };
    }
    const want = !!document.getElementById('dmgSetBreakdown')?.checked;
    const oldField = prev.drove || '';
    // Unticked when the form opened and still unticked: a plain edit. The
    // record keeps its own link fields — it must not turn into "left
    // unticked on purpose", which Data Check never asks about.
    if (!want && !oldField) return none;
    if (want && oldField && oldUnit && oldUnit.id === unit.id && oldField === newField) {
        // Still holding the same place; only its reason may follow the new text.
        const reason = oldField === 'status' && unit.breakdownDamageId === prev.id ? damageBreakdownReason(draft) : '';
        return { ...none, reason: reason && reason !== unit.breakdownReason ? reason : null };
    }
    const release = oldField && oldUnit ? { unit: oldUnit, field: oldField } : null;
    if (!want) return { recFields: { drove: '', noHold: true }, release, hold: null, reason: null };
    // A different place or a different unit: planning it before the release
    // cannot be affected by it.
    const hold = planDamageHold(draft, unit);
    return { recFields: { drove: hold.field, noHold: false }, release, hold, reason: null };
}

function _runDamageEdit(rec, link, unit) {
    if (!link) return;
    if (link.release) {
        const r = releaseDamageOnUnit(rec, link.release.unit, link.release.field);
        const name = link.release.unit.name || link.release.unit.sn;
        if (r.outcome === 'restored') showToast(`"${name}" ${damageFieldLabel(link.release.field)} set back to Good`, 'info');
        else if (r.outcome === 'kept') showToast(`"${name}" stays Breakdown — ${r.others} other open damage record(s)`, 'info');
    }
    if (link.hold && link.hold.fields && !_applyDamageLink(unit.id, link.hold.fields,
            _unlinkOnRefused(rec.id, link.hold.field, unit.name || unit.sn))) {
        rec.drove = '';
        saveDamages();
        cloudPushDamage(rec);
        showToast(`"${unit.name || unit.sn}" was not set to Breakdown — this record is not linked to it`, 'warning');
    } else if (link.hold) {
        showDamageHoldToast(link.hold, unit, rec.component);
    }
    if (link.reason) _applyDamageLink(unit.id, { breakdownReason: link.reason });
}

function showDamageHoldToast(plan, unit, component) {
    const name = unit.name || unit.sn || '';
    if (plan.outcome === 'flipped') {
        showToast(`${plan.field === 'status' ? 'Unit status' : `Unit component ${component}`} "${name}" set to Breakdown`, 'info');
    } else if (plan.outcome === 'joined') {
        showToast(`"${name}" was already Breakdown — it stays Breakdown until this damage is done too`, 'info');
    } else if (plan.outcome === 'manual') {
        showToast(`"${name}" was already Breakdown (set by hand) — this record leaves it as it is`, 'info');
    } else if (plan.outcome === 'adopted') {
        showToast(`"${name}" was still Breakdown from a damage that is done — this record now holds it`, 'info');
    }
}

// Writes (or, with an empty photo, removes) a record's Before photo.
function sendDamageBeforePhoto(recId, photo) {
    _dmgPhotoCache.set(recId, photo);
    // Offline, the service worker can still be serving a firebase-init.js
    // from before this collection existed. Say so rather than failing
    // silently on a save that otherwise looks like it worked.
    if (!window.cloud.saveDamagePhoto) {
        showToast('Reload the page — an old version is still active, photo not sent yet', 'warning');
        return;
    }
    const write = photo
        ? window.cloud.saveDamagePhoto(recId, photo)
        : window.cloud.deleteDamagePhoto(recId);
    write.catch(err => {
        console.error('[damage] photo save failed:', err);
        if (err && err.code === 'permission-denied') showDamageRulesBanner();
        showToast('Record saved, but the photo failed to send', 'error');
    });
}

// Which place on the unit does a damage record drive? This is the contract the
// damage form states: "Device Precision → komponen terkait; tipe lain → status
// unit". A Mekanis/Software failure hits the unit itself even when a component
// is named, so its downtime is tracked and its description is kept as the
// breakdown reason. Returns a unit field name, or null meaning `status`.
// What a damage record drives on its unit: a component field, null (the unit's
// status), or DAMAGE_DRIVES_NOTHING. The last one exists for a legacy record
// that names a John Deere component on a heavy unit — flipping gps on an
// excavator is exactly the corruption this guards against, and flipping its
// status instead would claim a breakdown nobody reported.
// For a tractor the result is today's mapping, verbatim.
const DAMAGE_DRIVES_NOTHING = '__nothing__';
// 2.15.3: a damage type of its own from Master lists that is about devices
// ("Device", "Device Camera", "Devices") behaves like Device Precision — it
// puts the named component into Breakdown, not the whole unit.
// 2.35.0: Software is a precision fault too (a display or receiver that
// needs an update does not stop the machine).
function isDeviceDamageType(t) {
    const v = String(t || '').trim().toLowerCase();
    return v === 'device precision' || v === 'software' || /^devices?\b/.test(v);
}
// 2.33.0: a precision device that fails (Device Precision, or a device type
// of its own) never stops the unit: it puts its own component into Breakdown
// when the unit has one for it (GPS, Display, Steering, JDLink / Camera AI,
// Telematic Box, Switch Limiter, Rotary Lamp), and otherwise (Processor,
// antenna, a part with no field) changes nothing on the unit — the open record
// shows in Needs attention as a device fault. Only the other damage types
// (Mechanical, …) put the unit's status into Breakdown.
function damageTargetField(damageType, component, unit) {
    if (!isDeviceDamageType(damageType)) return null;
    const f = unit && isHeavy(unit) ? heavyComponentField(component) : componentUnitField(component);
    const ok = f && (unit && isHeavy(unit) ? HEAVY_COMPONENT_KEYS : COMPONENT_KEYS).includes(f);
    // A component the unit does not have fitted is never put into Breakdown.
    return ok && !(unit && isNotInstalled(unit[f])) ? f : DAMAGE_DRIVES_NOTHING;
}

// ---- 2.33.0: units still in Breakdown only because of a precision device ----
// Recorded before 2.33.0, a device fault on a part with no field of its own
// put the whole unit into Breakdown. Found here, and set right on request:
// the device record moves to its component (or to nothing), and the unit runs
// again unless another open record (a mechanical one) still holds it.
function _precisionHoldsStatus(rec, unit, closing) {
    if (!rec || (rec.resolved && !closing) || !unit || !isDeviceDamageType(rec.damageType) || !isBrokenValue(unit.status)) return false;
    if (Object.prototype.hasOwnProperty.call(rec, 'drove')) return rec.drove === 'status';
    return unit.breakdownDamageId === rec.id || clean(unit.breakdownReason) === clean(damageBreakdownReason(rec));
}
function precisionBreakdownUnits() {
    const out = new Map();
    (globalDamages || []).forEach(d => {
        const u = liveUnitFor(d);
        if (_precisionHoldsStatus(d, u)) { if (!out.has(u.id)) out.set(u.id, { unit: u, recs: [] }); out.get(u.id).recs.push(d); }
    });
    return [...out.values()];
}
function fixPrecisionBreakdowns() {
    if (!requireEdit('damage')) return;
    const list = precisionBreakdownUnits();
    if (!list.length) return;
    if (!confirm(`${list.length} unit(s) are in Breakdown only because a precision device failed:\n\n${list.slice(0, 12).map(x => `• ${x.unit.name || x.unit.sn} — ${x.recs[0].component || x.recs[0].damageType}`).join('\n')}${list.length > 12 ? '\n…' : ''}\n\nSet them running again? The device damage stays open, on its component where the unit has one.`)) return;
    let running = 0;
    list.forEach(({ unit, recs }) => {
        const ids = new Set(recs.map(r => r.id));
        recs.forEach(r => { r.drove = ''; });
        // Another open record (mechanical, …) still holding the status keeps it.
        const others = openDamageHolders(unit, 'status', ids);
        if (others.length) {
            if (!unit.breakdownDamageId || ids.has(unit.breakdownDamageId)) _applyDamageLink(unit.id, { breakdownReason: damageBreakdownReason(others[0]), breakdownDamageId: others[0].id });
        } else if (_applyDamageLink(unit.id, { status: 'Good', breakdownDamageId: null })) running++;
        recs.forEach(r => {
            const live = globalData.find(u => u.id === unit.id);
            const plan = planDamageHold(r, live);
            if (plan.fields) _applyDamageLink(unit.id, plan.fields);
            r.drove = plan.fields || plan.outcome === 'joined' ? plan.field : '';
            r.updatedAt = Date.now();
            cloudPushDamage(r);
        });
    });
    saveDamages();
    showToast(`${running} unit(s) running again — the device faults stay open`, 'success');
    renderDamageTable();
    if (typeof updateDashboard === 'function' && currentView === 'dashboard') updateDashboard();
}
function renderPrecisionFixBanner() {
    const host = document.getElementById('dmgPrecisionFix');
    if (!host) return;
    const list = hasAccess('damage', 'edit') ? precisionBreakdownUnits() : [];
    host.hidden = !list.length;
    if (!list.length) { host.innerHTML = ''; return; }
    host.innerHTML = `<i class="fas fa-circle-info" aria-hidden="true"></i>
        <span><b>${list.length} unit${list.length === 1 ? ' is' : 's are'} in Breakdown only because a precision device failed</b>
        (${escapeHtml(list.slice(0, 4).map(x => x.unit.name || x.unit.sn).join(', '))}${list.length > 4 ? '…' : ''}). A device fault no longer stops the unit.</span>
        <button type="button" class="btn btn-primary btn-sm" onclick="fixPrecisionBreakdowns()">Set them running</button>`;
}

// ---- Damage ↔ unit status ----
// A damage record holds one place on its unit in Breakdown — the status, or a
// component — while it is open, and gives it back when it is done. The unit
// returns to Good only when the LAST open record holding that place is done or
// deleted; a breakdown set by hand before the damage was recorded is never
// taken over, so marking the damage done does not set it Good.

// What a damage record may change on its unit, and all a Damage editor who
// cannot edit units may write there (firestore.rules, damageLinkOnly). Real
// unit edits keep going through updateUnit and its firewall.
const DAMAGE_LINK_FIELDS = ['status', 'breakdownReason', 'breakdownStartedAt', 'downtimeHistory',
    'breakdownDamageId', ...COMPONENT_KEYS, ...HEAVY_COMPONENT_KEYS];

function isBrokenValue(v) { return clean(v).toLowerCase() === 'breakdown'; }

function damageBreakdownReason(d) {
    return `${d.damageType}${d.component ? ' / ' + d.component : ''}: ${d.description || '-'}`.slice(0, 600);
}

// The place an OPEN record holds on its unit: 'status', a component field, or
// ''. Records since v120 say so in `drove`; older ones are read through
// today's mapping, as resolveDamage always read them.
function damageHeldField(d, unit) {
    if (!d || d.resolved || !unit) return '';
    if (Object.prototype.hasOwnProperty.call(d, 'drove')) return d.drove || '';
    const t = damageTargetField(d.damageType, d.component, unit);
    return t === DAMAGE_DRIVES_NOTHING ? '' : (t || 'status');
}

// Open records on this unit that hold `field`, oldest first.
function openDamageHolders(unit, field, excludeIds) {
    if (!unit || !field) return [];
    return globalDamages.filter(d => {
        if (d.resolved || (excludeIds && excludeIds.has(d.id))) return false;
        const u = liveUnitFor(d);
        return !!u && u.id === unit.id && damageHeldField(d, u) === field;
    }).sort((a, b) => String(a.date || '').localeCompare(String(b.date || '')) || (a.createdAt || 0) - (b.createdAt || 0));
}

// Is there ANOTHER still-open damage record on the same unit holding the same
// place (component field, or null for the unit's status)? If so, resolving
// this one must not flip that place back to Good. A record that never put
// anything into Breakdown (drove '') no longer counts.
function hasOtherOpenDamage(rec, unit, compField) {
    if (!unit || compField === DAMAGE_DRIVES_NOTHING) return false;
    return openDamageHolders(unit, compField || 'status', new Set([rec.id])).length > 0;
}

// Writes what a damage record changes on its unit. Allowed to a Damage editor
// who cannot edit units — the server lets them write exactly these fields —
// and sent as the changed fields only, so a copy of the unit hours old cannot
// put back anything else. Returns true when the unit changed here.
function _applyDamageLink(unitId, fields, onRefused) {
    if (!hasAccess('damage', 'edit') && !hasAccess('editUnits', 'edit')) return false;
    const idx = globalData.findIndex(u => u.id === unitId);
    if (idx === -1) return false;
    const before = { ...globalData[idx] };
    const allowed = {};
    Object.keys(fields || {}).forEach(k => {
        if (DAMAGE_LINK_FIELDS.includes(k)) allowed[k] = fields[k];
        else console.warn(`[damage] ${k} is not a damage-to-unit field — dropped`);
    });
    const guarded = guardUnitFields(before, allowed);
    if (!Object.keys(guarded).length) return false;
    const unit = { ...before, ...guarded };
    // Its own array: trackStatusChange appends the closed interval in place,
    // and on the shared one the diff below would see no change and leave the
    // interval out of the write — the next snapshot would then drop it.
    if (Array.isArray(unit.downtimeHistory)) unit.downtimeHistory = unit.downtimeHistory.slice();
    if (guarded.status !== undefined && guarded.status !== before.status) {
        trackStatusChange(unit, before.status, guarded.status);
    }
    const partial = { id: unitId };
    DAMAGE_LINK_FIELDS.forEach(k => {
        if (JSON.stringify(before[k] === undefined ? null : before[k]) !== JSON.stringify(unit[k] === undefined ? null : unit[k])) {
            partial[k] = unit[k] === undefined ? null : unit[k];
        }
    });
    if (Object.keys(partial).length === 1) return false;
    globalData[idx] = unit;
    saveToStorage(globalData);
    _sendDamageLink(partial, unit, onRefused);
    recordChange({ type: 'updated', detail: `Unit "${unit.name}" updated` });
    Object.keys(guarded).forEach(field => {
        if (field === 'downtimeHistory' || field === 'breakdownStartedAt' || field === 'breakdownDamageId') return;
        if (!sameStoredValue(before[field], unit[field])) {
            logEvent({ action: 'update', unitId, unitName: unit.name, field, before: before[field], after: unit[field] });
        }
    });
    return true;
}

// onRefused: run when the server refuses — a hold that never landed must not
// leave its record claiming it (it would later set a hand-set Breakdown Good).
function _sendDamageLink(partial, unit, onRefused) {
    if (suppressCloudWrites || !window.cloud?.isReady) return;
    const send = typeof window.cloud.updateUnitsFields === 'function'
        ? window.cloud.updateUnitsFields([partial]) : window.cloud.saveUnits([partial]);
    Promise.resolve(send).catch(err => {
        cloudWriteFailed(err, {
            what: 'unit status (from damage)',
            label: unit.name || unit.sn || '-',
            unitId: unit.id,
            resync: resyncUnits
        });
        if (onRefused) { try { onRefused(err); } catch (e) { console.error('[damage] unlink after refusal failed:', e); } }
    });
}

// The record a refused hold was for goes back to "not linked" (or to what it
// was before), if it still holds that place. Looked up by id: a snapshot has
// usually replaced the object by the time the answer comes.
function _unlinkOnRefused(recId, field, unitLabel, prev) {
    return () => {
        const r = globalDamages.find(d => d.id === recId);
        if (!r || r.resolved || r.drove !== field) return;
        r.drove = prev ? prev.drove || '' : '';
        r.noHold = prev ? !!prev.noHold : false;
        r.updatedAt = Date.now();
        saveDamages();
        cloudPushDamage(r);
        if (currentView === 'damage') renderDamageTable();
        showToast(`"${unitLabel}" was not set to Breakdown — this record is not linked to it`, 'warning');
    };
}

// What recording (or reopening) this record would do to its unit, without
// doing it: { field, fields, outcome }. field is the place the record will
// hold ('' = none); fields is the unit write, or null.
//   flipped — the place was running and goes into Breakdown;
//   joined  — other open records already hold it in Breakdown; it stays;
//   manual  — it is in Breakdown with no open record behind it (set by hand):
//             left alone, its reason kept, and not held by this record.
function planDamageHold(rec, unit) {
    if (!unit) return { field: '', fields: null, outcome: 'none' };
    const t = damageTargetField(rec.damageType, rec.component, unit);
    if (t === DAMAGE_DRIVES_NOTHING) return { field: '', fields: null, outcome: 'none' };
    const field = t || 'status';
    const cur = field === 'status' ? unit.status : unit[field];
    if (!isBrokenValue(cur)) {
        return { field, outcome: 'flipped', fields: field === 'status'
            ? { status: 'Breakdown', breakdownReason: damageBreakdownReason(rec), breakdownDamageId: rec.id }
            : { [field]: 'Breakdown' } };
    }
    if (openDamageHolders(unit, field, new Set([rec.id])).length) return { field, fields: null, outcome: 'joined' };
    // Still Breakdown from a damage record that is done, deleted or no longer
    // holds it (an older tab, or a release the server refused): not a
    // breakdown set by hand, so this record takes it over.
    if (field === 'status' && unit.breakdownDamageId) {
        const src = globalDamages.find(d => d.id === unit.breakdownDamageId);
        if (unit.breakdownDamageId === rec.id || !src || src.resolved || damageHeldField(src, liveUnitFor(src)) !== 'status') {
            const fields = {};
            const reason = damageBreakdownReason(rec);
            if (unit.breakdownReason !== reason) fields.breakdownReason = reason;
            if (unit.breakdownDamageId !== rec.id) fields.breakdownDamageId = rec.id;
            return { field, fields: Object.keys(fields).length ? fields : null, outcome: 'adopted' };
        }
    }
    return { field: '', fields: null, outcome: 'manual' };
}

// This record stops holding `field` on its unit (done, deleted, moved,
// unlinked). The place goes back to Good only when no other open record
// holds it; while others do, the unit's reason passes to the oldest of them
// if it was this record's. excludeIds: records leaving at the same time (a
// bulk delete). Returns { outcome: 'restored'|'kept'|'none'|'refused', others }.
function releaseDamageOnUnit(rec, unit, field, excludeIds) {
    if (!unit || !field) return { outcome: 'none', others: 0, field };
    const skip = new Set(excludeIds || []);
    skip.add(rec.id);
    const others = openDamageHolders(unit, field, skip);
    if (others.length) {
        if (field === 'status') {
            const leaving = id => (id === rec.id ? rec : globalDamages.find(d => d.id === id));
            // Put Breakdown before v162 no id was kept, but the reason is the
            // leaving record's own text; a reason typed by hand never matches.
            const owned = unit.breakdownDamageId
                ? skip.has(unit.breakdownDamageId)
                : [...skip].some(id => { const r = leaving(id); return !!r && clean(unit.breakdownReason) === clean(damageBreakdownReason(r)); });
            if (owned) _applyDamageLink(unit.id, { breakdownReason: damageBreakdownReason(others[0]), breakdownDamageId: others[0].id });
        }
        return { outcome: 'kept', others: others.length, field };
    }
    const cur = field === 'status' ? unit.status : unit[field];
    if (isGood(cur)) return { outcome: 'none', others: 0, field };
    return _applyDamageLink(unit.id, { [field]: 'Good' }) ? { outcome: 'restored', others: 0, field } : { outcome: 'refused', others: 0, field };
}

function damageFieldLabel(field) {
    return field === 'status' ? 'status' : (COMPONENT_LABELS[field] || field);
}

// Put the unit (or the damaged component) into Breakdown. Kept for callers
// that only need the label: '' when nothing changed.
function _applyDamageBreakdown(unitId, damageType, component, description) {
    const unit = globalData.find(u => u.id === unitId);
    const p = planDamageHold({ id: '', damageType, component, description }, unit);
    if (!p.fields) return '';
    if (p.field === 'status') delete p.fields.breakdownDamageId;
    if (!_applyDamageLink(unitId, p.fields)) return '';
    return p.field === 'status' ? 'Unit status' : `Unit component ${component}`;
}

// Mark a damage record repaired: flag it resolved and restore the unit /
// component this damage put into Breakdown (downtime duration is recorded
// automatically by trackStatusChange inside updateUnit).
// opts.confirmed: the caller already asked (the "Mark as repaired" dialog).
// opts.extra: fields written with the same record write (hasAfterPhoto).
// Returns true when the record was marked repaired.
function resolveDamage(id, opts) {
    opts = opts || {};
    if (!requireEdit('damage')) return false;
    const rec = globalDamages.find(d => d.id === id);
    if (!rec || rec.resolved) return false;
    if (!opts.confirmed && !confirm(`Mark the damage on unit "${rec.unitName}" (${rec.date}) as repaired?`)) return false;

    rec.resolved = true;
    rec.resolvedAt = toISODate();
    if (opts.extra) Object.assign(rec, opts.extra);
    rec.updatedAt = Date.now();
    saveDamages();
    cloudPushDamage(rec);
    logEvent({
        action: 'update',
        unitId: rec.unitId,
        unitName: `[Damage] ${rec.unitName}`,
        field: 'Repair',
        before: 'Open',
        after: `Done (${rec.resolvedAt})`
    });

    const res = _releaseOnClose(rec, liveUnitFor(rec));
    const restored = res.outcome === 'restored';
    const blocked = res.outcome === 'kept';

    renderDamageTable();
    if (opts.quiet) return true;
    const withPhoto = opts.extra && opts.extra.hasAfterPhoto ? ' with the After photo' : '';
    const what = res.field && res.field !== 'status' ? damageFieldLabel(res.field) : 'unit status';
    if (blocked) {
        showToast(`Damage marked as done${withPhoto} — ${what} not restored because other damage is still open`, 'warning');
    } else if (restored) {
        showToast(`Damage marked as done${withPhoto} — ${what} restored`, 'success');
    } else {
        showToast(`Damage marked as done${withPhoto}`, 'success');
    }
    return true;
}

// A record leaves the open list (marked done, or deleted): give back what it
// held. Records since v120 say what that is; for older ones, ask before
// touching the unit rather than assume.
function _releaseOnClose(rec, unit, excludeIds) {
    const nothing = { outcome: 'none', others: 0 };
    if (!unit) return nothing;
    if (Object.prototype.hasOwnProperty.call(rec, 'drove')) {
        return rec.drove ? releaseDamageOnUnit(rec, unit, rec.drove, excludeIds) : nothing;
    }
    // A pre-2.33.0 device record that put the whole unit down gives the status back.
    if (_precisionHoldsStatus(rec, unit, true)) return releaseDamageOnUnit(rec, unit, 'status', excludeIds);
    const t = damageTargetField(rec.damageType, rec.component, unit);
    if (t === DAMAGE_DRIVES_NOTHING || isGood(t ? unit[t] : unit.status)) return nothing;
    const skip = new Set(excludeIds || []);
    skip.add(rec.id);
    // Others still hold it: it stays Breakdown whatever the answer.
    if (openDamageHolders(unit, t || 'status', skip).length) return releaseDamageOnUnit(rec, unit, t || 'status', excludeIds);
    if (!confirm(`Also restore the unit ${t ? 'component ' + (rec.component || t) : 'status'} of "${unit.name || unit.sn}" to Good?\n\n`
        + 'This older record does not say whether it put the unit into Breakdown. Cancel = leave the unit as is.')) return nothing;
    return releaseDamageOnUnit(rec, unit, t || 'status', excludeIds);
}

// What closing this open record would do to its unit, in words — for the
// repair dialog and the delete question. '' when it changes nothing.
function damageCloseEffect(rec, excludeIds) {
    const unit = liveUnitFor(rec);
    if (!unit || rec.resolved) return '';
    const field = damageHeldField(rec, unit);
    if (!field || !Object.prototype.hasOwnProperty.call(rec, 'drove')) return '';
    const name = unit.name || unit.sn || '';
    const skip = new Set(excludeIds || []);
    skip.add(rec.id);
    const others = openDamageHolders(unit, field, skip).length;
    if (others) return `"${name}" stays Breakdown — ${others} other open damage record(s)`;
    if (isGood(field === 'status' ? unit.status : unit[field])) return '';
    return field === 'status' ? `"${name}" goes back to Good` : `"${name}" ${damageFieldLabel(field)} goes back to Good`;
}

// A record marked done by mistake, or a repair that did not hold. Open again,
// it takes hold of its place on the unit as a new record would.
function reopenDamage(id) {
    if (!requireEdit('damage')) return;
    const rec = globalDamages.find(d => d.id === id);
    if (!rec || !rec.resolved) return;
    const unit = liveUnitFor(rec);
    // Held something before (or is an older record that does not say): put
    // that back. One left unticked on purpose stays unlinked.
    const intends = !rec.noHold;
    const plan = unit && intends ? planDamageHold({ ...rec, resolved: false }, unit) : null;
    const name = unit ? (unit.name || unit.sn) : (rec.unitName || rec.sn || '');
    if (!confirm(`Reopen the damage on "${name}" (${rec.date})?`
        + (plan && plan.outcome === 'flipped' ? `\n\nThe unit ${plan.field === 'status' ? 'status' : damageFieldLabel(plan.field)} goes to Breakdown.` : ''))) return;
    const was = rec.resolvedAt || '';
    rec.resolved = false;
    rec.resolvedAt = '';
    rec.drove = plan ? plan.field : '';
    rec.updatedAt = Date.now();
    saveDamages();
    cloudPushDamage(rec);
    logEvent({ action: 'update', unitId: rec.unitId, unitName: `[Damage] ${rec.unitName}`,
               field: 'Repair', before: `Done${was ? ' (' + was + ')' : ''}`, after: 'Open (reopened)' });
    const linked = !(plan && plan.fields) || _applyDamageLink(unit.id, plan.fields, _unlinkOnRefused(rec.id, plan.field, name));
    if (!linked) {
        rec.drove = '';
        saveDamages();
        cloudPushDamage(rec);
    }
    renderDamageTable();
    showToast('Damage reopened', 'success');
    if (plan && linked) showDamageHoldToast(plan, unit, rec.component);
}

// ---- "Mark as repaired" dialog — and the After photo ----
// "Mark done" used to be a bare confirm(); now it is the moment the photo of
// the repaired unit is taken. Two modes:
//   'resolve' — an open record: mark it repaired, optionally with the photo;
//   'photo'   — add (or replace) the After photo only, e.g. on a record that
//               was marked done before this dialog existed.
let _repairId = '';
let _repairMode = 'resolve';
let _repairPhoto = '';
let _repairGen = 0;
let _repairBusy = 0;       // photos being shrunk for the open dialog

// Returns true when the dialog is open for this record.
function openDamageRepair(id, opts) {
    if (!requireEdit('damage')) return false;
    const rec = globalDamages.find(d => d.id === id);
    if (!rec) return false;
    opts = opts || {};
    // Already open with a photo not saved yet (the "not sent" notice stays
    // clickable above dialogs): ask before it is replaced.
    const modal = document.getElementById('damageRepairModal');
    if (modal.classList.contains('open') && _repairPhoto && (_repairId !== id || (opts.photo && opts.photo !== _repairPhoto))) {
        closeDamageRepair();
        if (modal.classList.contains('open')) return false;
    }
    _repairGen++;
    _repairBusy = 0;
    _repairId = id;
    _repairMode = (opts.mode === 'photo' || rec.resolved) ? 'photo' : 'resolve';
    _repairPhoto = opts.photo || '';
    const lu = liveUnitFor(rec);
    const uName = lu ? (lu.name || lu.sn || '') : (rec.unitName || rec.sn || '');
    const title = document.getElementById('damageRepairTitle');
    if (title) title.innerHTML = _repairMode === 'resolve'
        ? '<i class="fas fa-wrench"></i> Mark as repaired'
        : `<i class="fas fa-camera"></i> ${damageHasAfterPhoto(rec) ? 'Replace the After photo' : 'Add the After photo'}`;
    const sum = document.getElementById('damageRepairSummary');
    if (sum) {
        const desc = rec.description || '';
        sum.innerHTML = `
            <div class="dmg-repair__unit"><strong>${escapeHtml(uName)}</strong>
                <span class="dmg-repair__meta">${escapeHtml(rec.date || '')} · ${escapeHtml(damageTypeLabel(rec.damageType))}${rec.component ? ' / ' + escapeHtml(rec.component) : ''}</span></div>
            ${desc ? `<div class="dmg-repair__desc">${escapeHtml(desc.length > 160 ? desc.slice(0, 160) + '…' : desc)}</div>` : ''}
            ${damageHasPhoto(rec) ? `<div class="dmg-repair__before">${damagePhotoButtons({ id: rec.id, photo: rec.photo, hasPhoto: rec.hasPhoto })}</div>` : ''}`;
    }
    const opt = document.getElementById('dmgRepairOptional');
    if (opt) opt.style.display = _repairMode === 'resolve' ? '' : 'none';
    const effect = document.getElementById('dmgRepairEffect');
    if (effect) {
        const e = _repairMode === 'resolve' ? damageCloseEffect(rec) : '';
        effect.textContent = e ? `After this: ${e}.` : '';
        effect.hidden = !e;
    }
    const hint = document.getElementById('dmgRepairHint');
    if (hint) hint.textContent = _repairMode === 'resolve'
        ? 'A photo of the repaired part, taken now, is shown next to the damage photo as Before / After.'
        : 'Shown next to the damage photo as Before / After.';
    const btn = document.getElementById('damageRepairSave');
    if (btn) btn.innerHTML = _repairMode === 'resolve'
        ? '<i class="fas fa-check"></i> Mark as repaired'
        : '<i class="fas fa-check"></i> Save photo';
    const input = document.getElementById('dmgRepairInput');
    if (input) input.value = '';
    setRepairPhotoPreview();
    modal.classList.add('open');
    return true;
}

async function handleRepairPhotoChange(event) {
    const file = event.target.files && event.target.files[0];
    event.target.value = '';
    if (!file) return;
    if (!file.type.startsWith('image/')) {
        showToast('The file must be an image (photo)', 'warning');
        return;
    }
    const gen = _repairGen;
    _repairBusy++;
    setRepairPhotoPreview();
    try {
        const data = await compressImageToDataURL(file);
        // Closed, or reopened for another record, while the photo was shrinking.
        if (gen !== _repairGen || !document.getElementById('damageRepairModal').classList.contains('open')) return;
        _repairPhoto = data;
    } catch (err) {
        showToast(err.message || 'Failed to process the photo', 'error');
    } finally {
        if (gen === _repairGen) { _repairBusy = Math.max(0, _repairBusy - 1); setRepairPhotoPreview(); }
    }
}

function setRepairPhotoPreview() {
    const wrap = document.getElementById('dmgRepairPreviewWrap');
    const img = document.getElementById('dmgRepairPreview');
    if (!wrap || !img) return;
    // A camera photo takes a second or two to shrink on a phone; saving in
    // that gap used to mark the repair done without its photo.
    const busy = document.getElementById('dmgRepairLoading');
    if (busy) busy.style.display = _repairBusy > 0 ? '' : 'none';
    const save = document.getElementById('damageRepairSave');
    if (save) save.disabled = _repairBusy > 0;
    if (_repairPhoto) { img.src = _repairPhoto; wrap.style.display = ''; }
    else { img.removeAttribute('src'); wrap.style.display = 'none'; }
}

function removeRepairPhoto() {
    _repairPhoto = '';
    setRepairPhotoPreview();
}

function closeDamageRepair(force) {
    const modal = document.getElementById('damageRepairModal');
    if (!modal) return;
    // Taken on this phone and nowhere else until it is saved.
    if (!force && _repairPhoto && modal.classList.contains('open') &&
        !confirm('The After photo is not saved yet and will be lost. Close anyway?')) {
        return;
    }
    modal.classList.remove('open');
    _repairGen++;
    _repairBusy = 0;
    _repairId = '';
    _repairPhoto = '';
    setRepairPhotoPreview();
}

function saveDamageRepair() {
    if (!requireEdit('damage')) return;
    const rec = globalDamages.find(d => d.id === _repairId);
    if (!rec) {
        closeDamageRepair(true);
        showToast('This damage record no longer exists', 'warning');
        return;
    }
    if (_repairBusy > 0) { showToast('The photo is still being processed — a moment', 'warning'); return; }
    const photo = _repairPhoto;
    // Refused before anything is written: the record must never say it has an
    // After photo that was never sent.
    const block = photo ? damageAfterPhotoBlocker() : '';
    if (block) { showToast(block, 'warning'); return; }
    if (_repairMode === 'resolve' && !rec.resolved) {
        // The photo goes first, so no device ever sees the record say it has
        // an After photo the server does not have yet.
        if (photo) sendDamageAfterPhoto(rec, photo);
        resolveDamage(rec.id, { confirmed: true, extra: photo ? { hasAfterPhoto: true } : null });
        closeDamageRepair(true);
        return;
    }
    if (!photo) {
        // Marked repaired on another device while this dialog was open.
        if (_repairMode === 'resolve') {
            closeDamageRepair(true);
            renderDamageTable();
            showToast('Already marked as repaired (on another device)', 'info');
            return;
        }
        showToast('Choose a photo first', 'warning');
        return;
    }
    const had = damageHasAfterPhoto(rec);
    sendDamageAfterPhoto(rec, photo);
    rec.hasAfterPhoto = true;
    rec.updatedAt = Date.now();
    saveDamages();
    cloudPushDamage(rec);
    logEvent({
        action: 'update',
        unitId: rec.unitId,
        unitName: `[Damage] ${rec.unitName}`,
        field: 'After photo',
        before: had ? 'previous photo' : '',
        after: had ? 'replaced' : 'added'
    });
    closeDamageRepair(true);
    renderDamageTable();
    showToast(had ? 'After photo replaced' : 'After photo saved', 'success');
}

// Why an After photo cannot be sent from here right now, or '' when it can.
// Asked BEFORE the record is touched — setting hasAfterPhoto for a photo that
// only ever existed in this tab's memory would show every other device an
// After button that answers "not found", for good.
function damageAfterPhotoBlocker() {
    if (!window.cloud?.isReady) return 'Not connected yet — the After photo cannot be sent. Try again in a moment';
    // Offline, the service worker can still be serving a firebase-init.js
    // from before the After photo existed.
    if (typeof window.cloud.saveDamageAfterPhoto !== 'function' || typeof window.cloud.deleteDamageAfterPhoto !== 'function') {
        return 'Reload the page — an old version is still active and cannot send the After photo';
    }
    return '';
}

// Writes (or, with an empty photo, removes) a record's After photo. Callers
// check damageAfterPhotoBlocker() first. A refused write keeps the photo: the
// "not sent" notice reopens the dialog with it.
function sendDamageAfterPhoto(rec, photo) {
    if (!rec || !rec.id) return;
    const recId = rec.id;
    if (suppressCloudWrites || damageAfterPhotoBlocker()) return;
    if (photo) _dmgAfterCache.set(recId, photo); else _dmgAfterCache.delete(recId);
    const write = photo
        ? window.cloud.saveDamageAfterPhoto(recId, photo)
        : window.cloud.deleteDamageAfterPhoto(recId);
    Promise.resolve(write).catch(err => {
        console.error('[damage] after photo save failed:', err);
        if (err && err.code === 'permission-denied') showDamageRulesBanner();
        if (!photo) { showToast('Record saved, but removing the After photo failed', 'error'); return; }
        const label = `After photo — ${rec.unitName || rec.sn || 'unit'}, ${rec.date || ''}`;
        const keep = () => rememberUnsent(label, err, () => {
            if (!globalDamages.some(d => d.id === recId)) {
                showToast('This damage record no longer exists — its After photo could not be kept', 'warning');
                return;
            }
            // Declined (another unsaved photo is open): keep this one listed.
            if (!openDamageRepair(recId, { mode: 'photo', photo })) keep();
        });
        keep();
    });
}

function closeDamageModal(force) {
    // A photo taken for a damage record exists only on this phone until the
    // record is saved; X, Cancel and the Back button used to drop it silently.
    const added = (_dmgPhotoDirty && _dmgPhotoData) || (_dmgAfterDirty && _dmgAfterData);
    const open = document.getElementById('damageModal').classList.contains('open');
    if (!force && open && (_dmgPhotoDirty || _dmgAfterDirty)) {
        if (!confirm(added ? 'The photo is not saved yet and will be lost. Close anyway?'
                           : 'The photo change is not saved yet. Close anyway?')) return;
    } else if (!force && open && !okToDiscardTyping('damageForm')) {
        return;
    }
    document.getElementById('damageModal').classList.remove('open');
}

// ---- Delete ----
// A record's photos (Before and After) live in documents of their own.
// Leaving them behind would orphan them: nothing else ever reads or removes a
// photo whose record is gone.
function dropDamagePhotos(rec) {
    if (!rec || !rec.id) return;
    _dmgPhotoCache.delete(rec.id);
    _dmgAfterCache.delete(rec.id);
    if (damageHasPhoto(rec)) _dropPhotoDoc('deleteDamagePhoto', rec.id);
    if (damageHasAfterPhoto(rec)) _dropPhotoDoc('deleteDamageAfterPhoto', rec.id);
}

function deleteDamage(id) {
    if (!requireEdit('damage')) return;
    const rec = globalDamages.find(d => d.id === id);
    if (!rec) return;
    // An open record still holding its unit gives it back, as "Mark done" does.
    const effect = damageCloseEffect(rec);
    if (!confirm(`Delete the damage record for unit "${rec.unitName}" (${rec.date})?${effect ? `\n\n${effect}.` : ''}`)) return;

    const unit = !rec.resolved ? liveUnitFor(rec) : null;
    globalDamages = globalDamages.filter(d => d.id !== id);
    saveDamages();
    cloudDeleteDamage(id);
    dropDamagePhotos(rec);
    logEvent({
        action: 'delete',
        unitId: rec.unitId,
        unitName: `[Damage] ${rec.unitName}`,
        before: rec.damageType + (rec.component ? ` / ${rec.component}` : '')
    });
    if (unit) _releaseOnClose(rec, unit);
    renderDamageTable();
    showToast('Damage record deleted', 'success');
}

function deleteSelectedDamages() {
    if (!requireEdit('damage')) return;
    const count = selectedDamageIds.size;
    if (count === 0) return;
    const idSet = new Set(selectedDamageIds);
    // Open records that say what they hold give it back — once per unit and
    // place, after ALL the selected records are counted out, so two records on
    // one unit set it Good once instead of each finding the other still open.
    const releases = new Map();
    globalDamages.filter(d => idSet.has(d.id) && !d.resolved && Object.prototype.hasOwnProperty.call(d, 'drove') && d.drove)
        .forEach(d => {
            const u = liveUnitFor(d);
            if (u && !releases.has(u.id + '|' + d.drove)) releases.set(u.id + '|' + d.drove, { rec: d, unit: u, field: d.drove });
        });
    const back = [...releases.values()].filter(r =>
        !openDamageHolders(r.unit, r.field, idSet).length && !isGood(r.field === 'status' ? r.unit.status : r.unit[r.field]));
    const placeLabel = r => (r.unit.name || r.unit.sn) + (r.field === 'status' ? '' : ' ' + damageFieldLabel(r.field));
    // Older records do not say what they hold: asked about once, as deleting
    // one of them alone asks.
    const legacy = new Map();
    globalDamages.filter(d => idSet.has(d.id) && !d.resolved && !Object.prototype.hasOwnProperty.call(d, 'drove'))
        .forEach(d => {
            const u = liveUnitFor(d);
            const f = u ? damageHeldField(d, u) : '';
            const key = u && f ? u.id + '|' + f : '';
            if (!key || releases.has(key) || legacy.has(key)) return;
            if (!isBrokenValue(f === 'status' ? u.status : u[f]) || openDamageHolders(u, f, idSet).length) return;
            legacy.set(key, { rec: d, unit: u, field: f });
        });
    if (!confirm(`Delete ${count} selected damage record(s)?`
        + (back.length ? `\n\nBack to Good: ${back.slice(0, 5).map(placeLabel).join(', ')}${back.length > 5 ? ', …' : ''}.` : ''))) return;
    const restoreLegacy = legacy.size > 0 && confirm(`${legacy.size} older record(s) do not say whether they put their unit into Breakdown: `
        + `${[...legacy.values()].slice(0, 5).map(placeLabel).join(', ')}${legacy.size > 5 ? ', …' : ''}.\n\n`
        + 'Also restore those to Good? Cancel = leave them as they are.');

    const removed = globalDamages.filter(d => idSet.has(d.id));
    globalDamages = globalDamages.filter(d => !idSet.has(d.id));
    saveDamages();
    removed.forEach(rec => cloudDeleteDamage(rec.id));
    removed.forEach(dropDamagePhotos);
    removed.forEach(rec => logEvent({
        action: 'delete',
        unitId: rec.unitId,
        unitName: `[Damage] ${rec.unitName}`,
        before: rec.damageType + (rec.component ? ` / ${rec.component}` : '')
    }));
    releases.forEach(r => releaseDamageOnUnit(r.rec, r.unit, r.field, idSet));
    if (restoreLegacy) legacy.forEach(r => releaseDamageOnUnit(r.rec, r.unit, r.field, idSet));
    renderDamageTable();
    showToast(`${count} damage record(s) deleted`, 'success');
}

// ---- Export report (Excel .xlsx) ----
async function exportDamageCSV() {
    if (!canCsv('export')) return;
    const rows = getFilteredDamages();
    if (rows.length === 0) { showToast('No damage data to export', 'warning'); return; }
    const headers = ['No', 'Date', 'Unit', 'Serial Number', 'Site', 'Damage Type', 'Component', 'Description', 'Photo Before', 'Photo After', 'Repair'];
    const dataRows = rows.map((d, i) => {
        const lu = liveUnitFor(d);
        return [
            i + 1, d.date || '',
            lu ? (lu.name || '') : (d.unitName || ''),
            lu ? (lu.sn || '') : (d.sn || ''),
            lu ? (lu.site || '') : (d.site || ''),
            d.damageType || '', d.component || '', d.description || '',
            damageHasPhoto(d) ? 'Yes' : '', damageHasAfterPhoto(d) ? 'Yes' : '',
            d.resolved ? `Done ${d.resolvedAt || ''}`.trim() : 'Open'
        ];
    });
    const filtered = !!damageUnitFilter || filtersActive(['damageSearch', 'damageTypeFilter', 'damageRepairFilter']);
    if (!await exportXlsx(otFileName('Damage', { filtered }), headers, dataRows, 'Damage', { area: 'Damage', filtered })) return;
    showToast(`Exported ${rows.length} damage record(s) to Excel`, 'success');
}

// ---- Export photos (ZIP, one folder per unit nickname) ----
// A ZIP built here, stored (not compressed: JPEG photos are compressed
// already), so no library has to be downloaded for it.
const _CRC32_TABLE = (() => {
    const t = new Uint32Array(256);
    for (let n = 0; n < 256; n++) {
        let c = n;
        for (let k = 0; k < 8; k++) c = c & 1 ? 0xEDB88320 ^ (c >>> 1) : c >>> 1;
        t[n] = c >>> 0;
    }
    return t;
})();
function _crc32(bytes) {
    let c = 0xFFFFFFFF;
    for (let i = 0; i < bytes.length; i++) c = _CRC32_TABLE[(c ^ bytes[i]) & 0xFF] ^ (c >>> 8);
    return (c ^ 0xFFFFFFFF) >>> 0;
}
// files: [{ name: 'folder/file.jpg', data: Uint8Array }] → Blob (application/zip)
function makeZip(files) {
    const enc = new TextEncoder();
    const now = new Date();
    const dosTime = (now.getHours() << 11) | (now.getMinutes() << 5) | (now.getSeconds() >> 1);
    const dosDate = ((now.getFullYear() - 1980) << 9) | ((now.getMonth() + 1) << 5) | now.getDate();
    const parts = [], central = [];
    let offset = 0;
    files.forEach(f => {
        const name = enc.encode(f.name);
        const crc = _crc32(f.data);
        const local = new DataView(new ArrayBuffer(30));
        local.setUint32(0, 0x04034b50, true); local.setUint16(4, 20, true); local.setUint16(6, 0x0800, true);
        local.setUint16(8, 0, true); local.setUint16(10, dosTime, true); local.setUint16(12, dosDate, true);
        local.setUint32(14, crc, true); local.setUint32(18, f.data.length, true); local.setUint32(22, f.data.length, true);
        local.setUint16(26, name.length, true); local.setUint16(28, 0, true);
        parts.push(local, name, f.data);
        const cen = new DataView(new ArrayBuffer(46));
        cen.setUint32(0, 0x02014b50, true); cen.setUint16(4, 20, true); cen.setUint16(6, 20, true); cen.setUint16(8, 0x0800, true);
        cen.setUint16(10, 0, true); cen.setUint16(12, dosTime, true); cen.setUint16(14, dosDate, true);
        cen.setUint32(16, crc, true); cen.setUint32(20, f.data.length, true); cen.setUint32(24, f.data.length, true);
        cen.setUint16(28, name.length, true); cen.setUint32(42, offset, true);
        central.push(cen, name);
        offset += 30 + name.length + f.data.length;
    });
    const cenSize = central.reduce((n, p) => n + p.byteLength, 0);
    const end = new DataView(new ArrayBuffer(22));
    end.setUint32(0, 0x06054b50, true); end.setUint16(8, files.length, true); end.setUint16(10, files.length, true);
    end.setUint32(12, cenSize, true); end.setUint32(16, offset, true);
    return new Blob([...parts, ...central, end], { type: 'application/zip' });
}
function _dataUrlBytes(url) {
    const m = /^data:([^;,]+)?(;base64)?,(.*)$/s.exec(String(url || ''));
    if (!m || !m[2]) return null;
    const bin = atob(m[3]);
    const out = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
    return { bytes: out, ext: /png/.test(m[1] || '') ? 'png' : /webp/.test(m[1] || '') ? 'webp' : 'jpg' };
}
// 2.45.0: the photo's bytes for the ZIP. Since 2.17.0 photos live in Cloud
// Storage and come back (and sit in the session caches) as https links, which
// _dataUrlBytes cannot read — every one of them was "could not be loaded".
// Asked for inline they come as data, and an export moves nothing (noMigrate).
async function _damagePhotoBytes(d, side) {
    const held = side === 'before' ? (d.photo || _dmgPhotoCache.get(d.id)) : _dmgAfterCache.get(d.id);
    const got = _dataUrlBytes(held);
    if (got) return got;
    const get = window.cloud && window.cloud[side === 'before' ? 'getDamagePhoto' : 'getDamageAfterPhoto'];
    if (typeof get !== 'function') return null;
    return _dataUrlBytes(await get.call(window.cloud, d.id, { inline: true, noMigrate: true }));
}
// Safe as a folder or file name on Windows, macOS and phones.
function _zipName(s, max) {
    return String(s || '').replace(/[\\/:*?"<>|\u0000-\u001f]+/g, '-').replace(/\s+/g, ' ').trim().slice(0, max || 60) || 'unnamed';
}
async function exportDamagePhotosZip() {
    if (!canCsv('export')) return;
    const rows = getFilteredDamages().filter(d => damageHasPhoto(d) || damageHasAfterPhoto(d));
    if (!rows.length) { showToast('No photos in the damage records listed', 'warning'); return; }
    const sides = rows.reduce((n, d) => n + (damageHasPhoto(d) ? 1 : 0) + (damageHasAfterPhoto(d) ? 1 : 0), 0);
    if (!confirm(`Download ${sides} photo(s) of ${rows.length} damage record(s) as one ZIP, one folder per unit?`)) return;
    // One folder per unit nickname; two units with the same nickname get the SN added.
    const folderOf = new Map(), usedFolder = new Map();
    const folderFor = d => {
        const u = liveUnitFor(d);
        const key = u ? 'u:' + u.id : 'r:' + (d.unitId || d.sn || d.unitName || '');
        if (folderOf.has(key)) return folderOf.get(key);
        let name = _zipName(u ? (u.name || u.sn) : (d.unitName || d.sn || 'Unknown unit'));
        if (usedFolder.has(name.toLowerCase())) name = _zipName(`${name} (${(u && u.sn) || d.sn || key})`);
        usedFolder.set(name.toLowerCase(), key);
        folderOf.set(key, name);
        return name;
    };
    const files = [], usedFile = new Set(), list = [['Folder', 'File', 'Unit', 'Serial Number', 'Date', 'Damage Type', 'Component', 'Side', 'Repair', 'Description']];
    let missing = 0, done = 0;
    showLoading(true);
    try {
        for (const d of rows) {
            for (const side of ['before', 'after']) {
                if (side === 'before' ? !damageHasPhoto(d) : !damageHasAfterPhoto(d)) continue;
                let got = null;
                try { got = await _damagePhotoBytes(d, side); } catch (_) { got = null; }
                done++;
                if (!got) { missing++; continue; }
                const folder = folderFor(d);
                const base = _zipName([d.date || 'no-date', damageTypeLabel(d.damageType), d.component, side].filter(Boolean).join('_'), 90);
                let file = `${base}.${got.ext}`, n = 2;
                while (usedFile.has((folder + '/' + file).toLowerCase())) file = `${base}_${n++}.${got.ext}`;
                usedFile.add((folder + '/' + file).toLowerCase());
                files.push({ name: `${folder}/${file}`, data: got.bytes });
                const lu = liveUnitFor(d);
                list.push([folder, file, lu ? lu.name || '' : d.unitName || '', lu ? lu.sn || '' : d.sn || '', d.date || '',
                    damageTypeLabel(d.damageType), d.component || '', side === 'before' ? 'Before' : 'After',
                    d.resolved ? `Done ${d.resolvedAt || ''}`.trim() : 'Open', d.description || '']);
            }
        }
    } finally {
        showLoading(false);
    }
    if (!files.length) { showToast('The photos could not be loaded — check the connection and try again', 'error'); return; }
    // The list is an Excel sheet; if the Excel library cannot load (weak signal), a CSV rather than no list.
    const zipFiltered = !!damageUnitFilter || filtersActive(['damageSearch', 'damageTypeFilter', 'damageRepairFilter']);
    const zipName = otFileName('Damage-Photos', { filtered: zipFiltered, ext: 'zip' });
    const zipRec = newExportRecord({ area: 'Damage - Photos', file: zipName, rows: list.length - 1, filtered: zipFiltered });
    try { files.push({ name: 'Photo-List.xlsx', data: await xlsxBytes([{ name: 'Photos', rows: list }], zipRec) }); }
    catch (_) { files.push({ name: 'photo_list.csv', data: new TextEncoder().encode('\uFEFF' + list.map(r => r.map(csvCell).join(',')).join('\n')) }); }
    const url = URL.createObjectURL(makeZip(files));
    const a = document.createElement('a');
    a.href = url;
    a.download = zipName;
    a.click();
    setTimeout(() => URL.revokeObjectURL(url), 10000);
    logExport(zipRec);
    showToast(`${files.length - 1} photo(s) in ${folderOf.size} unit folder(s)` + (missing ? ` — ${missing} could not be loaded` : ''), missing ? 'warning' : 'success');
}

// ---- Cloud ----
function cloudPushDamage(rec, onFail) {
    if (suppressCloudWrites || !window.cloud?.isReady || !rec) return;
    window.cloud.saveDamage(rec).catch(err => {
        cloudWriteFailed(err, {
            what: 'damage',
            label: `[Damage] ${rec.unitName || '-'}`,
            unitId: rec.unitId || '',
            resync: resyncDamages
        });
        if (onFail) onFail(err);
    });
}

function cloudDeleteDamage(id) {
    if (suppressCloudWrites || !window.cloud?.isReady || !id) return;
    window.cloud.deleteDamage(id).catch(err => cloudWriteFailed(err, {
        what: 'delete damage',
        label: '[Damage] -',
        resync: resyncDamages
    }));
}

function applyCloudDamagesSnapshot(items) {
    _markLoaded('damages');
    clearRulesBanner('damageRecords');
    console.log(`[cloud] damage snapshot received — ${items.length} docs`);

    if (_firstDamageSnapshot && items.length === 0 && globalDamages.length > 0 && !isUnitScoped()) {
        console.warn(`[cloud] first damage snapshot is empty but local has ${globalDamages.length} — keeping local, re-uploading`);
        _firstDamageSnapshot = false;
        window.cloud.saveDamages(globalDamages).catch(err => {
            console.error('[cloud] re-upload damages after empty snapshot failed:', err);
        });
        return;
    }
    _firstDamageSnapshot = false;

    // A record changed on another device — a Before or After photo may have
    // been replaced with it. Forget this device's copy, so the next open
    // fetches what is there now rather than the old picture.
    const seenAt = new Map(globalDamages.map(d => [d.id, d.updatedAt]));
    items.forEach(d => {
        if (seenAt.has(d.id) && seenAt.get(d.id) !== d.updatedAt) {
            _dmgPhotoCache.delete(d.id);
            _dmgAfterCache.delete(d.id);
        }
    });

    suppressCloudWrites = true;
    try {
        applyUnitScopeToData({ damages: items });
        if (!isUnitScoped()) { try { localStorage.setItem(DAMAGE_STORAGE_KEY, JSON.stringify(items)); } catch (e) {} }
        if (currentView === 'damage') {
            renderDamageTable();
        } else {
            updateDamageCount();
            // The dashboard shows damage stats too — on a fresh device the
            // units arrive first, and this section stayed hidden until
            // something else happened to redraw the page.
            if (currentView === 'dashboard' && globalData.length) renderDamageStats();
            // Heavy rows carry an "open damage" count: refreshed in place, so
            // ticked rows and an open Bulk Edit keep their selection.
            if (currentView === 'editUnits' && effectiveEditGroup() === 'heavy') refreshOpenDamageChips();
            // Heavy and "All" dashboard rows carry it too.
            if (currentView === 'dashboard' && globalData.length && effectiveDashGroup() !== 'tractor') renderTable(filteredData);
        }
    } finally {
        suppressCloudWrites = false;
    }
    scheduleDecisionRefresh();

    // Outside the suppress window on purpose: the migration's writes must
    // actually reach Firestore.
    migrateDamagePhotosIfNeeded();
}

__otPartLoaded('unit-profile');
