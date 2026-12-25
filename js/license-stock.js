// @part license-stock — License stock (stok lisensi)
// ============================================================
// LICENSE STOCK (STOK LISENSI)
// ============================================================

function generateLicenseId() {
    return 'lic_' + Date.now() + '_' + Math.random().toString(36).substr(2, 5);
}

// ---- Storage ----
function loadLicenseStock() {
    if (!unitScopeAllows('tractor')) { globalLicenseStock = []; updateLicenseCount(); return false; }
    try {
        const raw = localStorage.getItem(LICENSE_STORAGE_KEY);
        globalLicenseStock = raw ? JSON.parse(raw) : [];
    } catch (e) {
        globalLicenseStock = [];
    }
    updateLicenseCount();
    return globalLicenseStock.length > 0;
}

function saveLicenseStockLocal() {
    try {
        localStorage.setItem(LICENSE_STORAGE_KEY, JSON.stringify(globalLicenseStock));
    } catch (e) {
        showToast('Storage full. License stock not saved.', 'error');
    }
}

function updateLicenseCount() {
    const el = document.getElementById('licenseCount');
    if (el) el.textContent = `${globalLicenseStock.length} transactions`;
}

// All distinct license types: defaults plus any already used in the data.
// "Jenis Lisensi" is a free-text field with a datalist, so nothing stops
// someone typing "sf-rtk" instead of picking "SF-RTK". Without folding, that
// becomes a SEPARATE stock bucket: the real type keeps counting the units it
// already handed out (looks over-stocked) while the phantom one goes negative
// and fires a false "stok habis" alert. Fold on this key everywhere.
function licenseTypeKey(raw) {
    return (raw || '').trim().replace(/\s+/g, ' ').toLowerCase();
}

// Preferred spelling for a type: a known default wins, otherwise the spelling
// already stored for that type, otherwise the text as typed (tidied).
function canonicalLicenseType(raw) {
    const key = licenseTypeKey(raw);
    if (!key) return '';
    const known = LICENSE_TYPE_DEFAULTS.find(t => licenseTypeKey(t) === key);
    if (known) return known;
    const seen = globalLicenseStock.find(r => licenseTypeKey(r.licenseType) === key);
    const src = seen ? seen.licenseType : raw;
    return (src || '').trim().replace(/\s+/g, ' ');
}

function allLicenseTypes() {
    const byKey = new Map();
    LICENSE_TYPE_DEFAULTS.forEach(t => byKey.set(licenseTypeKey(t), t));
    globalLicenseStock.forEach(r => {
        const key = licenseTypeKey(r.licenseType);
        if (key && !byKey.has(key)) byKey.set(key, (r.licenseType || '').trim().replace(/\s+/g, ' '));
    });
    return [...byKey.values()].sort((a, b) => a.localeCompare(b));
}

// Per-type stock summary: { type: { in, out, sisa } }.
// Keyed case-insensitively so records already saved with a different casing
// merge into one bucket without needing the stored data to be rewritten.
function computeLicenseSummary() {
    const known = new Map(LICENSE_TYPE_DEFAULTS.map(t => [licenseTypeKey(t), t]));
    const acc = {};   // key -> { label, in, out }
    globalLicenseStock.forEach(r => {
        const key = licenseTypeKey(r.licenseType) || '(tanpa jenis)';
        if (!acc[key]) {
            acc[key] = {
                label: known.get(key) || (r.licenseType || '').trim().replace(/\s+/g, ' ') || '(no type)',
                in: 0, out: 0
            };
        }
        const q = Number(r.qty) || 0;
        if (r.txnType === 'OUT') acc[key].out += q;
        else acc[key].in += q;
    });
    const map = {};
    Object.values(acc).forEach(v => {
        map[v.label] = { in: v.in, out: v.out, sisa: v.in - v.out };
    });
    return map;
}

// Stock against the minimum the dashboard warns at (LICENSE_LOW_STOCK_THRESHOLD).
function licenseStockLevel(left) {
    const min = LICENSE_LOW_STOCK_THRESHOLD;
    if (left < min) return { tone: 'bad', label: 'Low' };
    if (left === min) return { tone: 'warn', label: 'At minimum' };
    return { tone: 'good', label: 'OK' };
}

// GPS or display, from the requirement options (SF-* / G5 *); '' if neither.
function licenseKindOf(type) {
    const k = licenseTypeKey(type);
    if (LIC_REQ_OPTIONS.gps.some(t => t && licenseTypeKey(t) === k)) return 'gps';
    if (LIC_REQ_OPTIONS.display.some(t => t && licenseTypeKey(t) === k)) return 'display';
    return '';
}

const FP_ICON_GPS = '<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="12" cy="12" r="7"></circle><circle cx="12" cy="12" r="2.5"></circle><path d="M12 2v3"></path><path d="M12 19v3"></path><path d="M2 12h3"></path><path d="M19 12h3"></path></svg>';
const FP_ICON_DISPLAY = '<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><rect x="3" y="4" width="18" height="12" rx="2"></rect><path d="M8 20h8"></path><path d="M12 16v4"></path></svg>';

function renderLicenseSummary() {
    const el = document.getElementById('licenseSummary');
    if (!el) return;
    renderLicenseExpiring();
    const map = computeLicenseSummary();
    const KIND_ORDER = { gps: 0, display: 1, '': 2 };
    const types = Object.keys(map).sort((a, b) =>
        KIND_ORDER[licenseKindOf(a)] - KIND_ORDER[licenseKindOf(b)] || a.localeCompare(b));
    if (types.length === 0) {
        el.innerHTML = '<div class="license-summary__empty">No license stock data yet.</div>';
        refreshLicensePlan();
        return;
    }
    const min = LICENSE_LOW_STOCK_THRESHOLD;
    el.innerHTML = types.map(t => {
        const s = map[t];
        const lv = licenseStockLevel(s.sisa);
        const kind = licenseKindOf(t);
        const pct = Math.round(Math.min(1, Math.max(0, s.sisa) / min) * 100);
        return `
        <div class="fp-stock">
            <div class="fp-stock__head">
                <span class="fp-stock__type">${kind === 'gps' ? FP_ICON_GPS : kind === 'display' ? FP_ICON_DISPLAY : '<i class="fas fa-key" aria-hidden="true"></i>'}
                    <span>${kind === 'gps' ? 'GPS · ' : kind === 'display' ? 'Display · ' : ''}<span class="fp-nowrap">${escapeHtml(t)}</span></span></span>
                <span class="fp-chip fp-chip--${lv.tone}">${lv.label}</span>
            </div>
            <div class="fp-stock__big">${s.sisa} <span>in stock · keep ${min}</span></div>
            <div class="fp-bar fp-bar--${lv.tone}" aria-hidden="true"><span style="width:${pct}%"></span></div>
            <div class="fp-stock__sub">${s.in} in · ${s.out} distributed</div>
        </div>`;
    }).join('');
    refreshLicensePlan();
}

// ---- Expiring soon: unit licenses expired or ending within 30 days ----
// The same list the dashboard alerts and the email report use: tractors only,
// and a premium license already on its fallback tier is not an alert.
let _licExpiringAll = false;
const LIC_EXPIRING_LIMIT = 6;

function licenseExpiringRows() {
    const rows = [];
    globalData.filter(u => !isHeavy(u)).forEach(unit => {
        ['gps', 'display'].forEach(kind => {
            const end = licenseExpiryEnd(unit, kind);
            if (!end || effectiveLicense(unit, kind).downgraded) return;
            const s = getExpiryStatus(end);
            if (s.kind === 'expired' || s.kind === 'soon') rows.push({ unit, kind, end, s });
        });
    });
    return rows.sort((a, b) => a.s.daysLeft - b.s.daysLeft || String(a.unit.name || '').localeCompare(String(b.unit.name || '')));
}

function toggleLicenseExpiringAll() {
    _licExpiringAll = !_licExpiringAll;
    renderLicenseExpiring();
}

function renderLicenseExpiring() {
    const list = document.getElementById('licExpiringList');
    if (!list) return;
    const rows = licenseExpiringRows();
    const more = document.getElementById('licExpiringMore');
    if (more) {
        more.hidden = rows.length <= LIC_EXPIRING_LIMIT;
        more.textContent = _licExpiringAll ? 'Show fewer' : `Show all ${rows.length}`;
        more.setAttribute('aria-expanded', String(_licExpiringAll));
    }
    if (!rows.length) {
        list.innerHTML = '<li class="fp-list__empty">No unit license expires in the next 30 days.</li>';
        return;
    }
    const iconExpired = '<svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><rect x="3" y="4" width="18" height="18" rx="2"></rect><path d="M16 2v4"></path><path d="M8 2v4"></path><path d="M3 10h18"></path><path d="m14.5 13.5-5 5"></path><path d="m9.5 13.5 5 5"></path></svg>';
    const iconSoon = '<svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M21 10.5V6a2 2 0 0 0-2-2H5a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h5.5"></path><path d="M16 2v4"></path><path d="M8 2v4"></path><path d="M3 10h8"></path><circle cx="17.5" cy="17.5" r="4.5"></circle><path d="M17.5 15.5v2l1.5 1"></path></svg>';
    list.innerHTML = (_licExpiringAll ? rows : rows.slice(0, LIC_EXPIRING_LIMIT)).map(({ unit, kind, end, s }) => {
        const expired = s.kind === 'expired';
        const name = unit.name || unit.sn || '-';
        const type = kind === 'display' ? unit.licenseDisplay : unit.gpsLicense;
        const kindLabel = kind === 'display' ? 'Display' : 'GPS';
        const what = `${kindLabel}${type ? ' ' + type : ''}`;
        // The unit and GPS / Display on top, the license type and the date below.
        const when = [type || '', expired ? `Expired ${fpShortDate(end)}`
            : `${fpShortDate(end)} · ${s.daysLeft === 0 ? 'today' : `in ${s.daysLeft} day${s.daysLeft === 1 ? '' : 's'}`}`].filter(Boolean).join(' · ');
        return `<li class="fp-list__item">
            <span class="fp-list__icon fp-list__icon--${expired ? 'bad' : 'info'}" aria-hidden="true">${expired ? iconExpired : iconSoon}</span>
            <span class="fp-list__text">
                <span class="fp-list__name">${escapeHtml(name)} · ${kindLabel}</span>
                <span class="fp-list__meta${expired ? ' fp-list__meta--bad' : ''}" title="${escapeHtml(end)}">${escapeHtml(when)}</span>
            </span>
            <button type="button" class="btn btn-sm ${expired ? 'btn-primary' : 'btn-secondary'} editonly editonly--license"
                aria-label="Renew the ${escapeHtml(what)} license of ${escapeHtml(name)}" onclick="renewLicenseFor(${jsArg(unit.id)}, ${jsArg(kind)})">Renew</button>
        </li>`;
    }).join('');
}

// Renew = distribute a license to that unit: the distribution form, filled in
// with the unit and the license type it has now.
function renewLicenseFor(unitId, kind) {
    const u = globalData.find(x => x.id === unitId);
    if (!u) return;
    showAddLicenseForm('OUT');
    if (!document.getElementById('licenseModal').classList.contains('open')) return;   // view-only
    document.getElementById('licenseModalTitle').textContent = 'Renew License';
    // A licence that ran out is renewed as what it was (SF-RTK, G5 Advance), not as the
    // SF-1 / G5 Basic the unit fell back to.
    const eff = effectiveLicense(u, kind);
    const type = eff.downgraded ? eff.premium : canonicalLicenseType(eff.rawType);
    if (type) document.getElementById('licType').value = type;
    populateLicenseUnitList(damageUnitLabel(u));
    document.getElementById('licNote').value = 'Renewal';
}

// "Email report" on this page: the dashboard's sender (it marks only the
// dashboard's button as sending), with this button held until it is done.
function sendLicenseReportFromPage(btn) {
    const dash = document.getElementById('btnEmailAlert');
    sendLicenseAlertEmail();
    if (!btn || !dash || !dash.disabled) return;   // not sent: no settings or nothing to report
    btn.disabled = true;
    const done = new MutationObserver(() => {
        if (dash.disabled) return;
        btn.disabled = false;
        done.disconnect();
    });
    done.observe(dash, { attributes: true, attributeFilter: ['disabled'] });
}

// Unit snapshots change which unit licenses are expiring.
document.addEventListener('ot:data', () => { if (currentView === 'licenseStock') renderLicenseExpiring(); });

// ---- Filtering / sort (newest date first) ----
function getFilteredLicenseStock() {
    const query = (document.getElementById('licenseSearch')?.value || '').toLowerCase().trim();
    const txnVal = (document.getElementById('licenseTxnFilter')?.value || '');
    const typeVal = (document.getElementById('licenseTypeFilter')?.value || '');

    let rows = [...globalLicenseStock];
    if (txnVal) rows = rows.filter(r => r.txnType === txnVal);
    // Folded so filtering by "SF-RTK" also catches rows stored as "sf-rtk".
    if (typeVal) rows = rows.filter(r => licenseTypeKey(r.licenseType) === licenseTypeKey(typeVal));
    if (query) rows = rows.filter(r =>
        `${r.licenseType} ${r.unitName} ${r.sn} ${r.note}`.toLowerCase().includes(query));

    rows.sort((a, b) => {
        const da = a.date || '', db = b.date || '';
        if (da !== db) return da < db ? 1 : -1;
        return (b.createdAt || 0) - (a.createdAt || 0);
    });
    return rows;
}

// ---- Render table ----
// The Status Unit cell: does the unit's licence match this distribution?
// Only the latest distribution per unit licence can be "Tersinkron" or
// "Belum"; earlier ones are history ("Digantikan").
const LIC_STATUS = {
    sync:       { cls: 'ok',    icon: 'circle-check',        label: 'Synced',
                  tip: () => 'The unit license already matches this distribution' },
    update:     { cls: 'todo',  icon: 'clock',               label: 'Not synced',
                  tip: () => 'The unit license does not match yet — press Sync to Units' },
    newer:      { cls: 'info',  icon: 'arrow-up',            label: 'Unit is newer',
                  tip: i => `Unit is valid until ${i.row.now.end}, later than this distribution — not overwritten` },
    superseded: { cls: 'muted', icon: 'clock-rotate-left',   label: 'Superseded',
                  tip: i => `A newer distribution (${i.by.date}) already sets this unit's license` },
    noUnit:     { cls: 'warn',  icon: 'triangle-exclamation', label: 'Unit missing',
                  tip: () => 'Unit not found (by id or serial number)' },
    notTractor: { cls: 'muted', icon: 'ban',                 label: 'Not Agricultural',
                  tip: () => `SF/G5 licenses are only for ${UNIT_GROUPS.tractor.label}` },
    noDate:     { cls: 'warn',  icon: 'triangle-exclamation', label: 'Invalid date',
                  tip: () => 'The distribution date is empty or unreadable (must be YYYY-MM-DD) — fix it so it can be applied to the unit' }
};
function licenseSyncCell(info) {
    const d = info && LIC_STATUS[info.code];
    if (!d) return '<span style="color:var(--text-light);font-size:11px">—</span>';
    return `<span class="lic-status lic-status--${d.cls}" title="${escapeHtml(d.tip(info))}"><i class="fas fa-${d.icon}"></i> ${escapeHtml(d.label)}</span>`;
}

function renderLicenseStockTable() {
    updateLicenseCount();
    const syncPlan = licenseSyncPlan();
    updateLicenseSyncBadge(syncPlan);
    // A re-render (search, filter, a cloud snapshot) draws fresh, unticked
    // rows — so the selection is dropped with them. Re-reading the OLD boxes
    // here kept "Delete selected" armed for rows no longer on screen.
    document.querySelectorAll('.license-check').forEach(cb => { cb.checked = false; });
    selectedLicenseIds.clear();
    updateSelectedLicenseCount();

    const selectAllBox = document.getElementById('selectAllLicense');
    if (selectAllBox) selectAllBox.checked = false;

    const rows = getFilteredLicenseStock();
    const tbody = document.getElementById('licenseBody');
    if (!tbody) return;

    const hasFilter = (document.getElementById('licenseSearch')?.value || '') ||
                      (document.getElementById('licenseTxnFilter')?.value || '') ||
                      (document.getElementById('licenseTypeFilter')?.value || '');

    if (rows.length === 0) {
        tbody.innerHTML = `<tr><td colspan="11" style="text-align:center;padding:24px;color:var(--text-secondary)">${
            hasFilter ? 'No transactions match the filter'
                      : 'No license stock transactions yet. Click <strong>Add stock</strong> or <strong>Distribute</strong>.'
        }</td></tr>`;
        return;
    }

    tbody.innerHTML = rows.map((r, i) => {
        const isOut = r.txnType === 'OUT';
        const badge = isOut
            ? '<span class="fp-chip fp-chip--neutral" title="Distributed to a unit">Out</span>'
            : '<span class="fp-chip fp-chip--good" title="Stock in">In</span>';
        const note = r.note || '';
        const noteShort = note.length > 40 ? note.slice(0, 40) + '…' : note;
        const lu = isOut ? liveUnitFor(r) : null;
        const uName = isOut ? (lu ? (lu.name || '') : (r.unitName || '')) : '';
        const uSn   = isOut ? (lu ? (lu.sn || '')   : (r.sn || '')) : '';
        return `
        <tr>
            <td class="col-check"><input type="checkbox" class="license-check" data-id="${escapeHtml(r.id)}" onchange="updateSelectedLicenseCount()"></td>
            <td>${i + 1}</td>
            <td data-label="Date" style="white-space:nowrap">${escapeHtml(r.date || '')}</td>
            <td data-label="Transaction">${badge}</td>
            <td data-label="Type"><strong>${escapeHtml(r.licenseType || '')}</strong></td>
            <td data-label="Quantity" class="fp-qty">${isOut ? '−' : '+'}${Number(r.qty) || 0}</td>
            <td data-label="Unit"${isOut ? '' : ' class="fp-empty"'}>${isOut ? escapeHtml(uName) : '<span style="color:var(--text-light);font-size:11px">—</span>'}</td>
            <td data-label="SN" style="font-family:monospace;font-size:12px"${isOut ? '' : ' class="fp-empty"'}>${isOut ? escapeHtml(uSn) : '<span style="color:var(--text-light);font-size:11px">—</span>'}</td>
            <td data-label="Unit Status"${isOut ? '' : ' class="fp-empty"'}>${isOut ? licenseSyncCell(syncPlan.recStatus.get(r.id)) : '<span style="color:var(--text-light);font-size:11px">—</span>'}</td>
            <td data-label="Notes" style="max-width:200px;font-size:12px;color:var(--text-secondary)" title="${escapeHtml(note)}"${note ? '' : ' class="fp-empty"'}>${escapeHtml(noteShort) || '<span style="color:var(--text-light)">—</span>'}</td>
            <td class="col-actions">
                <div class="row-actions">
                    <button class="btn btn-secondary" title="Edit" aria-label="Edit this transaction" onclick="editLicenseStock(${jsArg(r.id)})"><i class="fas fa-pen" aria-hidden="true"></i></button>
                    <button class="btn btn-secondary" title="Delete" aria-label="Delete this transaction" onclick="deleteLicenseStock(${jsArg(r.id)})"><i class="fas fa-trash" style="color:var(--danger)" aria-hidden="true"></i></button>
                </div>
            </td>
        </tr>`;
    }).join('');
}

// ---- Selection ----
function toggleSelectAllLicense() {
    const checked = document.getElementById('selectAllLicense').checked;
    // 2.42.0: only the rows on screen — never those still behind "Show more" (tables.js).
    document.querySelectorAll('.license-check').forEach(cb => { cb.checked = checked && !cb.closest('tr.tw-hide'); });
    updateSelectedLicenseCount();
}

function updateSelectedLicenseCount() {
    selectedLicenseIds.clear();
    document.querySelectorAll('.license-check:checked').forEach(cb => selectedLicenseIds.add(cb.dataset.id));
    const count = selectedLicenseIds.size;
    const countEl = document.getElementById('selectedLicenseCount');
    const btn = document.getElementById('btnDeleteSelectedLicense');
    if (countEl) countEl.textContent = count;
    if (btn) btn.style.display = count > 0 ? '' : 'none';
}

// ---- Pickers ----
function populateLicenseTypeList() {
    const types = allLicenseTypes();
    const list = document.getElementById('licTypeList');
    if (list) list.innerHTML = types.map(t => `<option value="${escapeHtml(t)}"></option>`).join('');
    // Also keep the toolbar type filter in sync.
    const filter = document.getElementById('licenseTypeFilter');
    if (filter) {
        const cur = filter.value;
        filter.innerHTML = '<option value="">All Types</option>' +
            types.map(t => `<option value="${escapeHtml(t)}">${escapeHtml(t)}</option>`).join('');
        filter.value = cur;
    }
}

function populateLicenseUnitList(selectedLabel) {
    const input = document.getElementById('licUnit');
    const list = document.getElementById('licUnitList');
    if (!input || !list) return;
    // SF/G5 licences are John Deere only: heavy equipment is never offered.
    const units = globalData.filter(u => !isHeavy(u)).sort((a, b) => (a.name || '').localeCompare(b.name || ''));
    list.innerHTML = units.map(u => `<option value="${escapeHtml(damageUnitLabel(u))}"></option>`).join('');
    input.value = selectedLabel || '';
}

function onLicenseTxnChange() {
    const type = document.getElementById('licTxnType').value;
    const group = document.getElementById('licUnitGroup');
    if (group) group.style.display = (type === 'OUT') ? '' : 'none';
}

// ---- Modal: Add / Edit ----
function showAddLicenseForm(txnType) {
    if (!requireEdit('licenseStock')) return;
    document.getElementById('licenseModalTitle').textContent =
        txnType === 'OUT' ? 'Distribute License' : 'Add License Stock';
    document.getElementById('editLicenseId').value = '';
    document.getElementById('licenseForm').reset();
    document.getElementById('licTxnType').value = txnType || 'IN';
    document.getElementById('licDate').value = toISODate();
    document.getElementById('licQty').value = '1';
    populateLicenseTypeList();
    populateLicenseUnitList('');
    onLicenseTxnChange();
    document.getElementById('licenseModal').classList.add('open');
}

function editLicenseStock(id) {
    if (!requireEdit('licenseStock')) return;
    const rec = globalLicenseStock.find(r => r.id === id);
    if (!rec) return;

    document.getElementById('licenseModalTitle').textContent = 'Edit License Transaction';
    document.getElementById('editLicenseId').value = id;
    populateLicenseTypeList();
    document.getElementById('licTxnType').value = rec.txnType || 'IN';
    document.getElementById('licDate').value = rec.date || '';
    document.getElementById('licType').value = rec.licenseType || '';
    document.getElementById('licQty').value = rec.qty || 1;
    // Prefer the current unit (by id or serial) so renames show; fall back to
    // the stored snapshot if the unit was deleted.
    const liveLic = rec.txnType === 'OUT' ? liveUnitFor(rec) : null;
    const label = liveLic
        ? damageUnitLabel(liveLic)
        : (rec.txnType === 'OUT' ? `${rec.unitName || ''}${rec.sn ? ' — ' + rec.sn : ''}` : '');
    populateLicenseUnitList(label);
    document.getElementById('licNote').value = rec.note || '';
    onLicenseTxnChange();
    document.getElementById('licenseModal').classList.add('open');
}

// Which unit license field-group a stock license type belongs to.
// Folded, so a record saved as "sf-rtk" still links to the unit's GPS licence
// instead of being written off as a non-standard type.
function _licenseKindForType(type) {
    const k = licenseTypeKey(type);
    if (k === 'sf-rtk' || k === 'sf-1') return 'gps';
    if (k === 'g5 advance' || k === 'g5 basic') return 'display';
    return null; // custom type — not a standard unit license
}

// ---- Distribution → unit licence ----
// A distribution (OUT) sets its unit's licence: type, start = distribution
// date, expiry = start + 1 year. That flows into expiry status, License
// Alerts and the auto-downgrade.
//
// Everything here is DIFF-based. For each unit + licence kind the plan works
// out what the unit should hold according to its latest distribution, compares
// that with what it holds now, and only a difference is ever written. The old
// "Sync ke Unit" rewrote every unit that had ever received a distribution —
// 55 writes to fix 3 — and in doing so re-stamped units whose licence had been
// renewed by hand, and bounced correctly downgraded units back to SF-RTK so the
// auto-downgrade had to write them down again.

const _LIC_FIELDS = {
    gps:     { type: 'gpsLicense',     start: 'gpsLicenseStartDate',     end: 'gpsLicenseEndDate',
               expiredAt: 'gpsLicenseExpiredAt',     premium: 'SF-RTK',     fallback: 'SF-1',     label: 'GPS' },
    display: { type: 'licenseDisplay', start: 'displayLicenseStartDate', end: 'displayLicenseEndDate',
               expiredAt: 'displayLicenseExpiredAt', premium: 'G5 Advance', fallback: 'G5 Basic', label: 'Display' }
};

// What the unit's licence of `kind` should be, given the distribution that
// last set it. An expired premium tier is described in the state the
// auto-downgrade leaves it in (fallback tier, no expiry, the old expiry
// archived) — so a unit that was correctly downgraded reads as in sync, and a
// back-dated handover is written straight into that state instead of as a
// premium licence that is already dead.
// A distribution date the plan can trust: exactly YYYY-MM-DD, and a real day.
// '9/15/2024' would otherwise sort as a string ('9' > '1') and be read
// month-first by new Date() — wrong for a team that writes 15/09/2024.
function isoDistributionDate(v) {
    const s = String(v == null ? '' : v).trim();
    if (!/^\d{4}-\d{2}-\d{2}$/.test(s)) return '';
    return toISODate(parseLocalDate(s)) === s ? s : '';   // rejects 2026-02-30
}
// A unit's stored licence date, read the way the rest of the app reads it,
// so comparisons happen on YYYY-MM-DD. null = set but unreadable.
function isoUnitDate(v) {
    if (v == null || String(v).trim() === '') return '';
    const d = parseLocalDate(v);
    return d ? toISODate(d) : null;
}

// 2.49.0: a renewal adds one year to the licence it renews (John Deere's rule): renewed on or
// before the old expiry, the new one runs a year from that expiry; renewed after it ran out, a
// year from the renewal. Worked out from the unit's earlier distributions of the same kind, in
// date order, plus `extendsFrom` — the unit's expiry when the record was made, for a licence
// that never came from a distribution (typed in the unit, or imported).
function _licOrder(a, b) {
    const da = isoDistributionDate(a.date), db = isoDistributionDate(b.date);
    if (da !== db) return da < db ? -1 : 1;
    if ((a.createdAt || 0) !== (b.createdAt || 0)) return (a.createdAt || 0) - (b.createdAt || 0);
    return String(a.id || '') < String(b.id || '') ? -1 : String(a.id || '') > String(b.id || '') ? 1 : 0;
}
function distributionEndISO(rec, kind) {
    const F = _LIC_FIELDS[kind];
    const start = isoDistributionDate(rec.date);
    if (!start) return '';
    const sameUnit = r => (rec.unitId && r.unitId === rec.unitId) || (rec.sn && r.sn && r.sn === rec.sn);
    const chain = (typeof globalLicenseStock !== 'undefined' ? globalLicenseStock : [])
        .filter(r => r !== rec && (!rec.id || r.id !== rec.id) && r.txnType === 'OUT' && sameUnit(r)
            && _licenseKindForType(r.licenseType) === kind && isoDistributionDate(r.date))
        .concat([rec]).sort(_licOrder);
    let prevEnd = '';
    for (const r of chain) {
        const d = isoDistributionDate(r.date);
        if (licenseTypeKey(r.licenseType) !== licenseTypeKey(F.premium)) { prevEnd = ''; if (r === rec) return addOneYearISO(d); continue; }
        let base = prevEnd;
        const ext = isoDistributionDate(r.extendsFrom);
        if (ext && ext > base) base = ext;
        const end = base && base >= d ? addOneYearISO(base) : addOneYearISO(d);
        if (r === rec) return end;
        prevEnd = end;
    }
    return addOneYearISO(start);
}
function distributionTarget(rec, kind) {
    const F = _LIC_FIELDS[kind];
    const start = isoDistributionDate(rec.date);
    const end = distributionEndISO(rec, kind);
    // The canonical spelling: 'sf-rtk' from a CSV must land as 'SF-RTK', or
    // the unit form's select shows nothing and the auto-downgrade (exact
    // match) never fires.
    const premium = licenseTypeKey(rec.licenseType) === licenseTypeKey(F.premium);
    if (premium && getExpiryStatus(end).kind === 'expired') {
        return { type: F.fallback, start, end: '', expiredAt: end, downgraded: true };
    }
    return { type: premium ? F.premium : F.fallback, start, end, expiredAt: '', downgraded: false };
}

// The unit fields that put `target` in place. Only fields that differ are
// returned, so an in-sync licence produces {} and nothing is written.
function distributionFields(unit, kind, target) {
    const F = _LIC_FIELDS[kind];
    const out = {};
    // Type compared EXACTLY, so a unit holding 'sf-rtk' is corrected.
    if ((unit[F.type] || '') !== target.type) out[F.type] = target.type;
    // Dates compared as what the app shows: GPS falls back to the legacy
    // licenseStartDate / licenseEndDate, so a legacy-only unit that already
    // matches is in sync, not a no-op "update".
    const curStart = kind === 'gps' ? (unit.gpsLicenseStartDate || unit.licenseStartDate || '') : (unit[F.start] || '');
    if (isoUnitDate(curStart) !== target.start) out[F.start] = target.start;
    if (isoUnitDate(getLicenseEndDate(unit, kind)) !== target.end) {
        out[F.end] = target.end;
        // An emptied gpsLicenseEndDate would resurrect the legacy field.
        if (kind === 'gps' && !target.end && unit.licenseEndDate) out.licenseEndDate = '';
    }
    if (target.downgraded && isoUnitDate(unit[F.expiredAt]) !== target.expiredAt) out[F.expiredAt] = target.expiredAt;
    return withOldExpiryCleared(unit, out);
}

// `gpsLicenseExpiredAt` / `displayLicenseExpiredAt` belong to the licence that ran
// out. Once the unit gets another licence (a new type or expiry) they are cleared,
// so a renewed unit never reads as "not renewed" later on.
function withOldExpiryCleared(unit, fields) {
    const out = { ...fields };
    Object.values(_LIC_FIELDS).forEach(F => {
        if (!unit[F.expiredAt] || F.expiredAt in out) return;
        const newType = out[F.type] !== undefined && !sameStoredValue(unit[F.type], out[F.type]);
        if (newType || out[F.end]) out[F.expiredAt] = '';
    });
    return out;
}

// One row of the plan: where this unit's licence stands against its latest
// distribution.
//   sync  — already what the distribution says; nothing to write
//   update — differs, and the distribution is at least as recent: write it
//   newer — the unit holds a LATER expiry than its latest distribution (renewed
//           by hand, or the distribution was deleted/edited): left alone
//           unless someone ticks it
function _licenseSyncRow(rec, unit, kind) {
    const target = distributionTarget(rec, kind);
    const fields = distributionFields(unit, kind, target);
    const eff = effectiveLicense(unit, kind);
    const unitExpiry = eff.end || '';
    const unitIso = isoUnitDate(unitExpiry);
    const targetExpiry = target.downgraded ? target.expiredAt : target.end;
    let status = 'update';
    if (!Object.keys(fields).length) status = 'sync';
    // An expiry nobody can read is not overwritten on a guess.
    else if (unitIso === null) status = 'newer';
    else if (unitIso && targetExpiry && unitIso > targetExpiry) status = 'newer';
    return { key: unit.id + '|' + kind, rec, unit, kind, target, fields, status,
             now: { type: eff.type || '', end: unitExpiry, downgraded: !!eff.downgraded, premium: eff.premium } };
}

// The whole plan: latest distribution per LIVE unit + kind. Units are resolved
// by id and then serial number (liveUnitFor), so a distribution to a unit that
// was deleted and imported again still reaches it.
function licenseSyncPlan() {
    const latest = new Map();   // `${unit.id}|${kind}` -> { rec, unit, kind }
    const skipped = { noUnit: 0, notTractor: 0, noDate: 0 };
    // Where each distribution stands, for the Status Unit column: a skip
    // reason, or the key of the unit licence it competes for.
    const recStatus = new Map();   // rec.id -> { code, by? }
    globalLicenseStock.forEach(r => {
        if (r.txnType !== 'OUT') return;
        const kind = _licenseKindForType(r.licenseType);
        if (!kind) return;
        const unit = liveUnitFor(r);
        if (!unit) { skipped.noUnit++; recStatus.set(r.id, { code: 'noUnit' }); return; }
        // The write boundary: no licence lands on heavy equipment, nor on a
        // unit whose group nobody can read.
        if (isHeavy(unit) || hasUnreadableGroup(unit)) { skipped.notTractor++; recStatus.set(r.id, { code: 'notTractor' }); return; }
        // Without a date the target would be "today + 1 year" — different
        // every day, so the unit could never read as in sync.
        const iso = isoDistributionDate(r.date);
        if (!iso) { skipped.noDate++; recStatus.set(r.id, { code: 'noDate' }); return; }
        const key = unit.id + '|' + kind;
        recStatus.set(r.id, { key });
        const cur = latest.get(key);
        // date → createdAt → id. The id tie-break keeps the result stable:
        // without it two same-day records with the same createdAt resolve by
        // whatever order Firestore happened to return.
        const newer = !cur
            || iso > cur.iso
            || (iso === cur.iso && (
                   (r.createdAt || 0) > (cur.rec.createdAt || 0)
                || ((r.createdAt || 0) === (cur.rec.createdAt || 0) && String(r.id) > String(cur.rec.id))
               ));
        if (newer) latest.set(key, { rec: r, iso, unit, kind });
    });
    const rows = [...latest.values()].map(x => _licenseSyncRow(x.rec, x.unit, x.kind))
        .sort((a, b) => (a.unit.name || '').localeCompare(b.unit.name || '') || a.kind.localeCompare(b.kind));
    // Only the LATEST distribution per unit licence decides it; every earlier
    // one is 'superseded' — correct history, nothing to sync.
    const rowByKey = new Map(rows.map(r => [r.key, r]));
    recStatus.forEach((info, id) => {
        if (!info.key) return;
        const row = rowByKey.get(info.key);
        if (row.rec.id === id) { info.code = row.status; info.row = row; }
        else { info.code = 'superseded'; info.by = row.rec; }
    });
    return { rows, skipped, recStatus };
}

// Writes the chosen rows, one updateUnit per unit (GPS and Display together).
// Re-plans first: the table may have changed since the preview was drawn, and
// a row that has meanwhile come into sync must not be written again.
//
// `shown` (optional): key -> { status, sig } as the preview displayed it. A
// row is written only if it still reads exactly the same — a unit renewed on
// another device while the preview was open turns 'update' into 'newer', and
// writing it anyway would move that renewal backwards.
function _applyLicenseSync(keys, shown) {
    const want = new Set(keys);
    const byUnit = new Map();
    let stale = 0;
    licenseSyncPlan().rows.forEach(row => {
        if (!want.has(row.key) || row.status === 'sync') return;
        const was = shown && shown.get(row.key);
        if (shown && (!was || was.status !== row.status || was.sig !== JSON.stringify(row.fields))) { stale++; return; }
        const f = byUnit.get(row.unit.id) || {};
        byUnit.set(row.unit.id, Object.assign(f, row.fields));
    });
    let n = 0;
    byUnit.forEach((fields, unitId) => { if (updateUnit(unitId, fields)) n++; });
    return shown ? { written: n, stale } : n;
}

// Apply ONE distribution to its unit — the Distribusi form's and the CSV
// import's path. Refuses to move a licence BACKWARDS, so back-filling an old
// handover can't expire a unit that has since been renewed — unless
// opts.force, which the form passes only when the unit's licence came from the
// very record being edited (correcting its date must be able to go back).
// Returns 'applied' | 'unchanged' | 'skipped-older' | false.
function applyDistributedLicenseToUnit(rec, opts) {
    if (!rec || rec.txnType !== 'OUT' || !rec.unitId) return false;
    const kind = _licenseKindForType(rec.licenseType);
    if (!kind) return false;
    const unit = globalData.find(u => u.id === rec.unitId);
    // The write boundary: whatever path reached here, no licence lands on a
    // heavy unit (or one whose group is unreadable).
    if (!unit || isHeavy(unit) || hasUnreadableGroup(unit)) return false;
    if (!isoDistributionDate(rec.date)) return false;
    const row = _licenseSyncRow(rec, unit, kind);
    if (row.status === 'sync') return 'unchanged';
    if (row.status === 'newer' && !(opts && opts.force)) return 'skipped-older';
    return updateUnit(unit.id, row.fields) ? 'applied' : false;
}

// Number of unit licences that differ from their latest distribution — shown
// on the Sync button so nobody has to press it to find out.
function updateLicenseSyncBadge(plan) {
    const el = document.getElementById('licSyncCount');
    if (!el) return;
    let n = 0;
    try { n = (plan || licenseSyncPlan()).rows.filter(r => r.status === 'update').length; } catch (_) { n = 0; }
    el.textContent = n;
    el.hidden = n === 0;
    // Entry already syncs itself (form, CSV import, edits, deletes), so the
    // button is a repair tool: shown only while something needs repairing.
    const btn = document.getElementById('licSyncBtn');
    if (btn) btn.style.display = n === 0 ? 'none' : '';
}

let _licSyncKeys = [];
let _licSyncShown = new Map();

// "Sync ke Unit": shows what WOULD change and writes only what is ticked.
// Rows already in sync are counted but never written; rows where the unit
// holds a later expiry are listed unticked.
function syncDistributionsToUnits() {
    if (!requireEdit('licenseStock')) return;
    if (!hasAccess('editUnits', 'edit')) {
        showToast('Sync to Units changes unit data — requires edit access on Edit Units', 'warning');
        return;
    }
    const { rows, skipped } = licenseSyncPlan();
    const todo = rows.filter(r => r.status !== 'sync');
    const inSync = rows.length - todo.length;
    const skipNote = [
        skipped.noUnit ? `${skipped.noUnit} with unit not found` : '',
        skipped.noDate ? `${skipped.noDate} with invalid date` : '',
        skipped.notTractor ? `${skipped.notTractor} to non-${UNIT_GROUPS.tractor.shortLabel} units` : ''
    ].filter(Boolean).join(', ');
    if (!rows.length) {
        showToast('No standard distributions (SF-RTK/SF-1/G5) to sync to units'
            + (skipNote ? ` (${skipNote})` : ''), 'info');
        return;
    }
    if (!todo.length) {
        showToast(`All ${inSync} unit licenses already match their latest distribution — nothing written`
            + (skipNote ? ` · skipped: ${skipNote}` : ''), 'success');
        return;
    }

    _licSyncKeys = todo.map(r => r.key);
    _licSyncShown = new Map(todo.map(r => [r.key, { status: r.status, sig: JSON.stringify(r.fields) }]));
    const fmt = (type, end) => `${escapeHtml(type || '—')}${end ? ` <span class="lic-sync__date">until ${escapeHtml(end)}</span>` : ''}`;
    document.getElementById('licSyncBody').innerHTML = todo.map((r, i) => {
        const t = r.target;
        // A downgraded target has no expiry of its own: say which premium
        // licence ran out and when, instead of pinning that date on SF-1.
        const toCell = t.downgraded
            ? `${escapeHtml(t.type)} <span class="lic-sync__date">(${escapeHtml(r.rec.licenseType)} expired ${escapeHtml(t.expiredAt)})</span>`
            : fmt(t.type, t.end);
        // Same for what the unit holds now: a written-down premium is shown as
        // the premium that ran out, not as a fallback "valid until" a dead date.
        const nowCell = r.now.downgraded
            ? `${escapeHtml(r.now.type)} <span class="lic-sync__date">(${escapeHtml(r.now.premium)} expired ${escapeHtml(r.now.end)})</span>`
            : fmt(r.now.type, r.now.end);
        const nowExpired = getExpiryStatus(r.now.end).kind === 'expired';
        const why = r.status === 'newer'
            ? (isoUnitDate(r.now.end) === null
                ? `Expiry date on the unit is unreadable ("${escapeHtml(r.now.end)}") — not overwritten without a check`
                : nowExpired
                ? `License on the unit is newer (${r.now.downgraded ? escapeHtml(r.now.premium) + ' ' : ''}expires ${escapeHtml(r.now.end)}) — leave it unless it is wrong`
                : `Unit is already valid for longer (until ${escapeHtml(r.now.end)}) — leave it unless it is wrong`)
            : (t.downgraded ? `Distribution ${escapeHtml(r.rec.date)} has expired — recorded as ${escapeHtml(t.type)} (auto-downgraded)`
                            : `Distribution ${escapeHtml(r.rec.date)}`);
        return `<tr class="${r.status === 'newer' ? 'lic-sync__row--newer' : ''}">
            <td class="col-check" data-label="Apply"><input type="checkbox" class="lic-sync-check" data-i="${i}"${r.status === 'update' ? ' checked' : ''}
                aria-label="Apply to ${escapeHtml(r.unit.name || r.unit.sn || '')}" onchange="updateLicSyncApplyLabel()"></td>
            <td data-label="Unit"><span class="lic-sync__unit"><strong>${escapeHtml(r.unit.name || '')}</strong><span class="lic-sync__sn">${escapeHtml(r.unit.sn || '')}</span></span></td>
            <td data-label="License">${_LIC_FIELDS[r.kind].label}</td>
            <td data-label="Current">${nowCell}</td>
            <td data-label="Change To">${toCell}</td>
            <td data-label="Details" class="lic-sync__why">${why}</td>
        </tr>`;
    }).join('');
    const nUpdate = todo.filter(r => r.status === 'update').length;
    const nNewer = todo.length - nUpdate;
    document.getElementById('licSyncSummary').textContent =
        `${nUpdate} need updating` + (nNewer ? ` · ${nNewer} unit(s) valid for longer (unticked)` : '')
        + ` · ${inSync} already match and are left untouched` + (skipNote ? ` · skipped: ${skipNote}` : '');
    updateLicSyncApplyLabel();
    rememberFocus();
    document.getElementById('licSyncModal').classList.add('open');
}

function updateLicSyncApplyLabel() {
    const n = document.querySelectorAll('#licSyncBody .lic-sync-check:checked').length;
    const btn = document.getElementById('licSyncApplyBtn');
    if (!btn) return;
    btn.disabled = n === 0;
    btn.innerHTML = `<i class="fas fa-link"></i> Apply ${n} change(s)`;
}

function closeLicSyncModal() {
    _licSyncKeys = [];
    _licSyncShown = new Map();
    document.getElementById('licSyncModal').classList.remove('open');
}

function applyLicSyncSelection() {
    if (!requireEdit('licenseStock')) return;
    const keys = [...document.querySelectorAll('#licSyncBody .lic-sync-check:checked')]
        .map(cb => _licSyncKeys[Number(cb.dataset.i)]).filter(Boolean);
    const shown = _licSyncShown;
    closeLicSyncModal();
    if (!keys.length) return;
    const { written: n, stale } = _applyLicenseSync(keys, shown);
    showToast((n ? `Licenses of ${n} unit(s) updated from their latest distribution` : 'Nothing written')
        + (stale ? ` · ${stale} row(s) skipped because the data changed since the preview — open Sync to Units again` : ''),
        stale ? 'warning' : (n ? 'success' : 'info'));
    renderLicenseStockTable();
    if (currentView === 'dashboard') updateDashboard(filteredData);
    else if (currentView === 'editUnits') renderEditTable();
}

// Is `rec` the distribution a unit's licence currently comes from — does the
// unit hold exactly what it would write? Read BEFORE the ledger changes.
function _drivenBy(rec) {
    if (!rec || rec.txnType !== 'OUT') return null;
    const kind = _licenseKindForType(rec.licenseType);
    if (!kind || !isoDistributionDate(rec.date)) return null;
    const unit = liveUnitFor(rec);
    if (!unit || isHeavy(unit) || hasUnreadableGroup(unit)) return null;
    return _licenseSyncRow(rec, unit, kind).status === 'sync' ? { rec, unit, kind } : null;
}

// A distribution that set a unit's licence was deleted, moved to another
// unit, changed to another licence kind, or turned into stock-in. One licence
// cannot sit on two units, and nothing else will ever point at this one: the
// plan only sees units that still HAVE a distribution. So ask, once for the
// whole batch — put each unit back on its previous distribution, or clear the
// licence when there is none. Cancel leaves everything as it is, and says so.
function _releaseDistributions(list) {
    const seen = new Set();
    const items = (list || []).filter(Boolean).filter(d => {
        const k = d.unit.id + '|' + d.kind;
        if (seen.has(k)) return false;
        seen.add(k); return true;
    }).map(d => {
        const unit = globalData.find(u => u.id === d.unit.id);
        if (!unit) return null;
        const row = licenseSyncPlan().rows.find(r => r.key === unit.id + '|' + d.kind);
        const F = _LIC_FIELDS[d.kind];
        let fields;
        if (row) fields = row.fields;
        else {
            fields = { [F.type]: '', [F.start]: '', [F.end]: '' };
            if (unit[F.expiredAt]) fields[F.expiredAt] = '';
            if (d.kind === 'gps' && unit.licenseStartDate) fields.licenseStartDate = '';
            if (d.kind === 'gps' && unit.licenseEndDate) fields.licenseEndDate = '';
        }
        if (!Object.keys(fields).length) return null;
        return { unit, kind: d.kind, row, fields,
                 line: `· ${unit.name || unit.sn} (${F.label}): ` + (row
                     ? `back to ${row.target.type} from the ${row.rec.date} distribution`
                     : 'cleared — no other distribution') };
    }).filter(Boolean);
    if (!items.length) return;
    if (!hasAccess('editUnits', 'edit')) {
        showToast(`${items.length} unit(s) still hold a license from this distribution — Unit edit access is needed to fix it`, 'warning');
        return;
    }
    const lines = items.slice(0, 6).map(i => i.line).join('\n') + (items.length > 6 ? `\n… and ${items.length - 6} more` : '');
    if (!confirm(`${items.length} unit(s) still hold a license from the distribution just changed/deleted:\n\n${lines}\n\n`
        + 'OK = fix the unit licenses · Cancel = leave them as they are')) {
        showToast(`Licenses of ${items.length} unit(s) left as is — they still hold a license from that distribution`, 'warning');
        return;
    }
    let n = 0;
    items.forEach(i => { if (updateUnit(i.unit.id, i.fields)) n++; });
    showToast(`Licenses of ${n} unit(s) fixed`, 'success');
}

function saveLicenseStock(event) {
    event.preventDefault();
    if (!requireEdit('licenseStock')) return;

    const id = document.getElementById('editLicenseId').value;
    // Snapshot BEFORE any mutation — used to decide whether this save should
    // touch the unit's own licence at all (editing only the note must not).
    const prevRec = id ? { ...(globalLicenseStock.find(r => r.id === id) || {}) } : null;
    // Did the unit's licence come from THIS record? Then correcting its date
    // (a typo'd year) must be able to move the licence back as well, instead
    // of being refused as "older". Decided before anything is mutated.
    const prevDriven = _drivenBy(prevRec);
    const prevDrove = !!prevDriven;
    const prevUnit = prevDriven && prevDriven.unit;
    const prevKind = prevDriven && prevDriven.kind;
    const txnType = document.getElementById('licTxnType').value;
    const typedType = document.getElementById('licType').value.trim();
    // Snap to the existing spelling so a stray "sf-rtk" doesn't open a second
    // stock bucket for a type that already exists.
    const licenseType = canonicalLicenseType(typedType);
    const qty = Math.max(1, parseInt(document.getElementById('licQty').value, 10) || 1);
    if (!licenseType) { showToast('Enter the license type', 'warning'); return; }
    if (typedType && licenseType !== typedType) {
        showToast(`License type normalised to "${plainText(licenseType)}"`, 'info');
    }

    const data = {
        date: document.getElementById('licDate').value,
        txnType,
        licenseType,
        qty,
        unitId: '', unitName: '', sn: '',
        note: document.getElementById('licNote').value.trim()
    };

    if (txnType === 'OUT') {
        const unit = resolveDamageUnit(document.getElementById('licUnit').value);
        if (!unit) { showToast('Pick the target unit from the list (type a name or SN)', 'warning'); return; }
        // A legacy row that already points at this heavy unit stays editable;
        // applyDistributedLicenseToUnit still refuses to write to the unit.
        const legacy = prevRec && prevRec.unitId === unit.id;
        if (isHeavy(unit) && !legacy) {
            showToast(`Unit "${plainText(unit.name)}" is Heavy Equipment — SF/G5 licenses are only for ${UNIT_GROUPS.tractor.label}`, 'warning');
            return;
        }
        data.unitId = unit.id;
        data.unitName = unit.name || '';
        data.sn = unit.sn || '';
        // 2.49.0: a renewal of a licence still running (or on its last day) continues from its
        // expiry. Taken when the record is made (or moved to another unit), never on a plain edit:
        // by then the unit's expiry is this record's own.
        const kindNow = _licenseKindForType(licenseType);
        if (!prevRec || prevRec.unitId !== unit.id || _licenseKindForType(prevRec.licenseType) !== kindNow) {
            data.extendsFrom = '';
            if (kindNow && licenseTypeKey(licenseType) === licenseTypeKey(_LIC_FIELDS[kindNow].premium)) {
                const eff = effectiveLicense(unit, kindNow);
                // eff.end is the old expiry too when the unit already fell back: a renewal
                // done in time but typed in later still continues from it.
                const curEnd = isoUnitDate(eff.end);
                const curStart = isoUnitDate(kindNow === 'gps' ? (unit.gpsLicenseStartDate || unit.licenseStartDate) : unit.displayLicenseStartDate);
                // Dated on (or before) the day the current licence began, this is that licence
                // being written into the ledger, not a renewal of it.
                const sameLicence = !!curStart && data.date <= curStart;
                if ((eff.downgraded || eff.rawType === _LIC_FIELDS[kindNow].premium) && curEnd && data.date
                    && curEnd >= data.date && !sameLicence) data.extendsFrom = curEnd;
            }
        }

        // Warn (but allow) if distributing more than current remaining stock.
        const sum = computeLicenseSummary()[licenseType];
        let sisa = sum ? sum.sisa : 0;
        if (id) { // editing an existing OUT — add its old qty back to available
            const old = globalLicenseStock.find(r => r.id === id);
            // Folded: the stored row may carry a different casing than the
            // canonical type, and missing that would understate the stock the
            // edit frees up and warn about a shortage that isn't real.
            if (old && old.txnType === 'OUT' &&
                licenseTypeKey(old.licenseType) === licenseTypeKey(licenseType)) {
                sisa += (Number(old.qty) || 0);
            }
        }
        if (qty > sisa) {
            if (!confirm(`Not enough "${licenseType}" stock (${sisa} remaining). Save anyway?`)) return;
        }
    }

    let savedRec = null;
    if (id) {
        const idx = globalLicenseStock.findIndex(r => r.id === id);
        if (idx !== -1) {
            globalLicenseStock[idx] = { ...globalLicenseStock[idx], ...data, updatedAt: Date.now() };
            savedRec = globalLicenseStock[idx];
            saveLicenseStockLocal();
            cloudPushLicense(globalLicenseStock[idx]);
            logEvent({
                action: 'update',
                unitId: data.unitId || '',
                unitName: `[License] ${data.licenseType}`,
                field: txnType === 'OUT' ? `Distribution → ${data.unitName}` : 'Stock in',
                after: `${qty} (${data.date})`
            });
            showToast('License transaction updated', 'success');
        }
    } else {
        const newRec = { id: generateLicenseId(), ...data, createdAt: Date.now(), updatedAt: Date.now() };
        globalLicenseStock.push(newRec);
        savedRec = newRec;
        saveLicenseStockLocal();
        cloudPushLicense(newRec);
        logEvent({
            action: 'add',
            unitId: data.unitId || '',
            unitName: `[License] ${data.licenseType}`,
            field: txnType === 'OUT' ? `Distribution → ${data.unitName}` : 'Stock in',
            after: `${qty} (${data.date})`
        });
        showToast(txnType === 'OUT' ? 'License distribution recorded' : 'License stock added', 'success');
    }

    // Connect distribution → the unit's own license (type + dates).
    // Only on create, or when the edit actually changed unit / type / date —
    // fixing a typo in the note must not re-stamp the unit's licence.
    const licenseRelevantChange = !prevRec
        || prevRec.txnType !== txnType
        || (prevRec.unitId || '') !== (data.unitId || '')
        || (prevRec.licenseType || '') !== licenseType
        || (prevRec.date || '') !== (data.date || '');
    if (txnType === 'OUT' && licenseRelevantChange) {
        const kindKey = _licenseKindForType(licenseType);
        const sameTarget = prevDrove && prevUnit.id === data.unitId && prevKind === kindKey;
        // 2.49.0: the stored record itself, so the renewal chain counts it once (with its extendsFrom).
        const applied = applyDistributedLicenseToUnit(savedRec || { txnType, unitId: data.unitId, licenseType, date: data.date },
                                                      { force: sameTarget });
        const kind = kindKey === 'display' ? 'Display' : 'GPS';
        const tgt = kindKey && data.date ? distributionTarget(savedRec || data, kindKey) : null;
        if (applied === 'applied' && tgt && tgt.downgraded) {
            showToast(`${kind} license of unit "${plainText(data.unitName)}": ${plainText(licenseType)} from ${plainText(data.date)} already expired ${plainText(tgt.expiredAt)} — recorded as ${plainText(tgt.type)}`, 'info');
        } else if (applied === 'applied') {
            showToast(`${kind} license of unit "${plainText(data.unitName)}" set to ${plainText(licenseType)} — valid until ${plainText(tgt && tgt.end || '')}`, 'info');
        } else if (applied === 'unchanged') {
            showToast(`${kind} license of unit "${plainText(data.unitName)}" already matches — not changed`, 'info');
        } else if (applied === 'skipped-older') {
            showToast(`${kind} license of unit "${plainText(data.unitName)}" not changed — the unit is already valid for longer`, 'warning');
        } else if (!kindKey) {
            showToast(`"${plainText(licenseType)}" is not a standard unit license — recorded in stock only`, 'warning');
        } else if (!hasAccess('editUnits', 'edit')) {
            showToast(`Distribution recorded, but the ${kind} license of unit "${plainText(data.unitName)}" was not changed — requires edit access on Edit Units`, 'warning');
        } else {
            showToast(`Distribution recorded, but the ${kind} license of unit "${plainText(data.unitName)}" was not changed — check the unit in Check Data`, 'warning');
        }
    }
    // Moved to another unit or licence kind, or turned into stock-in: the old
    // unit still holds what this record gave it.
    if (prevDrove && licenseRelevantChange && !(txnType === 'OUT' && prevUnit.id === data.unitId
            && prevKind === _licenseKindForType(licenseType))) {
        _releaseDistributions([prevDriven]);
    }

    closeLicenseModal();
    populateLicenseTypeList();
    renderLicenseSummary();
    renderLicenseStockTable();
}

function closeLicenseModal() {
    document.getElementById('licenseModal').classList.remove('open');
}

// ---- Delete ----
function deleteLicenseStock(id) {
    if (!requireEdit('licenseStock')) return;
    const rec = globalLicenseStock.find(r => r.id === id);
    if (!rec) return;
    if (!confirm(`Delete license transaction "${rec.licenseType}" (${rec.date})?`)) return;

    const driven = _drivenBy(rec);
    globalLicenseStock = globalLicenseStock.filter(r => r.id !== id);
    saveLicenseStockLocal();
    cloudDeleteLicense(id);
    logEvent({
        action: 'delete',
        unitId: rec.unitId || '',
        unitName: `[License] ${rec.licenseType}`,
        before: rec.txnType === 'OUT' ? `Distribution → ${rec.unitName}` : 'Stock in'
    });
    showToast('License transaction deleted', 'success');
    _releaseDistributions([driven]);
    renderLicenseSummary();
    renderLicenseStockTable();
}

function deleteSelectedLicenseStock() {
    if (!requireEdit('licenseStock')) return;
    const count = selectedLicenseIds.size;
    if (count === 0) return;
    if (!confirm(`Delete ${count} selected license transaction(s)?`)) return;

    const idSet = new Set(selectedLicenseIds);
    const removed = globalLicenseStock.filter(r => idSet.has(r.id));
    const driven = removed.map(_drivenBy);
    globalLicenseStock = globalLicenseStock.filter(r => !idSet.has(r.id));
    saveLicenseStockLocal();
    removed.forEach(rec => cloudDeleteLicense(rec.id));
    removed.forEach(rec => logEvent({
        action: 'delete',
        unitId: rec.unitId || '',
        unitName: `[License] ${rec.licenseType}`,
        before: rec.txnType === 'OUT' ? `Distribution → ${rec.unitName}` : 'Stock in'
    }));
    showToast(`${count} license transaction(s) deleted`, 'success');
    _releaseDistributions(driven);
    renderLicenseSummary();
    renderLicenseStockTable();
}

// ---- Export report (Excel .xlsx) ----
async function exportLicenseStockCSV() {
    if (!canCsv('export')) return;
    const rows = getFilteredLicenseStock();
    if (rows.length === 0) { showToast('No license data to export', 'warning'); return; }
    const headers = ['No', 'Date', 'Transaction', 'License Type', 'Quantity', 'Unit', 'Serial Number', 'Notes'];
    const dataRows = rows.map((r, i) => {
        const lu = r.txnType === 'OUT' ? liveUnitFor(r) : null;
        return [
            i + 1, r.date || '', r.txnType === 'OUT' ? 'Distribution' : 'In',
            r.licenseType || '', Number(r.qty) || 0,
            r.txnType === 'OUT' ? (lu ? (lu.name || '') : (r.unitName || '')) : '',
            r.txnType === 'OUT' ? (lu ? (lu.sn || '') : (r.sn || '')) : '',
            r.note || ''
        ];
    });
    const filtered = filtersActive(['licenseSearch', 'licenseTxnFilter', 'licenseTypeFilter']);
    if (!await exportXlsx(otFileName('Licenses-Stock', { filtered }), headers, dataRows, 'License Stock', { area: 'Licenses - Stock', filtered })) return;
    showToast(`Exported ${rows.length} license transaction(s) to Excel`, 'success');
}

// ---- Import (CSV, append-only ledger) ----
function parseLicenseTxnType(s) {
    const v = (s || '').toString().trim().toLowerCase();
    if (['out', 'distribusi', 'keluar', 'distribution'].includes(v)) return 'OUT';
    return 'IN'; // masuk / in / empty default
}

function downloadLicenseTemplate() {
    if (!canCsv('export')) return;
    const headers = ['Date', 'Transaction', 'License Type', 'Quantity', 'Unit', 'Serial Number', 'Notes'];
    const sample = [
        ['2026-04-06', 'In', 'SF-RTK', 50, '', '', 'PO.GPA.2026.04.01343'],
        ['2026-05-11', 'Distribution', 'G5 Advance', 1, 'GGCH001G', '', 'Installed on unit']
    ];
    return exportXlsx('OT_Template_Licenses-Stock-Import.xlsx', headers, sample, 'License Stock', { area: 'Licenses - Stock (import template)', rows: 0 });
}

// A ledger date from a CSV, as YYYY-MM-DD. ISO passes through; D/M/YYYY
// (also with '-' or '.') is read DAY-first — how this team, and Excel in an
// Indonesian locale, writes dates. new Date('01/10/2025') would read it as
// January 10. Anything else is kept as typed, and the Status Unit column
// flags it "Tanggal tidak valid" instead of guessing.
function csvLicenseDate(raw) {
    const s = String(raw == null ? '' : raw).trim();
    if (!s) return '';
    if (isoDistributionDate(s)) return s;
    const m = /^(\d{1,2})[\/.\-](\d{1,2})[\/.\-](\d{4})$/.exec(s);
    if (m) {
        const iso = `${m[3]}-${m[2].padStart(2, '0')}-${m[1].padStart(2, '0')}`;
        if (isoDistributionDate(iso)) return iso;
    }
    return s;
}

// What makes two ledger rows the same transaction: day, direction, licence
// type, quantity, the unit (by serial number, else name) and the note.
function licenseTxnKey(r) {
    const who = String((r && (r.sn || r.unitName)) || '').trim().toLowerCase();
    return [r && r.date, r && r.txnType, licenseTypeKey(r && r.licenseType), Number(r && r.qty) || 0, who,
            String((r && r.note) || '').trim().toLowerCase()].join('|');
}

function handleLicenseCSVImport(file) {
    if (!canCsv('full')) return;
    if (!requireEdit('licenseStock')) return;
    showLoading(true);
    parseTableFile(file, {
        header: true,
        skipEmptyLines: true,
        complete: result => {
            const today = toISODate();
            const added = [];
            let rejected = 0;
            let heavyRejected = 0;
            let duplicates = 0;
            const importSync = { applied: 0, newer: 0, noAccess: 0 };
            // Re-importing the exported file (or importing it again because the
            // first try seemed to hang on a weak signal) doubled every IN and
            // OUT, and the Purchase Plan then subtracted the doubled stock and
            // told the team to buy too few. A row identical to one already in
            // the ledger is left out — counted, not just matched: two genuine
            // identical deliveries on one day are two rows, and re-importing
            // that file skips both, while importing it the first time adds both.
            const inLedger = new Map();
            globalLicenseStock.forEach(r => { const k = licenseTxnKey(r); inLedger.set(k, (inLedger.get(k) || 0) + 1); });

            result.data.forEach(row => {
                // Same spelling rule as the Distribusi form: 'sf-rtk' is SF-RTK.
                const licenseType = canonicalLicenseType((getValAny(row, ['Jenis Lisensi', 'License', 'License Type']) || '').toString());
                if (!licenseType) { rejected++; return; }

                const txnType = parseLicenseTxnType(getValAny(row, ['Jenis', 'Type', 'Transaksi', 'Transaction']));
                const qty = Math.max(1, parseInt(getValAny(row, ['Jumlah', 'Qty', 'Quantity']), 10) || 1);
                const date = csvLicenseDate(getValAny(row, ['Tanggal', 'Date'])) || today;
                const note = (getValAny(row, ['Catatan', 'Note', 'Notes', 'Remarks']) || '').toString().trim();

                const rec = {
                    id: generateLicenseId(),
                    date, txnType, licenseType, qty,
                    unitId: '', unitName: '', sn: '',
                    note,
                    createdAt: Date.now(), updatedAt: Date.now()
                };

                if (txnType === 'OUT') {
                    const snCsv = (getValAny(row, ['Serial Number', 'SN']) || '').toString().trim();
                    const nameCsv = (getValAny(row, ['Unit', 'Nickname']) || '').toString().trim();
                    // Matched against the agricultural units; a row whose SN or
                    // name belongs to a heavy unit is rejected outright rather
                    // than stored unlinked — an unlinked row still carries the
                    // SN, and liveUnitFor would resolve it back to that unit.
                    const bySn = u => (u.sn || '').toLowerCase() === snCsv.toLowerCase();
                    const byName = u => (u.name || '').toLowerCase() === nameCsv.toLowerCase();
                    let unit = null;
                    if (snCsv) {
                        unit = globalData.find(u => !isHeavy(u) && bySn(u));
                        if (!unit && globalData.some(u => isHeavy(u) && bySn(u))) { heavyRejected++; return; }
                    }
                    if (!unit && nameCsv) {
                        unit = globalData.find(u => !isHeavy(u) && byName(u));
                        if (!unit && globalData.some(u => isHeavy(u) && byName(u))) { heavyRejected++; return; }
                    }
                    if (unit) {
                        rec.unitId = unit.id; rec.unitName = unit.name || ''; rec.sn = unit.sn || '';
                    } else {
                        rec.unitName = nameCsv; rec.sn = snCsv;
                    }
                }
                const key = licenseTxnKey(rec);
                if (inLedger.get(key) > 0) { inLedger.set(key, inLedger.get(key) - 1); duplicates++; return; }
                added.push(rec);
            });

            if (added.length > 0) {
                globalLicenseStock.push(...added);
                saveLicenseStockLocal();
                // The unit licences this import writes, as they were before.
                // Filled in below; a refused batch puts them back too, or the
                // units would keep licences whose distributions never landed.
                const unitUndo = new Map();   // unitId -> { field: oldValue }
                if (!suppressCloudWrites && window.cloud?.isReady) {
                    // Same rollback as the implements import above: a refused
                    // batch must not keep rendering as if it had landed.
                    const addedIds = new Set(added.map(o => o.id));
                    window.cloud.saveLicenses(added).catch(err => {
                        globalLicenseStock = globalLicenseStock.filter(o => !addedIds.has(o.id));
                        saveLicenseStockLocal();
                        unitUndo.forEach((fields, unitId) => updateUnit(unitId, fields));
                        if (unitUndo.size) { renderEditTable(); updateDashboard(filteredData = applyFilterLogic()); }
                        renderLicenseSummary();
                        renderLicenseStockTable();
                        cloudWriteFailed(err, {
                            what: `import ${added.length} license transaction(s)`,
                            label: '[License] Import CSV',
                            resync: resyncLicenses
                        });
                    });
                }
                logEvent({ action: 'add', unitName: '[License] Import CSV', after: `${added.length} transaction(s)` });
                // Imported distributions go straight to their units, like the
                // Distribusi form — but only where an imported row is now the
                // LATEST for that unit licence and nothing newer is on the
                // unit. Rows that were already out of sync before the import
                // are left for the Sync preview: nobody has looked at them.
                const addedIds = new Set(added.map(o => o.id));
                const importRows = licenseSyncPlan().rows.filter(r => addedIds.has(r.rec.id));
                const todo = importRows.filter(r => r.status === 'update');
                importSync.newer = importRows.filter(r => r.status === 'newer').length;
                if (todo.length && hasAccess('editUnits', 'edit')) {
                    todo.forEach(r => {
                        const u = globalData.find(x => x.id === r.unit.id);
                        if (!u) return;
                        const prev = unitUndo.get(u.id) || {};
                        Object.keys(r.fields).forEach(f => { if (!(f in prev)) prev[f] = u[f] != null ? u[f] : ''; });
                        unitUndo.set(u.id, prev);
                    });
                    importSync.applied = _applyLicenseSync(todo.map(r => r.key));
                } else if (todo.length) {
                    importSync.noAccess = todo.length;
                }
                populateLicenseTypeList();
                renderLicenseSummary();
                renderLicenseStockTable();
            }

            showLoading(false);
            const msg = `License import: ${added.length} added` + (rejected ? `, ${rejected} skipped (empty license type)` : '')
                + (duplicates ? `, ${duplicates} skipped (already in the ledger)` : '')
                + (heavyRejected ? `, ${heavyRejected} skipped (Heavy Equipment unit — SF/G5 licenses are only for ${UNIT_GROUPS.tractor.shortLabel})` : '')
                + (importSync.applied ? ` · licenses of ${importSync.applied} unit(s) updated too` : '')
                + (importSync.newer ? ` · ${importSync.newer} unit(s) not changed (valid for longer)` : '')
                + (importSync.noAccess ? ` · ${importSync.noAccess} unit license(s) not applied yet (Unit edit access required)` : '');
            showToast(msg, added.length ? 'success' : 'warning');
        },
        error: err => {
            showToast('Failed to read CSV: ' + err.message, 'error');
            showLoading(false);
        }
    });
}

// ---- Cloud ----
function cloudPushLicense(rec) {
    if (suppressCloudWrites || !window.cloud?.isReady || !rec) return;
    window.cloud.saveLicense(rec).catch(err => cloudWriteFailed(err, {
        what: 'license stock',
        label: `[License] ${rec.licenseType || '-'}`,
        unitId: rec.unitId || '',
        resync: resyncLicenses
    }));
}

function cloudDeleteLicense(id) {
    if (suppressCloudWrites || !window.cloud?.isReady || !id) return;
    window.cloud.deleteLicense(id).catch(err => cloudWriteFailed(err, {
        what: 'delete license stock',
        label: '[License] -',
        resync: resyncLicenses
    }));
}

function applyCloudLicenseSnapshot(items, meta) {
    _markLoaded('licenseStock');
    clearRulesBanner('licenseStock');
    console.log(`[cloud] license snapshot received — ${items.length} docs`);

    if (_firstLicenseSnapshot && items.length === 0 && globalLicenseStock.length > 0) {
        // An empty copy on this device says nothing about the cloud: wait for the server.
        if (meta && meta.fromCache) return;
        console.warn(`[cloud] first license snapshot is empty but local has ${globalLicenseStock.length} — keeping local, re-uploading`);
        _firstLicenseSnapshot = false;
        window.cloud.saveLicenses(globalLicenseStock).catch(err => {
            console.error('[cloud] re-upload licenses after empty snapshot failed:', err);
        });
        return;
    }
    _firstLicenseSnapshot = false;

    suppressCloudWrites = true;
    try {
        globalLicenseStock = items;
        try { localStorage.setItem(LICENSE_STORAGE_KEY, JSON.stringify(items)); } catch (e) {}
        if (currentView === 'licenseStock') {
            populateLicenseTypeList();
            renderLicenseSummary();
            renderLicenseStockTable();
        } else {
            updateLicenseCount();
            if (currentView === 'dashboard' && globalData.length) renderStockAlerts();
        }
    } finally {
        suppressCloudWrites = false;
    }
    scheduleDecisionRefresh();
}

// Firestore rules banner for the licenseStock collection (mirrors damage/history).
// One shape for every "the server refused" banner, replacing five that were
// each wrong in the same three ways.
//
// They printed a rules block keyed on `role in ['owner','team']` and told the
// reader to paste it. That is the model from before per-area access existed,
// so following the instruction would have cut off every staff/pbt/khl account
// holding an area grant — destructive advice, shown most often to the people
// most likely to act on it.
//
// They also fired from READ failures, but every one of these collections is
// `allow read: if isActive()`, so a read refusal means the account is not
// active — not that rules are missing. An ordinary member whose account was
// just disabled was being told to open the Firebase Console.
//
// And they never cleared, so the warning outlived the problem.
function renderRulesBanner(host, key, label, collections, opts) {
    if (!host || host.querySelector('.category-rules-banner')) return;
    const banner = document.createElement('div');
    banner.className = 'category-rules-banner';
    banner.dataset.rulesFor = key;
    const cols = collections.map(c => `<code>${escapeHtml(c)}</code>`).join(', ');
    banner.innerHTML = (isOwner && isOwner())
        ? `<strong><i class="fas fa-triangle-exclamation"></i> Firestore rules are blocking ${escapeHtml(label)}.</strong>
           <p>Your project's rules do not allow access to the ${cols} collection yet. Re-publish the
           <code>firestore.rules</code> file from this repo in
           <em>Firebase Console → Firestore → Rules</em>, then reload the page.</p>`
        : `<strong><i class="fas fa-triangle-exclamation"></i> Cannot open ${escapeHtml(label)}.</strong>
           <p>This usually means your account has not been activated yet, or has not been given access to
           this section. Ask the owner to check, then reload the page.</p>`;
    if (opts && opts.prepend) host.insertBefore(banner, host.firstChild);
    else host.appendChild(banner);
}

// Called from the snapshot handlers: once data flows again the warning is
// stale, and a banner that outlives its cause teaches people to ignore banners.
function clearRulesBanner(key) {
    document.querySelectorAll(`.category-rules-banner[data-rules-for="${key}"]`)
        .forEach(b => b.remove());
}

function showLicenseRulesBanner() {
    renderRulesBanner(document.querySelector('#viewLicenseStock .license-rules-slot'),
        'licenseStock', 'license stock', ['licenseStock']);
}

__otPartLoaded('license-stock');
