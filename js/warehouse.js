// @part warehouse — Warehouse: serial-tracked devices + quantity-counted stock
// ============================================================
// WAREHOUSE — serial-tracked devices + quantity-counted stock
// ------------------------------------------------------------
// Two shapes, because the fleet needs both. A GPS receiver is worth
// following one by one: which serial number, and where it is right now.
// A box of filters is not — only how many are left matters.
//
// Both collections are cloud-only, like the team ones, and both sit behind
// the single 'warehouse' access area.
// ============================================================

const DEVICE_STATUSES = [
    { key: 'warehouse', label: 'In Warehouse', tone: 'info' },
    { key: 'installed', label: 'Installed',  tone: 'success' },
    // Handed over to a division (the recipient), not installed on a unit.
    { key: 'allocated', label: 'Allocated',  tone: 'info' },
    { key: 'damaged',   label: 'Damaged',    tone: 'danger' },
    { key: 'repair',    label: 'In Repair',  tone: 'warning' },
    { key: 'retired',   label: 'Retired',    tone: 'muted' }
];
const DEVICE_STATUS_LABEL = DEVICE_STATUSES.reduce((m, s) => { m[s.key] = s.label; return m; }, {});
const DEFAULT_DEVICE_TYPES = ['GPS / StarFire', 'Display', 'Steering Sensor', 'JDLink', 'Weather Station'];
const STOCK_LOW_THRESHOLD = 5;   // "sisa" at or below this is flagged

let warehouseTab = 'devices';    // 'devices' | 'stock' | 'vehicles'

function generateDeviceId() {
    return 'dev_' + Date.now() + '_' + Math.random().toString(36).substr(2, 5);
}
function generateStockId() {
    return 'stk_' + Date.now() + '_' + Math.random().toString(36).substr(2, 5);
}

// ---- Suggestion lists, gathered from what is already in use ----
function _mergeSuggestions(defaults, values) {
    const seen = new Map();
    (defaults || []).forEach(v => seen.set(v.toLowerCase(), v));
    (values || []).forEach(raw => {
        const v = (raw || '').trim();
        if (v && !seen.has(v.toLowerCase())) seen.set(v.toLowerCase(), v);
    });
    return [...seen.values()].sort((a, b) => a.localeCompare(b));
}
function allDeviceTypes() {
    if (masterListActive('deviceType')) return _mergeSuggestions(masterLists.deviceType, warehouseDevices.map(d => d.type));
    // Camera AI, Telematic Box and the rest are devices too, but only worth
    // suggesting once heavy equipment exists.
    const defaults = hasHeavyUnits()
        ? DEFAULT_DEVICE_TYPES.concat(UNIT_GROUPS.heavy.components.map(c => c.label))
        : DEFAULT_DEVICE_TYPES;
    return _mergeSuggestions(defaults, warehouseDevices.map(d => d.type));
}
function allWarehouseLocations() {
    return _mergeSuggestions([], [
        ...warehouseDevices.map(d => d.location),
        ...stockLedger.map(r => r.location)
    ]);
}
function allStockItemNames() {
    return _mergeSuggestions([], stockLedger.map(r => r.itemName));
}

// ---- Cloud snapshots ----
function applyCloudDevicesSnapshot(list) {
    clearWarehouseRefused('reading devices');
    _markLoaded('devices');
    warehouseDevices = (list || []).slice().sort((a, b) =>
        (a.type || '').localeCompare(b.type || '') || (a.sn || '').localeCompare(b.sn || ''));
    if (currentView === 'warehouse') { populateWarehouseFilters(); renderWarehouseView(); }
    scheduleDecisionRefresh();
}

function applyCloudStockSnapshot(list) {
    clearWarehouseRefused('reading stockItems');
    _markLoaded('stockItems');
    stockLedger = (list || []).slice().sort((a, b) =>
        String(b.date || '').localeCompare(String(a.date || '')) ||
        ((b.createdAt || 0) - (a.createdAt || 0)));
    if (currentView === 'warehouse') { populateWarehouseFilters(); renderWarehouseView(); }
    scheduleDecisionRefresh();
}

// 2.33.1: says WHAT was refused (it used to blame the devices and stockItems
// rules for any refusal in the area — a fuel photo, a vehicle), and goes away
// when the same read later succeeds.
const _whRefused = new Set();
function showWarehouseRulesBanner(what) {
    _whRefused.add(what || 'a Warehouse read or write');
    console.warn('[warehouse] refused by Firestore rules:', what);
    // Into the Error log too, so the owner can see who was refused and when.
    reportClientError('rules', `Warehouse: Firestore refused ${what || 'a read or write'} (permission-denied)`, '', 'warehouse');
    _renderWarehouseRefused();
}
function _renderWarehouseRefused() {
    const slot = document.querySelector('.warehouse-rules-slot');
    if (!slot) return;
    let banner = slot.querySelector('.category-rules-banner');
    if (!_whRefused.size) { if (banner) banner.remove(); return; }
    if (!banner) { banner = document.createElement('div'); banner.className = 'category-rules-banner'; slot.appendChild(banner); }
    const list = [..._whRefused];
    banner.innerHTML = `
        <strong><i class="fas fa-triangle-exclamation"></i> Firestore refused: ${escapeHtml(list.join(' · '))}.</strong>
        <p>${list.some(x => x.startsWith('reading '))
            ? 'The published Firestore rules do not let this account read that data. Check the account is <em>active</em>, then republish <code>firestore.rules</code> from this repo in <em>Firebase Console → Firestore → Rules</em> and reload.'
            : 'This account may not change that (it needs <em>Warehouse: edit</em>), or the published rules are older than this app — republish <code>firestore.rules</code> in <em>Firebase Console → Firestore → Rules</em>.'}</p>`;
}
function clearWarehouseRefused(what) { if (_whRefused.delete(what)) _renderWarehouseRefused(); }

// ---- View shell ----
// 2.12.3: one line under the tabs saying what belongs where.
const WH_TAB_HINT = {
    devices: 'Tracked one by one by serial number — where each device is, which unit it sits on and who holds it.',
    stock: 'Counted by quantity — consumables and spare parts without a serial number (filters, hoses, cable ties). Record what comes in and goes out; the balance is worked out for you.',
    vehicles: 'Operational vehicles and their fuel log.'
};
function manageDeviceCategories() {
    if (!canEditMasterList('deviceType')) { showToast('You do not have edit access to the Warehouse', 'warning'); return; }
    if (document.getElementById('deviceModal')?.classList.contains('open')) closeDeviceModal();
    openMasterLists('deviceType');
}
function switchWarehouseTab(tab) {
    warehouseTab = ['stock', 'vehicles'].includes(tab) ? tab : 'devices';
    renderWarehouseView();
}

function renderWarehouseView() {
    document.querySelectorAll('.wh-tab').forEach(btn => {
        // Never trust another page to have left these visible.
        btn.style.display = '';
        const on = btn.dataset.tab === warehouseTab;
        btn.classList.toggle('active', on);
        btn.setAttribute('aria-selected', on ? 'true' : 'false');
    });
    const devPanel = document.getElementById('whDevicePanel');
    const stkPanel = document.getElementById('whStockPanel');
    const vehPanel = document.getElementById('whVehiclePanel');
    if (devPanel) devPanel.style.display = (warehouseTab === 'devices') ? '' : 'none';
    if (stkPanel) stkPanel.style.display = (warehouseTab === 'stock') ? '' : 'none';
    if (vehPanel) vehPanel.style.display = (warehouseTab === 'vehicles') ? '' : 'none';
    const hint = document.getElementById('whTabHint');
    if (hint) hint.textContent = WH_TAB_HINT[warehouseTab] || '';
    // The page head carries the open tab's actions only.
    document.querySelectorAll('#viewWarehouse .wh-actions').forEach(g => {
        g.style.display = g.dataset.whFor === warehouseTab ? '' : 'none';
    });

    if (warehouseTab === 'devices') renderDeviceTable();
    else if (warehouseTab === 'vehicles') renderVehicleView();
    else renderStockView();
}

// 2.12.4: Brand filter. Lists only the brands of the chosen category, each
// with its device count; spellings that differ only in capitals or spaces
// count as one. A brand the new category does not have falls back to "All".
const DEV_NO_BRAND = '__none__';
function _devBrandKey(v) { return String(v || '').trim().replace(/\s+/g, ' ').toLowerCase(); }
function deviceBrandCounts(category) {
    const m = new Map();
    warehouseDevices.forEach(d => {
        if (category && d.type !== category) return;
        const raw = String(d.brand || '').trim().replace(/\s+/g, ' ');
        const key = raw ? raw.toLowerCase() : DEV_NO_BRAND;
        const cur = m.get(key) || { key, label: raw || 'No brand set', n: 0, spell: new Map() };
        cur.n++;
        if (raw) cur.spell.set(raw, (cur.spell.get(raw) || 0) + 1);
        m.set(key, cur);
    });
    return [...m.values()].map(b => {
        if (b.spell.size) b.label = [...b.spell.entries()].sort((x, y) => y[1] - x[1] || x[0].localeCompare(y[0]))[0][0];
        return b;
    }).sort((a, b) => (a.key === DEV_NO_BRAND) - (b.key === DEV_NO_BRAND) || a.label.localeCompare(b.label));
}
function fillDeviceBrandFilter() {
    const sel = document.getElementById('devBrandFilter');
    if (!sel) return;
    const keep = sel.value;
    const list = deviceBrandCounts(document.getElementById('devTypeFilter')?.value || '');
    sel.innerHTML = '<option value="">All brands</option>' +
        list.map(b => `<option value="${escapeHtml(b.key)}">${escapeHtml(b.label)} (${b.n})</option>`).join('');
    sel.value = keep && list.some(b => b.key === keep) ? keep : '';
}
function onDeviceCategoryFilter() {
    fillDeviceBrandFilter();
    renderDeviceTable();
}
function populateWarehouseFilters() {
    const fill = (id, values, allLabel) => {
        const sel = document.getElementById(id);
        if (!sel) return;
        const keep = sel.value;
        sel.innerHTML = `<option value="">${escapeHtml(allLabel)}</option>` +
            values.map(v => `<option value="${escapeHtml(v)}">${escapeHtml(v)}</option>`).join('');
        if (keep && sel.querySelector(`option[value="${CSS.escape(keep)}"]`)) sel.value = keep;
    };
    fill('devTypeFilter', allDeviceTypes(), 'All categories');
    fillDeviceBrandFilter();
    fill('devLocationFilter', allWarehouseLocations(), 'All locations');
    fill('stkLocationFilter', allWarehouseLocations(), 'All locations');
    fill('stkItemFilter', allStockItemNames(), 'All items');

    const dl = (id, values) => {
        const el = document.getElementById(id);
        if (el) el.innerHTML = values.map(v => `<option value="${escapeHtml(v)}"></option>`).join('');
    };
    dl('deviceTypeList', masterListActive('deviceType') ? masterLists.deviceType.slice() : allDeviceTypes());
    dl('warehouseLocationList', allWarehouseLocations());
    dl('devDivisionList', [...new Set(warehouseDevices.map(d => (d.division || '').trim()).filter(Boolean))].sort((a, b) => a.localeCompare(b)));
    const past = f => [...new Set(warehouseDevices.flatMap(d => [d[f]].concat((d.allocationHistory || []).map(h => h[f])))
        .map(v => (v || '').trim()).filter(Boolean))].sort((a, b) => a.localeCompare(b));
    dl('devRecipientList', past('recipientName'));
    dl('devRecipientTitleList', past('recipientTitle'));
    dl('stockItemList', allStockItemNames());

    const unitOpts = [...globalData]
        .sort((a, b) => (a.name || '').localeCompare(b.name || ''))
        .map(u => `<option value="${escapeHtml(damageUnitLabel(u))}"></option>`).join('');
    dl('devUnitList', []);
    const du = document.getElementById('devUnitList');
    if (du) du.innerHTML = unitOpts;
    const su = document.getElementById('stkUnitList');
    if (su) su.innerHTML = unitOpts;
}

__otPartLoaded('warehouse');
