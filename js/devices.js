// @part devices — Devices (serial-tracked)
// ============================================================
// DEVICES (serial-tracked)
// ============================================================

// Where a device physically is, in one readable phrase.
function deviceWhere(d) {
    if (!d) return '—';
    if (d.status === 'installed') {
        if (d.unitId) {
            const live = globalData.find(u => u.id === d.unitId);
            return live ? (live.name || d.unitName || '—') : (d.unitName || '—');
        }
        return d.siteName || 'Installed (location not set)';
    }
    if (d.status === 'allocated') {
        if (!d.division) return 'Allocated (division not set)';
        const who = [d.recipientName, d.recipientTitle].filter(Boolean).join(', ');
        return `Division: ${d.division}${who ? ` (${who})` : ''}${d.allocatedAt ? ` since ${d.allocatedAt}` : ''}`;
    }
    return d.location || '—';
}

// X/Y are free text so UTM easting/northing works as well as decimal
// degrees. Only when both look like real lat/long is a map link offered —
// UTM values fall outside these ranges, so they never produce a wrong pin.
function deviceMapLink(d) {
    const x = parseFloat(d && d.posX), y = parseFloat(d && d.posY);
    if (!isFinite(x) || !isFinite(y)) return '';
    if (Math.abs(y) > 90 || Math.abs(x) > 180) return '';
    if (x === 0 && y === 0) return '';
    return `https://www.google.com/maps?q=${y},${x}`;
}

function getFilteredDevices() {
    const status = document.getElementById('devStatusFilter')?.value || '';
    const type = document.getElementById('devTypeFilter')?.value || '';
    const loc = document.getElementById('devLocationFilter')?.value || '';
    const brand = document.getElementById('devBrandFilter')?.value || '';
    const q = (document.getElementById('devSearch')?.value || '').toLowerCase().trim();
    return warehouseDevices.filter(d => {
        if (status && d.status !== status) return false;
        if (type && d.type !== type) return false;
        if (brand && (_devBrandKey(d.brand) || DEV_NO_BRAND) !== brand) return false;
        if (loc && (d.location || '') !== loc) return false;
        if (q) {
            const hay = [d.sn, d.type, d.brand, d.model, d.location, d.siteName,
                         deviceWhere(d), d.note, d.batterySn, d.recipientName, d.recipientTitle].join(' ').toLowerCase();
            if (!hay.includes(q)) return false;
        }
        return true;
    });
}

// ---- Device list (design F) ----
// A small picture per kind of device, so a long list reads at a glance. The
// type is free text: match on words, fall back to a chip.
const _WH_SVG = (paths) => `<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${paths}</svg>`;
const DEVICE_ICONS = [
    { re: /gps|starfire|receiver|rtk/i, tone: 'info', svg: '<circle cx="12" cy="12" r="7"></circle><circle cx="12" cy="12" r="2.5"></circle><path d="M12 2v3"></path><path d="M12 19v3"></path><path d="M2 12h3"></path><path d="M19 12h3"></path>' },
    { re: /display|monitor|screen|tablet/i, tone: 'warn', svg: '<rect x="3" y="4" width="18" height="12" rx="2"></rect><path d="M8 20h8"></path><path d="M12 16v4"></path>' },
    { re: /jdlink|telematic|modem|modul/i, tone: 'teal', svg: '<rect x="3" y="12" width="18" height="8" rx="2"></rect><path d="M7 16h.01"></path><path d="M11 16h.01"></path><path d="M17 12V6.5"></path><circle cx="17" cy="4.5" r="1.5"></circle>' },
    { re: /camera/i, tone: 'violet', svg: '<path d="M3 7V5a2 2 0 0 1 2-2h2"></path><path d="M17 3h2a2 2 0 0 1 2 2v2"></path><path d="M21 17v2a2 2 0 0 1-2 2h-2"></path><path d="M7 21H5a2 2 0 0 1-2-2v-2"></path><path d="M6.5 12s2-4 5.5-4 5.5 4 5.5 4-2 4-5.5 4-5.5-4-5.5-4z"></path><circle cx="12" cy="12" r="1.5"></circle>' },
    { re: /weather|station|rain|sensor cuaca/i, tone: 'info', svg: '<path d="M12 2v2"></path><path d="m4.93 4.93 1.41 1.41"></path><path d="M20 12h2"></path><path d="m19.07 4.93-1.41 1.41"></path><path d="M15.95 12.65a4 4 0 0 0-5.93-4.13"></path><path d="M13 22H7a5 5 0 1 1 4.9-6H13a3 3 0 0 1 0 6Z"></path>' },
    { re: /steer/i, tone: 'neutral', svg: '<circle cx="12" cy="12" r="9"></circle><circle cx="12" cy="12" r="2"></circle><path d="M12 14v7"></path><path d="M10 12H3.2"></path><path d="M14 12h6.8"></path>' }
];
const DEVICE_ICON_DEFAULT = { tone: 'neutral', svg: '<rect x="5" y="5" width="14" height="14" rx="2"></rect><rect x="9" y="9" width="6" height="6"></rect><path d="M9 2v3"></path><path d="M15 2v3"></path><path d="M9 19v3"></path><path d="M15 19v3"></path><path d="M2 9h3"></path><path d="M2 15h3"></path><path d="M19 9h3"></path><path d="M19 15h3"></path>' };
function deviceIcon(type) {
    const hit = DEVICE_ICONS.find(x => x.re.test(type || '')) || DEVICE_ICON_DEFAULT;
    return `<span class="wh-devicon wh-devicon--${hit.tone}" aria-hidden="true">${_WH_SVG(hit.svg)}</span>`;
}

// "Where" cell: the place in words, a unit as a link to its profile, and the
// coordinates (with a map link when they read as lat/long) on a second line.
function deviceWhereCell(d) {
    const dash = '<span class="adm-muted">—</span>';
    let main;
    if (d.status === 'installed' && d.unitId) {
        const live = globalData.find(u => u.id === d.unitId);
        main = live
            ? `<button type="button" class="adm-link" onclick="showUnitProfile(${jsArg(live.id)})">${escapeHtml(live.name || d.unitName || '—')}</button>`
            : escapeHtml(d.unitName || '—');
    } else if (d.status === 'allocated') {
        main = d.division ? `Division · ${escapeHtml(d.division)}` : '<span class="adm-muted">Division not set</span>';
        const who = [d.recipientName, d.recipientTitle].filter(Boolean).join(' · ');
        const since = d.allocatedAt ? `since ${fpShortDate(d.allocatedAt)}` : '';
        const sub = [who, since].filter(Boolean).map(escapeHtml).join(' · ');
        if (sub) main = `<span class="adm-stack">${main}<span class="adm-sub">${sub}</span></span>`;
    } else if (d.status === 'installed') {
        main = d.siteName ? escapeHtml(d.siteName) : '<span class="adm-muted">Installed (location not set)</span>';
    } else {
        main = d.location ? escapeHtml(d.location) : dash;
    }
    // Back from an allocation: say when and from whom.
    const last = d.status !== 'allocated' && Array.isArray(d.allocationHistory) ? d.allocationHistory[d.allocationHistory.length - 1] : null;
    if (last && last.returnedAt) {
        const from = [last.division, last.recipientName].filter(Boolean).join(' · ');
        main = `<span class="adm-stack">${main}<span class="adm-sub">Returned ${escapeHtml(fpShortDate(last.returnedAt))}${from ? ' from ' + escapeHtml(from) : ''}</span></span>`;
    }
    if (!(d.posX || d.posY)) return main;
    const map = deviceMapLink(d);
    return `<span class="adm-stack">${main}<span class="adm-sub">${escapeHtml(d.posX || '—')}, ${escapeHtml(d.posY || '—')}${
        map ? ` · <a href="${map}" target="_blank" rel="noopener">Map<span class="adm-sr"> (opens in a new tab)</span></a>` : ''}</span></span>`;
}

// "In Warehouse" -> "In warehouse": design F labels in sentence case.
function sentenceCase(t) { t = String(t || ''); return t.charAt(0) + t.slice(1).toLowerCase(); }

// The status tiles double as the status filter: one press shows only that
// status, a second press (or Reset) shows everything again.
function toggleDeviceStatusFilter(key) {
    const el = document.getElementById('devStatusFilter');
    if (!el) return;
    el.value = el.value === key ? '' : key;
    renderDeviceTable();
}

function renderDeviceTable() {
    const rows = getFilteredDevices();
    const tbody = document.getElementById('deviceBody');
    if (!tbody) return;

    // KPI strip counts the whole warehouse, not the filtered slice — it is a
    // standing summary, not a reflection of the filters.
    const setText = (id, v) => { const el = document.getElementById(id); if (el) el.textContent = v; };
    DEVICE_STATUSES.forEach(s => {
        setText('devKpi_' + s.key, warehouseDevices.filter(d => d.status === s.key).length);
    });
    const statusOn = document.getElementById('devStatusFilter')?.value || '';
    document.querySelectorAll('#whDevicePanel .wh-tile[data-status]').forEach(tile => {
        tile.setAttribute('aria-pressed', tile.dataset.status === statusOn ? 'true' : 'false');
    });
    setText('deviceCount', `${rows.length} device${rows.length === 1 ? '' : 's'}`);

    const canEdit = hasAccess('warehouse', 'edit');
    const hasFilter = statusOn ||
                      (document.getElementById('devTypeFilter')?.value || '') ||
                      (document.getElementById('devBrandFilter')?.value || '') ||
                      (document.getElementById('devLocationFilter')?.value || '') ||
                      (document.getElementById('devSearch')?.value || '');

    if (rows.length === 0) {
        tbody.innerHTML = `<tr><td colspan="6" class="adm-empty">${
            hasFilter ? 'No devices match the filter'
                      : `No devices yet.${canEdit ? ' Use <strong>Add device</strong> to get started.' : ''}`
        }</td></tr>`;
        return;
    }

    const dash = '<span class="adm-muted">—</span>';
    tbody.innerHTML = rows.map(d => {
        const st = DEVICE_STATUSES.find(s => s.key === d.status) || DEVICE_STATUSES[0];
        const model = [d.brand, d.model].filter(Boolean).join(' · ');
        return `
        <tr>
            <td data-label="Device" class="wh-devcell"><span class="wh-dev">${deviceIcon(d.type)}<span class="adm-stack"><button type="button" class="adm-link wh-devname" title="View device profile" onclick="showDeviceProfile(${jsArg(d.id)})">${escapeHtml(d.type || 'Device')}</button>${
                model ? `<span class="adm-sub">${escapeHtml(model)}</span>` : ''}${
                d.batterySn ? `<span class="adm-sub"><i class="fas fa-battery-three-quarters" aria-hidden="true"></i> Battery SN ${escapeHtml(d.batterySn)}</span>` : ''}${
                whPhotoChip(d.photoIds, d.sn || 'device')}</span></span></td>
            <td data-label="Serial number" class="adm-mono">${escapeHtml(d.sn || '')}</td>
            <td data-label="Status"><span class="wh-status wh-status--${st.key}"><span class="wh-dot wh-dot--${st.key}" aria-hidden="true"></span>${escapeHtml(sentenceCase(st.label))}</span></td>
            <td data-label="Where">${deviceWhereCell(d)}</td>
            <td data-label="Note" class="adm-note" title="${escapeHtml(d.note || '')}">${d.note ? `<span class="adm-clamp">${escapeHtml(d.note)}</span>` : dash}</td>
            <td class="col-actions">
                ${canEdit ? `<div class="row-actions">
                    ${d.status === 'allocated' && typeof returnDevicePrompt === 'function' ? `<button class="btn btn-secondary" title="Return to the warehouse" aria-label="Return device ${escapeHtml(d.sn || '')}" onclick="returnDevicePrompt(${jsArg(d.id)})"><i class="fas fa-rotate-left" aria-hidden="true"></i></button>` : ''}
                    <button class="btn btn-secondary" title="Edit" aria-label="Edit device ${escapeHtml(d.sn || '')}" onclick="editDevice(${jsArg(d.id)})"><i class="fas fa-pen" aria-hidden="true"></i></button>
                    <button class="btn btn-secondary" title="Delete" aria-label="Delete device ${escapeHtml(d.sn || '')}" onclick="deleteDevice(${jsArg(d.id)})"><i class="fas fa-trash" aria-hidden="true"></i></button>
                </div>` : ''}
            </td>
        </tr>`;
    }).join('');
}

function clearDeviceFilter() {
    ['devStatusFilter', 'devTypeFilter', 'devBrandFilter', 'devLocationFilter'].forEach(id => {
        const el = document.getElementById(id); if (el) el.value = '';
    });
    const s = document.getElementById('devSearch'); if (s) s.value = '';
    fillDeviceBrandFilter();
    renderDeviceTable();
}

// Which fields the form shows depends on the status: a device in the
// warehouse needs a shelf, an installed one needs a unit or a map position.
function onDeviceStatusChange() {
    const status = document.getElementById('devStatus').value;
    const installed = status === 'installed';
    const allocated = status === 'allocated';
    const locGroup = document.getElementById('devLocationGroup');
    const instGroup = document.getElementById('devInstallGroup');
    const divGroup = document.getElementById('devDivisionGroup');
    if (locGroup) locGroup.style.display = installed || allocated ? 'none' : '';
    if (instGroup) instGroup.style.display = installed ? '' : 'none';
    if (divGroup) divGroup.style.display = allocated ? '' : 'none';
    ['devRecipientGroup', 'devRecipientTitleGroup', 'devAllocatedAtGroup'].forEach(gid => {
        const g = document.getElementById(gid); if (g) g.style.display = allocated ? '' : 'none';
    });
    const at = document.getElementById('devAllocatedAt');
    if (allocated && at && !at.value) at.value = toISODate();
    // Leaving "Allocated" on a device that was allocated = it came back.
    const id = document.getElementById('editDeviceId').value;
    const before = id ? warehouseDevices.find(d => d.id === id) : null;
    const returning = !!(before && before.status === 'allocated' && !allocated);
    const retGroup = document.getElementById('devReturnedAtGroup');
    if (retGroup) retGroup.style.display = returning ? '' : 'none';
    const ret = document.getElementById('devReturnedAt');
    if (returning && ret && !ret.value) ret.value = toISODate();
}

function onDeviceBatteryChange() {
    const on = document.getElementById('devHasBattery').checked;
    document.getElementById('devBatteryGroup').style.display = on ? '' : 'none';
    if (on) document.getElementById('devBatterySn').focus();
}

function showAddDeviceForm() {
    if (!requireEdit('warehouse')) return;
    document.getElementById('deviceModalTitle').textContent = 'Add device';
    document.getElementById('editDeviceId').value = '';
    document.getElementById('deviceForm').reset();
    document.getElementById('devStatus').value = 'warehouse';
    populateWarehouseFilters();
    onDeviceStatusChange();
    onDeviceBatteryChange();
    whPhotoReset('device', []);
    document.getElementById('deviceModal').classList.add('open');
}

let _devFormBase = null;   // the device as it was when its form opened
// Where a device is: these belong together, so a change to one sends them all.
const DEVICE_PLACE_KEYS = ['status', 'location', 'division', 'recipientName', 'recipientTitle', 'allocatedAt', 'allocationHistory', 'unitId', 'unitName', 'siteName', 'posX', 'posY'];
function editDevice(id) {
    if (!requireEdit('warehouse')) return;
    const d = warehouseDevices.find(x => x.id === id);
    if (!d) return;
    _devFormBase = d;
    document.getElementById('deviceModalTitle').textContent = 'Edit device';
    document.getElementById('editDeviceId').value = d.id;
    populateWarehouseFilters();
    document.getElementById('devSn').value = d.sn || '';
    document.getElementById('devType').value = d.type || '';
    document.getElementById('devBrand').value = d.brand || '';
    document.getElementById('devModel').value = d.model || '';
    document.getElementById('devStatus').value = d.status || 'warehouse';
    document.getElementById('devLocation').value = d.location || '';
    document.getElementById('devDivision').value = d.division || '';
    document.getElementById('devRecipientName').value = d.recipientName || '';
    document.getElementById('devRecipientTitle').value = d.recipientTitle || '';
    document.getElementById('devAllocatedAt').value = d.allocatedAt || '';
    document.getElementById('devReturnedAt').value = '';
    document.getElementById('devHasBattery').checked = !!(d.hasBattery || d.batterySn);
    document.getElementById('devBatterySn').value = d.batterySn || '';
    onDeviceBatteryChange();
    const live = d.unitId ? globalData.find(u => u.id === d.unitId) : null;
    document.getElementById('devUnit').value = live ? damageUnitLabel(live) : (d.unitName || '');
    document.getElementById('devSite').value = d.siteName || '';
    document.getElementById('devPosX').value = d.posX || '';
    document.getElementById('devPosY').value = d.posY || '';
    document.getElementById('devNote').value = d.note || '';
    onDeviceStatusChange();
    whPhotoReset('device', d.photoIds);
    document.getElementById('deviceModal').classList.add('open');
}

function closeDeviceModal() {
    document.getElementById('deviceModal').classList.remove('open');
}

// ---- Device profile: details and allocation history (read-only) ----
function _devDays(from, to) {
    const a = parseLocalDate(from), b = parseLocalDate(to);
    if (!a || !b) return '';
    const n = Math.round((b - a) / 86400000);
    return n >= 0 ? `${n} day${n === 1 ? '' : 's'}` : '';
}

function deviceAllocationRows(d) {
    const rows = (Array.isArray(d.allocationHistory) ? d.allocationHistory : []).map(h => ({ ...h, current: false }));
    if (d.status === 'allocated') rows.push({ division: d.division || '', recipientName: d.recipientName || '',
        recipientTitle: d.recipientTitle || '', allocatedAt: d.allocatedAt || '', returnedAt: '', bastNo: d.bastNo || '', current: true });
    // Newest first.
    return rows.reverse();
}

function showDeviceProfile(id) {
    const d = warehouseDevices.find(x => x.id === id);
    if (!d) return;
    const st = DEVICE_STATUSES.find(s => s.key === d.status) || DEVICE_STATUSES[0];
    const dash = '<span class="adm-muted">—</span>';
    const row = (label, html) => `<div class="profile-row"><span class="profile-row__label">${label}</span><span>${html || dash}</span></div>`;
    const esc = v => v ? escapeHtml(v) : '';
    const allocs = deviceAllocationRows(d);
    const today = toISODate();
    const hist = allocs.length ? `
        <div class="table-wrapper" style="max-height:none">
        <table class="data-table dev-alloc-table">
            <thead><tr><th>Division</th><th>Recipient</th><th>Position</th><th>Allocated</th><th>Returned</th><th>Duration</th>${allocs.some(h => h.bastNo) ? '<th>BAST</th>' : ''}</tr></thead>
            <tbody>${allocs.map(h => `<tr${h.current ? ' class="dev-alloc--current"' : ''}>
                <td data-label="Division">${esc(h.division) || dash}</td>
                <td data-label="Recipient">${esc(h.recipientName) || dash}</td>
                <td data-label="Position">${esc(h.recipientTitle) || dash}</td>
                <td data-label="Allocated">${h.allocatedAt ? escapeHtml(fpShortDate(h.allocatedAt)) : dash}</td>
                <td data-label="Returned">${h.current ? '<span class="wh-status wh-status--allocated"><span class="wh-dot wh-dot--allocated" aria-hidden="true"></span>Still allocated</span>'
                    : (h.returnedAt ? escapeHtml(fpShortDate(h.returnedAt)) : dash)}</td>
                <td data-label="Duration">${escapeHtml(_devDays(h.allocatedAt, h.current ? today : h.returnedAt)) || dash}</td>
                ${allocs.some(x => x.bastNo) ? `<td data-label="BAST">${esc(h.bastNo) || dash}</td>` : ''}
            </tr>`).join('')}</tbody>
        </table></div>`
        : '<p class="adm-muted">This device has never been allocated to a division.</p>';
    document.getElementById('deviceProfileTitle').textContent = `${d.type || 'Device'} · ${d.sn || ''}`;
    document.getElementById('deviceProfileBody').innerHTML = `
        <div class="profile-section">
            ${row('Serial number', esc(d.sn))}
            ${row('Type', esc(d.type))}
            ${row('Brand / model', esc([d.brand, d.model].filter(Boolean).join(' · ')))}
            ${row('Status', `<span class="wh-status wh-status--${st.key}"><span class="wh-dot wh-dot--${st.key}" aria-hidden="true"></span>${escapeHtml(sentenceCase(st.label))}</span>`)}
            ${row('Where', deviceWhereCell(d))}
            ${row('Battery SN', esc(d.batterySn))}
            ${d.radioId ? row('Radio ID DMR', esc(d.radioId)) : ''}
            ${typeof bastOfDevice === 'function' && hasAccess('warehouse', 'edit') ? row('BAST', (() => {
                const b = bastOfDevice(d);
                if (b) return `<b>${esc(b.no)}</b> <button type="button" class="btn btn-secondary btn-sm" onclick="printBast(['${esc(b.id)}'])"><i class="fas fa-file-pdf" aria-hidden="true"></i> PDF</button>`;
                return d.status === 'allocated' ? `<button type="button" class="btn btn-secondary btn-sm" onclick="closeDeviceProfile(); showBastForm('${esc(d.id)}')"><i class="fas fa-file-signature" aria-hidden="true"></i> Make BAST</button>` : '';
            })()) : ''}
            ${row('Notes', esc(d.note))}
        </div>
        ${(d.photoIds || []).length ? `<h4 class="dev-alloc-title">Photos <span class="team-tab__count">${d.photoIds.length}</span></h4>
        <div class="wh-photos wh-photos--view" id="devProfilePhotos">${d.photoIds.map((pid, i) =>
            `<button type="button" class="wh-photo" data-photo="${escapeHtml(pid)}" aria-label="Open photo ${i + 1}" onclick="openWhPhotos(${escapeHtml(JSON.stringify(d.photoIds))}, ${i})"><span class="wh-photo__wait">Loading…</span></button>`).join('')}</div>` : ''}
        ${typeof deviceTimelineHtml === 'function' ? deviceTimelineHtml(d) : `<h4 class="dev-alloc-title">Allocation history <span class="team-tab__count">${allocs.length}</span></h4>${hist}`}`;
    const edit = document.getElementById('deviceProfileEdit');
    if (edit) {
        edit.style.display = hasAccess('warehouse', 'edit') ? '' : 'none';
        edit.onclick = () => { closeDeviceProfile(); editDevice(d.id); };
    }
    document.getElementById('deviceProfileModal').classList.add('open');
    // Thumbnails fill in as each photo arrives.
    document.querySelectorAll('#devProfilePhotos [data-photo]').forEach(btn => {
        loadWhPhoto(btn.dataset.photo).then(src => {
            btn.innerHTML = src ? `<img src="${escapeHtml(src)}" alt="">` : '<span class="wh-photo__wait">Not found</span>';
        });
    });
}

function closeDeviceProfile() {
    document.getElementById('deviceProfileModal').classList.remove('open');
}

function saveDevice(event) {
    event.preventDefault();
    if (!requireEdit('warehouse')) return;

    const id = document.getElementById('editDeviceId').value;
    const sn = (document.getElementById('devSn').value || '').trim();
    if (!sn) { showToast('Serial number cannot be empty', 'warning'); return; }
    // The serial number is the identity here, so a duplicate would make
    // "where is this device" unanswerable.
    const clash = warehouseDevices.find(d =>
        d.id !== id && (d.sn || '').toLowerCase() === sn.toLowerCase());
    if (clash) { showToast(`SN "${sn}" is already registered`, 'warning'); return; }

    const status = document.getElementById('devStatus').value || 'warehouse';
    const installed = status === 'installed';
    const allocated = status === 'allocated';
    const division = allocated ? (document.getElementById('devDivision').value || '').trim() : '';
    if (allocated && !division) { showToast('Fill in the division that receives the device', 'warning'); return; }
    const recipientName = allocated ? (document.getElementById('devRecipientName').value || '').trim() : '';
    const recipientTitle = allocated ? (document.getElementById('devRecipientTitle').value || '').trim() : '';
    const allocatedAt = allocated ? (document.getElementById('devAllocatedAt').value || '') : '';
    if (allocated && !recipientName) { showToast('Fill in the name of the person who receives the device', 'warning'); return; }
    if (allocated && !allocatedAt) { showToast('Fill in the allocation date', 'warning'); return; }
    if (allocated && allocatedAt > toISODate()) { showToast('The allocation date cannot be in the future', 'warning'); return; }

    const hasBattery = document.getElementById('devHasBattery').checked;
    const batterySn = hasBattery ? (document.getElementById('devBatterySn').value || '').trim() : '';
    if (hasBattery && !batterySn) { showToast('Fill in the battery serial number', 'warning'); return; }
    if (batterySn) {
        const batClash = warehouseDevices.find(d => d.id !== id && (d.batterySn || '').toLowerCase() === batterySn.toLowerCase());
        if (batClash) { showToast(`Battery SN "${batterySn}" is already on device ${batClash.sn}`, 'warning'); return; }
    }

    let unit = null;
    const unitRaw = (document.getElementById('devUnit').value || '').trim();
    const before = id ? warehouseDevices.find(d => d.id === id) : null;
    if (installed && unitRaw) {
        unit = resolveDamageUnit(unitRaw);
        // Linked to a unit this account cannot see (another group) and left as
        // it was: keep that link rather than refuse the save or drop it.
        if (!unit && before && before.unitId && unitRaw === (before.unitName || '') && unitOutsideScope(before.unitId)) unit = { id: before.unitId, name: before.unitName };
        if (!unit) {
            showToast(`Unit "${unitRaw}" not found — pick one from the list`, 'warning');
            return;
        }
    }
    const siteName = installed ? (document.getElementById('devSite').value || '').trim() : '';
    if (installed && !unit && !siteName) {
        showToast('Installed device: fill in the unit or the installation site', 'warning');
        return;
    }

    const existing = id ? warehouseDevices.find(d => d.id === id) : null;
    // 2.48.0: a device on a BAST leaves its holder only through Return (condition, returner,
    // return letter) — the form would end the letter without any of it.
    const handOver = existing && existing.status === 'allocated' && allocated && (existing.recipientName || '') !== recipientName;
    if (existing && existing.status === 'allocated' && existing.bastId && (!allocated || handOver)) {
        showToast(`This device is on BAST ${existing.bastNo || ''} — use Return first${handOver ? ', then make a new BAST for the new holder' : ''}. Nothing else in the form was saved.`, 'warning');
        if (typeof returnDevicePrompt === 'function') { closeDeviceModal(); returnDevicePrompt(id); }
        return;
    }
    // An allocated device set back to another status has come back: keep that
    // allocation, with its return date, in the device's allocation history.
    let allocationHistory = existing && Array.isArray(existing.allocationHistory) ? existing.allocationHistory.slice() : [];
    // 2.48.0: given straight to someone else (no BAST): the previous holder stays in the history,
    // ending the day the new one starts.
    if (handOver) {
        if (existing.allocatedAt && allocatedAt < existing.allocatedAt) { showToast('The new allocation date is before the previous holder got it', 'warning'); return; }
        allocationHistory.push({ division: existing.division || '', recipientName: existing.recipientName || '', recipientTitle: existing.recipientTitle || '',
            allocatedAt: existing.allocatedAt || '', returnedAt: allocatedAt });
        allocationHistory = allocationHistory.slice(-20);
    }
    if (existing && existing.status === 'allocated' && !allocated) {
        const returnedAt = document.getElementById('devReturnedAt').value || '';
        if (!returnedAt) { showToast('Fill in the return date', 'warning'); return; }
        if (existing.allocatedAt && returnedAt < existing.allocatedAt) { showToast('The return date is before the allocation date', 'warning'); return; }
        if (returnedAt > toISODate()) { showToast('The return date cannot be in the future', 'warning'); return; }
        allocationHistory.push({ ...(existing.bastNo ? { bastNo: existing.bastNo } : {}), division: existing.division || '', recipientName: existing.recipientName || '',
            recipientTitle: existing.recipientTitle || '', allocatedAt: existing.allocatedAt || '', returnedAt });
        allocationHistory = allocationHistory.slice(-20);
    }
    const cat = checkMasterValue('deviceType', document.getElementById('devType').value, before ? before.type : null);
    if (!cat.ok) {
        showToast(`Category "${cat.value}" ${masterNotInList('deviceType')}`, 'warning');
        document.getElementById('devType')?.focus();
        return;
    }
    const devId = id || generateDeviceId();
    const photoIds = whPhotoCommit('device', devId);
    const rec = {
        id: devId,
        photoIds,
        sn,
        type: cat.value,
        brand: (document.getElementById('devBrand').value || '').trim(),
        model: (document.getElementById('devModel').value || '').trim(),
        status,
        location: installed || allocated ? '' : (document.getElementById('devLocation').value || '').trim(),
        division,
        recipientName,
        recipientTitle,
        allocatedAt,
        allocationHistory,
        hasBattery,
        batterySn,
        unitId: unit ? unit.id : '',
        unitName: unit ? (unit.name || '') : '',
        siteName,
        posX: installed ? (document.getElementById('devPosX').value || '').trim() : '',
        posY: installed ? (document.getElementById('devPosY').value || '').trim() : '',
        note: (document.getElementById('devNote').value || '').trim(),
        createdAt: existing ? (existing.createdAt || Date.now()) : Date.now(),
        updatedAt: Date.now()
    };

    // 2.46.0: a device taken off its allocation, or given to someone else, returns its BAST.
    if (existing && existing.bastId && (!allocated || existing.recipientName !== rec.recipientName)) {
        rec.bastId = ''; rec.bastNo = '';
        if (typeof bastDeviceLeft === 'function') bastDeviceLeft(existing, !allocated ? (document.getElementById('devReturnedAt').value || toISODate()) : (rec.allocatedAt || toISODate()));
    }
    // 2.55.4: only what the form changed. It used to send the whole record, and a phone with an
    // old copy put a device that had been handed over back in the warehouse.
    let sent;
    if (existing) {
        const base = _devFormBase && _devFormBase.id === existing.id ? _devFormBase : existing;
        const moved = DEVICE_PLACE_KEYS.some(k => k !== 'allocationHistory' && !(_peEmpty(base[k]) && _peEmpty(rec[k])) && !_peSame(base[k], rec[k]));
        const next = mergeFormEdit(base, rec, existing);
        DEVICE_PLACE_KEYS.forEach(k => { if (moved) next[k] = rec[k]; else if (existing[k] === undefined) delete next[k]; else next[k] = existing[k]; });
        next.updatedAt = rec.updatedAt;
        sent = saveChangedFields('devices', [[existing, next, moved ? DEVICE_PLACE_KEYS : []]], 'saveDevice');
    } else sent = cloudCall('saveDevice', rec);
    cloudWrite(
        {
            action: existing ? 'update' : 'create',
            unitId: rec.unitId,
            unitName: `[Inventory] ${rec.type || 'Device'} ${rec.sn}`,
            field: 'Device',
            before: existing ? `${DEVICE_STATUS_LABEL[existing.status] || existing.status} · ${deviceWhere(existing)}` : '',
            after: `${DEVICE_STATUS_LABEL[rec.status] || rec.status} · ${deviceWhere(rec)}`
        },
        sent,
        existing ? 'Device updated' : 'Device added',
        err => {
            console.error('[warehouse] device save failed:', err);
            if (err && err.code === 'permission-denied') showWarehouseRulesBanner('saving a device');
            showToast(pendingEditRefusal(err) || 'Failed to save device', 'error');
        }
    );

    closeDeviceModal();
}

function deleteDevice(id) {
    if (!requireEdit('warehouse')) return;
    const d = warehouseDevices.find(x => x.id === id);
    if (!d) return;
    if (!confirm(`Delete device ${d.type || ''} SN ${d.sn}?\n\nIts history in the audit log is kept.`)) return;
    deleteWhPhotos(d.photoIds, 'wh', d.id);
    cloudWrite(
        { action: 'delete',
          unitName: `[Inventory] ${d.type || 'Device'} ${d.sn}`,
          field: 'Device',
          before: `${DEVICE_STATUS_LABEL[d.status] || d.status} · ${deviceWhere(d)}`,
          after: '' },
        cloudCall('deleteDevice', id),
        'Device deleted',
        err => {
            console.error('[warehouse] device delete failed:', err);
            showToast('Failed to delete device', 'error');
        }
    );
}

async function exportDeviceCSV() {
    if (!canCsv('export')) return;
    const rows = getFilteredDevices();
    if (rows.length === 0) { showToast('No devices to export', 'warning'); return; }
    const headers = ['No', 'Serial Number', 'Type', 'Brand', 'Model', 'Status',
                     'Warehouse Location', 'Installed on Unit', 'Installation Site', 'Position X', 'Position Y', 'Notes', 'Division',
                     'Recipient Name', 'Recipient Position', 'Allocation Date', 'Last Returned', 'Battery SN'];
    const dataRows = rows.map((d, i) => [
        i + 1, d.sn || '', d.type || '', d.brand || '', d.model || '',
        DEVICE_STATUS_LABEL[d.status] || d.status || '',
        d.location || '',
        d.unitId ? deviceWhere(d) : '',
        d.siteName || '', d.posX || '', d.posY || '', d.note || '', d.division || '',
        d.recipientName || '', d.recipientTitle || '', d.allocatedAt || '',
        (() => { const h = d.allocationHistory || []; const l = h[h.length - 1]; return l ? `${l.returnedAt} (${[l.division, l.recipientName].filter(Boolean).join(', ')})` : ''; })(),
        d.batterySn || ''
    ]);
    const filtered = filtersActive(['devStatusFilter', 'devTypeFilter', 'devLocationFilter', 'devBrandFilter', 'devSearch']);
    if (!await exportXlsx(otFileName('Warehouse-Devices', { filtered }), headers, dataRows, 'Devices', { area: 'Warehouse - Devices', filtered })) return;
    showToast(`Exported ${rows.length} devices to Excel`, 'success');
}

// Devices fitted to one tractor — surfaced on the unit profile.
function devicesForUnit(unitId) {
    if (!unitId) return [];
    return warehouseDevices.filter(d => d.status === 'installed' && d.unitId === unitId);
}

__otPartLoaded('devices');
