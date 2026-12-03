// @part vehicles — Vehicles & fuel: company motorbikes and every refuel
// ============================================================
// VEHICLES & FUEL — company motorbikes and every refuel
// ------------------------------------------------------------
// A vehicle starts from its handover: the date and the odometer reading on
// that day. After that, each refuel is one record — date, liters, odometer,
// and optionally a photo of the receipt. Distance and consumption follow
// from consecutive odometer readings:
//   distance  = this refuel's km − the previous reading (handover first)
//   km / L    = that distance ÷ this refuel's liters
// The second assumes the tank is filled each time, so it is shown as an
// estimate. A reading below the one before it is flagged rather than refused
// — the record may be the one that is right — and so is a consumption far
// from the vehicle's usual.
// ============================================================

const VEHICLE_TYPES = ['Motorbike', 'Car', 'Other'];
// Records created here whose create the server refused. Queued writes settle
// in order, so a delete made offline right after learns it here and does not
// put back a record that exists nowhere.
const _refusedCreates = new Set();
const FUEL_UNUSUAL_FACTOR = 2;        // km/L outside ×½ … ×2 of the vehicle's median
const FUEL_BIG_JUMP_KM = 1500;        // a refuel this far from the last one asks first

let vehicles = [];
let fuelLogs = [];
let _fuelPhotoData = '';
let _fuelPhotoDirty = false;
let _fuelPhotoLoading = false;
let _fuelFormGen = 0;
let _fuelPhotoBusy = 0;
const _fuelPhotoCache = new Map();    // fuel record id -> data URL

function generateVehicleId() { return 'veh_' + Date.now() + '_' + Math.random().toString(36).substr(2, 5); }
function generateFuelId() { return 'fuel_' + Date.now() + '_' + Math.random().toString(36).substr(2, 5); }

function fmtNum(n, digits) {
    const v = Number(n);
    if (!isFinite(v)) return '—';
    return v.toLocaleString('en-US', { minimumFractionDigits: digits || 0, maximumFractionDigits: digits || 0 });
}
function fmtKm(n) { return `${fmtNum(n)} km`; }

// Typed on an Indonesian phone, "3,5" means three and a half and "9.012"
// means nine thousand and twelve. A number field read "3,5" as 35 and
// "9.012" as 9.012, so both fields are text and parsed here.
// Liters: one decimal mark, ',' or '.', at most two decimals. NaN otherwise.
function parseLiters(raw) {
    const t = String(raw == null ? '' : raw).trim().replace(/\s+/g, '');
    if (!/^\d+([.,]\d{1,2})?$/.test(t)) return NaN;
    return Number(t.replace(',', '.'));
}
// Odometer: whole km, optionally grouped by '.', ',' or spaces in threes.
function parseKm(raw) {
    const t = String(raw == null ? '' : raw).trim().replace(/\s+/g, '');
    if (/^\d+$/.test(t)) return Number(t);
    if (/^\d{1,3}([.,]\d{3})+$/.test(t)) return Number(t.replace(/[.,]/g, ''));
    return NaN;
}
function fmtLiters(n) { return `${fmtNum(n, 2).replace(/\.?0+$/, '')} L`; }
function vehicleLabel(v) {
    if (!v) return '—';
    const bm = [v.brand, v.model].filter(Boolean).join(' ');
    return bm ? `${v.plate} · ${bm}` : (v.plate || '—');
}

// ---- Cloud snapshots ----
function applyCloudVehiclesSnapshot(list) {
    clearWarehouseRefused('reading vehicles');
    _markLoaded('vehicles');
    vehicles = (list || []).slice().sort((a, b) =>
        ((a.status === 'retired') - (b.status === 'retired')) || (a.plate || '').localeCompare(b.plate || ''));
    if (currentView === 'warehouse' && warehouseTab === 'vehicles') renderVehicleView();
    scheduleDecisionRefresh();
}
function applyCloudFuelSnapshot(list) {
    clearWarehouseRefused('reading fuelLogs');
    _markLoaded('fuelLogs');
    // A record changed elsewhere may carry a new receipt photo.
    const seenAt = new Map(fuelLogs.map(r => [r.id, r.updatedAt]));
    (list || []).forEach(r => { if (seenAt.has(r.id) && seenAt.get(r.id) !== r.updatedAt) _fuelPhotoCache.delete(r.id); });
    fuelLogs = (list || []).slice();
    if (currentView === 'warehouse' && warehouseTab === 'vehicles') renderVehicleView();
    scheduleDecisionRefresh();
}

// ---- The arithmetic ----
// Records of one vehicle in the order they happened, each with what follows
// from the reading before it.
// logs: an alternative list (the form checks what a save would change).
function fuelHistory(vehicleId, logs) {
    const v = vehicles.find(x => x.id === vehicleId);
    const startKm = v ? Number(v.startKm) || 0 : 0;
    const recs = (logs || fuelLogs).filter(r => r.vehicleId === vehicleId)
        .slice().sort((a, b) => String(a.date || '').localeCompare(String(b.date || '')) ||
                                 (Number(a.km) || 0) - (Number(b.km) || 0) ||
                                 (a.createdAt || 0) - (b.createdAt || 0));
    const handover = v ? v.handoverDate || '' : '';
    // The next record is measured from the highest reading so far (one
    // mistyped low value must not double-count the distance after it), and
    // the date that reading was taken.
    let prev = startKm, prevDate = handover;
    let carry = 0;            // liters of mistyped low readings
    let lastMeasured = null;  // the record the last distance was measured on
    let baseline = false;     // a fill at the handover reading was seen
    const out = recs.map(r => {
        const km = Number(r.km) || 0;
        const liters = Number(r.liters) || 0;
        const flags = [];
        let distance = km - prev;
        // used: the liters this record's distance is divided by (full tank
        // to full tank); null when it measured no distance.
        const x = { rec: r, km, liters, distance, kmPerL: null, used: null, flags, prevKm: prev, prevDate };
        if (km < startKm) flags.push('belowStart');
        if (distance < 0) {
            flags.push('back'); x.distance = null;
            // Its true reading lies inside the next span, so its fuel was used
            // there — unless it is from before the handover.
            if (!(handover && (r.date || '') < handover)) carry += liters;
        } else if (distance === 0) {
            if (!lastMeasured && !baseline) {
                // Filled at the handover reading: the full tank the first
                // distance is measured from. Not a mistake, and not consumption.
                baseline = true;
            } else {
                flags.push('noDistance');
                // A top-up at the same reading completes the fill before it.
                if (lastMeasured) {
                    lastMeasured.used += liters;
                    lastMeasured.kmPerL = lastMeasured.distance / lastMeasured.used;
                }
            }
        } else {
            x.used = liters + carry;
            carry = 0;
            x.kmPerL = x.used > 0 ? distance / x.used : null;
            lastMeasured = x;
        }
        if (km >= prev) { prev = km; prevDate = r.date || ''; }
        return x;
    });
    const rates = out.map(x => x.kmPerL).filter(x => x != null).sort((a, b) => a - b);
    if (rates.length >= 3) {
        const mid = rates.length >> 1;
        const median = rates.length % 2 ? rates[mid] : (rates[mid - 1] + rates[mid]) / 2;
        out.forEach(x => {
            if (x.kmPerL != null && (x.kmPerL > median * FUEL_UNUSUAL_FACTOR || x.kmPerL < median / FUEL_UNUSUAL_FACTOR)) x.flags.push('unusual');
        });
    }
    return out;
}

function vehicleStats(v, month) {
    const hist = fuelHistory(v.id);
    const startKm = Number(v.startKm) || 0;
    const latestKm = hist.reduce((m, x) => Math.max(m, x.km), startKm);
    const totalLiters = hist.reduce((s, x) => s + x.liters, 0);
    // Only fuel with a measured distance after it goes into the average: not a
    // fill at the handover reading, nor one after the last good reading.
    const measured = hist.filter(x => x.used != null);
    const usedLiters = measured.reduce((s, x) => s + x.used, 0);
    const usedKm = measured.reduce((s, x) => s + x.distance, 0);
    const inMonth = month ? hist.filter(x => String(x.rec.date || '').slice(0, 7) === month) : [];
    return {
        hist, startKm, latestKm,
        totalKm: latestKm - startKm,
        totalLiters,
        usedLiters,
        avgKmPerL: usedLiters > 0 && usedKm > 0 ? usedKm / usedLiters : null,
        last: hist.length ? hist[hist.length - 1] : null,
        flagged: hist.filter(x => x.flags.length).length,
        monthLiters: inMonth.reduce((s, x) => s + x.liters, 0),
        monthKm: inMonth.reduce((s, x) => s + (x.distance > 0 ? x.distance : 0), 0),
        monthFills: inMonth.length
    };
}

const FUEL_FLAG_TEXT = {
    back: 'Odometer lower than the reading before',
    belowStart: 'Odometer below the handover reading',
    noDistance: 'Same odometer as the reading before',
    unusual: 'Consumption far from this vehicle\'s usual'
};

// ---- Rendering ----
function populateFuelFilters() {
    const sel = document.getElementById('fuelVehicleFilter');
    if (sel) {
        const keep = sel.value;
        sel.innerHTML = '<option value="">All vehicles</option>' +
            vehicles.map(v => `<option value="${escapeHtml(v.id)}">${escapeHtml(vehicleLabel(v))}</option>`).join('');
        if (keep && sel.querySelector(`option[value="${CSS.escape(keep)}"]`)) sel.value = keep;
    }
    const holders = document.getElementById('vehHolderList');
    if (holders) holders.innerHTML = _mergeSuggestions([], [...activeMembers().map(m => m.name), ...vehicles.map(v => v.holder)])
        .map(n => `<option value="${escapeHtml(n)}"></option>`).join('');
}

function renderVehicleView() {
    populateFuelFilters();
    const month = toISODate().slice(0, 7);
    const active = vehicles.filter(v => v.status !== 'retired');
    const stats = new Map(vehicles.map(v => [v.id, vehicleStats(v, month)]));
    const setText = (id, v) => { const el = document.getElementById(id); if (el) el.textContent = v; };
    let mLit = 0, mKm = 0, mFills = 0, flagged = 0;
    stats.forEach(s => { mLit += s.monthLiters; mKm += s.monthKm; mFills += s.monthFills; flagged += s.flagged; });
    setText('vehKpi_count', active.length);
    setText('vehKpi_liters', fmtLiters(mLit));
    setText('vehKpi_fills', `${mFills} refuel${mFills === 1 ? '' : 's'}`);
    setText('vehKpi_km', fmtKm(mKm));
    setText('vehKpi_flags', flagged);
    document.getElementById('vehKpiFlagsTile')?.classList.toggle('wh-tile--warn', flagged > 0);

    const canEdit = hasAccess('warehouse', 'edit');
    const cards = document.getElementById('vehicleCards');
    if (cards) {
        cards.innerHTML = vehicles.length ? vehicles.map(v => {
            const s = stats.get(v.id);
            const retired = v.status === 'retired';
            const lastLine = s.last
                ? `Last refuel ${escapeHtml(s.last.rec.date || '')} · ${fmtLiters(s.last.liters)} at ${fmtKm(s.last.km)}`
                : 'No refuel logged yet';
            return `
            <article class="vehicle-card${retired ? ' vehicle-card--retired' : ''}">
                <header class="vehicle-card__head">
                    <div>
                        <div class="vehicle-card__plate"><span class="vehicle-card__icon" aria-hidden="true"><i class="fas fa-${v.type === 'Car' ? 'car' : 'motorcycle'}"></i></span>${escapeHtml(v.plate || '')}</div>
                        <div class="vehicle-card__sub">${escapeHtml([v.brand, v.model].filter(Boolean).join(' ') || v.type || '')}${v.holder ? ' · ' + escapeHtml(v.holder) : ''}</div>
                    </div>
                    ${retired ? '<span class="wh-status wh-status--retired">Retired</span>' : ''}
                </header>
                <dl class="vehicle-card__stats">
                    <div><dt>Odometer now</dt><dd>${fmtKm(s.latestKm)}</dd></div>
                    <div><dt>Since handover</dt><dd>${fmtKm(s.totalKm)}</dd></div>
                    <div><dt>Fuel total</dt><dd>${fmtLiters(s.totalLiters)}</dd></div>
                    <div><dt>Average</dt><dd>${s.avgKmPerL != null ? '≈ ' + fmtNum(s.avgKmPerL, 1) + ' km/L' : '—'}${
                        s.avgKmPerL != null && s.totalLiters - s.usedLiters > 0.005
                            ? `<small class="vehicle-card__aside" title="Fuel with no measured distance after it (a fill at the handover reading, or since the last good reading) is not in the average">excl. ${fmtLiters(s.totalLiters - s.usedLiters)}</small>` : ''}</dd></div>
                </dl>
                <p class="vehicle-card__meta">Handover ${escapeHtml(v.handoverDate || '—')} at ${fmtKm(s.startKm)} · ${lastLine}${
                    s.flagged ? ` · <span class="vehicle-card__flag"><i class="fas fa-triangle-exclamation"></i> ${s.flagged} to check</span>` : ''}</p>
                ${v.note ? `<p class="vehicle-card__meta vehicle-card__note">${escapeHtml(v.note)}</p>` : ''}
                <div class="vehicle-card__actions">
                    ${canEdit && !retired ? `<button class="btn btn-primary btn-sm" onclick="showFuelForm(${jsArg(v.id)})"><i class="fas fa-gas-pump" aria-hidden="true"></i> Log fuel</button>` : ''}
                    <button class="btn btn-secondary btn-sm" onclick="showVehicleHistory(${jsArg(v.id)})"><i class="fas fa-list" aria-hidden="true"></i> Records</button>
                    ${canEdit ? `<button class="btn btn-secondary btn-sm" onclick="editVehicle(${jsArg(v.id)})"><i class="fas fa-pen" aria-hidden="true"></i> Edit</button>
                    <button class="btn btn-secondary btn-sm vehicle-card__del" title="Delete vehicle" aria-label="Delete vehicle ${escapeHtml(v.plate || '')}" onclick="deleteVehicle(${jsArg(v.id)})"><i class="fas fa-trash" aria-hidden="true"></i></button>` : ''}
                </div>
            </article>`;
        }).join('') : `<div class="vehicle-empty">No vehicles yet.${canEdit ? ' Use <strong>Add vehicle</strong> and enter the handover date and the odometer reading on that day.' : ''}</div>`;
    }
    renderFuelTable();
}

function getFilteredFuelRows() {
    const vid = document.getElementById('fuelVehicleFilter')?.value || '';
    const month = document.getElementById('fuelMonthFilter')?.value || '';
    const rows = [];
    vehicles.forEach(v => {
        if (vid && v.id !== vid) return;
        fuelHistory(v.id).forEach(x => {
            if (month && String(x.rec.date || '').slice(0, 7) !== month) return;
            rows.push({ ...x, vehicle: v });
        });
    });
    // Records whose vehicle was deleted elsewhere still show, unmeasured.
    if (!vid) fuelLogs.filter(r => !vehicles.some(v => v.id === r.vehicleId)).forEach(r => {
        if (month && String(r.date || '').slice(0, 7) !== month) return;
        rows.push({ rec: r, km: Number(r.km) || 0, liters: Number(r.liters) || 0, distance: null, kmPerL: null, flags: [], vehicle: null });
    });
    return rows.sort((a, b) => String(b.rec.date || '').localeCompare(String(a.rec.date || '')) || b.km - a.km);
}

function renderFuelTable() {
    const tbody = document.getElementById('fuelBody');
    if (!tbody) return;
    const rows = getFilteredFuelRows();
    const count = document.getElementById('fuelCount');
    if (count) count.textContent = `${rows.length} record${rows.length === 1 ? '' : 's'}`;
    if (!rows.length) {
        const filtered = (document.getElementById('fuelVehicleFilter')?.value || '') || (document.getElementById('fuelMonthFilter')?.value || '');
        tbody.innerHTML = `<tr><td colspan="9" class="adm-empty">${
            filtered ? 'No fuel records match the filter' : 'No fuel records yet. Use <strong>Log fuel</strong> after each refuel.'}</td></tr>`;
        return;
    }
    const canEdit = hasAccess('warehouse', 'edit');
    const dash = '<span class="adm-muted">—</span>';
    tbody.innerHTML = rows.map(x => {
        const r = x.rec;
        const flags = x.flags.map(f => `<span class="fuel-flag" title="${escapeHtml(FUEL_FLAG_TEXT[f] || f)}"><i class="fas fa-triangle-exclamation"></i> ${escapeHtml(FUEL_FLAG_TEXT[f] || f)}</span>`).join('');
        return `
        <tr${x.flags.length ? ' class="row-flagged"' : ''}>
            <td data-label="Date" class="adm-nowrap">${escapeHtml(r.date || '')}</td>
            <td data-label="Vehicle"><strong>${escapeHtml(x.vehicle ? x.vehicle.plate : (r.vehiclePlate || '(deleted vehicle)'))}</strong></td>
            <td data-label="Odometer" class="num">${fmtKm(x.km)}</td>
            <td data-label="Distance" class="num">${x.distance != null ? '+' + fmtKm(x.distance) : dash}</td>
            <td data-label="Liters" class="num">${fmtLiters(x.liters)}</td>
            <td data-label="km / L" class="num">${x.kmPerL != null ? '≈ ' + fmtNum(x.kmPerL, 1) : dash}</td>
            <td data-label="Receipt">${r.hasPhoto ? `<button type="button" class="wl-photo-btn" title="View receipt" aria-label="View receipt photo" onclick="openFuelPhoto(${jsArg(r.id)}, this)"><i class="fas fa-image"></i> Photo</button>` : dash}</td>
            <td data-label="Notes" class="adm-note adm-note--wrap">${flags || r.note ? `<span class="adm-stack">${flags}${r.note ? `<span>${escapeHtml(r.note)}</span>` : ''}</span>` : dash}</td>
            <td class="col-actions">${canEdit ? `<div class="row-actions">
                <button class="btn btn-secondary" title="Edit" aria-label="Edit fuel record" onclick="editFuelLog(${jsArg(r.id)})"><i class="fas fa-pen" aria-hidden="true"></i></button>
                <button class="btn btn-secondary" title="Delete" aria-label="Delete fuel record" onclick="deleteFuelLog(${jsArg(r.id)})"><i class="fas fa-trash" aria-hidden="true"></i></button>
            </div>` : ''}</td>
        </tr>`;
    }).join('');
}

function clearFuelFilter() {
    ['fuelVehicleFilter', 'fuelMonthFilter'].forEach(id => { const el = document.getElementById(id); if (el) el.value = ''; });
    renderVehicleView();
}

function showVehicleHistory(id) {
    const sel = document.getElementById('fuelVehicleFilter');
    if (sel) sel.value = id;
    const m = document.getElementById('fuelMonthFilter');
    if (m) m.value = '';
    renderVehicleView();
    document.getElementById('fuelTable')?.closest('.table-card')?.scrollIntoView({ behavior: 'smooth', block: 'start' });
}

// ---- Vehicle form ----
function showAddVehicleForm() {
    if (!requireEdit('warehouse')) return;
    document.getElementById('vehicleModalTitle').textContent = 'Add vehicle';
    document.getElementById('vehicleForm').reset();
    document.getElementById('editVehicleId').value = '';
    document.getElementById('vehType').value = 'Motorbike';
    document.getElementById('vehStatus').value = 'active';
    document.getElementById('vehHandover').value = toISODate();
    populateFuelFilters();
    document.getElementById('vehicleModal').classList.add('open');
}

function editVehicle(id) {
    if (!requireEdit('warehouse')) return;
    const v = vehicles.find(x => x.id === id);
    if (!v) return;
    document.getElementById('vehicleModalTitle').textContent = 'Edit vehicle';
    document.getElementById('editVehicleId').value = v.id;
    populateFuelFilters();
    document.getElementById('vehPlate').value = v.plate || '';
    document.getElementById('vehType').value = VEHICLE_TYPES.includes(v.type) ? v.type : 'Other';
    document.getElementById('vehBrand').value = v.brand || '';
    document.getElementById('vehModel').value = v.model || '';
    document.getElementById('vehHandover').value = v.handoverDate || '';
    document.getElementById('vehStartKm').value = v.startKm != null ? v.startKm : '';
    document.getElementById('vehHolder').value = v.holder || '';
    document.getElementById('vehStatus').value = v.status === 'retired' ? 'retired' : 'active';
    document.getElementById('vehNote').value = v.note || '';
    document.getElementById('vehicleModal').classList.add('open');
}

function closeVehicleModal(force) {
    const m = document.getElementById('vehicleModal');
    if (!force && m.classList.contains('open') && !okToDiscardTyping('vehicleForm')) return;
    m.classList.remove('open');
}

function saveVehicle(event) {
    event.preventDefault();
    if (!requireEdit('warehouse')) return;
    const id = document.getElementById('editVehicleId').value;
    const plate = (document.getElementById('vehPlate').value || '').trim();
    if (!plate) { showToast('Fill in the plate number or a name', 'warning'); return; }
    const clash = vehicles.find(v => v.id !== id && (v.plate || '').toLowerCase() === plate.toLowerCase());
    if (clash) { showToast(`"${plate}" is already registered`, 'warning'); return; }
    const startKm = parseKm(document.getElementById('vehStartKm').value);
    if (!isFinite(startKm)) { showToast('Odometer at handover must be a whole number of km, e.g. 8880', 'warning'); return; }
    const handoverDate = document.getElementById('vehHandover').value;
    if (!handoverDate) { showToast('Fill in the handover date', 'warning'); return; }
    const existing = id ? vehicles.find(v => v.id === id) : null;
    // Records below the new handover reading would all turn into "below start".
    if (existing && startKm !== Number(existing.startKm)) {
        const below = fuelLogs.filter(r => r.vehicleId === id && Number(r.km) < startKm).length;
        if (below && !confirm(`${below} fuel record(s) have an odometer below ${fmtKm(startKm)}. Change the handover reading anyway?`)) return;
    }
    const rec = {
        id: id || generateVehicleId(),
        plate,
        type: document.getElementById('vehType').value || 'Motorbike',
        brand: (document.getElementById('vehBrand').value || '').trim(),
        model: (document.getElementById('vehModel').value || '').trim(),
        handoverDate,
        startKm: Math.round(startKm),
        holder: (document.getElementById('vehHolder').value || '').trim(),
        status: document.getElementById('vehStatus').value === 'retired' ? 'retired' : 'active',
        note: (document.getElementById('vehNote').value || '').trim(),
        createdAt: existing ? (existing.createdAt || Date.now()) : Date.now(),
        updatedAt: Date.now()
    };
    // Shown at once; the snapshot confirms it.
    const idx = vehicles.findIndex(v => v.id === rec.id);
    if (idx === -1) vehicles.push(rec); else vehicles[idx] = rec;
    cloudWrite(
        { action: existing ? 'update' : 'create', unitName: `[Vehicle] ${plate}`, field: 'Vehicle',
          before: existing ? `${existing.brand || ''} · handover ${existing.handoverDate || ''} at ${fmtKm(existing.startKm)}` : '',
          after: `${rec.brand || ''} · handover ${rec.handoverDate} at ${fmtKm(rec.startKm)}${rec.status === 'retired' ? ' · retired' : ''}` },
        cloudCall('saveVehicle', rec),
        existing ? 'Vehicle updated' : 'Vehicle added',
        err => {
            console.error('[vehicles] save failed:', err);
            if (!existing) _refusedCreates.add('veh:' + rec.id);
            if (err && err.code === 'permission-denied') showWarehouseRulesBanner('saving a vehicle');
            showToast('Failed to save the vehicle', 'error');
            const i = vehicles.findIndex(x => x.id === rec.id);
            if (i !== -1 && vehicles[i] === rec) { if (existing) vehicles[i] = existing; else vehicles.splice(i, 1); }
            renderVehicleView();
        }
    );
    closeVehicleModal(true);
    renderVehicleView();
}

function deleteVehicle(id) {
    if (!requireEdit('warehouse')) return;
    const v = vehicles.find(x => x.id === id);
    if (!v) return;
    const n = fuelLogs.filter(r => r.vehicleId === id).length;
    if (n) { showToast(`${v.plate} has ${n} fuel record(s) — set its status to Retired instead`, 'warning'); return; }
    if (!confirm(`Delete vehicle ${v.plate}?`)) return;
    vehicles = vehicles.filter(x => x.id !== id);
    cloudWrite({ action: 'delete', unitName: `[Vehicle] ${v.plate}`, field: 'Vehicle', before: vehicleLabel(v), after: '' },
        cloudCall('deleteVehicle', id), 'Vehicle deleted',
        err => {
            console.error('[vehicles] delete failed:', err);
            showToast('Failed to delete the vehicle', 'error');
            if (_refusedCreates.delete('veh:' + id)) return;
            if (!vehicles.some(x => x.id === id)) { vehicles.push(v); renderVehicleView(); }
        });
    renderVehicleView();
}

// ---- Fuel form ----
function _fuelVehicleOptions(selectedId) {
    const sel = document.getElementById('fuelVehicle');
    if (!sel) return;
    const usable = vehicles.filter(v => v.status !== 'retired' || v.id === selectedId);
    sel.innerHTML = (usable.length > 1 ? '<option value="">— Select vehicle —</option>' : '') +
        usable.map(v => `<option value="${escapeHtml(v.id)}">${escapeHtml(vehicleLabel(v))}</option>`).join('');
    if (selectedId) sel.value = selectedId;
}

// What saving this record would do, worked out on the history itself, so the
// form says exactly what the table will then show: the reading just before
// it in time, whether it would be marked, and which later record would be.
function _fuelPreview(cand) {
    const others = fuelLogs.filter(r => r.id !== cand.id);
    const beforeFlags = new Map(fuelHistory(cand.vehicleId, others).map(x => [x.rec.id, x.flags.join('|')]));
    const hist = fuelHistory(cand.vehicleId, others.concat([cand]));
    const me = hist.find(x => x.rec.id === cand.id);
    const newlyFlagged = hist.filter(x => x.rec.id !== cand.id && x.flags.includes('back') &&
                                          !(beforeFlags.get(x.rec.id) || '').includes('back'));
    return { me, newlyFlagged };
}

// A fill already logged on the same day at a higher reading: a lower one
// typed now sorts before it, so nothing would be marked — but it is more
// often a mistyped reading than an earlier fill. Asked only when the reading
// or date is new, so editing that earlier fill asks nothing.
function _fuelSameDayHigher(id, vehicleId, date, km) {
    const existing = fuelLogs.find(r => r.id === id);
    if (existing && existing.vehicleId === vehicleId && existing.date === date && Number(existing.km) === Math.round(km)) return null;
    return fuelLogs.filter(r => r.vehicleId === vehicleId && r.id !== id && r.date === date && (Number(r.km) || 0) > km)
        .reduce((m, r) => (!m || Number(r.km) > Number(m.km) ? r : m), null);
}

function updateFuelKmHint() {
    const hint = document.getElementById('fuelKmHint');
    if (!hint) return;
    const vid = document.getElementById('fuelVehicle').value;
    hint.className = 'form-hint';
    if (!vid) { hint.textContent = ''; return; }
    const raw = document.getElementById('fuelKm').value;
    const km = parseKm(raw);
    const date = document.getElementById('fuelDate').value || toISODate();
    const id = document.getElementById('editFuelId').value || '__new__';
    const v = vehicles.find(x => x.id === vid);
    if (v && v.handoverDate && date < v.handoverDate) {
        hint.textContent = `Handover reading: ${fmtKm(v.startKm)} on ${v.handoverDate} — this date is before the handover`;
        hint.classList.add('form-hint--bad');
        return;
    }
    // With no reading typed yet, preview after everything on that date, to
    // find the latest reading up to and including it.
    const p = _fuelPreview({ id, vehicleId: vid, date, km: isFinite(km) ? km : Number.MAX_SAFE_INTEGER, liters: 0, createdAt: Date.now() });
    const prevWhat = p.me.prevDate ? ` on ${p.me.prevDate}` : '';
    let text = `Previous reading: ${fmtKm(p.me.prevKm)}${prevWhat}`;
    if (raw.trim() === '') { hint.textContent = text; return; }
    const sameDay = isFinite(km) ? _fuelSameDayHigher(id, vid, date, km) : null;
    if (!isFinite(km)) { text += ' — type the odometer as a whole number of km'; hint.classList.add('form-hint--bad'); }
    else if (p.me.flags.includes('back')) { text += ` — this is ${fmtKm(p.me.prevKm - km)} LOWER`; hint.classList.add('form-hint--bad'); }
    else if (sameDay) { text = `${fmtKm(sameDay.km)} is already logged on ${date} — was ${fmtKm(km)} an earlier fill that day?`; hint.classList.add('form-hint--bad'); }
    else if (p.newlyFlagged.length) { text += ` — but ${fmtKm(km)} is HIGHER than the later reading ${fmtKm(p.newlyFlagged[0].km)} on ${p.newlyFlagged[0].rec.date}`; hint.classList.add('form-hint--bad'); }
    else { text += ` — +${fmtKm(km - p.me.prevKm)} since then`; hint.classList.add('form-hint--ok'); }
    hint.textContent = text;
}

function _openFuelModal() {
    _fuelFormGen++;
    _fuelPhotoBusy = 0;
    document.getElementById('fuelModal').classList.add('open');
}

function showFuelForm(vehicleId) {
    if (!requireEdit('warehouse')) return;
    const usable = vehicles.filter(v => v.status !== 'retired');
    if (!usable.length) {
        showToast(vehicles.length ? 'All vehicles are retired — edit one and set it to In use to log fuel' : 'Add a vehicle first', 'warning');
        return;
    }
    document.getElementById('fuelModalTitle').textContent = 'Log fuel';
    document.getElementById('fuelForm').reset();
    document.getElementById('editFuelId').value = '';
    _fuelVehicleOptions(vehicleId || (usable.length === 1 ? usable[0].id : ''));
    document.getElementById('fuelDate').value = toISODate();
    _fuelPhotoData = ''; _fuelPhotoDirty = false; _fuelPhotoLoading = false;
    setFuelPhotoPreview();
    updateFuelKmHint();
    _openFuelModal();
}

function editFuelLog(id) {
    if (!requireEdit('warehouse')) return;
    const r = fuelLogs.find(x => x.id === id);
    if (!r) return;
    document.getElementById('fuelModalTitle').textContent = 'Edit fuel record';
    document.getElementById('editFuelId').value = r.id;
    _fuelVehicleOptions(r.vehicleId);
    document.getElementById('fuelDate').value = r.date || '';
    document.getElementById('fuelLiters').value = r.liters != null ? r.liters : '';
    document.getElementById('fuelKm').value = r.km != null ? r.km : '';
    document.getElementById('fuelNote').value = r.note || '';
    _fuelPhotoData = ''; _fuelPhotoDirty = false; _fuelPhotoLoading = !!r.hasPhoto;
    setFuelPhotoPreview();
    updateFuelKmHint();
    _openFuelModal();
    if (_fuelPhotoLoading) {
        const gen = _fuelFormGen;
        loadFuelPhoto(id).then(photo => {
            if (gen !== _fuelFormGen) return;
            _fuelPhotoLoading = false;
            if (!_fuelPhotoDirty) _fuelPhotoData = photo;
            setFuelPhotoPreview();
        }).catch(err => {
            console.error('[fuel] photo load failed:', err);
            if (gen !== _fuelFormGen) return;
            _fuelPhotoLoading = false;
            setFuelPhotoPreview();
            showToast('Existing receipt photo failed to load — it is still saved', 'warning');
        });
    }
}

function closeFuelModal(force) {
    const m = document.getElementById('fuelModal');
    const open = m.classList.contains('open');
    if (!force && open && _fuelPhotoDirty) {
        if (!confirm(_fuelPhotoData ? 'The receipt photo is not saved yet and will be lost. Close anyway?'
                                    : 'The photo change is not saved yet. Close anyway?')) return;
    } else if (!force && open && !okToDiscardTyping('fuelForm')) {
        return;
    }
    _fuelFormGen++;
    _fuelPhotoBusy = 0;
    m.classList.remove('open');
}

async function handleFuelPhotoChange(event) {
    const file = event.target.files && event.target.files[0];
    event.target.value = '';
    if (!file) return;
    if (!file.type.startsWith('image/')) { showToast('The file must be an image (photo)', 'warning'); return; }
    const gen = _fuelFormGen;
    _fuelPhotoBusy++;
    try {
        const data = await compressImageToDataURL(file);
        if (gen !== _fuelFormGen || !document.getElementById('fuelModal').classList.contains('open')) return;
        _fuelPhotoData = data; _fuelPhotoDirty = true; _fuelPhotoLoading = false;
        setFuelPhotoPreview();
    } catch (err) {
        showToast(err.message || 'Failed to process the photo', 'error');
    } finally {
        if (gen === _fuelFormGen) _fuelPhotoBusy = Math.max(0, _fuelPhotoBusy - 1);
    }
}

function setFuelPhotoPreview() {
    const wrap = document.getElementById('fuelPhotoPreviewWrap');
    const img = document.getElementById('fuelPhotoPreview');
    const loading = document.getElementById('fuelPhotoLoading');
    if (loading) loading.style.display = (_fuelPhotoLoading && !_fuelPhotoData) ? '' : 'none';
    if (!wrap || !img) return;
    if (_fuelPhotoData) { img.src = _fuelPhotoData; wrap.style.display = ''; }
    else { img.removeAttribute('src'); wrap.style.display = 'none'; }
}

function removeFuelPhoto() {
    _fuelPhotoData = ''; _fuelPhotoDirty = true; _fuelPhotoLoading = false;
    setFuelPhotoPreview();
}

async function loadFuelPhoto(id) {
    if (_fuelPhotoCache.get(id)) return _fuelPhotoCache.get(id);
    if (!window.cloud || typeof window.cloud.getFuelPhoto !== 'function') return '';
    const photo = await window.cloud.getFuelPhoto(id);
    if (photo && !_isWaitingPh(photo)) _fuelPhotoCache.set(id, photo);
    return photo;
}

async function openFuelPhoto(id, btn) {
    const r = fuelLogs.find(x => x.id === id);
    const v = r && vehicles.find(x => x.id === r.vehicleId);
    const original = btn ? btn.innerHTML : '';
    if (btn) { btn.disabled = true; btn.innerHTML = '<i class="fas fa-spinner fa-spin"></i>'; }
    let photo = '';
    try {
        photo = await loadFuelPhoto(id);
    } catch (err) {
        console.error('[fuel] photo load failed:', err);
        showToast(navigator.onLine ? 'Failed to load the receipt photo' : 'The photo needs a signal to load', 'error');
        return;
    } finally {
        if (btn) { btn.disabled = false; btn.innerHTML = original; }
    }
    if (!photo) { showToast('Photo not found', 'warning'); return; }
    openPhotoLightbox(photo, 0, { captions: [`Receipt · ${r ? r.date : ''}${v ? ' · ' + v.plate : ''}`] });
}

// Why a receipt photo cannot be sent from here right now, or ''.
function fuelPhotoBlocker() {
    if (!window.cloud?.isReady) return 'Not connected yet — the receipt photo cannot be sent. Try again in a moment';
    if (typeof window.cloud.saveFuelPhoto !== 'function') return 'Reload the page — an old version is still active and cannot send the photo';
    return '';
}

// recordP: the record's own write. A photo refused along with its record
// says nothing — the "Not saved" notice covers both, and reopening sends the
// photo again.
function _sendFuelPhoto(recId, photo, recordP) {
    if (photo && !_isWaitingPh(photo)) _fuelPhotoCache.set(recId, photo); else _fuelPhotoCache.delete(recId);
    if (suppressCloudWrites || !window.cloud?.isReady) return;
    const call = photo ? cloudCall('saveFuelPhoto', recId, photo) : cloudCall('deleteFuelPhoto', recId);
    Promise.resolve(call).catch(err => {
        console.error('[fuel] photo save failed:', err);
        if (err && err.code === 'permission-denied') showWarehouseRulesBanner('saving a fuel receipt photo');
        Promise.resolve(recordP).then(
            () => showToast(photo ? 'Record saved, but the receipt photo failed to send' : 'Record saved, but removing the photo failed', 'error'),
            () => {});
    });
}

function saveFuelLog(event) {
    event.preventDefault();
    if (!requireEdit('warehouse')) return;
    if (_fuelPhotoBusy > 0) { showToast('The photo is still being processed — save again in a moment', 'warning'); return; }
    const id = document.getElementById('editFuelId').value;
    const vehicleId = document.getElementById('fuelVehicle').value;
    const v = vehicles.find(x => x.id === vehicleId);
    if (!v) { showToast('Pick a vehicle', 'warning'); return; }
    const date = document.getElementById('fuelDate').value;
    if (!date) { showToast('Fill in the date', 'warning'); return; }
    if (date > toISODate()) { showToast('The date is in the future', 'warning'); return; }
    const litRaw = document.getElementById('fuelLiters').value;
    const liters = parseLiters(litRaw);
    if (!isFinite(liters)) { showToast('Liters must be a number like 3.5 or 3,5', 'warning'); return; }
    if (!(liters > 0)) { showToast('Liters must be more than 0', 'warning'); return; }
    const km = parseKm(document.getElementById('fuelKm').value);
    if (!isFinite(km)) { showToast('Fill in the odometer as a whole number of km, e.g. 9012', 'warning'); return; }
    if (_fuelPhotoDirty && _fuelPhotoData) {
        const block = fuelPhotoBlocker();
        if (block) { showToast(block, 'warning'); return; }
    }
    const existing = id ? fuelLogs.find(r => r.id === id) : null;
    // Asked about, not refused: it may be this record that is right and an
    // earlier one that was mistyped. Worked out in date order, so editing an
    // older record (a note, a late photo) asks nothing.
    const p = _fuelPreview({ id: id || '__new__', vehicleId, date, km: Math.round(km), liters, createdAt: existing ? existing.createdAt : Date.now() });
    if (date < (v.handoverDate || '')) {
        if (!confirm(`The date is before the handover (${v.handoverDate} at ${fmtKm(v.startKm)}).${p.me.flags.includes('back') ? ' It will be marked to check.' : ''}\n\nSave anyway?`)) return;
    } else if (p.me.flags.includes('back')) {
        if (!confirm(`The odometer ${fmtKm(km)} is LOWER than the reading before it, ${fmtKm(p.me.prevKm)}${p.me.prevDate ? ' on ' + p.me.prevDate : ''}.\n\nSave anyway? It will be marked to check.`)) return;
    } else {
        const sameDay = _fuelSameDayHigher(id || '__new__', vehicleId, date, km);
        if (sameDay && !confirm(`There is already a fill on ${date} at ${fmtKm(sameDay.km)}. Was ${fmtKm(km)} an earlier fill that day?\n\nSave anyway?`)) return;
    }
    if (p.newlyFlagged.length && !confirm(`The odometer ${fmtKm(km)} is HIGHER than the later reading ${fmtKm(p.newlyFlagged[0].km)} on ${p.newlyFlagged[0].rec.date}, which would then be marked to check.\n\nSave anyway?`)) return;
    if (p.me.distance != null && p.me.distance > FUEL_BIG_JUMP_KM && !confirm(`${fmtKm(p.me.distance)} since the reading before (${fmtKm(p.me.prevKm)}). Is the odometer ${fmtKm(km)} right?`)) return;
    // A typo in liters (an extra digit) is the other common mistake.
    const maxBefore = fuelLogs.filter(r => r.vehicleId === vehicleId && r.id !== id).reduce((m, r) => Math.max(m, Number(r.liters) || 0), 0);
    const tankish = v.type === 'Motorbike' ? 10 : 80;
    if ((liters > tankish || (maxBefore > 0 && liters > maxBefore * 2.5)) &&
        !confirm(`${fmtLiters(liters)} is a lot for one refuel of ${v.plate}${maxBefore ? ` (largest so far ${fmtLiters(maxBefore)})` : ''}. Is it right?`)) return;

    const rec = {
        id: id || generateFuelId(),
        vehicleId,
        vehiclePlate: v.plate || '',
        date,
        liters: Math.round(liters * 100) / 100,
        km: Math.round(km),
        hasPhoto: _fuelPhotoDirty ? !!_fuelPhotoData : !!(existing && existing.hasPhoto),
        note: (document.getElementById('fuelNote').value || '').trim(),
        createdAt: existing ? (existing.createdAt || Date.now()) : Date.now(),
        createdBy: existing ? (existing.createdBy || '') : ((currentUser && currentUser.email) || ''),
        updatedAt: Date.now()
    };
    // The photo goes before the record, so no device sees the record point at
    // a photo the server does not have yet. A removal goes after.
    // Its result is only known later; the photo's failure message waits for it.
    let recordDone;
    const recordP = new Promise((res, rej) => { recordDone = { res, rej }; });
    recordP.catch(() => {});
    if (_fuelPhotoDirty && _fuelPhotoData) _sendFuelPhoto(rec.id, _fuelPhotoData, recordP);
    // Kept in case the server refuses: the "Not saved" notice reopens it.
    const snap = { vals: captureFormState('fuelForm'), photo: _fuelPhotoDirty ? _fuelPhotoData : null };
    const idx = fuelLogs.findIndex(r => r.id === rec.id);
    if (idx === -1) fuelLogs.push(rec); else fuelLogs[idx] = rec;
    cloudWrite(
        { action: existing ? 'update' : 'create', unitName: `[Vehicle] ${v.plate}`, field: 'Fuel',
          before: existing ? `${existing.date} · ${fmtLiters(existing.liters)} at ${fmtKm(existing.km)}` : '',
          after: `${rec.date} · ${fmtLiters(rec.liters)} at ${fmtKm(rec.km)}` },
        Promise.resolve(cloudCall('saveFuelLog', rec)).then(v => { recordDone.res(); return v; }, e => { recordDone.rej(e); throw e; }),
        existing ? 'Fuel record updated' : 'Fuel logged',
        err => {
            console.error('[fuel] save failed:', err);
            // Deleted here before the server refused it: that delete must not
            // bring back a record the server never had.
            if (!existing) _refusedCreates.add('fuel:' + rec.id);
            if (err && err.code === 'permission-denied') showWarehouseRulesBanner('saving a fuel record');
            // Shown at once, so taken back at once — unless a snapshot has
            // already replaced it with what the server holds.
            const i = fuelLogs.findIndex(r => r.id === rec.id);
            if (i !== -1 && fuelLogs[i] === rec) { if (existing) fuelLogs[i] = existing; else fuelLogs.splice(i, 1); }
            renderVehicleView();
            rememberUnsent(`fuel record — ${v.plate}, ${rec.date}`, err, () => _reopenFuel(snap));
        }
    );
    if (_fuelPhotoDirty && !_fuelPhotoData && existing && existing.hasPhoto) _sendFuelPhoto(rec.id, '', recordP);
    closeFuelModal(true);
    renderVehicleView();
}

function _reopenFuel(snap) {
    const m = document.getElementById('fuelModal');
    // The notice sits above the dialog: another refuel may be half typed.
    if (m.classList.contains('open')) {
        closeFuelModal();
        if (m.classList.contains('open')) return false;
    }
    const id = snap.vals.editFuelId;
    if (id && fuelLogs.some(r => r.id === id)) editFuelLog(id); else showFuelForm(snap.vals.fuelVehicle);
    if (!m.classList.contains('open')) return false;
    applyFormState(snap.vals);
    if (snap.photo != null) { _fuelPhotoData = snap.photo || ''; _fuelPhotoDirty = true; _fuelPhotoLoading = false; setFuelPhotoPreview(); }
    updateFuelKmHint();
    _formReopened.add('fuelForm');
    return true;
}

function deleteFuelLog(id) {
    if (!requireEdit('warehouse')) return;
    const r = fuelLogs.find(x => x.id === id);
    if (!r) return;
    const v = vehicles.find(x => x.id === r.vehicleId);
    const plate = v ? v.plate : (r.vehiclePlate || '');
    if (!confirm(`Delete the fuel record of ${plate} on ${r.date} (${fmtLiters(r.liters)} at ${fmtKm(r.km)})?`)) return;
    fuelLogs = fuelLogs.filter(x => x.id !== id);
    const deleting = cloudCall('deleteFuelLog', id);
    cloudWrite({ action: 'delete', unitName: `[Vehicle] ${plate}`, field: 'Fuel', before: `${r.date} · ${fmtLiters(r.liters)} at ${fmtKm(r.km)}`, after: '' },
        deleting, 'Fuel record deleted',
        err => {
            console.error('[fuel] delete failed:', err);
            showToast('Failed to delete the fuel record', 'error');
            if (_refusedCreates.delete('fuel:' + id)) return;
            if (!fuelLogs.some(x => x.id === id)) { fuelLogs.push(r); renderVehicleView(); }
        });
    // Queued right behind the record's delete (same area, same rules), so it
    // also goes out when the phone is offline and closed before the ack.
    if (r.hasPhoto) { _fuelPhotoCache.delete(id); _dropPhotoDoc('deleteFuelPhoto', id); }
    renderVehicleView();
}

function exportFuelCSV() {
    if (!canCsv('export')) return;
    const rows = getFilteredFuelRows().slice().reverse();
    if (!rows.length) { showToast('No fuel records to export', 'warning'); return; }
    const headers = ['No', 'Date', 'Vehicle', 'Brand', 'Model', 'Odometer (km)', 'Distance (km)', 'Liters', 'km/L (estimate)', 'To check', 'Receipt photo', 'Notes'];
    const body = rows.map((x, i) => [
        i + 1, x.rec.date || '', x.vehicle ? x.vehicle.plate : (x.rec.vehiclePlate || ''),
        x.vehicle ? x.vehicle.brand || '' : '', x.vehicle ? x.vehicle.model || '' : '',
        x.km, x.distance != null ? x.distance : '', x.liters, x.kmPerL != null ? Math.round(x.kmPerL * 10) / 10 : '',
        x.flags.map(f => FUEL_FLAG_TEXT[f] || f).join('; '), x.rec.hasPhoto ? 'Yes' : '', x.rec.note || ''
    ]);
    const blob = new Blob(['﻿' + toCSV(headers, body)], { type: 'text/csv;charset=utf-8;' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `fuel_log_${toISODate()}.csv`;
    a.click();
    URL.revokeObjectURL(url);
    showToast(`Exported ${rows.length} fuel record(s) to CSV`, 'success');
}

__otPartLoaded('vehicles');
