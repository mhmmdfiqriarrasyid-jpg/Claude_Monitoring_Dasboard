// @part units-edit — Edit units page
// ============================================================
// EDIT UNITS PAGE
// ============================================================

function updateEditCount() {
    const el = document.getElementById('editUnitCount');
    if (!el) return;
    // Unchanged until heavy equipment exists.
    if (!hasHeavyUnits()) { el.textContent = `${globalData.length} unit(s) in database`; return; }
    const g = effectiveEditGroup();
    el.textContent = `${unitsOfGroup(globalData, g).length} ${groupDef(g).label} · ${globalData.length} unit(s) in database`;
}

function toggleImportPanel() {
    document.getElementById('importPanel').classList.toggle('open');
}

function handleEditCSVImport(file) {
    if (!canCsv('full')) return;
    if (!requireEdit('editUnits')) return;
    showLoading(true);
    parseTableFile(file, {
        header: true,
        skipEmptyLines: true,
        complete: result => {
            const tab = effectiveEditGroup();
            const { valid, rejected, groupWarnings } = processData(result.data,
                { fallbackGroup: tab, fileGroup: inferCsvGroup(result.meta && result.meta.fields) });

            // Split rows into brand-new units vs updates to existing SNs
            const existingSNs = new Set(globalData.map(d => (d.sn || '').toLowerCase()).filter(Boolean));
            const newUnits = [];
            const updateCandidates = [];
            valid.forEach(u => {
                if (existingSNs.has((u.sn || '').toLowerCase())) updateCandidates.push(u);
                else newUnits.push(u);
            });

            // Asked BEFORE anything is written: new units about to land in the
            // group other than the open tab. Cancel aborts the whole import.
            const offTab = newUnits.filter(u => u.unitGroup !== tab);
            if (offTab.length && !confirm(
                `${offTab.length} new unit(s) will be added as ${groupDef(otherGroup(tab).key).label}, not ${groupDef(tab).label}. Continue?\n\n` +
                `Cancel = cancel the whole import (nothing is written).`)) {
                showLoading(false);
                document.getElementById('importPanel').classList.remove('open');
                showToast('Import cancelled — nothing was written', 'info');
                return;
            }
            const notes = [];
            // Implements list: the list's spelling, or nothing. A new unit
            // lands with no implement; an update leaves the old one.
            if (implementListActive()) valid.forEach(u => {
                if (unitGroupOf(u) !== 'tractor' || !u.implement) return;
                const r = checkImplementValue(u.implement, null);
                if (r.ok) { u.implement = r.value; return; }
                notes.push({ name: u.name, sn: u.sn, reason: `Implement "${r.value}" is not in the Implements list — `
                    + (existingSNs.has((u.sn || '').toLowerCase()) ? 'left unchanged' : 'left empty') });
                u.implement = '';
            });
            if (masterListActive('heavyBrand')) valid.forEach(u => {
                if (unitGroupOf(u) !== 'heavy' || !u.brand) return;
                const r = checkMasterValue('heavyBrand', u.brand, null);
                if (r.ok) { u.brand = r.value; return; }
                notes.push({ name: u.name, sn: u.sn, reason: `Brand "${r.value}" is not in the Heavy Equipment Brand list — `
                    + (existingSNs.has((u.sn || '').toLowerCase()) ? 'left unchanged' : 'left empty') });
                delete u.brand;
            });
            if (masterListActive('site')) valid.forEach(u => {
                if (!u.site) return;
                const r = checkMasterValue('site', u.site, null);
                if (r.ok) { u.site = r.value; return; }
                notes.push({ name: u.name, sn: u.sn, reason: `Site "${r.value}" is not in the Site list — `
                    + (existingSNs.has((u.sn || '').toLowerCase()) ? 'left unchanged' : 'left empty') });
                u.site = '';
            });
            groupWarnings.forEach(w => notes.push({ name: w.name, sn: w.sn,
                reason: `Unknown Unit Group "${w.value}" — read as ${groupDef(w.group || tab).label}` }));
            valid.forEach(u => {
                const g = unitGroupOf(u);
                // Tractor sheets keep their own "Nomor Lambung" and "Jenis
                // Alat" columns (see inferCsvGroup). Dropping them is right;
                // calling it a mistake on every row is not.
                const ignored = otherGroup(g).onlyFields.filter(f => !sameStoredValue(u[f], ''))
                    .filter(f => !(g === 'tractor' && CSV_SHARED_HEADER_FIELDS.includes(f)));
                if (ignored.length) notes.push({ name: u.name, sn: u.sn,
                    reason: `column(s) ${ignored.join(', ')} ignored: not used by ${groupDef(g).shortLabel}` });
            });
            const blank = newUnits.filter(u => u.unitGroup === 'heavy' && HEAVY_COMPONENT_KEYS.every(k => sameStoredValue(u[k], ''))).length;
            if (blank) notes.push({ name: `${blank} unit`, sn: '-',
                reason: `${UNIT_GROUPS.heavy.shortLabel} with no component status — counted as having issues until filled in` });

            let updateResult = { updated: 0, unchanged: 0, failed: [] };
            let updatesAsSkipped = [];
            if (updateCandidates.length > 0) {
                const bySn = new Map(globalData.map(u => [(u.sn || '').toLowerCase(), u]));
                const goodHeld = updateCandidates.filter(p => {
                    const u = bySn.get((p.sn || '').toLowerCase());
                    if (!u || !isHeavy(u)) return false;
                    return ['status', ...HEAVY_COMPONENT_KEYS].some(f => {
                        const v = p[f];
                        return v !== undefined && v !== null && String(v).trim() !== '' && !sameStoredValue(v, u[f])
                            && isGood(v) && !isGood(u[f]) && openDamageHolders(u, f).length > 0;
                    });
                }).length;
                const doUpdate = confirm(
                    `${updateCandidates.length} unit(s) with the same Serial Number already exist in the database.\n\n` +
                    (goodHeld ? `${goodHeld} heavy unit(s) would be set Good (status or a component) while damage records still hold them in Breakdown — those records stay open.\n\n` : '') +
                    `OK = UPDATE the fields filled in the CSV\n` +
                    `Cancel = SKIP (only add new units)`
                );
                if (doUpdate) {
                    updateResult = bulkUpdateUnitsFromCSV(updateCandidates);
                } else {
                    updatesAsSkipped = updateCandidates.map(u => ({ name: u.name, sn: u.sn, reason: 'Duplicate serial number' }));
                }
            }

            const { added, skipped, skippedDetails } = addUnits(newUnits);
            showImportReport({
                total: result.data.length, added,
                skipped: skipped + updatesAsSkipped.length,
                skippedDetails: [...skippedDetails, ...updatesAsSkipped],
                rejected,
                updated: updateResult.updated,
                unchanged: updateResult.unchanged,
                updateFailed: updateResult.failed,
                notes
            });
            renderEditTable();
            showLoading(false);
            document.getElementById('importPanel').classList.remove('open');
        },
        error: err => {
            showToast('Failed to read CSV: ' + err.message, 'error');
            showLoading(false);
        }
    });
}

// `notes` carries the unit-group warnings (unknown Unit Group values, columns
// of the other group that were ignored, heavy units with no component status).
// A tractor CSV produces none, so its toast and report are unchanged.
function showImportReport({ total, added, skipped, skippedDetails, rejected, updated = 0, unchanged = 0, updateFailed = [], notes = [] }) {
    const hasIssues = skipped > 0 || rejected.length > 0 || updateFailed.length > 0 || notes.length > 0;
    const type = (added > 0 || updated > 0) ? (hasIssues ? 'warning' : 'success') : 'warning';

    const parts = [`${added} added`];
    if (updated > 0) parts.push(`${updated} updated`);
    if (unchanged > 0) parts.push(`${unchanged} unchanged`);
    if (skipped > 0) parts.push(`${skipped} duplicate(s) skipped`);
    if (rejected.length > 0) parts.push(`${rejected.length} rejected`);
    if (updateFailed.length > 0) parts.push(`${updateFailed.length} update failed`);
    const summary = parts.join(' · ');
    showToast(`Import: ${summary} (from ${total} rows)`, type);

    if (!hasIssues) return;

    const rows = [
        ...skippedDetails.map(d => `<tr><td>${escapeHtml(d.name || '-')}</td><td style="font-family:monospace">${escapeHtml(d.sn || '-')}</td><td>${escapeHtml(d.reason)}</td></tr>`),
        ...updateFailed.map(f => `<tr><td>-</td><td style="font-family:monospace">${escapeHtml(f.sn || '-')}</td><td>${escapeHtml(f.reason)}</td></tr>`),
        ...rejected.map(r => `<tr><td>${escapeHtml(r.name || '-')}</td><td>Row ${r.row}</td><td>${escapeHtml(r.reason)}</td></tr>`),
        ...notes.map(n => `<tr><td>${escapeHtml(n.name || '-')}</td><td style="font-family:monospace">${escapeHtml(n.sn || '-')}</td><td>${escapeHtml(n.reason)}</td></tr>`)
    ].join('');

    document.getElementById('importReportBody').innerHTML = rows;
    document.getElementById('importReportSummary').textContent = summary;
    document.getElementById('importReportModal').classList.add('open');
}

// A restore used to end with one toast naming the collections it had written.
// Anything absent from the file produced no line at all, so a v3 backup looked
// like a complete restore. This lists every collection the app knows about,
// including the ones that were not in the file and the ones skipped for lack
// of rights — the two outcomes people most need to see.
function showRestoreReport(rows, version, merge) {
    const missing = rows.filter(r => r.note === 'not in this file').length;
    const done = rows.filter(r => /^(merged|replaced)/.test(r.note)).length;
    const summary = `${done} collection(s) ${merge ? 'merged' : 'replaced'}`
        + (missing ? ` · ${missing} collection(s) not in this file` : '');

    const excluded = BACKUP_EXCLUDED.map(e =>
        `<tr><td>${escapeHtml(e.label)}</td><td>—</td><td>never backed up — ${escapeHtml(e.why)}</td></tr>`).join('');
    const body = rows.map(r =>
        `<tr><td data-label="Collection">${escapeHtml(r.label)}</td>`
        + `<td data-label="Count">${escapeHtml(String(r.count))}</td>`
        + `<td data-label="Details">${escapeHtml(r.note)}</td></tr>`).join('');

    const note = document.getElementById('restoreReportNote');
    if (note) {
        note.innerHTML = version < 4
            ? `<strong>Old backup (v${version || '?'}).</strong> This file was made before Team and Inventory data were included in backups, so that data is not in it and was not changed at all.`
            : '';
        note.style.display = version < 4 ? '' : 'none';
    }
    const sum = document.getElementById('restoreReportSummary');
    if (sum) sum.textContent = summary;
    const tbody = document.getElementById('restoreReportBody');
    if (tbody) tbody.innerHTML = body + excluded;
    const modal = document.getElementById('restoreReportModal');
    if (modal) modal.classList.add('open');
    else showToast(summary, missing ? 'warning' : 'success');
}

// ---- Auto backup ring ----
// writeAutoBackup() has pushed a full copy of the units array into
// localStorage on every save since the first version, keeping three. Nothing
// in the repo ever read it: the quota — the same quota the damage photos were
// moved out of — was paying for three rollback points nobody could reach.
// These three functions are that missing half.
function readAutoBackups() {
    try {
        const ring = JSON.parse(localStorage.getItem(BACKUP_RING_KEY) || '[]');
        return Array.isArray(ring) ? ring.slice().reverse() : [];   // newest first
    } catch (e) { return []; }
}

function showAutoBackups() {
    if (!isOwner || !isOwner()) { showToast('Only the owner can restore automatic backups', 'warning'); return; }
    const ring = readAutoBackups();
    const list = document.getElementById('autoBackupList');
    if (list) {
        list.innerHTML = ring.length === 0
            ? '<li style="color:var(--text-secondary);padding:8px 0">No automatic backups on this device yet.</li>'
            : ring.map((b, i) => {
                const when = b.at ? new Date(b.at).toLocaleString('en-GB',
                    { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' }) : '—';
                return `<li>
                    <span><strong>${escapeHtml(when)}</strong>
                        <span style="color:var(--text-secondary)"> · ${Number(b.count) || 0} units</span></span>
                    <button class="btn btn-secondary btn-sm" onclick="restoreAutoBackup(${i})">
                        <i class="fas fa-rotate-left"></i> Restore</button>
                </li>`;
            }).join('');
    }
    document.getElementById('autoBackupModal').classList.add('open');
}

// ---- Server backups (2.35.0, owner) ----
// Made every night by the dailyMaintenance function (functions/backup.js):
// one file per collection under backups/<date>/ in Cloud Storage. Listed,
// started by hand and restored through the serverBackups callable. A restore
// adds the records a collection is missing; it never overwrites.
const SB_LABELS = { units: 'Units', implements: 'Implements', damageRecords: 'Damage records', workLogs: 'Daily Reports', workLogPhotos: 'Daily Report photo lists',
    tickets: 'Tickets', otJobs: 'Jobs & activities', projects: 'Projects', purchaseRequests: 'Purchase requests', stockItems: 'Stock items', devices: 'Inventory devices',
    inspections: 'Inspection reports', teamMembers: 'Team members', shifts: 'Shift schedule', leaveRequests: 'Leave / sick', users: 'Accounts & access', history: 'Audit history' };
let _sbOpen = '';
const _sbSize = n => n >= 1048576 ? `${(n / 1048576).toFixed(1)} MB` : `${Math.max(1, Math.round((n || 0) / 1024))} KB`;
function _sbCall(data, ms) { return window.cloud.callFunction('serverBackups', data, ms || 120000); }
function _sbError(err) {
    const code = String((err && err.code) || '');
    return /not-found/.test(code) && !/functions\/not-found/.test(code) ? 'That backup is no longer there'
        : /unavailable|deadline|internal|functions\/not-found/.test(code) ? 'The server backup function is not deployed yet, or did not answer — deploy the Cloud Functions (functions/README.md)'
        : /permission-denied|unauthenticated/.test(code) ? 'Only the owner can use server backups'
        : 'The server did not answer — try again';
}
async function showServerBackups() {
    if (!isOwner()) { showToast('Only the owner can open server backups', 'warning'); return; }
    document.getElementById('serverBackupModal').classList.add('open');
    _sbOpen = '';
    const status = document.getElementById('sbStatus'), body = document.getElementById('sbBody');
    status.innerHTML = '<span class="adm-muted"><i class="fas fa-spinner fa-spin" aria-hidden="true"></i> Reading the backups…</span>';
    body.innerHTML = '';
    if (!window.cloud || !window.cloud.callFunction) { status.textContent = 'Server backups need the cloud connection.'; return; }
    try {
        renderServerBackups(await _sbCall({ action: 'list' }));
    } catch (err) {
        console.warn('[backup] list failed:', err);
        status.innerHTML = `<span class="sb-bad"><i class="fas fa-triangle-exclamation" aria-hidden="true"></i> ${escapeHtml(_sbError(err))}</span>`;
    }
}
function renderServerBackups(r) {
    const status = document.getElementById('sbStatus'), body = document.getElementById('sbBody');
    const last = r && r.last, dates = (r && r.dates) || [];
    const today = toISODate(), yesterday = addDaysISO(today, -1);
    if (!last || !last.date) status.innerHTML = '<span class="sb-warn"><i class="fas fa-circle-info" aria-hidden="true"></i> No backup has been made yet. The first one runs tonight at 02:00 — or press <b>Back up now</b>.</span>';
    else {
        const fresh = last.date >= yesterday && last.result !== 'failed';
        status.innerHTML = `<span class="${fresh ? 'sb-ok' : 'sb-bad'}"><i class="fas fa-${fresh ? 'circle-check' : 'triangle-exclamation'}" aria-hidden="true"></i>
            Last backup <b>${escapeHtml(last.date)}</b>${last.at ? ' at ' + escapeHtml(new Date(last.at).toLocaleTimeString('en-GB', { hour: '2-digit', minute: '2-digit' })) : ''}
            · ${Number(last.docs || 0).toLocaleString('en-US')} records in ${Number(last.collections) || 0} collections · ${_sbSize(last.bytes)}${
            last.result === 'failed' ? ' — <b>the last run failed</b>' : fresh ? '' : ' — <b>older than a day: check the Cloud Functions</b>'}</span>`;
    }
    body.innerHTML = dates.length ? `<ul class="sb-list">${dates.map(d => `<li class="sb-day" data-date="${escapeHtml(d)}">
            <button type="button" class="sb-day__head" onclick="toggleServerBackup(${jsArg(d)})" aria-expanded="false"><i class="fas fa-chevron-right" aria-hidden="true"></i>
                <b>${escapeHtml(d)}</b><span class="adm-sub" style="display:inline">${d === today ? 'today' : d === yesterday ? 'yesterday' : d.endsWith('-01') ? 'monthly copy' : ''}</span></button>
            <div class="sb-day__body" hidden></div></li>`).join('')}</ul>` : '';
}
async function toggleServerBackup(date) {
    const li = document.querySelector(`.sb-day[data-date="${date}"]`);
    if (!li) return;
    const box = li.querySelector('.sb-day__body'), head = li.querySelector('.sb-day__head');
    const open = box.hidden;
    box.hidden = !open; head.setAttribute('aria-expanded', String(open)); li.classList.toggle('is-open', open);
    if (!open || box.dataset.loaded) return;
    box.innerHTML = '<span class="adm-muted"><i class="fas fa-spinner fa-spin" aria-hidden="true"></i> Reading…</span>';
    try {
        const { manifest } = await _sbCall({ action: 'detail', date });
        if (!manifest) { box.innerHTML = '<span class="adm-muted">This backup has no contents list.</span>'; return; }
        box.dataset.loaded = '1';
        box.innerHTML = `<table class="sb-table"><thead><tr><th>Collection</th><th class="num">Records</th><th class="num">Size</th><th></th></tr></thead><tbody>${
            manifest.collections.map(c => `<tr><td><b>${escapeHtml(SB_LABELS[c.name] || c.name)}</b>${SB_LABELS[c.name] ? `<span class="adm-sub">${escapeHtml(c.name)}</span>` : ''}</td>
                <td class="num">${Number(c.docs).toLocaleString('en-US')}</td><td class="num">${_sbSize(c.bytes)}</td>
                <td class="sb-acts"><button type="button" class="btn btn-secondary btn-sm" title="Download this collection (JSON, gzip)" aria-label="Download ${escapeHtml(c.name)}" onclick="downloadServerBackup(${jsArg(date)}, ${jsArg(c.name)})"><i class="fas fa-download" aria-hidden="true"></i></button>
                ${c.name === 'users' ? '<span class="adm-sub" title="Accounts and access are managed on the Users page">not restorable</span>'
                    : `<button type="button" class="btn btn-secondary btn-sm" onclick="restoreServerBackup(${jsArg(date)}, ${jsArg(c.name)}, this)"><i class="fas fa-rotate-left" aria-hidden="true"></i> Restore missing</button>`}</td></tr>`).join('')}</tbody></table>`;
    } catch (err) {
        console.warn('[backup] detail failed:', err);
        box.innerHTML = `<span class="sb-bad">${escapeHtml(_sbError(err))}</span>`;
    }
}
async function serverBackupNow() {
    if (!isOwner()) return;
    const btn = document.getElementById('sbNowBtn');
    btn.disabled = true;
    showToast('Backing up the database — this can take a minute…', 'info');
    try {
        const r = await _sbCall({ action: 'now' }, 540000);
        logEvent({ action: 'backup', unitName: '[Server backup]', field: r.date, before: '', after: `${r.docs} records in ${r.collections} collections` });
        showToast(`Backup made: ${Number(r.docs).toLocaleString('en-US')} records`, 'success');
        renderServerBackups(await _sbCall({ action: 'list' }));
    } catch (err) {
        console.warn('[backup] now failed:', err);
        showToast(_sbError(err), 'error');
    } finally { btn.disabled = false; }
}
async function restoreServerBackup(date, name, btn) {
    if (!isOwner()) return;
    const label = SB_LABELS[name] || name;
    if (!confirm(`Restore the missing ${label} from the backup of ${date}?\n\nOnly records that do not exist now are added. Records that exist — also ones changed since — stay exactly as they are.`)) return;
    if (btn) btn.disabled = true;
    try {
        const r = await _sbCall({ action: 'restore', date, collection: name }, 540000);
        logEvent({ action: 'restore', unitName: `[Server backup] ${label}`, field: date, before: '', after: `${r.added} missing record(s) added, ${r.kept} already there` });
        showToast(r.added ? `${r.added} ${label} record(s) restored — ${r.kept} were already there` : `Nothing missing: all ${r.kept} ${label} records are there`, r.added ? 'success' : 'info');
    } catch (err) {
        console.warn('[backup] restore failed:', err);
        showToast(/failed-precondition/.test(String(err && err.code)) ? 'This collection cannot be restored from a file' : _sbError(err), 'error');
    } finally { if (btn) btn.disabled = false; }
}
async function downloadServerBackup(date, name) {
    try {
        const url = await window.cloud.serverBackupUrl(date, name);
        const a = document.createElement('a');
        a.href = url; a.download = `${name}_${date}.json.gz`; a.target = '_blank'; a.rel = 'noopener';
        document.body.appendChild(a); a.click(); a.remove();
    } catch (err) {
        console.warn('[backup] download failed:', err);
        showToast(/unauthorized/.test(String(err && err.code)) ? 'Downloading needs the new storage.rules — publish them first' : 'The file could not be opened', 'error');
    }
}
function closeServerBackups() { document.getElementById('serverBackupModal').classList.remove('open'); }

function closeAutoBackups() {
    document.getElementById('autoBackupModal').classList.remove('open');
}

// Goes through the same cloud-mirrored replace as a file restore. A local-only
// rollback would be undone by the next units snapshot, and the units it
// removed would come straight back.
// A unit's group never changes, so a backup copy and the live copy of the
// same id always agree on it — unless something went wrong. A REPLACE restore
// that would change a live unit's group is refused before anything is written:
// the write is set(merge:true), so the old group would come back alongside
// fields of the new one.
// opts.auto: the rollback ring, which is this device's own earlier state.
function _refuseCrossGroupRestore(units, opts) {
    const auto = !!(opts && opts.auto);
    // A group this version cannot read, coming in from a FILE, would land as a
    // tractor that is not one — and GANTI writes every row, so refuse before
    // anything moves. GABUNG goes through addUnits, which skips such rows and
    // names them. The rollback ring is exempt: every entry is a copy of what
    // was live, so refusing it would make rollback impossible for as long as
    // one such unit exists — and a restored one is fenced exactly like a live
    // one (guardUnitFields, Periksa Data → Tetapkan kelompok).
    const unreadable = auto ? [] : (units || []).filter(hasUnreadableGroup);
    if (unreadable.length) {
        const kinds = [...new Set(unreadable.map(u => String(u.unitGroup)))].slice(0, 3)
            .map(v => `"${v}"`).join(', ');
        showToast(`Restore cancelled: ${unreadable.length} unit(s) in the backup have an unknown group (${kinds}). `
            + `Change the value in the file to "tractor" or "heavy", or choose MERGE — those units will be skipped.`, 'error');
        return true;
    }
    // Only two READABLE groups can conflict. A side whose group is unreadable
    // is not a group to protect: restoring over it (or back to it) changes
    // nothing the firewall does not already fence.
    const live = new Map(globalData.map(u => [u.id, u]));
    const conflicts = (units || []).filter(u => u && u.id && live.has(u.id)
        && !hasUnreadableGroup(u) && !hasUnreadableGroup(live.get(u.id))
        && unitGroupOf(live.get(u.id)) !== unitGroupOf(u));
    if (!conflicts.length) return false;
    showToast(`Restore cancelled: ${conflicts.length} unit(s) in the backup have a different group from the current data (same id). `
        + (auto ? 'Delete those units first, or restore from a backup file.' : 'Delete those units first, or choose MERGE.'), 'error');
    return true;
}

function restoreAutoBackup(index) {
    if (!isOwner || !isOwner()) return;
    if (!canWriteUnits('restore cadangan otomatis')) return;
    const ring = readAutoBackups();
    const entry = ring[index];
    if (!entry || !Array.isArray(entry.units)) { showToast('That backup cannot be read', 'error'); return; }

    if (_refuseCrossGroupRestore(entry.units, { auto: true })) return;
    const when = entry.at ? new Date(entry.at).toLocaleString('en-GB') : 'unknown time';
    if (!confirm(`Restore ${entry.units.length} unit(s) to their state at ${when}?\n\n`
        + `The ${globalData.length} current unit(s) will be replaced. Other data (damage, licenses, team, inventory) is not changed.`)) return;

    const previousIds = globalData.map(u => u.id);
    globalData = entry.units.map(u => ({ ...u, id: u.id || generateId(), unitGroup: storedUnitGroup(u) }));
    const keptIds = new Set(globalData.map(u => u.id));
    saveToStorage(globalData);
    cloudDeleteUnits(previousIds.filter(id => !keptIds.has(id)));
    cloudPushUnits(globalData);
    logEvent({ action: 'restore', unitName: '-', after: `${globalData.length} unit(s) restored from automatic backup (${when})` });
    closeAutoBackups();
    renderEditTable();
    filteredData = scopeDashUnits();
    updateDashboard(filteredData);
    showToast(`${globalData.length} unit(s) restored to their state at ${when}`, 'success');
}

function closeRestoreReport() {
    const m = document.getElementById('restoreReportModal');
    if (m) m.classList.remove('open');
}

function closeImportReport() {
    document.getElementById('importReportModal').classList.remove('open');
}

// ---- Edit Table ----
// Compute the rows shown in the Edit Units table — honors the search box,
// status/site filters and the active sort. Shared by renderEditTable() and
// the Export CSV button so both stay in sync.
// ---- Units per implement / work tool ----
// Agricultural units carry an implement, heavy units a work tool (Alat
// Kerja). The summary counts the open tab's units by that field, under the
// status and site filters but not the search box, and a row of it filters
// the table. Spellings that differ only in case or spacing count together.
//
// An implement reads "Type — Brand" (implementOptionLabel), so the summary
// counts per TYPE and lists the brands under each one: "Bed Ripper 2 —
// Gessner 1 · ISJ 1". Clicking the type filters every unit of that type,
// clicking a brand only that brand's. Work tools have no brand.
let editToolFilter = '';           // '' = all, TOOL_NONE = none set, typeKey, or typeKey + TOOL_SEP + brandKey
const TOOL_NONE = '__none__';
const TOOL_SEP = '\u0001';
let _toolSummaryOpen = false;
let editMissingFilter = '';        // a REQUIRED_UNIT_FIELDS key: only units missing it
// Key fields per group: what a unit needs for the summaries, the per-company
// split and the inspection list to be right.
const REQUIRED_UNIT_FIELDS = {
    tractor: ['model', 'implement', 'site', 'yearReceived'],
    heavy:   ['brand', 'model', 'machineType', 'assetCode', 'workTool', 'site', 'yearReceived']
};
const REQUIRED_FIELD_LABEL = {
    brand: 'brand', model: 'model', implement: 'implement', site: 'site', yearReceived: 'year received',
    machineType: 'machine type', assetCode: 'asset no.', workTool: 'work tool'
};

function toolFieldOf(g) { return g === 'heavy' ? 'workTool' : 'implement'; }
const _toolNorm = v => String(v || '').trim().replace(/\s+/g, ' ');

const _splitTool = raw => raw.split(/\s+[—–]\s+|\s+-\s+/).map(_toolNorm).filter(Boolean);

// How "brand-like" each name is: + each time it is the brand half of a
// unit's "Type — Brand", − each time it is the type half, and decisively so
// when the Implements database says. Used to recognise an old "Brand — Type"
// value written the other way round ("ISS — Final Cultivator").
function _knownImplementBrands() {
    const score = new Map();
    const add = (name, n) => { const k = _toolNorm(name).toLowerCase(); if (k) score.set(k, (score.get(k) || 0) + n); };
    globalImplements.forEach(i => { add(i.brand, 1000); add(i.equipmentType, -1000); });
    // Each distinct spelling counts once, so ten units sharing one reversed
    // value do not outvote the rest of the fleet.
    const pairs = new Set();
    new Set(globalData.map(u => _toolNorm(u && u.implement).toLowerCase())).forEach(raw => {
        const parts = _splitTool(raw);
        if (parts.length === 2) { add(parts[0], -1); add(parts[1], 1); pairs.add(parts[0] + '|' + parts[1]); }
    });
    score.pairs = pairs;
    return score;
}

// { type, brand } of one unit's implement / work tool. Prefers the
// Implements record the text refers to; otherwise splits "Type — Brand".
function toolPartsOf(u, g, brands) {
    const raw = _toolNorm(u && u[toolFieldOf(g)]);
    if (!raw) return { type: '', brand: '' };
    if (g === 'heavy') return { type: raw, brand: '' };
    const imp = matchImplementForUnit(raw);
    if (imp && _toolNorm(imp.equipmentType)) return { type: _toolNorm(imp.equipmentType), brand: _toolNorm(imp.brand) };
    const parts = _splitTool(raw);
    if (parts.length < 2) return { type: raw, brand: '' };
    let [type, brand] = [parts[0], parts.slice(1).join(' — ')];
    const known = brands || _knownImplementBrands();
    // Judged on the OTHER spellings only: "A — B" and "B — A" vote for
    // opposite answers about this very pair, so both are left out.
    const a = type.toLowerCase(), b = brand.toLowerCase();
    const pairs = known.pairs || new Set();
    const ab = pairs.has(a + '|' + b) ? 1 : 0, ba = pairs.has(b + '|' + a) ? 1 : 0;
    const scType = (known.get(a) || 0) + ab - ba;
    const scBrand = (known.get(b) || 0) - ab + ba;
    if (scType > 0 && scType > scBrand) [type, brand] = [brand, type];
    return { type, brand };
}

function toolKeyOf(u, g, brands) {
    const t = toolPartsOf(u, g, brands).type.toLowerCase();
    return t || TOOL_NONE;
}
function _toolFullKey(u, g, brands) {
    const p = toolPartsOf(u, g, brands);
    if (!p.type) return TOOL_NONE;
    return p.type.toLowerCase() + TOOL_SEP + p.brand.toLowerCase();
}
// Does unit u pass the summary filter?
function toolFilterMatch(u, g, filter, brands) {
    if (!filter) return true;
    return filter.includes(TOOL_SEP) ? _toolFullKey(u, g, brands) === filter : toolKeyOf(u, g, brands) === filter;
}

// Most common spelling wins as the label.
function _pickLabel(spellings) {
    return [...spellings.entries()].sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))[0][0];
}

function toolSummaryRows(g) {
    const statusVal = document.getElementById('editStatusFilter')?.value || '';
    const siteVal = document.getElementById('editSiteFilter')?.value || '';
    const units = unitsOfGroup(globalData, g)
        .filter(d => (!statusVal || d.status === statusVal) && (!siteVal || d.site === siteVal));
    const known = _knownImplementBrands();
    const map = new Map();
    units.forEach(u => {
        const p = toolPartsOf(u, g, known);
        const k = p.type ? p.type.toLowerCase() : TOOL_NONE;
        const cur = map.get(k) || { key: k, spell: new Map(), count: 0, brands: new Map() };
        cur.count++;
        if (p.type) {
            cur.spell.set(p.type, (cur.spell.get(p.type) || 0) + 1);
            const bk = p.brand.toLowerCase();
            const b = cur.brands.get(bk) || { key: k + TOOL_SEP + bk, spell: new Map(), count: 0, none: !p.brand };
            b.count++;
            if (p.brand) b.spell.set(p.brand, (b.spell.get(p.brand) || 0) + 1);
            cur.brands.set(bk, b);
        }
        map.set(k, cur);
    });
    const rows = [...map.values()].map(r => ({
        key: r.key, count: r.count,
        label: r.key === TOOL_NONE ? '' : _pickLabel(r.spell),
        brands: [...r.brands.values()].map(b => ({ key: b.key, count: b.count, none: b.none, label: b.none ? '' : _pickLabel(b.spell) }))
            .sort((a, b) => a.none - b.none || b.count - a.count || a.label.localeCompare(b.label))
    })).sort((a, b) =>
        (a.key === TOOL_NONE) - (b.key === TOOL_NONE) || b.count - a.count || a.label.localeCompare(b.label));
    return { rows, total: units.length };
}

function renderToolSummary() {
    const box = document.getElementById('toolSummary');
    if (!box) return;
    const g = effectiveEditGroup();
    const { rows, total } = toolSummaryRows(g);
    if (!total) { box.style.display = 'none'; box.innerHTML = ''; return; }
    const nounEn = g === 'heavy' ? 'Work Tool' : 'Implement';
    const named = rows.filter(r => r.key !== TOOL_NONE);
    const none = rows.filter(r => r.key === TOOL_NONE);
    const withTool = named.reduce((n, r) => n + r.count, 0);
    const kinds = named.length;
    const brandCount = new Set(named.flatMap(r => r.brands.filter(b => !b.none).map(b => b.label.toLowerCase()))).size;
    const LIMIT = 8;
    // "No …" always shows: units missing the field are the thing to fix.
    const shown = (_toolSummaryOpen || named.length <= LIMIT ? named : named.slice(0, LIMIT)).concat(none);
    const max = Math.max(...rows.map(r => r.count));
    const brandLine = r => {
        // A type nobody gave a brand has nothing to break down.
        if (!r.brands.length || (r.brands.length === 1 && r.brands[0].none)) return '';
        return `<div class="tool-brands">${r.brands.map(b => {
            const on = editToolFilter === b.key;
            return `<button type="button" class="tool-brand${on ? ' is-on' : ''}${b.none ? ' tool-brand--none' : ''}" aria-pressed="${on}"
                title="${on ? 'Click again to show all' : 'Show only these units in the table'}" onclick="setEditToolFilter(${jsArg(b.key)})">${
                escapeHtml(b.none ? 'No brand' : b.label)} <b>${b.count}</b></button>`;
        }).join('')}</div>`;
    };
    box.innerHTML = `
        <div class="tool-summary__head">
            <div class="tool-summary__title"><i class="fas ${g === 'heavy' ? 'fa-screwdriver-wrench' : 'fa-trailer'}"></i>
                Units per ${nounEn}${g === 'heavy' ? '' : ' Type'}</div>
            <div class="tool-summary__meta">${withTool} of ${total} units have ${nounEn === 'Implement' ? 'an implement' : 'a work tool'} · ${kinds} ${kinds === 1 ? 'type' : 'types'}${
                brandCount ? ` · ${brandCount} ${brandCount === 1 ? 'brand' : 'brands'}` : ''}
                ${editToolFilter ? `<button type="button" class="btn btn-secondary btn-sm" onclick="setEditToolFilter('')">
                    <i class="fas fa-filter-circle-xmark"></i> Show all</button>` : ''}</div>
        </div>
        <div class="tool-summary__list">
            ${shown.map(r => {
                const pct = Math.round(r.count / total * 100);
                const on = editToolFilter === r.key;
                const name = r.key === TOOL_NONE ? `No ${nounEn.toLowerCase()}` : r.label;
                return `<div class="tool-item">
                    <button type="button" class="tool-row${on ? ' is-on' : ''}${r.key === TOOL_NONE ? ' tool-row--none' : ''}"
                        aria-pressed="${on}" title="${on ? 'Click again to show all' : 'Show only these units in the table'}"
                        onclick="setEditToolFilter(${jsArg(r.key)})">
                    <span class="tool-row__name">${escapeHtml(name)}</span>
                    <span class="tool-row__bar"><span style="width:${Math.max(3, Math.round(r.count / max * 100))}%"></span></span>
                    <span class="tool-row__count">${r.count}<small>${pct}%</small></span>
                </button>${brandLine(r)}</div>`;
            }).join('')}
        </div>
        ${named.length > LIMIT ? `<button type="button" class="tool-summary__more" onclick="toggleToolSummary()">
            ${_toolSummaryOpen ? 'Show less' : `+${named.length - LIMIT} more types`}</button>` : ''}`;
    box.style.display = '';
}

function setEditToolFilter(key) {
    editToolFilter = editToolFilter === key ? '' : (key || '');
    renderEditTable();
}

function toggleToolSummary() {
    _toolSummaryOpen = !_toolSummaryOpen;
    renderToolSummary();
}

function getEditTableRows() {
    const query = (document.getElementById('editSearch')?.value || '').toLowerCase().trim();
    const statusVal = (document.getElementById('editStatusFilter')?.value || '');
    const siteVal = (document.getElementById('editSiteFilter')?.value || '');

    const g = effectiveEditGroup();
    let rows = unitsOfGroup(globalData, g);
    if (query) rows = rows.filter(d => (g === 'heavy'
        ? `${d.name} ${d.brand || ''} ${d.model} ${d.sn} ${d.machineType || ''} ${d.assetCode || ''} ${d.workTool || ''} ${d.site}`
        : `${d.name} ${d.model} ${d.sn} ${d.implement || ''} ${unitImplementGroup(d)} ${d.site}`).toLowerCase().includes(query));
    if (statusVal) rows = rows.filter(d => d.status === statusVal);
    if (siteVal) rows = rows.filter(d => d.site === siteVal);
    if (editMissingFilter === MISSING_ANY) {
        const fields = REQUIRED_UNIT_FIELDS[g] || [];
        rows = rows.filter(d => fields.some(f => isFieldMissing(d, f)));
    } else if (editMissingFilter) rows = rows.filter(d => isFieldMissing(d, editMissingFilter));
    if (editQuickFilter && !(editQuickFilter === 'license' && !groupDef(g).hasLicences)) {
        rows = rows.filter(d => quickFilterMatch(d, editQuickFilter));
    }
    if (editToolFilter) {
        const known = _knownImplementBrands();
        rows = rows.filter(d => toolFilterMatch(d, g, editToolFilter, known));
    }

    if (editSortState.key && editSortState.key !== 'no') {
        const k = editSortState.key;
        rows.sort((a, b) => {
            const va = String(_resolveSortValue(a, k) ?? "").toLowerCase(), vb = String(_resolveSortValue(b, k) ?? "").toLowerCase();
            if (va < vb) return editSortState.asc ? -1 : 1;
            if (va > vb) return editSortState.asc ? 1 : -1;
            return 0;
        });
    }
    return rows;
}

function toggleCompactMode() {
    const table = document.getElementById('editTable');
    if (!table) return;
    const isCompact = table.classList.toggle('compact');
    localStorage.setItem('editTableCompact', isCompact ? '1' : '');
    const icon = document.querySelector('#compactToggle i');
    if (icon) {
        icon.className = isCompact ? 'fas fa-expand' : 'fas fa-compress';
    }
}

// ---- Edit Units: one table per group ----
// The tractor header is captured from the static markup at startup and put
// back verbatim; only the heavy tab gets a header built here.
const EDIT_COLSPAN = { tractor: 21, heavy: 20 };
function sortTh(key, label, fn) {
    return `<th tabindex="0" role="button" onclick="${fn}('${key}')">${label} <span class="sort-icon"><i class="fas fa-sort"></i></span></th>`;
}
function heavyEditHead() {
    const s = (k, l) => sortTh(k, l, 'sortEditTable');
    return `<tr>
        <th class="col-check"><input type="checkbox" id="selectAll" aria-label="Select all units" onchange="toggleSelectAll()"></th>
        ${s('no', 'No')}${s('name', 'Nickname')}${s('brand', 'Brand')}${s('model', 'Model')}${s('sn', 'Serial Number')}
        ${s('machineType', 'Machine Type')}${s('assetCode', 'Asset No.')}${s('workTool', 'Work Tool')}${s('status', 'Status')}
        ${UNIT_GROUPS.heavy.components.map(c => s(c.key, c.label)).join('')}
        ${s('site', 'Site')}${s('yearReceived', 'Year Received')}${s('userCategory', 'User Category')}
        <th>Remarks</th><th>Attachments</th><th class="col-actions">Actions</th>
    </tr>`;
}
// ---- Column views (2.10.4) ----
// About twenty columns do not fit a laptop screen, and dragging the table
// sideways to reach the licences was the daily annoyance. Each view shows
// the columns for one question; "All" is the old wide table. Columns are
// hidden by position (CSS), so rows, sorting and inline edits are untouched.
// Positions count from 1, the checkbox column included.
const UNIT_COL_VIEWS = {
    tractor: [
        { key: 'overview',   label: 'Overview',   show: [1, 2, 3, 4, 5, 6, 7, 12, 14, 21] },
        { key: 'components', label: 'Components', show: [1, 2, 3, 7, 8, 9, 10, 11, 12, 21] },
        { key: 'licenses',   label: 'Licenses',   show: [1, 2, 3, 7, 12, 15, 16, 17, 18, 21] },
        { key: 'all',        label: 'All',        show: null }
    ],
    heavy: [
        { key: 'overview',   label: 'Overview',   show: [1, 2, 3, 4, 6, 7, 10, 15, 20] },
        { key: 'components', label: 'Components', show: [1, 2, 3, 10, 11, 12, 13, 14, 15, 20] },
        { key: 'all',        label: 'All',        show: null }
    ]
};
function unitColView(group) {
    const views = UNIT_COL_VIEWS[group] || UNIT_COL_VIEWS.tractor;
    let k = '';
    try { k = localStorage.getItem('unitsColView') || ''; } catch (_) {}
    return views.find(v => v.key === k) || views[0];
}
function setUnitColView(key) {
    try { localStorage.setItem('unitsColView', key); } catch (_) {}
    applyUnitColView();
}
function applyUnitColView() {
    const g = effectiveEditGroup();
    const views = UNIT_COL_VIEWS[g] || UNIT_COL_VIEWS.tractor;
    const cur = unitColView(g);
    const seg = document.getElementById('unitsColView');
    if (seg) seg.innerHTML = views.map(v => `<button type="button" class="units-colview__btn" aria-pressed="${v.key === cur.key}"
        onclick="setUnitColView(${jsArg(v.key)})">${escapeHtml(v.label)}</button>`).join('');
    let st = document.getElementById('unitsColViewStyle');
    if (!st) { st = document.createElement('style'); st.id = 'unitsColViewStyle'; document.head.appendChild(st); }
    const total = EDIT_COLSPAN[g] || 21;
    const hide = cur.show ? Array.from({ length: total }, (_, i) => i + 1).filter(n => !cur.show.includes(n)) : [];
    // Only where the table is a table: on a phone rows are stacked cards
    // (max-width 700px) and every field stays.
    st.textContent = hide.length
        ? `@media (min-width: 701px) { ${hide.map(n => `#editTable > thead > tr > :nth-child(${n}), #editTable > tbody > tr > td:nth-child(${n}):not([colspan])`).join(',\n')} { display: none !important; } }`
        : '';
    const t = document.getElementById('editTable');
    if (t) t.dataset.colView = cur.key;
    // The card follows the view: see style.css "one scroll" (2.10.6).
    const card = t && t.closest('.units-table-card');
    if (card) card.dataset.colView = cur.key;
}

function renderEditHead() {
    const g = effectiveEditGroup();
    const head = document.querySelector('#editTable thead');
    if (head && _editHeadGroup !== g) {
        head.innerHTML = g === 'heavy' ? heavyEditHead() : EDIT_HEADS.tractor;
        _editHeadGroup = g;
    }
    markSortedHeader('#editTable thead', editSortState.key, editSortState.asc);
    applyUnitColView();
}

// The group is picked in the sidebar (Agricultural / Heavy Equipment) or in
// the page head's switch, and the page says which one it is showing.
function renderEditGroupTabs() {
    const g = effectiveEditGroup();
    const title = document.getElementById('editTableTitle');
    if (title) title.textContent = `Unit Database — ${groupDef(g).label}`;
    const hint = document.getElementById('importHint');
    if (hint) {
        if (!hint.dataset.tractor) hint.dataset.tractor = hint.innerHTML;
        hint.innerHTML = g === 'heavy'
            ? `New units go into ${escapeHtml(UNIT_GROUPS.heavy.label)} unless the "Unit Group" column says otherwise. Duplicate serial numbers are skipped.`
            : hint.dataset.tractor;
    }
    syncUnitsHead();
}

// ---- Units page head (design F) ----
// "24 agricultural units across 3 sites", counted from the group on screen.
// The group switch is only for accounts that may see both groups: a limited
// account is never offered the other one.
const UNITS_NOUN = { tractor: 'agricultural', heavy: 'heavy equipment' };
function syncUnitsHead() {
    const g = effectiveEditGroup();
    const sub = document.getElementById('unitsHeadSub');
    if (sub) {
        const units = unitsOfGroup(globalData, g);
        const sites = new Set(units.map(u => _toolNorm(u.site)).filter(Boolean)).size;
        const n = units.length;
        sub.textContent = !n ? `No ${UNITS_NOUN[g]} units yet`
            : `${n} ${UNITS_NOUN[g]} unit${n === 1 ? '' : 's'}`
              + (sites ? ` ${sites === 1 ? 'at' : 'across'} ${sites} site${sites === 1 ? '' : 's'}` : '');
    }
    const seg = document.getElementById('unitsGroupSeg');
    if (seg) {
        seg.hidden = isUnitScoped();
        seg.querySelectorAll('[data-units-group]').forEach(b =>
            b.setAttribute('aria-pressed', String(b.dataset.unitsGroup === g)));
    }
}

// ---- Units: missing key details ----
// One line above the table when units of the group lack a key field
// (REQUIRED_UNIT_FIELDS). "Show them" uses the missing-field filter: the one
// field when only one is short, otherwise any of them (MISSING_ANY).
const MISSING_ANY = '*';
function _missingTarget(g) {
    const units = unitsOfGroup(globalData, g);
    const per = (REQUIRED_UNIT_FIELDS[g] || []).map(f => ({ f, n: units.filter(u => isFieldMissing(u, f)).length }))
        .filter(m => m.n).sort((a, b) => b.n - a.n);
    const unitsShort = units.filter(u => per.some(m => isFieldMissing(u, m.f))).length;
    return { per, unitsShort, target: per.length === 1 ? per[0].f : MISSING_ANY };
}
function renderUnitsMissingBanner() {
    const box = document.getElementById('unitsMissingBanner');
    if (!box) return;
    const { per, unitsShort, target } = _missingTarget(effectiveEditGroup());
    if (!unitsShort) { box.hidden = true; return; }
    const list = per.map(m => `${m.n} ${m.n === 1 ? 'has' : 'have'} no ${escapeHtml(REQUIRED_FIELD_LABEL[m.f])}`).join(', ');
    document.getElementById('unitsMissingText').innerHTML =
        `<strong>${unitsShort} unit${unitsShort === 1 ? ' is' : 's are'} missing key details</strong> — ${list}.`;
    const on = editMissingFilter === target;
    const link = document.getElementById('unitsMissingShow');
    link.textContent = on ? 'Show all units' : 'Show them';
    link.setAttribute('aria-pressed', String(on));
    box.hidden = false;
}
function toggleMissingUnits() {
    const { target } = _missingTarget(effectiveEditGroup());
    setEditMissingFilter(editMissingFilter === target ? '' : target, true);
}

// ---- Units: quick filters ----
// All · Breakdown · Faulty part · License due, each with its count among the
// group's units at the chosen site. Breakdown is the Status filter's own
// "Breakdown"; Faulty part (a component not Good, as the dashboard counts
// issues) and License due (a GPS or display licence expired or within 30
// days, as the table's red and amber badges say) are editQuickFilter. One
// chip at a time. "All" is lit only while nothing narrows the list (search
// and site aside), and clears the status, part, licence, implement and
// missing-field filters.
let editQuickFilter = '';          // '' | 'faulty' | 'license'
function unitHasFaultyPart(u) {
    return groupDef(unitGroupOf(u)).components.some(c => !compOk(u[c.key]));
}
function unitLicenseDue(u) {
    if (isHeavy(u)) return false;
    return ['gps', 'display'].some(kind => {
        const s = getExpiryStatus(licenseExpiryEnd(u, kind));
        return (s.kind === 'expired' || s.kind === 'soon') && !effectiveLicense(u, kind).downgraded;
    });
}
function quickFilterMatch(u, key) {
    return key === 'faulty' ? unitHasFaultyPart(u) : key === 'license' ? unitLicenseDue(u) : true;
}
function renderUnitsQuickFilters() {
    const box = document.getElementById('unitsQuick');
    if (!box) return;
    const g = effectiveEditGroup();
    const siteVal = document.getElementById('editSiteFilter')?.value || '';
    const statusVal = document.getElementById('editStatusFilter')?.value || '';
    const units = unitsOfGroup(globalData, g).filter(d => !siteVal || d.site === siteVal);
    if (editQuickFilter === 'license' && !groupDef(g).hasLicences) editQuickFilter = '';
    const chips = [
        { key: 'all', label: 'All', n: units.length, on: !statusVal && !editQuickFilter && !editToolFilter && !editMissingFilter },
        { key: 'breakdown', label: 'Breakdown', n: units.filter(u => u.status === 'Breakdown').length, on: statusVal === 'Breakdown' },
        { key: 'faulty', label: 'Faulty part', n: units.filter(unitHasFaultyPart).length, on: editQuickFilter === 'faulty' }
    ];
    if (groupDef(g).hasLicences) chips.push({ key: 'license', label: 'License due', n: units.filter(unitLicenseDue).length, on: editQuickFilter === 'license' });
    // The chips are redrawn by the click they handle: keep keyboard focus on
    // the one that was pressed.
    const had = document.activeElement && document.activeElement.closest && document.activeElement.closest('#unitsQuick [data-key]');
    box.innerHTML = chips.map(c => `<button type="button" class="units-chip${c.on ? ' is-on' : ''}" data-key="${c.key}" aria-pressed="${c.on}"
        ${!c.n && !c.on && c.key !== 'all' ? 'disabled' : ''} onclick="setUnitsQuickFilter('${c.key}')">${c.label} · ${c.n}</button>`).join('');
    if (had) box.querySelector(`[data-key="${had.dataset.key}"]:not(:disabled)`)?.focus();
}
function setUnitsQuickFilter(key) {
    const sf = document.getElementById('editStatusFilter');
    if (key === 'all') {
        editQuickFilter = ''; editToolFilter = ''; editMissingFilter = '';
        if (sf) sf.value = '';
    } else if (key === 'breakdown') {
        editQuickFilter = '';
        if (sf) sf.value = sf.value === 'Breakdown' ? '' : 'Breakdown';
    } else {
        editQuickFilter = editQuickFilter === key ? '' : key;
        if (sf) sf.value = '';
    }
    renderEditTable();
}

// ---- Units: the More menu (Import CSV, Backup, Restore, Auto Backups) ----
// A disclosure button and a short list of buttons: arrow keys move through
// it, Escape or a tap outside closes it, and an item closes it as it runs.
function _unitsMoreItems() {
    return [...document.querySelectorAll('#unitsMoreMenu > button')].filter(b => b.offsetParent !== null && !b.disabled);
}
function toggleUnitsMore(open) {
    const menu = document.getElementById('unitsMoreMenu');
    const btn = document.getElementById('unitsMoreBtn');
    if (!menu || !btn) return;
    const show = open === undefined ? menu.hidden : !!open;
    if (show === !menu.hidden) return;
    menu.hidden = !show;
    btn.setAttribute('aria-expanded', String(show));
    if (show) { const first = _unitsMoreItems()[0]; if (first) first.focus(); }
}
document.addEventListener('keydown', e => {
    const more = e.target && e.target.closest && e.target.closest('#unitsMore');
    if (!more) return;
    const menu = document.getElementById('unitsMoreMenu');
    const btn = document.getElementById('unitsMoreBtn');
    if (e.key === 'Escape' && !menu.hidden) {
        // Only the menu: the page-wide Escape (a later listener on document)
        // closes the top dialog.
        e.stopImmediatePropagation();
        toggleUnitsMore(false);
        btn.focus();
        return;
    }
    if (!['ArrowDown', 'ArrowUp', 'Home', 'End'].includes(e.key)) return;
    e.preventDefault();
    if (menu.hidden) { toggleUnitsMore(true); return; }
    const items = _unitsMoreItems();
    if (!items.length) return;
    const i = items.indexOf(document.activeElement);
    const next = e.key === 'Home' ? 0 : e.key === 'End' ? items.length - 1
        : e.key === 'ArrowDown' ? (i + 1) % items.length : (i <= 0 ? items.length - 1 : i - 1);
    items[next].focus();
});
document.addEventListener('pointerdown', e => {
    const menu = document.getElementById('unitsMoreMenu');
    if (menu && !menu.hidden && !(e.target.closest && e.target.closest('#unitsMore'))) toggleUnitsMore(false);
});
document.addEventListener('focusout', e => {
    if (!(e.target.closest && e.target.closest('#unitsMore'))) return;
    // Tabbing out of the menu closes it; moving between its items does not.
    if (!(e.relatedTarget && e.relatedTarget.closest && e.relatedTarget.closest('#unitsMore'))) {
        const menu = document.getElementById('unitsMoreMenu');
        if (menu && !menu.hidden && e.relatedTarget) toggleUnitsMore(false);
    }
});
document.addEventListener('click', e => {
    const item = e.target.closest && e.target.closest('#unitsMoreMenu > button');
    if (!item) return;
    // The item's own onclick has run by now (it is on the button itself).
    // Import CSV hands focus to the upload area it just opened.
    toggleUnitsMore(false);
    const drop = document.getElementById('editDropZone');
    if (/toggleImportPanel/.test(item.getAttribute('onclick') || '') && document.getElementById('importPanel')?.classList.contains('open')) drop?.focus();
    else if (!document.querySelector('.modal-overlay.open')) document.getElementById('unitsMoreBtn')?.focus({ preventScroll: true });
});
// The upload area is a button to the keyboard too.
document.addEventListener('keydown', e => {
    if (e.target && e.target.id === 'editDropZone' && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); e.target.click(); }
});

// ---- Units: Good / Breakdown in colour ----
// The rows' markup is fixed (the golden tests compare it byte for byte), so
// the status and part cells are coloured without touching it: the CSS Custom
// Highlight API paints ranges over their text, styled by ::highlight(units-
// good / units-bad) in f-theme/units.css. Repainted whenever the rows change
// or a cell is typed into. A browser without the API shows plain text.
const UNIT_STATE_FIELDS = new Set(['status', ...COMPONENT_KEYS, ...HEAVY_COMPONENT_KEYS]);
function paintUnitStates() {
    if (!(window.CSS && CSS.highlights && typeof Highlight === 'function')) return;
    const good = new Highlight(), bad = new Highlight();
    document.querySelectorAll('#editBody .inline-edit[data-field]').forEach(el => {
        if (!UNIT_STATE_FIELDS.has(el.dataset.field) || !clean(el.textContent)) return;
        const r = document.createRange();
        r.selectNodeContents(el);
        (isGood(el.textContent) ? good : bad).add(r);
    });
    CSS.highlights.set('units-good', good);
    CSS.highlights.set('units-bad', bad);
}
(() => {
    const body = document.getElementById('editBody');
    if (!body || typeof MutationObserver !== 'function') return;
    new MutationObserver(paintUnitStates).observe(body, { subtree: true, childList: true, characterData: true });
})();

// ---- Units: data completeness and units per implement, folded ----
// Both cards filter the table but are not what the page is read for, so they
// sit behind one line ("Data 96% complete · 5 implement types") until
// opened. The choice is remembered on this device; a filter set from either
// card (or from the Decision inbox) opens it, so what narrows the table is
// always on screen.
function unitsInsightsOpen() {
    if (editToolFilter || (editMissingFilter && editMissingFilter !== MISSING_ANY)) return true;
    try { return localStorage.getItem('unitsInsightsOpen') === '1'; } catch (_) { return false; }
}
function syncUnitsInsights() {
    const btn = document.getElementById('unitsInsightsBtn');
    const body = document.getElementById('unitsInsightsBody');
    if (!btn || !body) return;
    const dq = document.getElementById('dataQuality');
    const ts = document.getElementById('toolSummary');
    const hasDq = dq && dq.style.display !== 'none';
    const hasTs = ts && ts.style.display !== 'none';
    document.getElementById('unitsInsights').hidden = !hasDq && !hasTs;
    const g = effectiveEditGroup();
    const parts = [];
    const pct = hasDq && dq.querySelector('.dq__pct');
    if (pct) parts.push(`Data ${pct.textContent} complete`);
    if (hasTs) {
        const kinds = toolSummaryRows(g).rows.filter(r => r.key !== TOOL_NONE).length;
        parts.push(`${kinds} ${g === 'heavy' ? 'work tool' : 'implement'} type${kinds === 1 ? '' : 's'}`);
    }
    document.getElementById('unitsInsightsMeta').textContent = parts.join(' · ');
    const open = unitsInsightsOpen();
    body.hidden = !open;
    btn.setAttribute('aria-expanded', String(open));
}
function toggleUnitsInsights() {
    const open = document.getElementById('unitsInsightsBody').hidden;
    try { localStorage.setItem('unitsInsightsOpen', open ? '1' : ''); } catch (_) {}
    // Folding it away also drops a filter it was holding, or the table
    // would stay narrowed by something no longer on screen.
    if (!open && (editToolFilter || (editMissingFilter && editMissingFilter !== MISSING_ANY))) {
        editToolFilter = '';
        if (editMissingFilter !== MISSING_ANY) editMissingFilter = '';
        renderEditTable();
        return;
    }
    syncUnitsInsights();
}

// The page head follows the account (its group limit) and the data; a
// change of limit drops the quick filter with the other filters
// (applyRoleGating clears those). The menu closes when the page is left.
let _unitsScopeSeen = null;
document.addEventListener('ot:gating', () => {
    const sc = effectiveUnitScope();
    if (_unitsScopeSeen !== null && sc !== _unitsScopeSeen) editQuickFilter = '';
    _unitsScopeSeen = sc;
    syncUnitsHead();
});
document.addEventListener('ot:data', syncUnitsHead);
document.addEventListener('ot:view', () => toggleUnitsMore(false));

function switchEditUnitsGroup(g, opts) {
    const sc = effectiveUnitScope();
    if (sc === 'tractor' || sc === 'heavy') { g = sc; opts = { ...(opts || {}), persist: false }; }
    if (!UNIT_GROUP_KEYS.includes(g)) return;
    editUnitsGroup = g;
    _editGroupPicked = true;
    if (!opts || opts.persist !== false) writePref('editUnitsGroup', g);
    editSortState = { key: null, asc: true };
    editToolFilter = '';
    editMissingFilter = '';
    editQuickFilter = '';
    ['editSearch', 'editStatusFilter', 'editSiteFilter'].forEach(id => {
        const el = document.getElementById(id); if (el) el.value = '';
    });
    populateEditFilters();
    renderEditTable();
    markActiveNav();
}

function _editRowHeavy(d, i, ce) {
    const remarks = d.remarks || '';
    const remarksShort = remarks.length > 40 ? remarks.slice(0, 40) + '…' : remarks;
    const id = escapeHtml(d.id);
    const cell = (label, field, style) =>
        `<td data-label="${label}"${style ? ` style="${style}"` : ''}><span class="inline-edit" contenteditable="${ce}" data-id="${id}" data-field="${field}" onblur="saveInlineEdit(this)">${escapeHtml(d[field] == null ? '' : d[field])}</span></td>`;
    return `
        <tr>
            <td class="col-check"><input type="checkbox" class="unit-check" data-id="${id}" onchange="updateSelectedCount()"></td>
            <td>${i + 1}</td>
            <td data-label="Nickname"><span class="inline-edit" contenteditable="${ce}" data-id="${id}" data-field="name" onblur="saveInlineEdit(this)">${escapeHtml(d.name == null ? '' : d.name)}</span>${inspectionChipFor(d)}${openDamageChipFor(d)}</td>${cell('Brand', 'brand')}${cell('Model', 'model')}
            <td data-label="SN" style="font-family:monospace;font-size:12px">${escapeHtml(d.sn)}</td>
            ${cell('Machine Type', 'machineType')}${cell('Asset No.', 'assetCode')}${cell('Work Tool', 'workTool')}
            ${cell('Status', 'status')}
            ${UNIT_GROUPS.heavy.components.map(c => cell(c.label, c.key)).join('')}
            ${cell('Site', 'site')}${cell('Year Received', 'yearReceived')}
            <td data-label="User Category">${d.userCategory ? `<span class="badge badge-cat" style="font-size:10px">${escapeHtml(d.userCategory)}</span>` : '<span style="color:var(--text-light);font-size:11px">—</span>'}</td>
            <td data-label="Remarks" style="max-width:180px;font-size:12px;color:var(--text-secondary)" title="${escapeHtml(remarks)}">${escapeHtml(remarksShort) || '<span style="color:var(--text-light)">—</span>'}</td>
            <td class="col-attach" data-label="Attachments">${renderAttachCell(d)}</td>
            <td class="col-actions">
                <div class="row-actions">
                    <button class="btn btn-secondary" title="Profile" onclick="showUnitProfile(${jsArg(d.id)})"><i class="fas fa-eye"></i></button>
                    <button class="btn btn-secondary" title="History" onclick="showHistory(${jsArg(d.id)})"><i class="fas fa-clock-rotate-left"></i></button>
                    <button class="btn btn-secondary" title="Edit" onclick="editUnit(${jsArg(d.id)})"><i class="fas fa-pen"></i></button>
                    <button class="btn btn-secondary" title="Delete" onclick="deleteUnit(${jsArg(d.id)})"><i class="fas fa-trash" style="color:var(--danger)"></i></button>
                </div>
            </td>
        </tr>`;
}

// While someone is typing in a Unit Database cell, the table is NOT rebuilt.
// Rebuilding replaced the focused cell, the browser fired its blur, and the
// half-typed value was saved (or, during a units snapshot, kept only on this
// device under a success toast). The rebuild runs once the cell is left.
let _editRenderPending = false;
let _rebuildingEditTable = false;
function _editCellFocused() {
    const a = document.activeElement;
    return !!(a && a.isContentEditable && a.closest && a.closest('#editBody'));
}
document.addEventListener('focusout', e => {
    if (!_editRenderPending || !(e.target && e.target.closest && e.target.closest('#editBody'))) return;
    // After the cell's own onblur save; and not while focus just moved to the
    // next cell (Tab).
    setTimeout(() => {
        if (_editRenderPending && !_editCellFocused()) { _editRenderPending = false; renderEditTable(); }
    }, 0);
});

function renderEditTable() {
    if (_editCellFocused()) { _editRenderPending = true; return; }
    _openDmgIdx = null;
    // A blur fired by the rebuild itself must not count as an edit.
    _rebuildingEditTable = true;
    try { _renderEditTable(); } finally { _rebuildingEditTable = false; }
}

function _renderEditTable() {
    renderEditHead();
    renderEditGroupTabs();
    renderUnitsMissingBanner();
    renderUnitsQuickFilters();
    renderDataCompleteness();
    renderToolSummary();
    syncUnitsInsights();
    updateEditCount();
    // A re-render (search, filter, a cloud snapshot) draws fresh, unticked
    // rows — so the selection is dropped with them. Re-reading the OLD boxes
    // here kept "Delete selected" armed for rows no longer on screen.
    document.querySelectorAll('.unit-check').forEach(cb => { cb.checked = false; });
    selectedUnitIds.clear();
    updateSelectedCount();

    const selectAllBox = document.getElementById('selectAll');
    if (selectAllBox) selectAllBox.checked = false;

    const query = (document.getElementById('editSearch')?.value || '').toLowerCase().trim();
    const statusVal = (document.getElementById('editStatusFilter')?.value || '');
    const siteVal = (document.getElementById('editSiteFilter')?.value || '');

    const rows = getEditTableRows();

    const tbody = document.getElementById('editBody');
    const group = effectiveEditGroup();
    const shown = document.getElementById('unitsShownCount');
    if (shown) {
        const all = unitsOfGroup(globalData, group).length;
        shown.textContent = !all ? '' : rows.length === all ? `Showing all ${all}` : `Showing ${rows.length} of ${all}`;
    }
    if (rows.length === 0) {
        const empty = group === 'heavy'
            ? `No ${escapeHtml(UNIT_GROUPS.heavy.label)} units yet. Click <strong>Add unit</strong>, or <strong>Import CSV</strong> from the More menu, to get started.`
            : 'No units yet. Click <strong>Add unit</strong>, or <strong>Import CSV</strong> from the More menu, to get started.';
        tbody.innerHTML = `<tr><td colspan="${EDIT_COLSPAN[group]}" style="text-align:center;padding:24px;color:var(--text-secondary)">${(query || statusVal || siteVal || editToolFilter || editMissingFilter || editQuickFilter) ? 'No units match the filter' : empty}</td></tr>`;
        return;
    }

    const _ceEdit = hasAccess('editUnits', 'edit') ? 'true' : 'false'; // inline editing off for view-only
    if (group === 'heavy') {
        tbody.innerHTML = rows.map((d, i) => _editRowHeavy(d, i, _ceEdit)).join('');
        return;
    }
    tbody.innerHTML = rows.map((d, i) => {
        const remarks = d.remarks || '';
        const remarksShort = remarks.length > 40 ? remarks.slice(0, 40) + '…' : remarks;
        // A cell without data-label is display:none in card mode
        // (style.css). Two here stay unlabelled on purpose: the row number
        // means nothing once rows are stacked as cards, and bulk-select is a
        // desktop action — a checkbox column on a phone mostly produces
        // accidental selections. Everything else must carry a label, or the
        // column silently vanishes on the device the field team actually uses.
        return `
        <tr>
            <td class="col-check"><input type="checkbox" class="unit-check" data-id="${escapeHtml(d.id)}" onchange="updateSelectedCount()"></td>
            <td>${i + 1}</td>
            <td data-label="Nickname"><span class="inline-edit" contenteditable="${_ceEdit}" data-id="${escapeHtml(d.id)}" data-field="name" onblur="saveInlineEdit(this)">${escapeHtml(d.name)}</span></td>
            <td data-label="Model"><span class="inline-edit" contenteditable="${_ceEdit}" data-id="${escapeHtml(d.id)}" data-field="model" onblur="saveInlineEdit(this)">${escapeHtml(d.model)}</span></td>
            <td data-label="SN" style="font-family:monospace;font-size:12px">${escapeHtml(d.sn)}</td>
            <td data-label="Implement"><span class="inline-edit" contenteditable="${_ceEdit}" data-id="${escapeHtml(d.id)}" data-field="implement" onblur="saveInlineEdit(this)">${escapeHtml(d.implement || '')}</span>${(() => {
                const grp = unitImplementGroup(d);
                return grp ? `<span class="unit-impl-group" title="Implement Group">${escapeHtml(grp)}</span>` : '';
            })()}</td>
            <td data-label="Status"><span class="inline-edit" contenteditable="${_ceEdit}" data-id="${escapeHtml(d.id)}" data-field="status" onblur="saveInlineEdit(this)">${escapeHtml(d.status)}</span></td>
            <td data-label="Display"><span class="inline-edit" contenteditable="${_ceEdit}" data-id="${escapeHtml(d.id)}" data-field="display" onblur="saveInlineEdit(this)">${escapeHtml(d.display)}</span></td>
            <td data-label="GPS"><span class="inline-edit" contenteditable="${_ceEdit}" data-id="${escapeHtml(d.id)}" data-field="gps" onblur="saveInlineEdit(this)">${escapeHtml(d.gps)}</span></td>
            <td data-label="Steering"><span class="inline-edit" contenteditable="${_ceEdit}" data-id="${escapeHtml(d.id)}" data-field="steering" onblur="saveInlineEdit(this)">${escapeHtml(d.steering)}</span></td>
            <td data-label="JDLink"><span class="inline-edit" contenteditable="${_ceEdit}" data-id="${escapeHtml(d.id)}" data-field="jdlink" onblur="saveInlineEdit(this)">${escapeHtml(d.jdlink)}</span></td>
            <td data-label="Site"><span class="inline-edit" contenteditable="${_ceEdit}" data-id="${escapeHtml(d.id)}" data-field="site" onblur="saveInlineEdit(this)">${escapeHtml(d.site)}</span></td>
            <td data-label="Year Received"><span class="inline-edit" contenteditable="${_ceEdit}" data-id="${escapeHtml(d.id)}" data-field="yearReceived" onblur="saveInlineEdit(this)">${escapeHtml(d.yearReceived || '')}</span></td>
            <td data-label="User Category">${d.userCategory ? `<span class="badge badge-cat" style="font-size:10px">${escapeHtml(d.userCategory)}</span>` : '<span style="color:var(--text-light);font-size:11px">—</span>'}</td>
            <td data-label="GPS License">${licenseTypeBadge(d, 'gps')}</td>
            <td data-label="GPS Expiry">${licenseBadgeFor(d, 'gps')}</td>
            <td data-label="Display License">${licenseTypeBadge(d, 'display')}</td>
            <td data-label="Display Expiry">${licenseBadgeFor(d, 'display')}</td>
            <td data-label="Remarks" style="max-width:180px;font-size:12px;color:var(--text-secondary)" title="${escapeHtml(remarks)}">${escapeHtml(remarksShort) || '<span style="color:var(--text-light)">—</span>'}</td>
            <td class="col-attach" data-label="Attachments">${renderAttachCell(d)}</td>
            <td class="col-actions">
                <div class="row-actions">
                    <button class="btn btn-secondary" title="Profile" onclick="showUnitProfile(${jsArg(d.id)})"><i class="fas fa-eye"></i></button>
                    <button class="btn btn-secondary" title="History" onclick="showHistory(${jsArg(d.id)})"><i class="fas fa-clock-rotate-left"></i></button>
                    <button class="btn btn-secondary" title="Edit" onclick="editUnit(${jsArg(d.id)})"><i class="fas fa-pen"></i></button>
                    <button class="btn btn-secondary" title="Delete" onclick="deleteUnit(${jsArg(d.id)})"><i class="fas fa-trash" style="color:var(--danger)"></i></button>
                </div>
            </td>
        </tr>`; }).join('');
}

function sortEditTable(key) {
    if (key === 'no') { editSortState.key = null; }
    else if (editSortState.key === key) { editSortState.asc = !editSortState.asc; }
    else { editSortState.key = key; editSortState.asc = true; }
    markSortedHeader('#editTable thead', editSortState.key, editSortState.asc);
    renderEditTable();
}

function populateEditFilters() {
    const pool = unitsOfGroup(globalData, effectiveEditGroup());
    const statuses = [...new Set(pool.map(d => d.status))].filter(Boolean).sort();
    const sites = [...new Set(pool.map(d => d.site))].filter(Boolean).sort();
    const sf = document.getElementById('editStatusFilter');
    const sif = document.getElementById('editSiteFilter');
    if (sf) {
        const cur = sf.value;
        sf.innerHTML = '<option value="">All Status</option>' + statuses.map(s => `<option value="${escapeHtml(s)}">${escapeHtml(s)}</option>`).join('');
        sf.value = cur;
    }
    if (sif) {
        const cur = sif.value;
        sif.innerHTML = '<option value="">All Sites</option>' + sites.map(s => `<option value="${escapeHtml(s)}">${escapeHtml(s)}</option>`).join('');
        sif.value = cur;
    }
}

// ---- Inline Edit ----
// A heavy unit set back to Good by hand (status or a component) while open
// damage records still hold that place in Breakdown. Asked, not refused — the
// unit may really run again — but the records stay open, and Data Check keeps
// listing the unit until they are marked done. changes: [{ unit, fields }].
function confirmGoodWithOpenDamage(changes) {
    const hits = [];
    changes.forEach(({ unit, fields }) => {
        if (!unit || !isHeavy(unit) || !fields) return;
        ['status', ...HEAVY_COMPONENT_KEYS].forEach(f => {
            if (fields[f] === undefined || !isGood(fields[f]) || isGood(unit[f])) return;
            const held = openDamageHolders(unit, f);
            if (held.length) hits.push({ unit, f, held });
        });
    });
    if (!hits.length) return true;
    const units = new Set(hits.map(h => h.unit.id));
    if (units.size === 1) {
        const h = hits[0];
        const all = [...new Map(hits.flatMap(x => x.held).map(d => [d.id, d])).values()];
        const list = all.slice(0, 3).map(d => `${d.damageType}${d.component ? ' / ' + d.component : ''} (${d.date})`).join('; ');
        return confirm(`"${h.unit.name || h.unit.sn}" has ${all.length} open damage record(s): ${list}${all.length > 3 ? '; …' : ''}.\n\n`
            + 'Setting it Good does not close them — mark them done in Damage instead.\n\nSet Good anyway?');
    }
    return confirm(`${units.size} heavy unit(s) still have open damage records holding them in Breakdown.\n\n`
        + 'Setting them Good does not close those records — mark them done in Damage instead.\n\nSet Good anyway?');
}

function saveInlineEdit(el) {
    // A blur caused by redrawing the table, or one that lands while a cloud
    // snapshot is being applied, is not the person finishing an edit.
    if (_rebuildingEditTable || suppressCloudWrites) return;
    if (!hasAccess('editUnits', 'edit')) {
        // Revert the DOM if a view-only user somehow triggered this
        const id = el.dataset.id;
        const field = el.dataset.field;
        const unit = globalData.find(d => d.id === id);
        if (unit) el.textContent = unit[field] || '';
        return;
    }
    const id = el.dataset.id;
    const field = el.dataset.field;
    const newValue = clean(el.textContent);
    const unit = globalData.find(d => d.id === id);

    // Tractor rows keep the strict comparison verbatim — including the writes it
    // makes today to normalise whitespace or a numeric year. For a heavy unit
    // an absent field left empty is not a change: comparing undefined !== ''
    // used to write '' to Firestore and toast "diperbarui" on a mere click.
    const changed = unit && (isHeavy(unit) ? !sameStoredValue(unit[field], newValue) : unit[field] !== newValue);
    // Same reason as editUnit: the firewall would drop the write anyway, but
    // silently, leaving the cell showing a value that was never saved.
    if (changed && hasUnreadableGroup(unit)
        && (TRACTOR_ONLY_FIELDS.includes(field) || HEAVY_ONLY_FIELDS.includes(field))) {
        el.textContent = unit[field] || '';
        showToast(`This unit's group ("${plainText(unit.unitGroup)}") is unknown — set it first via Data Check`, 'warning');
        return;
    }
    if (changed && (field === 'site' || field === 'brand') && !hasUnreadableGroup(unit)) {
        const kind = field === 'brand' ? 'heavyBrand' : 'site';
        const label = field === 'brand' ? 'Brand' : 'Site';
        const r = checkMasterValue(kind, newValue, unit[field]);
        if (!r.ok) {
            el.textContent = unit[field] || '';
            showToast(`${label} "${r.value}" ${masterNotInList(kind)}`, 'warning');
            return;
        }
        if (r.value !== newValue) el.textContent = r.value;
        if (r.value === (unit[field] || '')) return;
        if (updateUnit(id, { [field]: r.value })) showToast(`${label} updated`, 'success');
        return;
    }
    if (changed && field === 'implement') {
        const r = checkImplementValue(newValue, unit.implement);
        if (!r.ok) {
            el.textContent = unit.implement || '';
            showToast(`Implement "${r.value}" ${IMPLEMENT_NOT_IN_LIST}`, 'warning');
            return;
        }
        if (r.value !== newValue) el.textContent = r.value;
        if (r.value === unit.implement) return;
        if (updateUnit(id, { implement: r.value })) showToast('Implement updated', 'success');
        return;
    }
    if (changed) {
        // Intercept status changing TO Breakdown → prompt for reason
        if (field === 'status' && !isGood(newValue) && isGood(unit.status)) {
            _pendingBreakdown = { unitId: id, fields: { status: newValue }, isInline: true, el };
            document.getElementById('breakdownReasonText').value = '';
            document.getElementById('breakdownReasonModal').classList.add('open');
            return;
        }
        if (!confirmGoodWithOpenDamage([{ unit, fields: { [field]: newValue } }])) {
            el.textContent = unit[field] || '';
            return;
        }
        if (updateUnit(id, { [field]: newValue })) {
            showToast(`${COMPONENT_LABELS[field] || UNIT_FIELD_LABELS[field] || field.charAt(0).toUpperCase() + field.slice(1)} updated`, 'success');
        }
    }
}

// ---- Breakdown reason modal ----
function confirmBreakdownReason() {
    const reason = (document.getElementById('breakdownReasonText').value || '').trim();
    if (!reason) {
        showToast('Enter a breakdown reason', 'warning');
        document.getElementById('breakdownReasonText').focus();
        return;
    }
    const p = _pendingBreakdown;
    if (!p) return;
    _pendingBreakdown = null;
    document.getElementById('breakdownReasonModal').classList.remove('open');

    p.fields.breakdownReason = reason;
    if (p.isInline) {
        updateUnit(p.unitId, p.fields);
        showToast('Status updated — breakdown reason recorded', 'success');
    } else {
        _commitSaveUnit(p.unitId, p.fields);
    }
}

function cancelBreakdownReason() {
    const p = _pendingBreakdown;
    _pendingBreakdown = null;
    document.getElementById('breakdownReasonModal').classList.remove('open');
    // Revert inline edit cell if it was an inline change
    if (p && p.isInline && p.el) {
        const unit = globalData.find(d => d.id === p.unitId);
        if (unit) p.el.textContent = unit.status || 'Good';
    }
}

// ---- Breakdown popover (dashboard) ----
function showBreakdownPopover(event, reason) {
    event.stopPropagation();
    const pop = document.getElementById('breakdownPopover');
    pop.textContent = reason;
    pop.style.display = 'block';
    const rect = event.currentTarget.getBoundingClientRect();
    pop.style.top = (rect.bottom + window.scrollY + 8) + 'px';
    pop.style.left = (rect.left + window.scrollX + rect.width / 2) + 'px';

    const dismiss = (e) => {
        if (!pop.contains(e.target)) {
            pop.style.display = 'none';
            document.removeEventListener('click', dismiss);
        }
    };
    setTimeout(() => document.addEventListener('click', dismiss), 0);
}

// ---- Select / Delete ----
function toggleSelectAll() {
    const checked = document.getElementById('selectAll').checked;
    document.querySelectorAll('.unit-check').forEach(cb => { cb.checked = checked; });
    updateSelectedCount();
}

function updateSelectedCount() {
    selectedUnitIds.clear();
    document.querySelectorAll('.unit-check:checked').forEach(cb => selectedUnitIds.add(cb.dataset.id));
    const count = selectedUnitIds.size;
    document.getElementById('selectedCount').textContent = count;
    document.getElementById('btnDeleteSelected').style.display = count > 0 ? '' : 'none';
    const bulk = document.getElementById('btnBulkEdit');
    const bulkCount = document.getElementById('bulkEditCount');
    if (bulkCount) bulkCount.textContent = count;
    if (bulk) bulk.style.display = count > 0 ? '' : 'none';
    // The table card shows its action bar only while rows are ticked.
    document.querySelector('.units-table-card')?.classList.toggle('has-selection', count > 0);
}

// ---- Bulk edit selected units ----
function openBulkEdit() {
    if (!requireEdit('editUnits')) return;
    if (selectedUnitIds.size === 0) return;
    document.getElementById('bulkEditTitle').textContent = `${selectedUnitIds.size} unit(s)`;
    ['bulkChkSite', 'bulkChkStatus', 'bulkChkCategory', 'bulkChkYear', 'bulkChkImplement', 'bulkChkWorkTool', 'bulkChkBrand'].forEach(id => {
        const el = document.getElementById(id); if (el) el.checked = false;
    });
    document.getElementById('bulkSite').value = '';
    document.getElementById('bulkYear').value = '';
    document.getElementById('bulkImplement').value = '';
    const wt = document.getElementById('bulkWorkTool'); if (wt) wt.value = '';
    const br = document.getElementById('bulkBrand'); if (br) br.value = '';
    // The selection is always one tab's rows (renderEditTable clears it), so
    // only that group's own field is offered: Implement for agricultural units,
    // Alat Kerja for heavy equipment.
    const g = effectiveEditGroup();
    document.querySelectorAll('#bulkEditModal [data-group-only]').forEach(el => {
        el.style.display = el.dataset.groupOnly === g ? '' : 'none';
    });
    if (g === 'heavy') populateHeavySuggestionLists();
    // Category options
    const cat = document.getElementById('bulkCategory');
    cat.innerHTML = '<option value="">—</option>' +
        (userCategories || []).map(c => `<option value="${escapeHtml(c.name)}">${escapeHtml(c.name)}</option>`).join('');
    populateImplementUnitList();
    populateMasterDatalists();
    document.getElementById('bulkEditModal').classList.add('open');
}

function closeBulkEdit() {
    document.getElementById('bulkEditModal').classList.remove('open');
}

function applyBulkEdit() {
    if (!requireEdit('editUnits')) return;
    const ids = [...selectedUnitIds];
    if (ids.length === 0) { closeBulkEdit(); return; }

    const fields = {};
    if (document.getElementById('bulkChkSite').checked)     fields.site = document.getElementById('bulkSite').value.trim();
    if (document.getElementById('bulkChkStatus').checked)   fields.status = document.getElementById('bulkStatus').value;
    if (document.getElementById('bulkChkCategory').checked) fields.userCategory = document.getElementById('bulkCategory').value;
    if (document.getElementById('bulkChkYear').checked)     fields.yearReceived = document.getElementById('bulkYear').value.trim();
    const bg = effectiveEditGroup();
    if (bg !== 'heavy' && document.getElementById('bulkChkImplement').checked) fields.implement = document.getElementById('bulkImplement').value.trim();
    if (bg === 'heavy' && document.getElementById('bulkChkWorkTool')?.checked) fields.workTool = document.getElementById('bulkWorkTool').value.trim();
    if (bg === 'heavy' && document.getElementById('bulkChkBrand')?.checked) fields.brand = document.getElementById('bulkBrand').value.trim();

    if (Object.keys(fields).length === 0) { showToast('Tick at least one field to change', 'warning'); return; }
    if (fields.site) {
        const r = checkMasterValue('site', fields.site, null);
        if (!r.ok) { showToast(`Site "${r.value}" ${masterNotInList('site')}`, 'warning'); return; }
        fields.site = r.value;
    }
    if (fields.brand) {
        const r = checkMasterValue('heavyBrand', fields.brand, null);
        if (!r.ok) { showToast(`Brand "${r.value}" ${masterNotInList('heavyBrand')}`, 'warning'); return; }
        fields.brand = r.value;
    }
    if (fields.implement) {
        const r = checkImplementValue(fields.implement, null);
        if (!r.ok) { showToast(`Implement "${r.value}" ${IMPLEMENT_NOT_IN_LIST}`, 'warning'); return; }
        fields.implement = r.value;
    }

    // A ticked box with an empty input clears that field on every selected unit
    // and there is no undo, so make the destructive part explicit rather than
    // hiding it behind the generic confirm.
    const labels = { site: 'Site', status: 'Status', userCategory: 'User Category',
                     yearReceived: 'Year Received', implement: 'Implement', workTool: 'Work Tool', brand: 'Brand' };
    const cleared = Object.keys(fields).filter(k => fields[k] === '');
    if (cleared.length) {
        const names = cleared.map(k => labels[k] || k).join(', ');
        if (!confirm(`The following fields will be CLEARED on ${ids.length} unit(s): ${names}.\n\n` +
                     `This cannot be undone. Continue?`)) return;
    }
    if (!confirm(`Apply changes to ${ids.length} unit(s)?`)) return;
    if (fields.status !== undefined && !confirmGoodWithOpenDamage(ids.map(id => ({ unit: globalData.find(u => u.id === id), fields })))) return;

    let n = 0;
    ids.forEach(id => {
        const unit = globalData.find(u => u.id === id);
        const perUnit = { ...fields };
        // Only stamp a placeholder reason on units that were actually running;
        // never overwrite an existing diagnosis on a unit already broken down.
        if (perUnit.status === 'Breakdown') {
            if (unit && !isGood(unit.status) && unit.breakdownReason) {
                // keep the real reason
            } else {
                perUnit.breakdownReason = 'Diset massal (bulk edit)';
            }
        }
        if (updateUnit(id, perUnit)) n++;
    });
    closeBulkEdit();
    renderEditTable();
    showToast(`${n} unit(s) updated`, 'success');
}

function deleteUnit(id) {
    if (!requireEdit('editUnits')) return;
    const unit = globalData.find(d => d.id === id);
    if (!unit) return;
    if (!confirm(`Delete unit "${unit.name || unit.sn}"${unit.sn ? ` (SN ${unit.sn})` : ''}?\n\nIt is removed on every device. You can undo for 10 seconds.`)) return;
    const { removed } = deleteUnits([id]);
    renderEditTable();
    showUndoToast(`Unit "${unit.name || unit.sn}" deleted`, removed);
}

function deleteSelected() {
    if (!requireEdit('editUnits')) return;
    const count = selectedUnitIds.size;
    if (count === 0) return;
    // Implements and damage records already asked; units — the largest, and
    // the ones every other record points at — went in one tap, on every
    // device, with a 10-second undo on this one only.
    const g = groupDef(effectiveEditGroup()).label;
    if (!confirm(`Delete ${count} ${g} unit(s)?\n\nThey are removed on every device. You can undo for 10 seconds.`)) return;
    if (count > 10) {
        const typed = prompt(`To delete ${count} units, type the number ${count}:`, '');
        if (String(typed == null ? '' : typed).trim() !== String(count)) { showToast('Not deleted — the number did not match', 'info'); return; }
    }
    const { removed } = deleteUnits([...selectedUnitIds]);
    renderEditTable();
    showUndoToast(`${count} unit(s) deleted`, removed);
}

// ---- Undo Toast ----
function showUndoToast(message, units) {
    if (!units || units.length === 0) return;
    lastDeletedUnits = units;
    if (undoTimer) clearTimeout(undoTimer);
    document.querySelectorAll('.undo-toast').forEach(t => t.remove());

    const container = document.getElementById('toastContainer');
    const toast = document.createElement('div');
    toast.className = 'toast info undo-toast';
    toast.innerHTML = `<i class="fas fa-trash"></i> <span>${escapeHtml(message)}</span> <button class="toast-undo-btn" onclick="undoDelete()">UNDO</button>`;
    container.appendChild(toast);

    undoTimer = setTimeout(() => {
        toast.style.opacity = '0';
        setTimeout(() => toast.remove(), 300);
        lastDeletedUnits = null;
        undoTimer = null;
        if (_pendingAttachPurge.length > 0) {
            attachDbDelete(_pendingAttachPurge).catch(() => {});
            _pendingAttachPurge = [];
        }
    }, 10000);
}

function undoDelete() {
    if (!lastDeletedUnits || lastDeletedUnits.length === 0) return;
    if (!requireEdit('editUnits')) return;
    _pendingAttachPurge = [];
    const restored = lastDeletedUnits;
    globalData = [...globalData, ...restored];
    saveToStorage(globalData);
    cloudPushUnits(restored);
    restored.forEach(u => logEvent({ action: 'restore', unitId: u.id, unitName: u.name, after: 'undelete' }));
    recordChange({ type: 'restored', detail: `${restored.length} unit(s) restored` });
    renderEditTable();
    showToast(`${restored.length} unit(s) restored`, 'success');
    lastDeletedUnits = null;
    if (undoTimer) { clearTimeout(undoTimer); undoTimer = null; }
    document.querySelectorAll('.undo-toast').forEach(t => t.remove());
}

// ---- Modal: Add / Edit ----
// ---- Implement picker (unit form ↔ Implements database) ----
// Options read "equipmentType — brand" (e.g. "HDR Ripper — Gessner"). Free
// text is still allowed, so legacy values, inline edits and CSV imports keep
// working unchanged.
function implementOptionLabel(imp) {
    const parts = [imp.equipmentType, imp.brand].map(v => (v || '').trim()).filter(Boolean);
    return parts.length ? parts.join(' — ') : (imp.profileName || '').trim();
}

// The previous "profileName — equipmentType" label, kept so units saved with
// the old format still resolve back to their implement.
function _implementLegacyLabel(imp) {
    return `${imp.profileName || ''}${imp.equipmentType ? ' — ' + imp.equipmentType : ''}`.trim();
}

function populateImplementUnitList() {
    const list = document.getElementById('implementUnitList');
    if (!list) return;
    const labels = [...new Set(globalImplements
        .map(implementOptionLabel)
        .filter(Boolean))]
        .sort((a, b) => a.localeCompare(b));
    list.innerHTML = labels.map(l => `<option value="${escapeHtml(l)}"></option>`).join('');
    const input = document.getElementById('formImplement');
    if (input) input.placeholder = implementListActive() ? 'Pick from the Implements list…' : 'Type the implement…';
    populateMasterDatalists();
}

// Find the implement record a unit's free-text implement value refers to.
function matchImplementForUnit(text) {
    const t = (text || '').toLowerCase().trim();
    if (!t) return null;
    return globalImplements.find(imp =>
        implementOptionLabel(imp).toLowerCase() === t ||
        _implementLegacyLabel(imp).toLowerCase() === t ||
        (imp.profileName || '').toLowerCase() === t) || null;
}

// ---- Implement must come from the Implements list ----
// Once the Implements list has entries, a unit's implement is one of them:
// the form, Bulk Edit, inline edit and CSV import all refuse anything else,
// and save the list's own spelling ("bed ripper - gessner" is stored as
// "Bed Ripper — Gessner"). A value already on a unit is never forced off it —
// it stays until someone changes it; Data Check lists those.
function implementListActive() { return globalImplements.length > 0; }

// The list record a typed value means: exact label first, then by type and
// brand (any case, either order, "-" or "—").
// The Implement Group (2.10.7) of the implement a unit carries, or ''.
function unitImplementGroup(u) {
    const rec = u && u.implement ? findImplementRecord(u.implement) : null;
    return rec ? _toolNorm(rec.group) : '';
}
function findImplementRecord(text) {
    const t = _toolNorm(text);
    if (!t) return null;
    const exact = matchImplementForUnit(t);
    if (exact) return exact;
    const p = toolPartsOf({ implement: t }, 'tractor');
    const type = p.type.toLowerCase(), brand = p.brand.toLowerCase();
    return globalImplements.find(imp => _toolNorm(imp.equipmentType).toLowerCase() === type
        && _toolNorm(imp.brand).toLowerCase() === brand) || null;
}

// { ok, value } for a new implement value. `previous` is what the unit holds
// now: keeping an old off-list value is allowed, choosing a new one is not.
function checkImplementValue(text, previous) {
    const t = _toolNorm(text);
    if (!t) return { ok: true, value: '' };
    if (!implementListActive()) return { ok: true, value: t };
    const imp = findImplementRecord(t);
    if (imp) return { ok: true, value: implementOptionLabel(imp) };
    if (previous != null && _toolNorm(previous) === t) return { ok: true, value: previous };
    return { ok: false, value: t };
}

const IMPLEMENT_NOT_IN_LIST = 'is not in the Implements list — pick one from the list, or add it in the Implements menu first';

function updateImplementHint() {
    const hint = document.getElementById('formImplementHint');
    const input = document.getElementById('formImplement');
    if (!hint || !input) return;
    const t = _toolNorm(input.value);
    if (!implementListActive()) {
        hint.className = 'form-hint';
        hint.textContent = 'The Implements list is empty, so any text is accepted.';
        return;
    }
    const id = document.getElementById('editUnitId').value;
    const unit = id ? globalData.find(u => u.id === id) : null;
    const r = checkImplementValue(t, unit ? unit.implement : null);
    const imp = t ? findImplementRecord(t) : null;
    hint.className = 'form-hint' + (r.ok ? (imp ? ' form-hint--ok' : '') : ' form-hint--bad');
    hint.textContent = !t ? 'Pick from the Implements list, or leave empty.'
        : imp ? `In the Implements list${imp.code ? ' · code ' + imp.code : ''}${r.value !== t ? ' · saved as "' + r.value + '"' : ''}`
        : r.ok ? 'Current value — not in the Implements list. Pick one from the list when you can.'
        : `"${t}" ${IMPLEMENT_NOT_IN_LIST}.`;
}

// One form, two groups. The other group's sections are hidden AND disabled,
// so they are neither validated nor read. A heavy unit therefore never reaches
// the John Deere component selects — whose "isGood(x) ? 'Good' : 'Breakdown'"
// preselect turned every blank field into 'Breakdown' and wrote it on Save.
function setUnitFormGroup(g) {
    document.getElementById('formUnitGroup').value = g;
    document.querySelectorAll('#unitForm [data-group-only]').forEach(el => {
        const match = el.dataset.groupOnly === g;
        el.style.display = match ? '' : 'none';
        el.querySelectorAll('input, select, textarea').forEach(i => { i.disabled = !match; });
    });
    document.querySelectorAll('#unitForm option[data-temp]').forEach(o => o.remove());
    const legend = document.getElementById('unitFormLegend');
    if (legend) legend.textContent = g === 'heavy' ? 'Category & Notes' : 'Category, License & Notes';
    if (g === 'heavy') populateHeavySuggestionLists();
}

function populateHeavySuggestionLists() {
    const heavy = globalData.filter(isHeavy);
    const fill = (id, items) => {
        const el = document.getElementById(id);
        if (el) el.innerHTML = items.map(v => `<option value="${escapeHtml(v)}"></option>`).join('');
    };
    fill('heavyMachineTypeList', _mergeSuggestions(HEAVY_MACHINE_TYPES, heavy.map(u => u.machineType)));
    fill('heavyWorkToolList', _mergeSuggestions(HEAVY_WORK_TOOLS, heavy.map(u => u.workTool)));
}

// A heavy component with no value shows "— belum diisi —" and is not sent,
// instead of being silently turned into 'Breakdown' (or written as '').
function setHealthSelect(el, v) {
    if (isGood(v)) { el.value = 'Good'; return; }
    if (isNotInstalled(v) && [...el.options].some(o => o.value === NOT_INSTALLED)) { el.value = NOT_INSTALLED; return; }
    if (!sameStoredValue(v, '')) { el.value = 'Breakdown'; return; }
    el.insertAdjacentHTML('afterbegin', '<option value="" data-temp>— not set —</option>');
    el.value = '';
}

function showAddForm() {
    if (!requireEdit('editUnits')) return;
    _unitFormShown = null;
    const g = effectiveEditGroup();
    document.getElementById('modalTitle').textContent = g === 'heavy' ? `Add ${UNIT_GROUPS.heavy.label}` : 'Add Unit';
    document.getElementById('editUnitId').value = '';
    document.getElementById('unitForm').reset();
    setUnitFormGroup(g);
    renderUserCategoryOptions();
    populateImplementUnitList();
    updateImplementHint();
    document.getElementById('unitModal').classList.add('open');
}

function editUnit(id) {
    if (!requireEdit('editUnits')) return;
    const unit = globalData.find(d => d.id === id);
    if (!unit) return;
    // The tractor form would read its absent components as 'Breakdown' and
    // write them back on Save — the damage the unit's group exists to stop.
    if (hasUnreadableGroup(unit)) {
        // showToast renders HTML, and this value is by definition one nobody
        // vetted — escape it.
        showToast(`This unit's group ("${plainText(unit.unitGroup)}") is unknown. Set it first via Decision Inbox → Data Check.`, 'warning');
        return;
    }

    const g = unitGroupOf(unit);
    setUnitFormGroup(g);
    if (g === 'heavy') { editHeavyUnit(unit); return; }

    document.getElementById('modalTitle').textContent = 'Edit Unit';
    document.getElementById('editUnitId').value = id;
    // `|| ''`: an absent field assigned as-is shows — and saves — "undefined".
    document.getElementById('formName').value = unit.name || '';
    document.getElementById('formModel').value = unit.model || '';
    document.getElementById('formSN').value = unit.sn || '';
    populateImplementUnitList();
    document.getElementById('formImplement').value = unit.implement || '';
    document.getElementById('formSite').value = unit.site || '';
    document.getElementById('formYearReceived').value = unit.yearReceived || '';
    document.getElementById('formStatus').value = isGood(unit.status) ? 'Good' : 'Breakdown';
    document.getElementById('formDisplay').value = healthSelectValue(unit.display);
    document.getElementById('formGPS').value = healthSelectValue(unit.gps);
    document.getElementById('formSteering').value = healthSelectValue(unit.steering);
    document.getElementById('formJDLink').value = healthSelectValue(unit.jdlink);

    // License & notes
    renderUserCategoryOptions();
    document.getElementById('formUserCategory').value   = unit.userCategory || '';
    document.getElementById('formGpsLicense').value     = unit.gpsLicense || '';
    document.getElementById('formLicenseDisplay').value = unit.licenseDisplay || '';
    // New dual-license date pairs; fall back to legacy licenseStartDate /
    // licenseEndDate (which were GPS-license dates historically) if the new
    // GPS-specific fields are empty.
    document.getElementById('formGpsLicenseStart').value =
        unit.gpsLicenseStartDate || unit.licenseStartDate || '';
    document.getElementById('formGpsLicenseEnd').value =
        unit.gpsLicenseEndDate || unit.licenseEndDate || '';
    document.getElementById('formDisplayLicenseStart').value = unit.displayLicenseStartDate || '';
    document.getElementById('formDisplayLicenseEnd').value   = unit.displayLicenseEndDate || '';
    document.getElementById('formRemarks').value        = unit.remarks || '';

    // Show breakdown reason if this unit is currently in Breakdown
    const bdBox = document.getElementById('breakdownReasonDisplay');
    const bdInfo = document.getElementById('breakdownReasonInfo');
    if (!isGood(unit.status) && unit.breakdownReason) {
        bdInfo.textContent = unit.breakdownReason;
        bdBox.style.display = '';
    } else {
        bdInfo.textContent = '';
        bdBox.style.display = 'none';
    }

    _unitFormShown = readUnitForm('tractor');
    updateImplementHint();
    document.getElementById('unitModal').classList.add('open');
}

function editHeavyUnit(unit) {
    const set = (id, v) => { document.getElementById(id).value = v == null ? '' : v; };
    document.getElementById('modalTitle').textContent = `Edit ${UNIT_GROUPS.heavy.label}`;
    set('editUnitId', unit.id);
    set('formName', unit.name); set('formModel', unit.model); set('formSN', unit.sn);
    set('formHeavyBrand', unit.brand);
    set('formMachineType', unit.machineType); set('formAssetCode', unit.assetCode); set('formWorkTool', unit.workTool);
    set('formSite', unit.site); set('formYearReceived', unit.yearReceived);
    document.getElementById('formStatus').value = isGood(unit.status) ? 'Good' : 'Breakdown';
    HEAVY_FORM_SELECTS.forEach(([key, elId]) => setHealthSelect(document.getElementById(elId), unit[key]));
    renderUserCategoryOptions();
    set('formUserCategory', unit.userCategory);
    set('formRemarks', unit.remarks);
    const bdBox = document.getElementById('breakdownReasonDisplay');
    const bdInfo = document.getElementById('breakdownReasonInfo');
    const show = !isGood(unit.status) && unit.breakdownReason;
    bdInfo.textContent = show ? unit.breakdownReason : '';
    bdBox.style.display = show ? '' : 'none';
    _unitFormShown = readUnitForm('heavy');
    updateImplementHint();
    document.getElementById('unitModal').classList.add('open');
}
const HEAVY_FORM_SELECTS = [['cameraAi', 'formCameraAi'], ['telematicBox', 'formTelematicBox'],
                            ['switchLimiter', 'formSwitchLimiter'], ['rotaryLamp', 'formRotaryLamp']];

// Checked on the form, not inside updateUnit, so the message appears once and
// a bulk CSV import is not stopped row by row.
//
// addUnits has always rejected a duplicate serial number; updateUnit never
// looked at it, so the edit form could quietly create a second unit with the
// same SN. That matters more than it sounds: SN is the key a CSV import
// matches on, so a duplicate makes every later import ambiguous about which
// unit it is updating. saveDevice already does this correctly.
function checkUnitFields(id, fields) {
    if (fields.implement !== undefined) {
        const unit = id ? globalData.find(u => u.id === id) : null;
        const r = checkImplementValue(fields.implement, unit ? unit.implement : null);
        if (!r.ok) {
            showToast(`Implement "${r.value}" ${IMPLEMENT_NOT_IN_LIST}`, 'warning');
            const el = document.getElementById('formImplement');
            if (el) el.focus();
            return false;
        }
        fields.implement = r.value;
    }
    if (fields.brand !== undefined) {
        const unit = id ? globalData.find(u => u.id === id) : null;
        const r = checkMasterValue('heavyBrand', fields.brand, unit ? unit.brand : null);
        if (!r.ok) {
            showToast(`Brand "${r.value}" ${masterNotInList('heavyBrand')}`, 'warning');
            const el = document.getElementById('formHeavyBrand');
            if (el) el.focus();
            return false;
        }
        fields.brand = r.value;
    }
    if (fields.site !== undefined) {
        const unit = id ? globalData.find(u => u.id === id) : null;
        const r = checkMasterValue('site', fields.site, unit ? unit.site : null);
        if (!r.ok) {
            showToast(`Site "${r.value}" ${masterNotInList('site')}`, 'warning');
            const el = document.getElementById('formSite');
            if (el) el.focus();
            return false;
        }
        fields.site = r.value;
    }
    const sn = (fields.sn || '').trim();
    if (sn) {
        const clash = globalData.find(u => u.id !== id && (u.sn || '').toLowerCase() === sn.toLowerCase());
        if (clash) {
            // Serial numbers are unique across BOTH groups. Name the group only
            // when the clash is in the other one, so the tractor message is
            // unchanged.
            const self = id ? globalData.find(u => u.id === id) : null;
            const mine = self ? unitGroupOf(self) : normalizeGroupKey(fields.unitGroup) || 'tractor';
            const where = unitGroupOf(clash) !== mine ? ` (${groupDef(unitGroupOf(clash)).shortLabel})` : '';
            showToast(`SN "${sn}" is already used by unit "${clash.name || '-'}"${where}`, 'warning');
            return false;
        }
    }
    // A duplicate asset code is unusual but not impossible (a re-painted hull),
    // so it asks rather than refuses.
    const code = (fields.assetCode || '').trim();
    if (code) {
        const dup = globalData.find(u => u.id !== id && isHeavy(u) && (u.assetCode || '').trim().toLowerCase() === code.toLowerCase());
        if (dup && !confirm(`Asset number "${code}" is already used by "${dup.name || '-'}". Save anyway?`)) return false;
    }
    // An end date before its start date leaves the unit reading "expired" while
    // its licence has not begun — and applyExpiredLicenseDowngrades acts on it.
    const ranges = [
        ['GPS', fields.gpsLicenseStartDate, fields.gpsLicenseEndDate],
        ['Display', fields.displayLicenseStartDate, fields.displayLicenseEndDate]
    ];
    for (const [label, from, to] of ranges) {
        if (from && to && to < from) {
            showToast(`The ${label} license expiry date is earlier than its start date`, 'warning');
            return false;
        }
    }
    return true;
}

function heavyFormFields() {
    const val = id => document.getElementById(id).value.trim();
    const f = {
        name: val('formName'), model: val('formModel'), sn: val('formSN'), brand: val('formHeavyBrand'),
        machineType: val('formMachineType'), assetCode: val('formAssetCode'), workTool: val('formWorkTool'),
        site: val('formSite'), yearReceived: val('formYearReceived'),
        status: document.getElementById('formStatus').value,
        userCategory: document.getElementById('formUserCategory').value,
        remarks: val('formRemarks')
    };
    // A component left on "— belum diisi —" is simply not sent.
    HEAVY_FORM_SELECTS.forEach(([key, elId]) => {
        const v = document.getElementById(elId).value;
        if (v !== '') f[key] = v;
    });
    return f;
}

function saveUnit(event) {
    event.preventDefault();
    if (!requireEdit('editUnits')) return;

    const id = document.getElementById('editUnitId').value;
    // The group of an existing unit comes from the unit — it cannot change.
    const existing = id ? globalData.find(d => d.id === id) : null;
    const g = existing ? unitGroupOf(existing)
                       : (document.getElementById('formUnitGroup').value === 'heavy' ? 'heavy' : 'tractor');
    const full = readUnitForm(g);
    // Editing writes only what the person CHANGED on the form, compared with
    // what it showed when it opened. Writing the whole form rewrote fields
    // nobody touched: a category not in the list became '', a blank
    // component became 'Breakdown', and a status another device set while
    // the form was open was quietly set back.
    let fields = full;
    if (existing && _unitFormShown) {
        fields = {};
        Object.keys(full).forEach(k => { if (full[k] !== _unitFormShown[k]) fields[k] = full[k]; });
        if (!Object.keys(fields).length) {
            showToast('No changes', 'info');
            closeModal(true);
            return;
        }
    }
    // Stamped here — BEFORE the breakdown-reason stash below. A new unit saved
    // as Breakdown goes through that stash and is committed later from it, so
    // stamping afterwards would be lost and the unit would land as a tractor.
    if (!id) fields.unitGroup = g;

    const checked = { ...full, ...fields };
    if (!checkUnitFields(id, checked)) return;
    // checkUnitFields stores the Implements list's own spelling.
    if (fields.implement !== undefined) fields.implement = checked.implement;
    if (fields.site !== undefined) fields.site = checked.site;
    if (fields.brand !== undefined) fields.brand = checked.brand;

    if (existing && !confirmGoodWithOpenDamage([{ unit: existing, fields }])) return;

    // If status is changing TO Breakdown, prompt for a reason first.
    if (fields.status !== undefined && !isGood(fields.status)) {
        const existingUnit = id ? globalData.find(d => d.id === id) : null;
        const wasGood = existingUnit ? isGood(existingUnit.status) : true;
        if (wasGood) {
            _pendingBreakdown = { unitId: id, fields, isInline: false };
            document.getElementById('breakdownReasonText').value = '';
            document.getElementById('breakdownReasonModal').classList.add('open');
            return;
        }
    }

    _commitSaveUnit(id, fields);
}

let _unitFormShown = null;   // the edit form's values when it opened

function readUnitForm(g) {
    return g === 'heavy' ? heavyFormFields() : {
        name: document.getElementById('formName').value.trim(),
        model: document.getElementById('formModel').value.trim(),
        sn: document.getElementById('formSN').value.trim(),
        implement: document.getElementById('formImplement').value.trim(),
        site: document.getElementById('formSite').value.trim(),
        yearReceived: document.getElementById('formYearReceived').value.trim(),
        status: document.getElementById('formStatus').value,
        display: document.getElementById('formDisplay').value,
        gps: document.getElementById('formGPS').value,
        steering: document.getElementById('formSteering').value,
        jdlink: document.getElementById('formJDLink').value,
        userCategory: document.getElementById('formUserCategory').value,
        gpsLicense: document.getElementById('formGpsLicense').value,
        licenseDisplay: document.getElementById('formLicenseDisplay').value,
        gpsLicenseStartDate: document.getElementById('formGpsLicenseStart').value || '',
        gpsLicenseEndDate:   document.getElementById('formGpsLicenseEnd').value   || '',
        displayLicenseStartDate: document.getElementById('formDisplayLicenseStart').value || '',
        displayLicenseEndDate:   document.getElementById('formDisplayLicenseEnd').value   || '',
        remarks: document.getElementById('formRemarks').value.trim()
    };
}

function _commitSaveUnit(id, fields) {
    if (!requireEdit('editUnits')) return;
    if (id) {
        const nm = fields.name || ((globalData.find(d => d.id === id) || {}).name) || '';
        if (updateUnit(id, fields)) showToast(`Unit "${nm}" updated`, 'success');
        else showToast(`Unit "${nm}" not saved — no changes you are allowed to write`, 'warning');
    } else {
        const firstHeavy = fields.unitGroup === 'heavy' && !hasHeavyUnits();
        const newUnit = { id: generateId(), ...fields, downtimeHistory: [], breakdownStartedAt: null };
        const { added, skippedDetails } = addUnits([newUnit]);
        const reason = skippedDetails && skippedDetails[0] && skippedDetails[0].reason;
        if (added > 0) {
            showToast(`Unit "${fields.name}" added`, 'success');
            // The scope selector exists only when both groups do; with
            // heavy units alone the dashboard simply shows them.
            if (firstHeavy) showToast(hasTractorUnits()
                ? `${UNIT_GROUPS.heavy.label} shows on the Dashboard via the ${UNIT_GROUPS.heavy.label} / All scope`
                : `${UNIT_GROUPS.heavy.label} now shows on the Dashboard`, 'info');
        } else if (!reason || reason === 'Duplicate serial number') {
            showToast(`Duplicate serial number "${fields.sn}" — unit not added`, 'warning');
        } else {
            showToast(`${reason} — unit not added`, 'warning');
        }
    }

    closeModal(true);
    renderEditTable();
}

// Auto-fill expiration to start + 1 year (still editable). One helper per
// license kind so the onchange on each start-date input targets the right
// expiration field.
function autoFillGpsLicenseEnd()     { _autoFillEnd('formGpsLicenseStart',     'formGpsLicenseEnd'); }
function autoFillDisplayLicenseEnd() { _autoFillEnd('formDisplayLicenseStart', 'formDisplayLicenseEnd'); }
function _autoFillEnd(startId, endId) {
    const startEl = document.getElementById(startId);
    const endEl = document.getElementById(endId);
    if (!startEl || !endEl) return;
    if (!startEl.value) return;
    if (endEl.value) return;
    const end = addOneYearISO(startEl.value);
    if (!end) return;
    endEl.value = end;
}

// Compute expiry status for a single end-date string.
// Returns one of: { kind: 'none'|'expired'|'soon'|'ok', label, daysLeft }
function getExpiryStatus(endDate) {
    if (!endDate) return { kind: 'none', label: '—' };
    const end = parseLocalDate(endDate);
    if (!end) return { kind: 'none', label: '—' };
    const today = new Date();
    today.setHours(0, 0, 0, 0);
    end.setHours(0, 0, 0, 0);
    const days = Math.round((end - today) / 86400000);
    // Valid through the whole end date (2.49.0: that day reads "Last day").
    if (days < 0)  return { kind: 'expired', label: `Expired ${-days}d ago`, daysLeft: days };
    if (days <= 30) return { kind: 'soon',    label: days === 0 ? 'Last day' : `${days}d left`, daysLeft: days };
    return { kind: 'ok', label: `${days}d left`, daysLeft: days };
}

// Auto-downgrade: a premium license that has EXPIRED falls back to the lower
// tier (GPS SF-RTK → SF-1, Display G5 Advance → G5 Basic). Display-only —
// the stored value stays as-is; renewing the date brings the premium tier back.
function effectiveLicense(unit, kind) {
    const rawType = kind === 'display' ? (unit.licenseDisplay || '') : (unit.gpsLicense || '');
    const end = getLicenseEndDate(unit, kind);
    const status = getExpiryStatus(end);
    const premium  = kind === 'display' ? 'G5 Advance' : 'SF-RTK';
    const fallback = kind === 'display' ? 'G5 Basic'   : 'SF-1';
    const downgraded = rawType === premium && status.kind === 'expired';
    // Already written down to the fallback tier by applyExpiredLicenseDowngrades:
    // rawType and end carry no trace of that any more, so the archived expiry is
    // what says it happened. Requiring an empty end date keeps a unit that was
    // simply issued a fresh fallback licence from being mislabelled.
    const archived = kind === 'display' ? unit.displayLicenseExpiredAt : unit.gpsLicenseExpiredAt;
    if (!downgraded && rawType === fallback && archived && !end) {
        return { type: fallback, rawType, premium, fallback, downgraded: true, status, end: archived };
    }
    return { type: downgraded ? fallback : rawType, rawType, premium, fallback, downgraded, status, end };
}

// Once a premium licence's expiry has passed the receiver really is running on
// the lower tier, so write that into the data instead of only painting it:
// SF-RTK → SF-1, G5 Advance → G5 Basic, clearing the expiry date because the
// fallback tier has none. The premium tier is not lost — it stays in the
// licence-stock ledger, and recording a new Distribusi restores it with fresh
// dates. A unit that fell back while the ledger holds a valid renewal is put on
// that renewal instead. Idempotent: once written, neither case matches again.
let _downgradeScanQueued = false;
function scheduleExpiredLicenseDowngrades() {
    if (_downgradeScanQueued) return;
    _downgradeScanQueued = true;
    // Deferred so it runs outside applyCloudUnitsSnapshot's suppressCloudWrites
    // window — otherwise the change would never reach Firestore.
    setTimeout(() => {
        _downgradeScanQueued = false;
        // Not from a copy kept on this device: the licence may have been renewed since
        // on another one. The listeners schedule this again once the server confirms.
        if (_unitsConfirmed && _licensesConfirmed) applyExpiredLicenseDowngrades();
    }, 0);
}

function applyExpiredLicenseDowngrades() {
    // Viewers must not write; their session would just fail against the rules.
    if (!hasAccess('editUnits', 'edit')) return 0;
    // A device copy reloaded when an account limit changed may be weeks old:
    // writing whole units from it would undo newer changes in the cloud.
    if (_unitsFromDeviceOnly) return 0;
    let down = 0, renewed = 0;
    const ledger = new Map(licenseSyncPlan().rows.map(r => [r.key, r]));
    globalData.slice().forEach(u => {
        // SF/G5 licences are John Deere only — and a unit of unreadable group
        // is not known to be one.
        if (isHeavy(u) || hasUnreadableGroup(u)) return;
        const fields = {};
        let back = false;
        Object.keys(_LIC_FIELDS).forEach(kind => {
            const F = _LIC_FIELDS[kind];
            const eff = effectiveLicense(u, kind);
            if (!eff.downgraded) return;
            // The ledger already holds a renewal that is still valid (recorded by someone
            // who may not edit units, or lost from the unit): the licence is not out.
            const row = ledger.get(u.id + '|' + kind);
            if (row && row.status === 'update' && row.target.type === F.premium) {
                Object.assign(fields, row.fields);
                back = true;
                return;
            }
            // Only a date written as YYYY-MM-DD is trusted enough to act on: a
            // stored '01/10/2026' reads month-first, looks expired, and would
            // downgrade a licence that is still valid — permanently.
            if (eff.rawType !== F.premium || !isoDistributionDate(eff.end)) return;
            fields[F.type] = F.fallback;
            // Keep the expiry that caused the downgrade. Blanking it outright
            // destroyed the only record of when the premium tier ran out, and
            // the only way to tell a unit that was downgraded from one that
            // never held a premium licence at all.
            fields[F.expiredAt] = eff.end;
            fields[F.end] = '';
            // getLicenseEndDate falls back to the legacy field, so clear it too.
            if (kind === 'gps' && u.licenseEndDate) fields.licenseEndDate = '';
        });
        if (Object.keys(fields).length && updateUnit(u.id, fields)) { if (back) renewed++; else down++; }
    });
    const n = down + renewed;
    if (n > 0) {
        if (down) showToast(`${down} unit(s) automatically moved to the fallback tier (license expired)`, 'info');
        if (renewed) showToast(`${renewed} unit(s) back on SF-RTK / G5 Advance from the renewal in License Stock`, 'success');
        if (currentView === 'editUnits') renderEditTable();
        else if (currentView === 'dashboard') updateDashboard(filteredData);
    }
    return n;
}

// Render the license-type badge for a table cell, showing the effective tier
// (with a small marker + tooltip when auto-downgraded).
function licenseTypeBadge(unit, kind) {
    const eff = effectiveLicense(unit, kind);
    if (!eff.type) return '<span style="color:var(--text-light);font-size:11px">—</span>';
    if (eff.downgraded) {
        const tt = `Auto-downgraded from ${eff.premium} (expired ${eff.end})`;
        return `<span class="badge badge-cat" style="font-size:10px" title="${escapeHtml(tt)}"><i class="fas fa-arrow-turn-down" style="font-size:9px;opacity:.7"></i> ${escapeHtml(eff.type)}</span>`;
    }
    return `<span class="badge badge-good" style="font-size:10px">${escapeHtml(eff.type)}</span>`;
}

// Pick the effective end date for a license kind. Falls back to the legacy
// `licenseEndDate` for `gps` only, since historically that single field
// stored the GPS-license expiry. Display kind has no legacy fallback.
function getLicenseEndDate(unit, kind) {
    if (!unit) return '';
    if (kind === 'display') return unit.displayLicenseEndDate || '';
    return unit.gpsLicenseEndDate || unit.licenseEndDate || '';
}

// The end date that can make a licence expire. SF-1 and G5 Basic are the base
// tiers and do not run out, so a date stored on them (an old one-off import,
// a CSV column) is ignored here: no "Expired" badge, alert or count. The
// stored date itself is left alone — getLicenseEndDate still returns it.
function licenseExpiryEnd(unit, kind) {
    if (!unit) return '';
    const type = canonicalLicenseType(kind === 'display' ? unit.licenseDisplay : unit.gpsLicense);
    if (type === (kind === 'display' ? 'G5 Basic' : 'SF-1')) return '';
    return getLicenseEndDate(unit, kind);
}

// Render an expiry badge for either 'gps' or 'display' license.
function licenseBadgeFor(unit, kind) {
    const end = licenseExpiryEnd(unit, kind);
    const s = getExpiryStatus(end);
    if (s.kind === 'none') return '<span style="color:var(--text-light);font-size:11px">—</span>';
    // Auto-downgraded premium → show a neutral "on fallback tier" badge instead
    // of a red expired one (the receiver still works on SF-1 / G5 Basic).
    const eff = effectiveLicense(unit, kind);
    if (eff.downgraded) {
        const tt = `Auto-fallback from ${eff.premium} (expired ${end})`;
        return `<span class="license-badge license-badge--ok" title="${escapeHtml(tt)}"><i class="fas fa-circle-check"></i> ${escapeHtml(eff.fallback)}</span>`;
    }
    const cls = `license-badge license-badge--${s.kind}`;
    const icon = s.kind === 'expired' ? 'circle-xmark'
               : s.kind === 'soon'    ? 'triangle-exclamation'
               : 'circle-check';
    const labelName = kind === 'display' ? (unit.licenseDisplay || 'Display') : (unit.gpsLicense || 'GPS');
    const tt = `${labelName} · Expires: ${end}`;
    return `<span class="${cls}" title="${escapeHtml(tt)}"><i class="fas fa-${icon}"></i> ${escapeHtml(s.label)}</span>`;
}

// force: after a save, when nothing typed is being thrown away.
function closeModal(force) {
    if (!force && document.getElementById('unitModal').classList.contains('open') && !okToDiscardTyping('unitForm')) return;
    document.getElementById('unitModal').classList.remove('open');
}

__otPartLoaded('units-edit');
