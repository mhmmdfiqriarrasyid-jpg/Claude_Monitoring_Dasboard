// @part datacheck — Periksa data: finds records that are already wrong
// ============================================================
// PERIKSA DATA — finds records that are already wrong
// ------------------------------------------------------------
// Validation stops new mistakes; this finds the ones already stored. Each
// check is a small pure function returning findings, so each can be tested on
// its own and a wrong one can be removed without touching the others.
//
// Nothing here writes except the whitespace tidy-up, which is the only fix
// that cannot change what a value means. Everything else points at the record
// and leaves the judgement to a person.
// ============================================================

// Characters that survive .trim() and make two identical-looking strings
// different to a computer. This is not hypothetical: a unit name carrying one
// of these is what made a migration rewrite a record that already matched.
const INVISIBLE_RE = /[ ​-‍﻿]/;

function dc(kind, label, detail, goTo, extra) {
    return { kind, label, detail, goTo, ...(extra || {}) };
}

// Two records claiming the same serial number. Worse than untidy: SN is the
// key a CSV import matches on, so a duplicate makes every later import
// ambiguous about which record it is updating.
function dcDuplicateSerials() {
    const out = [];
    const scan = (list, what, goTo) => {
        const seen = new Map();
        (list || []).forEach(r => {
            const sn = (r.sn || '').trim().toLowerCase();
            if (!sn) return;
            if (seen.has(sn)) {
                out.push(dc('sn-ganda', `${what}: ${r.sn}`,
                    `Used by "${seen.get(sn)}" and "${r.name || r.type || '-'}"`,
                    goTo === 'editUnits' ? unitEditTarget(r) : goTo));
            } else {
                seen.set(sn, r.name || r.type || '-');
            }
        });
    };
    scan(globalData, 'Unit', 'editUnits');
    scan(warehouseDevices, 'Device', 'warehouseDevices');
    return out;
}

function dcInvisibleCharacters() {
    const out = [];
    globalData.forEach(u => {
        ['name', 'sn', 'site'].forEach(f => {
            const v = u[f];
            if (typeof v !== 'string' || !v) return;
            if (INVISIBLE_RE.test(v) || v !== v.trim()) {
                out.push(dc('spasi', `Unit ${u.name || u.sn || u.id}`,
                    `Field "${f}" has extra spaces or invisible characters`, unitEditTarget(u),
                    { unitId: u.id, field: f, fixable: true }));
            }
        });
    });
    return out;
}

// "PT. GPA" and "PT GPA" split one company into two rows in the recap, and
// nothing on screen shows why the totals look wrong. Grouped by a key that
// ignores case, punctuation and spacing.
function dcSiteVariants() {
    const groups = new Map();
    globalData.forEach(u => {
        const raw = (u.site || '').trim();
        if (!raw) return;
        const key = raw.toLowerCase().replace(/[^a-z0-9]/g, '');
        if (!key) return;
        const g = groups.get(key) || new Map();
        g.set(raw, (g.get(raw) || 0) + 1);
        groups.set(key, g);
    });
    const out = [];
    groups.forEach(variants => {
        if (variants.size < 2) return;
        const parts = [...variants.entries()]
            .sort((a, b) => b[1] - a[1])
            .map(([v, n]) => `"${v}" (${n})`);
        out.push(dc('site-beda-tipis', 'Site name spelled several ways',
            parts.join(' · '), 'editUnits', { merge: { field: 'site', values: [...variants.keys()] } }));
    });
    return out;
}

// A member with no company, or a unit with no site, silently drops out of the
// per-company recap — the numbers simply come up short with no row to explain it.
function dcMissingCompany() {
    const out = [];
    (teamMembers || []).forEach(m => {
        if (m.active === false) return;
        if (!(companyOf(m) || '').trim()) {
            out.push(dc('tanpa-perusahaan', `Member: ${m.name}`,
                'No company set — their hours are not in any recap', 'team'));
        }
    });
    globalData.forEach(u => {
        if (!(u.site || '').trim()) {
            out.push(dc('tanpa-site', `Unit: ${u.name || u.sn || u.id}`,
                'No site set — not counted in the per-company split', unitEditTarget(u),
                { unitId: u.id }));
        }
    });
    return out;
}

// Leftovers from before the hours were validated on save.
function dcWorkLogHours() {
    const out = [];
    (workLogs || []).forEach(w => {
        const s = parseHHMM(w.start), e = parseHHMM(w.end);
        const who = `${memberNameOf(w)} · ${w.date}`;
        if ((s == null) !== (e == null)) {
            out.push(dc('jam-sebelah', `Report: ${who}`, 'Only one of the times is filled in', 'teamLog'));
            return;
        }
        if (s == null) return;
        const mins = workLogMinutes(w);
        if (mins === 0) {
            out.push(dc('jam-nol', `Report: ${who}`, 'Counts as 0 hours', 'teamLog'));
        } else if (mins >= WORKLOG_LONG_SHIFT_MIN) {
            out.push(dc('jam-panjang', `Report: ${who}`,
                `Counts as ${formatMinutes(mins)} — the times may be swapped`, 'teamLog'));
        }
    });
    return out;
}

function dcFutureDates() {
    const today = toISODate();
    const out = [];
    const scan = (list, what, goTo) => (list || []).forEach(r => {
        if (r.date && r.date > today) {
            out.push(dc('tanggal-depan', `${what}: ${r.date}`,
                'Date is in the future — the year may be mistyped', goTo));
        }
    });
    scan(workLogs, 'Report', 'teamLog');
    scan(globalDamages, 'Damage', 'damage');
    scan(stockLedger, 'Stock', 'warehouseStock');
    scan(globalLicenseStock, 'License', 'licenseStock');
    return out;
}

// A licence that starts and expires on the same day is not a real record. It
// is the signature of the Excel migrations that were removed in v100 — all 52
// rows of their payload had start == end — so this is how to tell whether they
// ever managed to run somewhere before they were deleted.
function dcLicenceDates() {
    const out = [];
    globalData.forEach(u => {
        const pairs = [
            ['GPS', u.gpsLicenseStartDate, u.gpsLicenseEndDate],
            ['Display', u.displayLicenseStartDate, u.displayLicenseEndDate]
        ];
        pairs.forEach(([label, from, to]) => {
            if (!from || !to) return;
            const name = u.name || u.sn || u.id;
            if (from === to) {
                out.push(dc('lisensi-sehari', `Unit: ${name}`,
                    `${label} license starts and expires on the same day (${from})`, 'editUnits',
                    { unitId: u.id }));
            } else if (to < from) {
                out.push(dc('lisensi-terbalik', `Unit: ${name}`,
                    `${label} license expires (${to}) before it starts (${from})`, 'editUnits',
                    { unitId: u.id }));
            }
        });
    });
    return out;
}

function dcOrphanDamage() {
    const ids = new Set(globalData.map(u => u.id));
    const sns = new Set(globalData.map(u => (u.sn || '').toLowerCase()).filter(Boolean));
    return (globalDamages || []).filter(d => {
        if (d.unitId && ids.has(d.unitId)) return false;
        if (d.sn && sns.has(String(d.sn).toLowerCase())) return false;
        return true;
    }).map(d => dc('kerusakan-yatim', `Damage: ${d.unitName || d.sn || '-'}`,
        'The unit no longer exists — this record cannot be traced', 'damage'));
}

function dcNegativeStock() {
    return stockSummary().filter(s => s.qty < 0).map(s =>
        dc('stok-minus', `Stock: ${s.name}`,
            `Balance ${s.qty} — usually the item name differs slightly from an existing one`,
            'warehouseStock'));
}

// Izin dan sakit yang sudah disetujui tetapi tidak ada suratnya. Alpa
// dikecualikan: alpa memang berarti tanpa keterangan, jadi menandainya akan
// menghasilkan temuan yang tidak pernah bisa diselesaikan.
//
// Ini membaca docCount di record induknya, bukan koleksi suratnya — koleksi itu
// tidak pernah dilanggan, dan semua pemeriksaan di sini membaca larik di memori
// secara sinkron.
function dcLeaveWithoutDoc() {
    return (leaveRequests || [])
        .filter(r => r.type !== 'alpa'
            && workLogApproval(r) === 'approved'
            && leaveDocCount(r) === 0)
        .map(r => dc('izin-tanpa-surat',
            `${leaveTypeLabel(r)}: ${memberNameOf(r)}`,
            `Approved for ${leaveRangeLabel(r)} but no letter is attached.`,
            'leave'));
}

// Sisa dari data sebelum validasi rentang ada. Tanggal selesai lebih awal dari
// tanggal mulai membuat jumlah harinya nol dan penanda di grid shift tidak
// pernah muncul.
function dcLeaveReversed() {
    return (leaveRequests || [])
        .filter(r => r.dateFrom && r.dateTo && r.dateTo < r.dateFrom)
        .map(r => dc('izin-terbalik',
            `${leaveTypeLabel(r)}: ${memberNameOf(r)}`,
            `End date (${r.dateTo}) is earlier than start date (${r.dateFrom}).`,
            'leave'));
}

// A unit carrying the other group's fields — e.g. an excavator saved from a
// v108 tab that still thought it was a tractor, with gps:'Breakdown'. The
// values are never read for the unit's own group, so clearing them cannot
// change what the unit means; that is why this one is fixable in bulk.
function dcUnitGroupFields() {
    const out = [];
    globalData.forEach(u => {
        // Only a value that is set AND unreadable. 'Alat Berat' is not
        // canonical but reads correctly, so it is not flagged. Such a unit
        // gets no "stray fields" finding: which fields are stray depends on
        // the group nobody knows yet, and clearing them would wipe real data.
        if (hasUnreadableGroup(u)) {
            const guess = guessUnitGroup(u);
            out.push(dc('kelompok-tak-dikenal', `Unit: ${u.name || u.sn || u.id}`,
                `Unknown group "${u.unitGroup}" — read as ${UNIT_GROUPS.tractor.label}, and cannot be edited until its group is set`
                + (guess ? `. Its contents match ${UNIT_GROUPS[guess].label}.` : '.'),
                unitEditTarget(u), { unitId: u.id, setGroup: true }));
            return;
        }
        const stray = strayGroupFields(u);
        if (stray.length) {
            const g = groupDef(unitGroupOf(u));
            out.push(dc('kelompok-silang', `${g.shortLabel}: ${u.name || u.sn || u.id}`,
                `${g.shortLabel} carries fields of another group: ${stray.map(x => `${COMPONENT_LABELS[x.field] || UNIT_FIELD_LABELS[x.field] || x.field}=${x.value}`).join(', ')}`,
                unitEditTarget(u), { unitId: u.id, fixable: true, stray: stray.map(x => x.field) }));
        }
    });
    return out;
}

// What a unit of unknown group most likely is, judged by which group's own
// fields carry a value. null when both or neither do — then only a person can
// say, and the prompt offers no default.
function guessUnitGroup(u) {
    const has = f => !sameStoredValue(u[f], '');
    const heavy = HEAVY_ONLY_FIELDS.some(has);
    const tractor = TRACTOR_ONLY_FIELDS.some(has);
    if (heavy && !tractor) return 'heavy';
    if (tractor && !heavy) return 'tractor';
    return null;
}

// Records elsewhere that point across groups: a licence handed to heavy
// equipment, or a damage record naming a component the unit does not have.
function dcGroupReferences() {
    const out = [];
    (globalLicenseStock || []).forEach(r => {
        if (r.txnType !== 'OUT') return;
        const u = liveUnitFor(r);
        if (u && isHeavy(u)) out.push(dc('lisensi-alat-berat', `License: ${u.name || u.sn}`,
            `${r.licenseType || 'License'} distributed to a ${UNIT_GROUPS.heavy.shortLabel} unit — SF/G5 licenses are for ${UNIT_GROUPS.tractor.shortLabel} only`,
            'licenseStock'));
    });
    (globalDamages || []).forEach(r => {
        const u = liveUnitFor(r);
        if (u && r.component && componentGroupConflict(r.component, u)) out.push(dc('kerusakan-komponen-silang',
            `Damage: ${u.name || u.sn}`,
            `Component "${r.component}" does not belong to ${groupDef(unitGroupOf(u)).shortLabel}`, 'damage'));
    });
    return out;
}

// Heavy units whose status (or a component) disagrees with their open damage
// records. Never fixed on its own: a person picks, unit by unit, what is true
// — the unit is broken (set Breakdown and link the records) or the repair is
// done (mark the records done). A unit still in Breakdown because of a damage
// that is done or deleted is offered "Set Good". A record left unticked on
// purpose is not asked about.
function dcDamageStatusSync() {
    const out = [];
    const byUnit = new Map();
    (globalDamages || []).forEach(d => {
        if (d.resolved) return;
        const lu = liveUnitFor(d);
        if (!lu || !isHeavy(lu)) return;
        if (!byUnit.has(lu.id)) byUnit.set(lu.id, []);
        byUnit.get(lu.id).push(d);
    });
    const brief = recs => recs.slice(0, 3).map(d => `${d.damageType}${d.component ? ' / ' + d.component : ''} (${d.date})`).join('; ')
        + (recs.length > 3 ? '; …' : '');
    globalData.filter(isHeavy).forEach(u => {
        const name = u.name || u.sn || u.id;
        const goTo = `damage:heavy:unit:${u.id}`;
        const recs = byUnit.get(u.id) || [];
        ['status', ...HEAVY_COMPONENT_KEYS].forEach(field => {
            if (isBrokenValue(field === 'status' ? u.status : u[field])) return;
            const about = recs.filter(d => {
                if (damageHeldField(d, u) === field) return true;
                // Never linked (refused, or an account without unit rights
                // before v162) — unless left unticked on purpose.
                if (!Object.prototype.hasOwnProperty.call(d, 'drove') || d.drove || d.noHold) return false;
                const t = damageTargetField(d.damageType, d.component, u);
                return t !== DAMAGE_DRIVES_NOTHING && (t || 'status') === field;
            });
            if (!about.length) return;
            out.push(dc('kerusakan-status', `${UNIT_GROUPS.heavy.shortLabel}: ${name}`,
                `${field === 'status' ? 'Status' : damageFieldLabel(field)} is Good, but ${about.length} damage record(s) are still open: ${brief(about)}`,
                goTo, { unitId: u.id, syncFix: 'hold', field, damageIds: about.map(d => d.id) }));
        });
        if (isBrokenValue(u.status) && u.breakdownDamageId && !recs.some(d => damageHeldField(d, u) === 'status')) {
            const src = (globalDamages || []).find(d => d.id === u.breakdownDamageId);
            if (!src || src.resolved) out.push(dc('kerusakan-status', `${UNIT_GROUPS.heavy.shortLabel}: ${name}`,
                `Status is Breakdown, but the damage that set it is ${src ? `marked done (${src.resolvedAt || '-'})` : 'deleted'} and no open damage holds it`,
                goTo, { unitId: u.id, syncFix: 'release', field: 'status' }));
        }
    });
    return out;
}

// Data Check's fix for one finding above, as the person chose it.
function fixDamageSync(unitId, field, action) {
    if (!requireEdit('damage')) return;
    const kind = action === 'release' ? 'release' : 'hold';
    const item = dcDamageStatusSync().find(i => i.unitId === unitId && i.field === field && i.syncFix === kind);
    const unit = globalData.find(u => u.id === unitId);
    if (!item || !unit) { showToast('Already in order', 'info'); renderDataCheck(); return; }
    const name = unit.name || unit.sn || '';
    const what = field === 'status' ? 'status' : damageFieldLabel(field);
    const recs = (item.damageIds || []).map(id => globalDamages.find(d => d.id === id)).filter(Boolean)
        .sort((a, b) => String(a.date || '').localeCompare(String(b.date || '')) || (a.createdAt || 0) - (b.createdAt || 0));
    if (action === 'hold') {
        if (!confirm(`Set the ${what} of "${name}" to Breakdown?\n\n${recs.length} open damage record(s) will hold it there; `
            + 'marking the last of them done sets it Good again.')) return;
        const prev = new Map(recs.map(d => [d.id, { drove: d.drove, noHold: d.noHold }]));
        recs.forEach(d => {
            if (d.drove === field && !d.noHold) return;
            d.drove = field;
            d.noHold = false;
            d.updatedAt = Date.now();
            cloudPushDamage(d);
        });
        saveDamages();
        const fields = field === 'status'
            ? { status: 'Breakdown', breakdownReason: damageBreakdownReason(recs[0]), breakdownDamageId: recs[0].id }
            : { [field]: 'Breakdown' };
        const undo = () => recs.forEach(d => _unlinkOnRefused(d.id, field, name, prev.get(d.id))());
        if (_applyDamageLink(unitId, fields, undo)) showToast(`"${name}" ${what} set to Breakdown`, 'success');
        else { undo(); showToast(`"${name}" was not changed`, 'warning'); }
    } else if (action === 'done') {
        if (!confirm(`Mark ${recs.length} open damage record(s) on "${name}" as done?\n\nThe unit stays Good.`)) return;
        let n = 0;
        recs.forEach(d => { if (resolveDamage(d.id, { confirmed: true, quiet: true })) n++; });
        showToast(`${n} damage record(s) marked as done`, 'success');
    } else {
        if (!confirm(`Set "${name}" back to Good?\n\nThe damage that put it into Breakdown is done, and no open damage holds it.`)) return;
        if (_applyDamageLink(unitId, { status: 'Good' })) showToast(`"${name}" set back to Good`, 'success');
        else showToast(`"${name}" was not changed`, 'warning');
    }
    renderDataCheck();
    scheduleDecisionRefresh();
}

const DATA_CHECKS = [
    { key: 'sn',       label: 'Duplicate serial numbers',   run: dcDuplicateSerials },
    { key: 'spasi',    label: 'Spaces / invisible characters', run: dcInvisibleCharacters },
    { key: 'site',     label: 'Site names spelled differently', run: dcSiteVariants },
    { key: 'kosong',   label: 'Company / site not set', run: dcMissingCompany },
    { key: 'jam',      label: 'Unusual report hours',       run: dcWorkLogHours },
    { key: 'tanggal',  label: 'Dates in the future',        run: dcFutureDates },
    { key: 'lisensi',  label: 'Odd license dates',          run: dcLicenceDates },
    { key: 'yatim',    label: 'Damage without a unit',      run: dcOrphanDamage },
    { key: 'stok',     label: 'Negative stock balance',     run: dcNegativeStock },
    { key: 'surat',    label: 'Leave / sick without letter', run: dcLeaveWithoutDoc },
    { key: 'izin-tgl', label: 'Reversed leave range',        run: dcLeaveReversed },
    { key: 'kelompok', label: 'Unit group fields mismatch', run: dcUnitGroupFields },
    { key: 'kelompok-ref', label: 'License / damage in wrong group', run: dcGroupReferences },
    { key: 'mirip',    label: 'Similar spellings',          run: dcSimilarSpellings },
    { key: 'kurang',   label: 'Key fields not filled',      run: dcMissingKeyFields },
    { key: 'impl-db',  label: 'Implement not in the Implements list', run: dcImplementNotInList },
    { key: 'master',   label: 'Not in a master list',       run: dcNotInMasterLists },
    { key: 'kerusakan-status', label: 'Heavy unit status vs open damage', run: dcDamageStatusSync }
];

function runDataChecks() {
    return DATA_CHECKS.map(c => {
        let items = [];
        // One broken check must not take the whole page down with it.
        try { items = c.run() || []; }
        catch (err) { console.error(`[periksa] ${c.key} gagal:`, err); }
        return { ...c, items };
    });
}

function renderDataCheck() {
    const host = document.getElementById('dataCheckBody');
    if (!host) return;
    const groups = runDataChecks();
    const total = groups.reduce((n, g) => n + g.items.length, 0);
    // Two fixers, each with its own button: invisible characters, and fields
    // that belong to the other unit group.
    const fixable = groups.reduce((n, g) => n + g.items.filter(i => i.fixable && i.kind !== 'kelompok-silang').length, 0);
    const strayFixable = groups.reduce((n, g) => n + g.items.filter(i => i.kind === 'kelompok-silang').length, 0);
    const groupFixBtn = document.getElementById('dataCheckGroupFixBtn');
    if (groupFixBtn) {
        groupFixBtn.style.display = strayFixable ? '' : 'none';
        groupFixBtn.textContent = `Clear other-group fields on ${strayFixable} unit(s)`;
    }
    const groupUnknown = groups.reduce((n, g) => n + g.items.filter(i => i.setGroup).length, 0);
    const groupSetBtn = document.getElementById('dataCheckGroupSetBtn');
    if (groupSetBtn) {
        groupSetBtn.style.display = groupUnknown ? '' : 'none';
        groupSetBtn.textContent = `Set group for ${groupUnknown} unit(s)`;
    }

    const summary = document.getElementById('dataCheckSummary');
    if (summary) {
        summary.textContent = total === 0
            ? 'Nothing suspicious — your data is clean.'
            : `${total} item(s) to look at, in ${groups.filter(g => g.items.length).length} group(s).`;
    }
    const implFix = groups.reduce((n, g) => n + g.items.filter(i => i.implFix).length, 0);
    const implBtn = document.getElementById('dataCheckImplFixBtn');
    if (implBtn) {
        implBtn.style.display = implFix && hasAccess('editUnits', 'edit') ? '' : 'none';
        implBtn.textContent = 'Match implements to the Implements list';
    }
    const fixBtn = document.getElementById('dataCheckFixBtn');
    if (fixBtn) {
        fixBtn.style.display = fixable ? '' : 'none';
        fixBtn.textContent = `Clean up ${fixable} hidden space(s)`;
    }

    if (total === 0) { host.innerHTML = ''; return; }

    host.innerHTML = groups.filter(g => g.items.length).map(g => `
        <div class="datacheck-group">
            <h4>${escapeHtml(g.label)} <span class="datacheck-count">${g.items.length}</span></h4>
            <table class="data-table table--cardable">
                <thead><tr><th>Item</th><th>Details</th><th></th></tr></thead>
                <tbody>${g.items.map(i => `<tr>
                    <td data-label="Item">${escapeHtml(i.label)}</td>
                    <td data-label="Details">${escapeHtml(i.detail)}</td>
                    <td data-label="" style="white-space:nowrap">${damageSyncButtons(i)}${i.merge && canMergeField(i.merge.field)
                        ? `<button type="button" class="btn btn-primary btn-sm" title="Merge these spellings into one"
                            onclick="openValueMerge(${jsArg(i.merge.field)}, ${jsArgList(i.merge.values)})"><i class="fas fa-object-group"></i> Merge…</button> ` : ''}<button type="button" class="btn btn-secondary btn-sm"
                        onclick="goDecision(${jsArg(i.goTo)})">Open</button></td>
                </tr>`).join('')}</tbody>
            </table>
        </div>`).join('');
}

function damageSyncButtons(i) {
    if (!i.syncFix || !hasAccess('damage', 'edit')) return '';
    const a = (action, label, cls) => `<button type="button" class="btn ${cls} btn-sm"
        onclick="fixDamageSync(${jsArg(i.unitId)}, ${jsArg(i.field)}, ${jsArg(action)})">${label}</button> `;
    return i.syncFix === 'release'
        ? a('release', 'Set Good', 'btn-primary')
        : a('hold', 'Set Breakdown', 'btn-primary') + a('done', 'Mark done', 'btn-secondary');
}

// The one automatic fix. Trimming whitespace and stripping zero-width
// characters cannot change what a value means, which is why it is safe to do
// in bulk; every other finding needs a person to decide. Writes go through
// updateUnit, so they are gated by canWriteUnits() and land in the history
// like any other edit.
function fixInvisibleCharacters() {
    if (!requireEdit('editUnits')) return;
    const found = dcInvisibleCharacters().filter(i => i.fixable);
    if (!found.length) { showToast('Nothing to tidy up', 'info'); return; }
    if (!confirm(`Tidy up ${found.length} value(s) with extra spaces or invisible characters?\n\n`
        + 'The text stays the same — only the hidden characters are removed.')) return;

    const byUnit = new Map();
    found.forEach(i => {
        const u = globalData.find(x => x.id === i.unitId);
        if (!u) return;
        const cleaned = String(u[i.field]).replace(new RegExp(INVISIBLE_RE.source, 'g'), '').trim();
        if (cleaned === u[i.field]) return;
        const fields = byUnit.get(i.unitId) || {};
        fields[i.field] = cleaned;
        byUnit.set(i.unitId, fields);
    });

    let n = 0;
    byUnit.forEach((fields, id) => { if (updateUnit(id, fields)) n++; });
    showToast(n ? `${n} unit(s) tidied up` : 'Nothing changed', n ? 'success' : 'info');
    renderDataCheck();
}

// Asks, unit by unit, which group a unit of unknown group belongs to, and
// writes only the answer. Its fields stay as they are: once the group is known,
// any that belong to the other group show up as "field kelompok lain" and are
// cleared by the button next to this one — a second, visible step.
function setUnreadableGroups() {
    if (!requireEdit('editUnits')) return;
    const found = dcUnitGroupFields().filter(i => i.setGroup);
    if (!found.length) { showToast('No groups need to be set', 'info'); return; }
    let n = 0;
    for (const i of found) {
        const u = globalData.find(x => x.id === i.unitId);
        if (!u || !hasUnreadableGroup(u)) continue;
        const guess = guessUnitGroup(u);
        const filled = [...HEAVY_ONLY_FIELDS, ...TRACTOR_ONLY_FIELDS]
            .filter(f => !sameStoredValue(u[f], ''))
            .slice(0, 6)
            .map(f => `${COMPONENT_LABELS[f] || UNIT_FIELD_LABELS[f] || f}=${u[f]}`).join(', ');
        const answer = prompt(`Unit "${u.name || u.sn || u.id}" has group "${u.unitGroup}", which is not recognised.\n`
            + (filled ? `Contents: ${filled}\n` : '')
            + `\nType 1 for ${UNIT_GROUPS.tractor.label}, 2 for ${UNIT_GROUPS.heavy.label}.\n`
            + 'Leave empty or Cancel to skip this unit.',
            guess === 'heavy' ? '2' : guess === 'tractor' ? '1' : '');
        const to = String(answer == null ? '' : answer).trim() === '1' ? 'tractor'
                 : String(answer == null ? '' : answer).trim() === '2' ? 'heavy' : null;
        if (!to) continue;
        if (updateUnit(u.id, { unitGroup: to }, { setGroup: true })) {
            n++;
            // Its damage records were stamped '' (group unknown): they take it now.
            const parts = globalDamages.filter(d => (liveUnitFor(d) || {}).id === u.id && d.unitGroup !== to)
                .map(d => { d.unitGroup = to; return { id: d.id, unitGroup: to }; });
            if (parts.length) {
                saveDamages();
                if (!suppressCloudWrites && window.cloud?.isReady) {
                    const send = typeof window.cloud.updateDamagesFields === 'function' ? window.cloud.updateDamagesFields : window.cloud.saveDamages;
                    Promise.resolve(send.call(window.cloud, parts)).catch(err => cloudWriteFailed(err, { what: 'damage groups', label: '[Master] Unit groups', resync: resyncDamages }));
                }
            }
        }
    }
    showToast(n ? `Group set for ${n} unit(s)` : 'Nothing changed', n ? 'success' : 'info');
    renderEditTable();
    renderDataCheck();
}

// The second safe fix: clearing values a unit's own group never reads. Goes
// through updateUnit with clearStray, the one case the write firewall lets a
// field of the other group through — and only as ''.
function fixStrayGroupFields() {
    if (!requireEdit('editUnits')) return;
    const found = dcUnitGroupFields().filter(i => i.kind === 'kelompok-silang');
    if (!found.length) { showToast('Nothing to clean up', 'info'); return; }
    if (!confirm(`Clear fields belonging to another group on ${found.length} unit(s)?\n\n`
        + 'Those values are never read for the unit\'s own group, so the unit\'s meaning does not change.')) return;
    let n = 0;
    found.forEach(i => {
        const fields = {};
        i.stray.forEach(f => { fields[f] = ''; });
        if (updateUnit(i.unitId, fields, { clearStray: true })) n++;
    });
    showToast(n ? `${n} unit(s) cleaned up` : 'Nothing changed', n ? 'success' : 'info');
    renderDataCheck();
}

function switchLeaderTab(tab) {
    leaderTab = ['company', 'week', 'check'].includes(tab) ? tab : 'inbox';
    renderLeaderView();
}

function renderLeaderView() {
    document.querySelectorAll('.leader-tab').forEach(btn => {
        // Never trust another page to have left these visible.
        btn.style.display = '';
        const on = btn.dataset.tab === leaderTab;
        btn.classList.toggle('active', on);
        btn.setAttribute('aria-selected', on ? 'true' : 'false');
    });
    const panels = { inbox: 'leaderInboxPanel', company: 'leaderCompanyPanel',
                     week: 'leaderWeekPanel', check: 'leaderCheckPanel' };
    Object.entries(panels).forEach(([key, id]) => {
        const el = document.getElementById(id);
        if (el) el.style.display = (key === leaderTab) ? '' : 'none';
    });
    if (leaderTab === 'inbox') { renderDecisionInbox(); return; }
    // The Decisions tab keeps its count while another tab is open.
    updateLeaderTabCount(decisionTotal());
    if (leaderTab === 'company') renderCompanyRecap();
    else if (leaderTab === 'check') renderDataCheck();
    else renderWeekSummary();
}
__otPartLoaded('datacheck');
