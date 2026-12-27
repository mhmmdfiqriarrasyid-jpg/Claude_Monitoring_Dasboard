// @part data-quality — Data quality: one spelling per thing, and the gaps made visible
// ============================================================
// DATA QUALITY — one spelling per thing, and the gaps made visible
// ------------------------------------------------------------
// Free text drifts: "Gessner" and "Geesner", "PT. GPA" and "PT GPA". Each
// variant becomes its own row in every summary. Three tools:
//   - Clean Up Values (valueMergeModal): pick the spellings that mean the
//     same thing and rewrite every record to one of them, with Undo.
//   - Data Check: similar spellings, units missing key fields, implements
//     the Implements list does not know.
//   - Data Completeness card above the Unit Database: % of key fields
//     filled; a chip per gap filters the table to those units.
// ============================================================

// ---- Similar spellings ----
function _simKey(v) { return String(v || '').toLowerCase().replace(/[^a-z0-9]/g, ''); }

function _levenshtein(a, b, max) {
    let prev = Array.from({ length: b.length + 1 }, (_, i) => i);
    for (let i = 1; i <= a.length; i++) {
        const cur = [i];
        let best = i;
        for (let j = 1; j <= b.length; j++) {
            cur[j] = Math.min(prev[j] + 1, cur[j - 1] + 1, prev[j - 1] + (a[i - 1] === b[j - 1] ? 0 : 1));
            if (cur[j] < best) best = cur[j];
        }
        if (best > max) return max + 1;
        prev = cur;
    }
    return prev[b.length];
}

// Words of a name, with letters and digits split apart ("A1" → "a", "1").
function _simTokens(v) {
    return String(v || '').toLowerCase()
        .replace(/([a-z])(\d)/g, '$1 $2').replace(/(\d)([a-z])/g, '$1 $2')
        .split(/[^a-z0-9]+/).filter(Boolean);
}
const _ROMAN_RE = /^(i|ii|iii|iv|v|vi|vii|viii|ix|x|xi|xii|xiii|xiv|xv|xvi|xvii|xviii|xix|xx)$/;
// A token that says WHICH one — a number, a numeral, a letter, a short code
// (Afdeling I / II, Blok A / B, 6110B / 6110M, ISJ / ISS, PT. GPA / GPB). Two
// of those that differ are two different things, never a typo of each other.
const _idToken = t => t.length <= 3 || /\d/.test(t) || _ROMAN_RE.test(t);

// Same text once case and punctuation are ignored, or the same identifiers
// with one or two typos in the longer words ("Gessner" / "Geesner").
function similarSpelling(a, b) {
    const x = _simKey(a), y = _simKey(b);
    if (!x || !y) return false;
    if (x === y) return true;
    const ta = _simTokens(a), tb = _simTokens(b);
    if (ta.filter(_idToken).join(' ') !== tb.filter(_idToken).join(' ')) return false;
    const wa = ta.filter(t => !_idToken(t)).join(''), wb = tb.filter(t => !_idToken(t)).join('');
    if (!wa || !wb || wa === wb) return wa === wb && !!wa;
    const min = Math.min(wa.length, wb.length);
    const lim = min >= 8 ? 2 : min >= 5 ? 1 : 0;
    if (!lim || Math.abs(wa.length - wb.length) > lim) return false;
    return _levenshtein(wa, wb, lim) <= lim;
}

// values: Map spelling -> count. Groups of 2+ spellings that look alike,
// most-used first.
function similarValueClusters(values) {
    const list = [...values.entries()];
    const parent = list.map((_, i) => i);
    const find = i => (parent[i] === i ? i : (parent[i] = find(parent[i])));
    for (let i = 0; i < list.length; i++)
        for (let j = i + 1; j < list.length; j++)
            if (similarSpelling(list[i][0], list[j][0])) parent[find(i)] = find(j);
    const groups = new Map();
    list.forEach((e, i) => { const r = find(i); groups.set(r, (groups.get(r) || []).concat([e])); });
    return [...groups.values()].filter(g => g.length > 1)
        .map(g => g.sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0])))
        .sort((a, b) => b.reduce((n, e) => n + e[1], 0) - a.reduce((n, e) => n + e[1], 0));
}

// ---- What can be merged ----
const MERGE_FIELDS = {
    implType:    { label: 'Implement type',  group: 'tractor' },
    implBrand:   { label: 'Implement brand', group: 'tractor' },
    implement:   { label: 'Implement (full text)', group: 'tractor' },
    workTool:    { label: 'Work tool',       group: 'heavy' },
    brand:       { label: 'Brand',           group: 'heavy' },
    machineType: { label: 'Machine type',    group: 'heavy' },
    model:       { label: 'Model',           group: null },
    site:        { label: 'Site',            group: null },
    company:     { label: 'Company (team members)', members: true }
};

function canMergeField(field) {
    const f = MERGE_FIELDS[field];
    return !!f && hasAccess(f.members ? 'teamMembers' : 'editUnits', 'edit');
}

function mergeRecords(field) {
    const f = MERGE_FIELDS[field];
    if (!f) return [];
    if (f.members) return teamMembers || [];
    return f.group ? unitsOfGroup(globalData, f.group) : globalData;
}

function mergeValueOf(rec, field, known) {
    if (field === 'implType' || field === 'implBrand') {
        const p = toolPartsOf(rec, 'tractor', known);
        return field === 'implType' ? p.type : p.brand;
    }
    if (field === 'company') return _toolNorm(companyOf(rec));
    return _toolNorm(rec[field]);
}

function mergeValueCounts(field) {
    const known = _knownImplementBrands();
    const counts = new Map();
    mergeRecords(field).forEach(r => {
        const v = mergeValueOf(r, field, known);
        if (v) counts.set(v, (counts.get(v) || 0) + 1);
    });
    return counts;
}

// The unit fields that change when one record's value becomes `target`.
function _mergedFields(rec, field, target, known) {
    if (field === 'implType' || field === 'implBrand') {
        const p = toolPartsOf(rec, 'tractor', known);
        const type = field === 'implType' ? target : p.type;
        const brand = field === 'implBrand' ? target : p.brand;
        return { implement: brand ? `${type} — ${brand}` : type };
    }
    return { [field]: target };
}

// Records whose value is one of `values` and would actually change.
function mergePlan(field, values, target) {
    const known = _knownImplementBrands();
    const set = new Set(values);
    return mergeRecords(field).filter(r => {
        const v = mergeValueOf(r, field, known);
        return set.has(v) && v !== target;
    }).map(r => ({ rec: r, fields: _mergedFields(r, field, target, known) }));
}

// Several units at once: one storage write, one cloud batch, and a history
// row per changed field exactly as updateUnit writes them.
function updateUnitsBatch(changes) {
    if (!canWriteUnits('updateUnitsBatch')) return [];
    const done = [];
    changes.forEach((fields, id) => {
        const idx = globalData.findIndex(d => d.id === id);
        if (idx === -1) return;
        const before = { ...globalData[idx] };
        const guarded = guardUnitFields(before, fields);
        const keys = Object.keys(guarded).filter(k => !sameStoredValue(before[k], guarded[k]));
        if (!keys.length) return;
        globalData[idx] = { ...before, ...guarded };
        done.push({ before, unit: globalData[idx], keys });
    });
    if (!done.length) return done;
    saveToStorage(globalData);
    // Only what changed goes to the cloud — see updateUnitsFields.
    cloudPushUnitFields(done.map(d => ({ id: d.unit.id, ...Object.fromEntries(d.keys.map(k => [k, d.unit[k] == null ? '' : d.unit[k]])) })));
    recordChange({ type: 'updated', detail: `${done.length} unit(s) updated` });
    done.forEach(d => d.keys.forEach(k => logEvent({
        action: 'update', unitId: d.unit.id, unitName: d.unit.name, field: k, before: d.before[k], after: d.unit[k]
    })));
    return done;
}

// ---- Clean Up Values modal ----
let _vmField = 'implType';
let _vmSelected = new Set();
let _vmAutoTarget = '';
let _vmUndo = null;

function openValueMerge(field, values) {
    const options = Object.keys(MERGE_FIELDS).filter(canMergeField);
    if (!options.length) { showToast('You need edit access to Unit Database or Team Members', 'warning'); return; }
    _vmField = field && options.includes(field) ? field
        : options.includes(effectiveEditGroup() === 'heavy' ? 'workTool' : 'implType')
            ? (effectiveEditGroup() === 'heavy' ? 'workTool' : 'implType') : options[0];
    const sel = document.getElementById('vmField');
    sel.innerHTML = options.map(k => `<option value="${k}">${escapeHtml(MERGE_FIELDS[k].label)}${
        MERGE_FIELDS[k].group ? ` (${escapeHtml(groupDef(MERGE_FIELDS[k].group).shortLabel)})` : ''}</option>`).join('');
    sel.value = _vmField;
    document.getElementById('vmSearch').value = '';
    document.getElementById('vmTarget').value = '';
    document.getElementById('vmResult').innerHTML = '';
    _vmAutoTarget = '';
    _vmSelected = new Set();
    if (Array.isArray(values)) selectMergeValues(values, true);
    renderValueMerge();
    document.getElementById('valueMergeModal').classList.add('open');
}

function closeValueMerge() {
    document.getElementById('valueMergeModal').classList.remove('open');
}

function switchMergeField(field) {
    _vmField = field;
    _vmSelected = new Set();
    _vmAutoTarget = '';
    document.getElementById('vmTarget').value = '';
    document.getElementById('vmResult').innerHTML = '';
    renderValueMerge();
}

// Default target = the most-used selected spelling, unless the person typed
// their own.
function _vmRefreshTarget() {
    const input = document.getElementById('vmTarget');
    if (input.value && input.value !== _vmAutoTarget) return;
    const counts = mergeValueCounts(_vmField);
    const best = [..._vmSelected].sort((a, b) => (counts.get(b) || 0) - (counts.get(a) || 0) || a.localeCompare(b))[0] || '';
    input.value = best;
    _vmAutoTarget = best;
}

function toggleMergeValue(v, on) {
    if (on) _vmSelected.add(v); else _vmSelected.delete(v);
    _vmRefreshTarget();
    renderValueMerge();
}

function selectMergeValues(values, quiet) {
    const counts = mergeValueCounts(_vmField);
    _vmSelected = new Set((values || []).filter(v => counts.has(v)));
    document.getElementById('vmTarget').value = '';
    _vmAutoTarget = '';
    _vmRefreshTarget();
    if (!quiet) renderValueMerge();
}

function renderValueMerge() {
    const counts = mergeValueCounts(_vmField);
    // A selected spelling that no longer exists (merged away) drops out.
    [..._vmSelected].forEach(v => { if (!counts.has(v)) _vmSelected.delete(v); });
    const q = (document.getElementById('vmSearch').value || '').toLowerCase().trim();
    const noun = MERGE_FIELDS[_vmField].members ? 'member' : 'unit';

    const clusters = similarValueClusters(counts);
    document.getElementById('vmSuggest').innerHTML = clusters.length
        ? `<div class="vm-suggest__head"><i class="fas fa-lightbulb"></i> Looks like the same thing — ${clusters.length} suggestion(s)</div>${
            clusters.map(cl => `<div class="vm-suggest__row">
                <span>${cl.map(([v, n]) => `<b>${escapeHtml(v)}</b> <small>${n}</small>`).join(' · ')}</span>
                <button type="button" class="btn btn-secondary btn-sm" onclick="selectMergeValues(${jsArgList(cl.map(e => e[0]))})">Select</button>
            </div>`).join('')}`
        : '<div class="vm-suggest__none">No similar spellings found for this field.</div>';

    const list = [...counts.entries()]
        .filter(([v]) => !q || v.toLowerCase().includes(q) || _vmSelected.has(v))
        .sort((a, b) => _vmSelected.has(b[0]) - _vmSelected.has(a[0]) || b[1] - a[1] || a[0].localeCompare(b[0]));
    document.getElementById('vmList').innerHTML = list.length
        ? list.map(([v, n]) => `<label class="vm-row${_vmSelected.has(v) ? ' is-on' : ''}">
            <input type="checkbox" ${_vmSelected.has(v) ? 'checked' : ''} onchange="toggleMergeValue(${jsArg(v)}, this.checked)">
            <span class="vm-row__name">${escapeHtml(v)}</span>
            <span class="vm-row__count">${n} ${noun}${n === 1 ? '' : 's'}</span>
        </label>`).join('')
        : '<div class="vm-suggest__none">No values match.</div>';
    // A full implement can only become one the Implements list knows.
    const mkind = MERGE_MASTER_KIND[_vmField];
    const targets = _vmField === 'implement' && implementListActive()
        ? [...new Set(globalImplements.map(implementOptionLabel).filter(Boolean))]
        : mkind && masterListActive(mkind) ? masterLists[mkind].slice()
        : [...counts.keys()];
    document.getElementById('vmTargetList').innerHTML = targets.sort()
        .map(v => `<option value="${escapeHtml(v)}"></option>`).join('');

    const target = _toolNorm(document.getElementById('vmTarget').value);
    const plan = target ? mergePlan(_vmField, [..._vmSelected], target) : [];
    const preview = document.getElementById('vmPreview');
    preview.textContent = !_vmSelected.size ? `Tick the spellings to merge (${counts.size} value(s) in use).`
        : !target ? 'Type the spelling to keep.'
        : `${_vmSelected.size} spelling(s) → "${target}" · ${plan.length} ${noun}(s) will change`;
    document.getElementById('vmApplyBtn').disabled = !plan.length;
}

// A licence requirement is keyed by its implement type's NAME. When that name
// changes (Implements edit, or a Clean Up Values merge), the requirement moves
// with it — or the units drop out of the Purchase Plan as "no requirement".
// The new name keeps its own requirement if it already has one. The old one
// is removed only when no implement still carries the old name.
// Returns a sentence for the person, or '' when nothing was there to move.
function _carryLicenseRequirement(fromType, toType) {
    const from = licenseRequirementFor(fromType);
    if (!from || lrSlug(fromType) === lrSlug(toType)) return '';
    if (!hasAccess('licenseStock', 'edit')) return `License requirement of "${_toolNorm(fromType)}" was not moved (needs License Stock edit access)`;
    const to = licenseRequirementFor(toType);
    const oldStillUsed = globalImplements.some(i => lrSlug(i.equipmentType) === lrSlug(fromType));
    let msg;
    if (!to) {
        const rec = { id: lrSlug(toType), type: _toolNorm(toType), gps: from.gps || '', display: from.display || '',
                      updatedAt: Date.now(), updatedBy: (currentUser && currentUser.email) || '' };
        licenseRequirements = licenseRequirements.filter(r => r.id !== rec.id).concat([rec]);
        cloudCall('saveLicenseRequirement', rec).catch(err => cloudWriteFailed(err, { what: 'license requirement', label: `[License] Requirement ${rec.type}` }));
        msg = `License requirement moved to "${rec.type}"`;
    } else {
        msg = `"${_toolNorm(toType)}" kept its own license requirement`;
    }
    if (!oldStillUsed) {
        licenseRequirements = licenseRequirements.filter(r => r.id !== from.id);
        cloudCall('deleteLicenseRequirement', from.id).catch(err => cloudWriteFailed(err, { what: 'license requirement', label: `[License] Requirement ${from.type}` }));
    }
    logEvent({ action: 'update', unitName: `[License] Requirement ${_toolNorm(fromType)}`, field: 'Implement type',
               before: _toolNorm(fromType), after: _toolNorm(toType) });
    refreshLicensePlan();
    return msg;
}

// Puts the requirement set back as it was (Undo of a merge).
function _restoreLicenseRequirements(prev) {
    if (!hasAccess('licenseStock', 'edit')) return;
    const now = new Map(licenseRequirements.map(r => [r.id, r]));
    const was = new Map(prev.map(r => [r.id, r]));
    now.forEach((r, id) => { if (!was.has(id)) cloudCall('deleteLicenseRequirement', id).catch(() => {}); });
    was.forEach((r, id) => {
        const cur = now.get(id);
        if (!cur || cur.gps !== r.gps || cur.display !== r.display) cloudCall('saveLicenseRequirement', r).catch(() => {});
    });
    licenseRequirements = prev.map(r => ({ ...r }));
    refreshLicensePlan();
}

function applyValueMerge() {
    const f = MERGE_FIELDS[_vmField];
    if (!requireEdit(f.members ? 'teamMembers' : 'editUnits')) return;
    let target = _toolNorm(document.getElementById('vmTarget').value);
    if (!target) { showToast('Type the spelling to keep', 'warning'); return; }
    if (_vmField === 'implement') {
        const r = checkImplementValue(target, null);
        if (!r.ok) { showToast(`Implement "${target}" ${IMPLEMENT_NOT_IN_LIST}`, 'warning'); return; }
        target = r.value;
    }
    const mk = MERGE_MASTER_KIND[_vmField];
    if (mk) {
        const r = checkMasterValue(mk, target, null);
        if (!r.ok) { showToast(`${MASTER_DEF[mk].label} "${target}" ${masterNotInList(mk)}`, 'warning'); return; }
        target = r.value;
    }
    const values = [..._vmSelected];
    const plan = mergePlan(_vmField, values, target);
    // With an Implements list in use, an implement's type and brand live on
    // its RECORD there: rewriting only the units' text made them point at a
    // "Type — Brand" the list does not have — off-list, and out of the
    // License Purchase Plan. Rename the records too, and carry the licence
    // requirement over to the new type name.
    const onRecords = (_vmField === 'implType' || _vmField === 'implBrand') && implementListActive();
    const recKey = _vmField === 'implType' ? 'equipmentType' : 'brand';
    const recs = onRecords ? globalImplements.filter(i => values.includes(_toolNorm(i[recKey])) && _toolNorm(i[recKey]) !== target) : [];
    if (recs.length && !requireEdit('implements')) return;
    if (!plan.length && !recs.length) { showToast('Nothing to change', 'info'); return; }
    const noun = f.members ? 'member' : 'unit';
    if (!confirm(`Change ${plan.length} ${noun}(s)${recs.length ? ` and ${recs.length} record(s) in the Implements list` : ''}?\n\n`
        + `${values.filter(v => v !== target).map(v => `"${v}"`).join(', ')}\n→ "${target}"`)) return;
    let recNote = '';
    let recUndo = null;
    if (recs.length) {
        const reqBefore = licenseRequirements.map(r => ({ ...r }));
        const prevRecs = recs.map(r => ({ ...r }));
        recs.forEach(rec => {
            const idx = globalImplements.findIndex(i => i.id === rec.id);
            globalImplements[idx] = { ...rec, [recKey]: target, updatedAt: Date.now() };
            cloudPushImplement(globalImplements[idx], rec);
            logEvent({ action: 'update', unitId: rec.id, unitName: `[Implement] ${rec.profileName || ''}`,
                       field: recKey === 'brand' ? 'Brand' : 'Type of Equipment', before: rec[recKey], after: target });
        });
        saveImplements();
        if (currentView === 'implements') renderImplementsTable();
        if (_vmField === 'implType') {
            recNote = [...new Set(recs.map(r => _toolNorm(r.equipmentType)))].map(t => _carryLicenseRequirement(t, target)).filter(Boolean).join(' · ');
        }
        recUndo = { recs: prevRecs, reqs: reqBefore };
    }

    let n = 0;
    if (f.members) {
        const prev = plan.map(p => ({ ...p.rec }));
        const recs = plan.map(p => ({ ...p.rec, ...p.fields, updatedAt: Date.now() }));
        n = recs.length;
        _commitMembers(recs, `Company merged into "${target}"`, prev);
        _vmUndo = { members: true, recs: prev, label: `"${target}"` };
    } else {
        const changes = new Map(plan.map(p => [p.rec.id, p.fields]));
        const prevMap = new Map(plan.map(p => [p.rec.id, Object.fromEntries(Object.keys(p.fields).map(k => [k, p.rec[k] == null ? '' : p.rec[k]]))]));
        const done = updateUnitsBatch(changes);
        n = done.length;
        _vmUndo = (n || recUndo) ? { members: false, prev: new Map(done.map(d => [d.unit.id, prevMap.get(d.unit.id)])), label: `"${target}"`, records: recUndo } : null;
    }
    _vmSelected = new Set();
    _vmAutoTarget = '';
    document.getElementById('vmTarget').value = '';
    const recBit = recs.length ? ` and ${recs.length} Implements record(s)` : '';
    document.getElementById('vmResult').innerHTML = (n || recs.length)
        ? `<div class="vm-result"><i class="fas fa-check"></i> ${n} ${noun}(s)${escapeHtml(recBit)} changed to "${escapeHtml(target)}".${recNote ? ` ${escapeHtml(recNote)}.` : ''}
            <button type="button" class="btn btn-secondary btn-sm" onclick="undoValueMerge()"><i class="fas fa-rotate-left"></i> Undo</button></div>`
        : '';
    showToast((n || recs.length) ? `${n} ${noun}(s)${recBit} changed to "${target}"${recNote ? ' · ' + recNote : ''}` : 'Nothing changed', (n || recs.length) ? 'success' : 'info');
    _afterDataFix();
    renderValueMerge();
}

function undoValueMerge() {
    const u = _vmUndo;
    if (!u) return;
    _vmUndo = null;
    let n = 0;
    if (u.members) {
        if (!requireEdit('teamMembers')) return;
        n = u.recs.length;
        _commitMembers(u.recs.map(r => ({ ...r, updatedAt: Date.now() })), `Company merge into ${u.label} undone`);
    } else {
        if (!requireEdit('editUnits')) return;
        n = updateUnitsBatch(u.prev).length;
        if (u.records && hasAccess('implements', 'edit')) {
            u.records.recs.forEach(rec => {
                const idx = globalImplements.findIndex(i => i.id === rec.id);
                if (idx === -1) return;
                // Only the type and the brand were merged; the rest may have changed since.
                const cur = globalImplements[idx];
                globalImplements[idx] = { ...cur, equipmentType: rec.equipmentType, brand: rec.brand, updatedAt: Date.now() };
                cloudPushImplement(globalImplements[idx], cur);
                n++;
            });
            saveImplements();
            if (currentView === 'implements') renderImplementsTable();
            _restoreLicenseRequirements(u.records.reqs);
        }
    }
    document.getElementById('vmResult').innerHTML = '';
    showToast(n ? `Undone — ${n} record(s) restored` : 'Nothing to undo', n ? 'success' : 'info');
    _afterDataFix();
    renderValueMerge();
}

function _commitMembers(recs, what, rollback) {
    const before = teamMembers.slice();
    const byId = new Map(recs.map(r => [r.id, r]));
    // Only the fields that differ from this device's copy go to the cloud, so
    // a merge (or its Undo) cannot put back a job title or an active flag
    // another device changed in the meantime.
    const partials = recs.map(r => {
        const cur = before.find(m => m.id === r.id) || {};
        const p = { id: r.id };
        Object.keys(r).forEach(k => { if (k !== 'id' && !sameStoredValue(cur[k], r[k])) p[k] = r[k]; });
        return p;
    }).filter(p => Object.keys(p).length > 1);
    teamMembers = teamMembers.map(m => byId.get(m.id) || m);
    const send = typeof window.cloud?.updateTeamMembersFields === 'function' ? 'updateTeamMembersFields' : 'saveTeamMembers';
    cloudWrite(
        { action: 'update', unitName: '[Team] Members', field: 'Company', before: '', after: `${what} — ${recs.length} member(s)` },
        cloudCall(send, partials),
        null,
        err => {
            console.error('[merge] members save failed:', err);
            teamMembers = before;
            if (err && err.code === 'permission-denied') showTeamRulesBanner();
            showToast('Failed to save the members — change reverted', 'error');
            _afterDataFix();
        }
    );
}

function _afterDataFix() {
    if (currentView === 'editUnits') renderEditTable();
    if (document.getElementById('dataCheckBody')) renderDataCheck();
    if (currentView === 'team' && typeof renderShiftGrid === 'function') renderShiftGrid();
}

// ---- Data Check: the new checks ----
function dcSimilarSpellings() {
    const out = [];
    ['implType', 'implBrand', 'brand', 'workTool', 'machineType', 'model', 'site', 'company'].forEach(field => {
        similarValueClusters(mergeValueCounts(field)).forEach(cl => {
            // Case / punctuation-only site variants are dcSiteVariants' job.
            if (field === 'site' && new Set(cl.map(([v]) => _simKey(v))).size < 2) return;
            const def = MERGE_FIELDS[field];
            out.push(dc('ejaan-mirip', `${def.label}${def.group ? ' (' + groupDef(def.group).shortLabel + ')' : ''}: similar spellings`,
                cl.map(([v, n]) => `"${v}" (${n})`).join(' · '),
                field === 'company' ? 'team' : `editUnits:${def.group || 'tractor'}`,
                { merge: { field, values: cl.map(e => e[0]) } }));
        });
    });
    return out;
}

function isFieldMissing(u, f) { return !_toolNorm(u && u[f]); }

function dcMissingKeyFields() {
    const out = [];
    UNIT_GROUP_KEYS.forEach(g => {
        const units = unitsOfGroup(globalData, g);
        (REQUIRED_UNIT_FIELDS[g] || []).forEach(f => {
            if (f === 'site') return;   // listed one by one under "Company / site not set"
            const miss = units.filter(u => isFieldMissing(u, f));
            if (!miss.length) return;
            const names = miss.slice(0, 5).map(u => u.name || u.sn || u.id).join(', ');
            out.push(dc('data-kurang', `${groupDef(g).shortLabel}: no ${REQUIRED_FIELD_LABEL[f]}`,
                `${miss.length} unit(s) — ${names}${miss.length > 5 ? ', …' : ''}`, `missing:${g}:${f}`));
        });
    });
    return out;
}

// Only meaningful once the Implements list is in use. A value the list
// recognises under another spelling ("ISS — Final Cultivator" for "Final
// Cultivator — ISS") is fixable in one click; one it does not know is not.
function dcImplementNotInList() {
    if (!implementListActive()) return [];
    const unknown = new Map(), respell = new Map();
    unitsOfGroup(globalData, 'tractor').forEach(u => {
        const v = _toolNorm(u.implement);
        if (!v) return;
        const imp = findImplementRecord(v);
        if (!imp) unknown.set(v, (unknown.get(v) || 0) + 1);
        else if (implementOptionLabel(imp) !== u.implement) {
            const k = `${v}\u0001${implementOptionLabel(imp)}`;
            respell.set(k, (respell.get(k) || 0) + 1);
        }
    });
    const out = [...unknown.entries()].sort((a, b) => b[1] - a[1]).map(([v, n]) =>
        dc('impl-tak-dikenal', `Implement: ${v}`, `${n} unit(s) — not in the Implements list`, 'implements',
            { merge: { field: 'implement', values: [v] } }));
    respell.forEach((n, k) => {
        const [from, to] = k.split('\u0001');
        out.push(dc('impl-ejaan', `Implement: ${from}`, `${n} unit(s) — the Implements list spells it "${to}"`,
            'editUnits:tractor', { implFix: true }));
    });
    return out;
}

// Rewrites every implement the list recognises to the list's own spelling.
function matchImplementsToList() {
    if (!requireEdit('editUnits')) return;
    const changes = new Map();
    unitsOfGroup(globalData, 'tractor').forEach(u => {
        const imp = u.implement ? findImplementRecord(u.implement) : null;
        if (imp && implementOptionLabel(imp) !== u.implement) changes.set(u.id, { implement: implementOptionLabel(imp) });
    });
    if (!changes.size) { showToast('Every implement already uses the list spelling', 'info'); return; }
    if (!confirm(`Rewrite the implement of ${changes.size} unit(s) to the Implements list spelling?\n\n`
        + 'Only the spelling changes — each unit keeps the same implement.')) return;
    const done = updateUnitsBatch(changes);
    showToast(`${done.length} unit(s) now use the Implements list spelling`, 'success');
    _afterDataFix();
}

// ---- Data Completeness card (Unit Database) ----

function setEditMissingFilter(f, force) {
    editMissingFilter = force ? (f || '') : (editMissingFilter === f ? '' : (f || ''));
    renderEditTable();
}

function renderDataCompleteness() {
    const box = document.getElementById('dataQuality');
    if (!box) return;
    const g = effectiveEditGroup();
    const units = unitsOfGroup(globalData, g);
    const fields = REQUIRED_UNIT_FIELDS[g] || [];
    if (!units.length || !fields.length) { box.style.display = 'none'; box.innerHTML = ''; return; }
    const missing = fields.map(f => ({ f, n: units.filter(u => isFieldMissing(u, f)).length }));
    const gaps = missing.reduce((n, m) => n + m.n, 0);
    const total = units.length * fields.length;
    // Rounded down: 99.6% is not "100%" while one field is still empty.
    const pct = Math.floor((total - gaps) / total * 100);
    const complete = units.filter(u => fields.every(f => !isFieldMissing(u, f))).length;
    const tone = pct >= 95 ? 'good' : pct >= 80 ? 'warn' : 'bad';
    const canFix = Object.keys(MERGE_FIELDS).some(canMergeField) && hasAccess('editUnits', 'edit');
    box.className = `dq dq--${tone}`;
    box.innerHTML = `
        <div class="dq__score">
            <div class="dq__pct">${pct}%</div>
            <div class="dq__text">
                <div class="dq__title">Data Completeness</div>
                <div class="dq__sub">${complete} of ${units.length} unit(s) have every key field
                    (${fields.map(f => REQUIRED_FIELD_LABEL[f]).join(', ')})</div>
                <div class="dq__bar"><span style="width:${pct}%"></span></div>
            </div>
        </div>
        <div class="dq__gaps">
            ${gaps ? missing.filter(m => m.n).map(m => {
                const on = editMissingFilter === m.f;
                return `<button type="button" class="dq-chip${on ? ' is-on' : ''}" aria-pressed="${on}"
                    title="${on ? 'Click again to show all' : 'Show only these units in the table'}"
                    onclick="setEditMissingFilter(${jsArg(m.f)})"><b>${m.n}</b> no ${escapeHtml(REQUIRED_FIELD_LABEL[m.f])}</button>`;
            }).join('') : '<span class="dq__ok"><i class="fas fa-circle-check"></i> Every key field is filled</span>'}
            ${canFix ? `<button type="button" class="btn btn-secondary btn-sm dq__merge" onclick="openValueMerge()"
                title="Merge spellings that mean the same thing"><i class="fas fa-broom"></i> Clean Up Values</button>` : ''}
            ${canViewMasterList('site') ? `<button type="button" class="btn btn-secondary btn-sm dq__master" onclick="openMasterLists('site')"
                title="The agreed list of sites (and brands, companies)"><i class="fas fa-list-check"></i> Master Lists</button>` : ''}
        </div>`;
    box.style.display = '';
}

__otPartLoaded('data-quality');
