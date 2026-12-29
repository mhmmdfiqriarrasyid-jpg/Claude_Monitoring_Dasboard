// @part master-lists — Master lists: one agreed spelling for Site, Brand and Company
// ============================================================
// MASTER LISTS — one agreed spelling for Site, Brand and Company
// ------------------------------------------------------------
// Each list is one Firestore document (masterLists/{site|brand|company}).
// While a list is empty anything goes, exactly as before. Once it has
// entries, every place that writes that value — unit form, Bulk Edit,
// inline edit, CSV import, the Implements form/import, team members,
// Clean Up Values — accepts only a list entry and stores the list's own
// spelling ("pt gpa" → "PT. GPA"). A value already on a record is never
// forced off it; Data Check lists those.
// ============================================================

// 2.48.0: 'own' (own records only) ranks above view but is not 'edit' — firestore.rules needs 'edit'.
function canEditMasterList(kind) { return (MASTER_DEF[kind] || { edit: [] }).edit.some(a => hasAccess(a, 'edit') && grantedAccess(a) !== 'own'); }
const MASTER_GROUP = { heavyBrand: 'heavy', brand: 'tractor' };
function canViewMasterList(kind) {
    if (MASTER_GROUP[kind] && !unitScopeAllows(MASTER_GROUP[kind])) return false;
    return (MASTER_DEF[kind] || { view: [] }).view.some(a => hasAccess(a, 'view')) || canEditMasterList(kind);
}
function masterListActive(kind) { return !!(masterLists[kind] && masterLists[kind].length); }
function masterNotInList(kind) {
    return `is not in the ${MASTER_DEF[kind].label} list — pick one from the list, or add it under Admin → Master Lists first`;
}

// The list entry a typed value means: same text ignoring case, spacing and
// punctuation ("PT GPA" = "PT. GPA"). Returns the entry or null.
function masterMatch(kind, text) {
    const t = _toolNorm(text);
    if (!t) return null;
    const list = masterLists[kind] || [];
    const low = t.toLowerCase();
    return list.find(v => v.toLowerCase() === low)
        || (_simKey(t) ? list.find(v => _simKey(v) === _simKey(t)) : null) || null;
}

function checkMasterValue(kind, text, previous) {
    const t = _toolNorm(text);
    if (!t) return { ok: true, value: '' };
    if (!masterListActive(kind)) return { ok: true, value: t };
    const m = masterMatch(kind, t);
    if (m) return { ok: true, value: m };
    if (previous != null && _toolNorm(previous) === t) return { ok: true, value: previous };
    return { ok: false, value: t };
}

function companySuggestions() { return masterListActive('company') ? masterLists.company.slice() : allCompanies(); }

// Values in use, per list: Map spelling -> count.
function masterUsage(kind) {
    const counts = new Map();
    const add = v => { v = _toolNorm(v); if (v) counts.set(v, (counts.get(v) || 0) + 1); };
    if (kind === 'site') globalData.forEach(u => add(u.site));
    if (kind === 'brand') globalImplements.forEach(i => add(i.brand));
    if (kind === 'heavyBrand') unitsOfGroup(globalData, 'heavy').forEach(u => add(u.brand));
    if (kind === 'company') (teamMembers || []).forEach(m => add(companyOf(m)));
    if (kind === 'damageType') globalDamages.forEach(d => { if (!DAMAGE_TYPES.includes(d.damageType)) add(d.damageType); });
    if (kind === 'jobType') (workLogs || []).forEach(w => workLogJobs(w).forEach(j => add(j.jobType)));
    if (kind === 'implGroup') globalImplements.forEach(i => add(i.group));
    if (kind === 'learnCategory') learningItems.forEach(i => add(i.category));
    if (kind === 'deviceType') (warehouseDevices || []).forEach(d => add(d.type));
    if (kind === 'uom') (purchaseRequests || []).forEach(r => (r.items || []).forEach(it => add(it.uom)));
    if (kind === 'jobCategory') (otJobs || []).forEach(j => add(j.category));
    if (kind === 'projectType') (projects || []).forEach(p => { if (!PJ_TYPES.some(t => t.key === p.type)) add(p.type); });
    if (kind === 'ticketCategory') (tickets || []).forEach(t => add(t.category));
    if (kind === 'department') { (projects || []).forEach(p => (p.departments || []).forEach(d => add(d.name))); (otJobs || []).forEach(j => add(j.requestedBy)); }
    return counts;
}
const MASTER_USED_NOUN = { site: 'unit', brand: 'implement', heavyBrand: 'unit', company: 'member', damageType: 'damage record', jobType: 'report line', implGroup: 'implement', learnCategory: 'material', deviceType: 'device', uom: 'request item', jobCategory: 'job', department: 'project or job', ticketCategory: 'ticket', projectType: 'project' };
// These lists only add choices next to the built-in ones; an entry may not repeat a built-in one.
const MASTER_ADDS_ONLY = ['damageType', 'projectType'];
function masterBuiltIn(kind, v) {
    const names = kind === 'damageType' ? DAMAGE_TYPES.concat(Object.values(DAMAGE_TYPE_LABEL))
        : kind === 'projectType' ? PJ_TYPES.flatMap(t => [t.key, t.label]) : [];
    return names.some(t => t.toLowerCase() === v.toLowerCase() || (_simKey(v) && _simKey(t) === _simKey(v)));
}

function applyMasterListsSnapshot(docs) {
    _markLoaded('masterLists');
    const next = { site: [], brand: [], heavyBrand: [], company: [], damageType: [], jobType: [], implGroup: [], learnCategory: [], deviceType: [], uom: [], jobCategory: [], department: [], ticketCategory: [], projectType: [] };
    (docs || []).forEach(d => {
        if (MASTER_KINDS.includes(d.id) && Array.isArray(d.values)) next[d.id] = _masterSorted(d.values);
    });
    masterLists = next;
    populateMasterDatalists();
    populateDamageTypeOptions();
    populateWarehouseFilters();
    if (document.getElementById('masterListsModal')?.classList.contains('open')) renderMasterLists();
    if (currentView === 'editUnits') renderEditTable();
}

function populateMasterDatalists() {
    const fill = (id, values) => {
        const dl = document.getElementById(id);
        if (dl) dl.innerHTML = values.map(v => `<option value="${escapeHtml(v)}"></option>`).join('');
    };
    const sorted = m => [...m.keys()].sort((a, b) => a.localeCompare(b));
    fill('siteList', masterListActive('site') ? masterLists.site : sorted(masterUsage('site')));
    fill('brandList', masterListActive('brand') ? masterLists.brand : sorted(masterUsage('brand')));
    fill('heavyBrandList', masterListActive('heavyBrand') ? masterLists.heavyBrand : sorted(masterUsage('heavyBrand')));
    fill('implGroupList', masterListActive('implGroup') ? masterLists.implGroup : sorted(masterUsage('implGroup')));
    fill('companyList', companySuggestions());
    refreshProjectTypes();
}

// ---- Modal ----
let _mlKind = 'site';

// The tabs: every list this account may see, and Paddocks (2.10.0).
function masterTabs() { return MASTER_KINDS.filter(canViewMasterList).concat(canViewPaddocks() ? ['paddock'] : []); }
function openMasterLists(kind) {
    const kinds = masterTabs();
    if (!kinds.length) { showToast('You do not have access to any master list', 'warning'); return; }
    _mlKind = kind && kinds.includes(kind) ? kind : (kinds.includes(_mlKind) ? _mlKind : kinds[0]);
    document.getElementById('mlNewValue').value = '';
    renderMasterLists();
    document.getElementById('masterListsModal').classList.add('open');
}
function closeMasterLists() { document.getElementById('masterListsModal').classList.remove('open'); }
function switchMasterList(kind) { _mlKind = kind; _pdImport = null; document.getElementById('mlNewValue').value = ''; renderMasterLists(); }

const MASTER_TAB_GROUPS = [
    { label: 'Fleet',            kinds: ['site', 'heavyBrand', 'brand', 'implGroup'] },
    { label: 'Team & reports',   kinds: ['company', 'jobType', 'paddock'] },
    { label: 'Damage, warehouse & purchase', kinds: ['damageType', 'deviceType', 'uom'] },
    { label: 'Learning Center',  kinds: ['learnCategory'] },
    { label: 'Projects, jobs & tickets', kinds: ['projectType', 'jobCategory', 'department', 'ticketCategory'] }
];
function renderMasterLists() {
    const tabs = document.getElementById('mlTabs');
    const visible = masterTabs();
    const tab = k => `<button type="button" role="tab"
        class="team-tab${k === _mlKind ? ' active' : ''}" aria-selected="${k === _mlKind}" onclick="switchMasterList(${jsArg(k)})">
        ${escapeHtml(k === 'paddock' ? 'Paddocks' : MASTER_DEF[k].plural)} <span class="team-tab__count">${k === 'paddock' ? paddockCount() : (masterLists[k] || []).length}</span></button>`;
    // 2.12.5: grouped by the part of the app they feed, so ten tabs read as
    // four short rows instead of one wrapped strip.
    tabs.innerHTML = MASTER_TAB_GROUPS.map(g => {
        const ks = g.kinds.filter(k => visible.includes(k));
        return ks.length ? `<div class="ml-group" role="group" aria-label="${escapeHtml(g.label)}">
            <span class="ml-group__label">${escapeHtml(g.label)}</span>
            <div class="ml-group__tabs">${ks.map(tab).join('')}</div></div>` : '';
    }).join('');
    // Paddocks are lists per company, with a panel of their own.
    const pd = _mlKind === 'paddock';
    document.getElementById('mlPaddocks').hidden = !pd;
    ['mlIntro', 'mlAddForm', 'mlList', 'mlOutside'].forEach(id => { document.getElementById(id).style.display = pd ? 'none' : ''; });
    if (pd) { renderPaddockPanel(); return; }
    const def = MASTER_DEF[_mlKind];
    const canEdit = canEditMasterList(_mlKind);
    const usage = masterUsage(_mlKind);
    const noun = MASTER_USED_NOUN[_mlKind];
    const list = masterLists[_mlKind] || [];
    const usedBy = v => [...usage.entries()].filter(([u]) => _simKey(u) === _simKey(v) || u.toLowerCase() === v.toLowerCase())
        .reduce((n, e) => n + e[1], 0);
    const outside = [...usage.entries()].filter(([v]) => !masterMatch(_mlKind, v)).sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]));

    document.getElementById('mlIntro').textContent = MASTER_ADDS_ONLY.includes(_mlKind) ? def.hint : list.length
        ? `${def.hint} Only these ${def.plural.toLowerCase()} can be chosen.`
        : `${def.hint} The list is empty, so any text is accepted. Add entries — or fill it from the values in use — to make it the only choice.`;
    document.getElementById('mlAddForm').style.display = canEdit ? '' : 'none';
    const fillBtn = document.getElementById('mlFillBtn');
    fillBtn.style.display = canEdit && outside.length ? '' : 'none';
    fillBtn.textContent = `Add the ${outside.length} value(s) in use`;

    document.getElementById('mlList').innerHTML = list.length ? list.map(v => {
        const n = usedBy(v);
        return `<li class="category-item ml-item">
            <span class="category-item__name">${escapeHtml(v)} <small class="ml-used">${n ? `${n} ${noun}${n === 1 ? '' : 's'}` : 'not used'}</small></span>
            ${canEdit ? `<span class="row-actions row-actions--labeled">
                <button type="button" class="btn btn-secondary btn-sm" onclick="renameMasterValue(${jsArg(v)})">Rename</button>
                <button type="button" class="btn btn-secondary btn-sm row-actions__icon" title="Remove from the list" aria-label="Remove ${escapeHtml(v)}"
                    onclick="removeMasterValue(${jsArg(v)})"><i class="fas fa-trash" style="color:var(--danger)"></i></button>
            </span>` : ''}
        </li>`;
    }).join('') : `<li class="category-empty">No ${def.plural.toLowerCase()} in the list yet.</li>`;

    const out = document.getElementById('mlOutside');
    out.innerHTML = list.length && outside.length ? `
        <div class="ml-outside__head"><i class="fas fa-triangle-exclamation"></i> In use but not in the list (${outside.length})</div>
        <ul class="categories-list">${outside.map(([v, n]) => `<li class="category-item ml-item">
            <span class="category-item__name">${escapeHtml(v)} <small class="ml-used">${n} ${noun}${n === 1 ? '' : 's'}</small></span>
            ${canEdit ? `<span class="row-actions row-actions--labeled">
                <button type="button" class="btn btn-secondary btn-sm" onclick="addMasterValue(${jsArg(v)})">Add to list</button>
                ${MASTER_MERGE_FIELD[_mlKind] && canMergeField(MASTER_MERGE_FIELD[_mlKind]) ? `<button type="button" class="btn btn-secondary btn-sm"
                    onclick="closeMasterLists(); openValueMerge(${jsArg(MASTER_MERGE_FIELD[_mlKind])}, ${jsArgList([v])})">Merge…</button>` : ''}
            </span>` : ''}</li>`).join('')}</ul>` : '';
}

// `values` = the list as it should read here. Only what differs from the list
// on screen is sent (2.55.3): it used to be the whole list, and a device that
// had been offline took out the entries others had added.
function _masterChange(kind, next) {
    const cur = masterLists[kind] || [];
    return { add: next.filter(v => !cur.includes(v)), remove: cur.filter(v => !next.includes(v)) };
}
function _sendMasterChange(kind, change, next) {
    const by = (currentUser && currentUser.email) || '';
    // An older firebase-init.js: the whole list, as before.
    return typeof (window.cloud && window.cloud.changeMasterList) === 'function'
        ? cloudCall('changeMasterList', kind, change, by) : cloudCall('saveMasterList', kind, next, by);
}
const _masterSorted = list => [...new Set(list.map(_toolNorm).filter(Boolean))].sort((a, b) => a.localeCompare(b));
function _saveMasterList(kind, values, what) {
    const next = _masterSorted(values);
    const change = _masterChange(kind, next);
    if (!change.add.length && !change.remove.length) return;
    const show = list => { masterLists = { ...masterLists, [kind]: list }; populateMasterDatalists(); renderMasterLists(); };
    show(next);
    cloudWrite(
        { action: 'update', unitName: `[Master] ${MASTER_DEF[kind].plural}`, field: 'List', before: '', after: what },
        _sendMasterChange(kind, change, next),
        null,
        err => {
            console.error('[master] save failed:', err);
            // Only this change is taken back, not what came in since.
            show(_masterSorted((masterLists[kind] || []).filter(v => !change.add.includes(v)).concat(change.remove)));
            showToast(err && err.code === 'permission-denied'
                ? 'Refused by the server — publish the latest firestore.rules (Master Lists) and check your access'
                : `Failed to save the ${MASTER_DEF[kind].label} list — change reverted`, 'error');
        }
    );
}

function addMasterValue(value, kind = _mlKind) {
    if (!canEditMasterList(kind)) { showToast('You do not have edit access to this list', 'warning'); return; }
    // Before the lists are in, "empty" is not known to be empty.
    if (window.cloud && window.cloud.subscribeMasterLists && !_loadedParts.has('masterLists')) { showToast('The list is still loading — try again in a moment', 'warning'); return; }
    const input = document.getElementById('mlNewValue');
    const v = _toolNorm(value != null ? value : input.value);
    if (!v) { showToast(`Type a ${MASTER_DEF[kind].label.toLowerCase()} name`, 'warning'); return; }
    if (v.length > 80) { showToast('Keep it under 80 characters', 'warning'); return; }
    const dup = masterMatch(kind, v);
    if (dup) { showToast(`Already in the list as "${dup}"`, 'info'); return; }
    if (masterBuiltIn(kind, v)) { showToast(`"${v}" is already a built-in ${MASTER_DEF[kind].label.toLowerCase()}`, 'info'); return; }
    if ((masterLists[kind] || []).length >= 500) { showToast('A list can hold at most 500 entries', 'warning'); return; }
    // Item Units: the first one added keeps the built-in nine beside it, so
    // adding "drum" does not take "pcs" away (they can still be removed).
    const base = kind === 'uom' && !masterListActive('uom') ? PR_UOMS.slice() : (masterLists[kind] || []);
    _saveMasterList(kind, base.concat([v]), `Added "${v}"`);
    if (value == null) input.value = '';
    showToast(`"${v}" added to the ${MASTER_DEF[kind].label} list`, 'success');
}

// Seeds the list from what the records already say. Spellings of one thing
// ("PT. GPA", "PT GPA", "PT. GPAA") go in once, as the most-used spelling.
function fillMasterFromUsage() {
    const kind = _mlKind;
    if (!canEditMasterList(kind)) return;
    const usage = masterUsage(kind);
    const outside = new Map([...usage.entries()].filter(([v]) => !masterMatch(kind, v)));
    if (!outside.size) return;
    // Only spellings that ARE the same entry to the list (case, spacing,
    // punctuation — "PT GPA" / "PT. GPA") go in once, as the most-used one.
    // Look-alikes are added as they are and only pointed out: folding them
    // here once kept "Afdeling I" and dropped II to V, and every unit at
    // those afdelings was then refused as off-list.
    const byKey = new Map();
    outside.forEach((n, v) => {
        const k = _simKey(v) || v.toLowerCase();
        const best = byKey.get(k);
        if (!best || n > best[1] || (n === best[1] && v.localeCompare(best[0]) < 0)) byKey.set(k, [v, n]);
    });
    const picks = [...byKey.values()].map(e => e[0]).sort((a, b) => a.localeCompare(b));
    const folded = outside.size - picks.length;
    const lookAlike = similarValueClusters(new Map(picks.map(v => [v, outside.get(v) || 0])))
        .map(cl => cl.map(e => e[0]).join(' / '));
    if (!confirm(`Add ${picks.length} ${MASTER_DEF[kind].label.toLowerCase()}(s) to the list?\n\n${picks.join('\n')}`
        + (folded ? `\n\n${folded} spelling(s) that differ only in capitals, spaces or punctuation were added once.` : '')
        + (lookAlike.length ? `\n\nThese look alike — check whether they are the same thing (Clean Up Values can merge them):\n${lookAlike.join('\n')}` : ''))) return;
    _saveMasterList(kind, (masterLists[kind] || []).concat(picks), `Added ${picks.length} value(s) in use`);
    showToast(`${picks.length} value(s) added to the ${MASTER_DEF[kind].label} list`, 'success');
}

function removeMasterValue(v) {
    const kind = _mlKind;
    if (!canEditMasterList(kind)) return;
    const n = [...masterUsage(kind).entries()].filter(([u]) => masterMatch(kind, u) === v).reduce((a, e) => a + e[1], 0);
    if (!confirm(`Remove "${v}" from the ${MASTER_DEF[kind].label} list?`
        + (n ? `\n\n${n} ${MASTER_USED_NOUN[kind]}(s) still use it. They keep the value, and Data Check will list them.` : ''))) return;
    _saveMasterList(kind, (masterLists[kind] || []).filter(x => x !== v), `Removed "${v}"`);
}

// Renames the entry AND every record that uses it.
function renameMasterValue(v) {
    const kind = _mlKind;
    if (!canEditMasterList(kind)) return;
    const raw = prompt(`New name for "${v}":`, v);
    const to = _toolNorm(raw);
    if (!to || to === v) return;
    const clash = masterMatch(kind, to);
    if (clash && clash !== v) { showToast(`"${clash}" is already in the list — use Clean Up Values to merge into it`, 'warning'); return; }
    if (masterBuiltIn(kind, to)) { showToast(`"${to}" is already a built-in ${MASTER_DEF[kind].label.toLowerCase()}`, 'warning'); return; }
    const uses = rec => !!rec && (_toolNorm(rec).toLowerCase() === v.toLowerCase() || _simKey(rec) === _simKey(v));
    let n = 0;
    if (kind === 'site') {
        if (!requireEdit('editUnits')) return;
        const changes = new Map(globalData.filter(u => uses(u.site)).map(u => [u.id, { site: to }]));
        n = updateUnitsBatch(changes).length;
    } else if (kind === 'company') {
        if (!requireEdit('teamMembers')) return;
        const recs = (teamMembers || []).filter(m => uses(companyOf(m))).map(m => ({ ...m, company: to, updatedAt: Date.now() }));
        if (recs.length) _commitMembers(recs, `Company renamed "${v}" → "${to}"`);
        n = recs.length;
    } else if (kind === 'brand') {
        const imps = globalImplements.filter(i => uses(i.brand));
        if (imps.length && !requireEdit('implements')) return;
        // Units name an implement by "Type — Brand", so they follow it.
        const unitChanges = new Map();
        imps.forEach(imp => {
            const next = { ...imp, brand: to, updatedAt: Date.now() };
            globalData.forEach(u => {
                if (unitGroupOf(u) === 'tractor' && u.implement && findImplementRecord(u.implement) === imp)
                    unitChanges.set(u.id, { implement: implementOptionLabel(next) });
            });
        });
        imps.forEach(imp => {
            const idx = globalImplements.findIndex(i => i.id === imp.id);
            globalImplements[idx] = { ...imp, brand: to, updatedAt: Date.now() };
            cloudPushImplement(globalImplements[idx], imp);
            logEvent({ action: 'update', unitId: imp.id, unitName: `[Implement] ${imp.profileName || ''}`, field: 'Brand', before: imp.brand, after: to });
        });
        if (imps.length) { saveImplements(); if (currentView === 'implements') renderImplementsTable(); }
        if (unitChanges.size && hasAccess('editUnits', 'edit')) updateUnitsBatch(unitChanges);
        n = imps.length;
    } else if (kind === 'implGroup') {
        if (!requireEdit('implements')) return;
        const imps = globalImplements.filter(i => uses(i.group));
        imps.forEach(imp => {
            const idx = globalImplements.findIndex(i => i.id === imp.id);
            globalImplements[idx] = { ...imp, group: to, updatedAt: Date.now() };
            cloudPushImplement(globalImplements[idx], imp);
        });
        if (imps.length) { saveImplements(); if (currentView === 'implements') renderImplementsTable(); }
        n = imps.length;
    } else if (kind === 'deviceType') {
        if (!requireEdit('warehouse')) return;
        const olds = new Map(warehouseDevices.map(d => [d.id, d]));
        const recs = warehouseDevices.filter(d => uses(d.type)).map(d => ({ ...d, type: to, updatedAt: Date.now() }));
        recs.forEach(r => { const i = warehouseDevices.findIndex(x => x.id === r.id); if (i >= 0) warehouseDevices[i] = r; });
        if (recs.length) {
            if (window.cloud && window.cloud.isReady && !suppressCloudWrites)
                saveChangedFields('devices', recs.map(r => [olds.get(r.id), r]), 'saveDevice').catch(err => { console.error('[warehouse] category rename failed:', err); showToast('Failed to rename the category on some devices', 'error'); });
            if (currentView === 'warehouse') { populateWarehouseFilters(); renderWarehouseView(); }
        }
        n = recs.length;
    } else if (kind === 'heavyBrand') {
        if (!requireEdit('editUnits')) return;
        const changes = new Map(unitsOfGroup(globalData, 'heavy').filter(u => uses(u.brand)).map(u => [u.id, { brand: to }]));
        n = updateUnitsBatch(changes).length;
    } else if (kind === 'damageType') {
        if (!requireEdit('damage')) return;
        const parts = globalDamages.filter(d => uses(d.damageType)).map(d => ({ id: d.id, damageType: to, updatedAt: Date.now() }));
        parts.forEach(p => { const d = globalDamages.find(x => x.id === p.id); if (d) Object.assign(d, p); });
        if (parts.length) {
            saveDamages();
            if (window.cloud && window.cloud.updateDamagesFields && !suppressCloudWrites)
                window.cloud.updateDamagesFields(parts).catch(err => cloudWriteFailed(err, { what: 'damage types', label: '[Master] Damage Types', resync: resyncDamages }));
            if (currentView === 'damage') renderDamageTable();
        }
        n = parts.length;
    } else if (kind === 'projectType') {
        if (!requireEdit('projects')) return;
        const recs = projects.filter(p => !PJ_TYPES.some(t => t.key === p.type) && uses(p.type));
        recs.forEach(p => _pjPush({ ...p, type: to, updatedAt: Date.now() }, null, p, 'Type'));
        n = recs.length;
    }
    _saveMasterList(kind, (masterLists[kind] || []).map(x => (x === v ? to : x)), `Renamed "${v}" → "${to}"`);
    showToast(`Renamed to "${to}"${n ? ` — ${n} ${MASTER_USED_NOUN[kind]}(s) updated` : ''}`, 'success');
    _afterDataFix();
}

// ---- Data Check ----
function dcNotInMasterLists() {
    const out = [];
    MASTER_KINDS.forEach(kind => {
        // Damage types only add choices; a type outside the list is not wrong.
        // Job types live on reports that are often locked once approved.
        if (kind === 'damageType' || kind === 'jobType' || kind === 'learnCategory' || kind === 'uom' || kind === 'jobCategory' || kind === 'department' || kind === 'ticketCategory' || kind === 'projectType' || !masterListActive(kind)) return;
        [...masterUsage(kind).entries()].filter(([v]) => !masterMatch(kind, v)).sort((a, b) => b[1] - a[1]).forEach(([v, n]) => {
            out.push(dc('master-luar', `${MASTER_DEF[kind].label}: ${v}`,
                `${n} ${MASTER_USED_NOUN[kind]}(s) — not in the ${MASTER_DEF[kind].label} list`,
                kind === 'brand' || kind === 'implGroup' ? 'implements' : kind === 'deviceType' ? 'warehouse' : kind === 'company' ? 'team' : kind === 'heavyBrand' ? 'editUnits:heavy' : 'editUnits',
                MASTER_MERGE_FIELD[kind] ? { merge: { field: MASTER_MERGE_FIELD[kind], values: [v] } } : {}));
        });
    });
    return out;
}


__otPartLoaded('master-lists');
