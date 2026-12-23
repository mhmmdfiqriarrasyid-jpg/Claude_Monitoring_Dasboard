// @part coa — Chart of Accounts (COA): master list, revisions, import, and the picker in Implements
// ============================================================
// COA MASTER (2.54.0)
// ------------------------------------------------------------
// One structure for every code: Process (2) + Subprocess (2) + Group (2) +
// Operation (3) = 9 digits, kept as text because the zeros in front matter.
// The code is always built from its parts, never typed. A Group number means
// something only inside its Subprocess, so names are kept per prefix:
//   names.p['01'], names.s['0101'], names.g['010101'], names.o['101']
// One prefix or operation number = one name, everywhere it is used.
//
// Stored as coaRevisions/{n}, n = 1, 2, 3 …: every change writes a complete
// new revision and nothing can change or delete an old one (firestore.rules).
// The highest number is the list in use. A code is never removed, only made
// inactive, so whatever names it stays readable. Only the owner revises.
//
// Implements store the 9-digit code in chartOfAccounts. Text typed there
// before this list existed ("old format") is shown as it is, never converted.
// ============================================================
const COA_MAX = 3000;
const COA_LEVELS = [
    { key: 'p', label: 'Process', digits: 2 },
    { key: 's', label: 'Subprocess', digits: 2 },
    { key: 'g', label: 'Group', digits: 2 },
    { key: 'o', label: 'Operation', digits: 3 }
];
let coaCurrent = null;               // the revision in use, or null
let cloudCoaUnsub = null;
let _coaViewing = null;              // an old revision opened from the history
let _coaHistory = [];
let _coaImport = null;               // { file, next, diff, … } waiting to be saved
let _coaFormCode = '';               // the code being renamed, '' = a new code
let _coaSel = ['', '', ''];          // the process, subprocess and group picked on the page (prefixes)
let _coaSaving = false;

function coaKeys(code) { return { p: code.slice(0, 2), s: code.slice(0, 4), g: code.slice(0, 6), o: code.slice(6) }; }
function coaParts(code) { return [code.slice(0, 2), code.slice(2, 4), code.slice(4, 6), code.slice(6)]; }
function coaName(rev, code, level) { return (rev && rev.names[level][coaKeys(code)[level]]) || ''; }
function coaReady() { return !!(coaCurrent && coaCurrent.active.length); }
function coaHas(code) { return !!coaCurrent && (coaCurrent.active.includes(code) || coaCurrent.inactive.includes(code)); }
function coaPath(code, rev) { rev = rev || coaCurrent; return ['p', 's', 'g'].map(l => coaName(rev, code, l)).filter(Boolean).join(' › '); }
// How a stored value reads in a table or a file: "010101101 Blocking Area", old text as it is.
function coaText(v) { return coaHas(v) ? `${v} ${coaName(coaCurrent, v, 'o')}` : v; }
// A typed or imported value → the code of the list it means, or null. Excel drops the first zero of
// a code kept as a number, so 8 digits are tried with it.
function coaCodeOf(v) {
    const m = /^(\d{8,9})(?!\d)/.exec(String(v == null ? '' : v).trim());
    const code = m ? m[1].padStart(9, '0') : '';
    return code && coaHas(code) ? code : null;
}

function _coaRev(d) {
    const map = m => (m && typeof m === 'object' && !Array.isArray(m)) ? m : {};
    const codes = l => (Array.isArray(l) ? l : []).filter(c => /^\d{9}$/.test(c)).sort();
    const n = map(d.names);
    return { ...d, rev: Number(d.rev) || 0, active: codes(d.active), inactive: codes(d.inactive),
        names: { p: map(n.p), s: map(n.s), g: map(n.g), o: map(n.o) }, summary: map(d.summary) };
}
function applyCoaSnapshot(d) {
    coaCurrent = d ? _coaRev(d) : null;
    if (currentView === 'coa') renderCoaView();
    if (currentView === 'implements') renderImplementsTable();
}
function stopCoa() {
    if (cloudCoaUnsub) { try { cloudCoaUnsub(); } catch (_) {} cloudCoaUnsub = null; }
    coaCurrent = null; _coaViewing = null; _coaHistory = []; _coaImport = null; _coaSel = ['', '', ''];
}

// ---- Page ----
function coaUsage() {
    const m = new Map();
    globalImplements.forEach(i => new Set(i.chartOfAccounts || []).forEach(c => m.set(c, (m.get(c) || 0) + 1)));
    return m;
}
function _coaWhen(ms) { return ms ? toLocalDateTime(ms).slice(0, 16) : ''; }
function renderCoaView() {
    const rev = _coaViewing || coaCurrent;
    const has = !!rev;
    document.getElementById('coaSub').textContent = has
        ? `Revision ${rev.rev} · ${_coaWhen(rev.at)} · ${rev.byName || rev.byEmail || ''}`
        : 'One list of operation codes, all built the same way';
    document.getElementById('coaEmpty').hidden = has;
    document.getElementById('coaCard').hidden = !has;
    document.getElementById('coaEmptyText').textContent = isOwner()
        ? 'Import the COA Excel to create revision 1. It needs the columns Process, Process Name, SubProces, Subprocess Name, Group, Group Name, Operation and Operation Name.'
        : 'The Super Admin has not added the list yet.';
    ['coaHistoryBtn', 'coaExportBtn'].forEach(id => { document.getElementById(id).hidden = !coaCurrent; });
    const old = document.getElementById('coaOldRev');
    old.hidden = !_coaViewing;
    if (_coaViewing) document.getElementById('coaOldRevText').textContent = `You are looking at revision ${rev.rev}${rev.note ? ` (${rev.note})` : ''}. The list in use is revision ${coaCurrent ? coaCurrent.rev : '—'}.`;
    _renderCoaLegacy();
    if (!has) return;
    renderCoaRows();
}
// Implements that still carry text from before the list: a to-do for whoever edits implements.
function _renderCoaLegacy() {
    const box = document.getElementById('coaLegacy');
    const rows = coaReady() && !_coaViewing && hasAccess('implements', 'edit')
        ? globalImplements.filter(i => (i.chartOfAccounts || []).some(c => c && !coaHas(c))) : [];
    box.hidden = !rows.length;
    if (!rows.length) return;
    document.getElementById('coaLegacyTitle').textContent = `${rows.length} implement${rows.length === 1 ? '' : 's'} still use${rows.length === 1 ? 's' : ''} the old COA format`;
    document.getElementById('coaLegacyList').innerHTML = rows.map(i => `<li>
        <span class="coa-legacy__name"><strong>${escapeHtml(i.profileName || '—')}</strong>
            <small>${escapeHtml(i.chartOfAccounts.filter(c => c && !coaHas(c)).join(', '))}</small></span>
        <button type="button" class="btn-icon" title="Pick the new code" aria-label="Pick the new code for ${escapeHtml(i.profileName || 'implement')}" onclick="editImplement(${jsArg(i.id)})"><i class="fas fa-pen" aria-hidden="true"></i></button></li>`).join('');
}
function _coaSearchHit(rev, code, q) {
    if (!q) return true;
    const hay = `${code} ${COA_LEVELS.map(l => coaName(rev, code, l.key)).join(' ')}`.toLowerCase();
    return q.split(/\s+/).every(w => hay.includes(w));
}
// Three columns to pick from, then the operations of the picked group. Search and status narrow all
// of them; a pick that is no longer there falls back to the first one that is.
function renderCoaRows() {
    const rev = _coaViewing || coaCurrent;
    if (!rev) return;
    const q = document.getElementById('coaSearch').value.toLowerCase().trim(), st = document.getElementById('coaStatusFilter').value;
    const off = new Set(rev.inactive);
    const all = (st === 'active' ? rev.active : st === 'inactive' ? rev.inactive : rev.active.concat(rev.inactive)).slice().sort();
    const hits = all.filter(c => _coaSearchHit(rev, c, q));
    document.getElementById('coaCount').textContent = `${hits.length} code${hits.length === 1 ? '' : 's'}`;
    const use = coaUsage(), edit = isOwner() && !_coaViewing;
    document.getElementById('coaNone').hidden = !!hits.length;
    ['coaPicks', 'coaCols'].forEach(id => { document.getElementById(id).hidden = !hits.length; });
    document.getElementById('coaTable').hidden = !hits.length;
    let rows = hits;
    const cols = COA_LEVELS.slice(0, 3).map((l, i) => {
        const count = new Map();
        rows.forEach(c => { const k = coaKeys(c)[l.key]; count.set(k, (count.get(k) || 0) + 1); });
        if (!count.has(_coaSel[i])) _coaSel[i] = count.size ? count.keys().next().value : '';
        rows = rows.filter(c => c.startsWith(_coaSel[i]));
        return { l, i, keys: [...count.keys()], count };
    });
    const pen = ({ l, i }) => edit && _coaSel[i] ? `<button type="button" class="btn-icon coa-pen" data-coa-pen="${l.key}" title="Rename ${escapeHtml(rev.names[l.key][_coaSel[i]] || '')}" aria-label="Rename ${l.label.toLowerCase()} ${_coaSel[i].slice(-2)}" onclick="openCoaForm('${rows[0]}', '${l.key}')"><i class="fas fa-pen" aria-hidden="true"></i></button>` : '';
    document.getElementById('coaCols').innerHTML = cols.map(c => `<div class="coa-col" role="group" aria-label="${c.l.label}">
        <div class="coa-col__head"><span>${c.l.label}</span>${pen(c)}</div>${c.keys.map(k => `
        <button type="button" class="coa-col__item" data-coa-key="${k}" aria-pressed="${k === _coaSel[c.i]}" onclick="pickCoa(${c.i}, '${k}')"><span class="coa-part__no">${k.slice(-2)}</span><span class="coa-col__name">${escapeHtml(rev.names[c.l.key][k] || '')}</span><small>${c.count.get(k)}</small></button>`).join('')}</div>`).join('');
    document.getElementById('coaPicks').innerHTML = cols.map(c => `<div class="coa-picks__row"><label for="coaSel_${c.l.key}">${c.l.label}</label>
        <select class="form-select" id="coaSel_${c.l.key}" onchange="pickCoa(${c.i}, this.value)">${c.keys.map(k => `<option value="${k}"${k === _coaSel[c.i] ? ' selected' : ''}>${k.slice(-2)} ${escapeHtml(rev.names[c.l.key][k] || '')}</option>`).join('')}</select>${pen(c)}</div>`).join('');
    document.getElementById('coaBody').innerHTML = rows.map(c => {
        const on = !off.has(c), n = use.get(c);
        return `<tr class="${on ? '' : 'coa-off'}">
            <td class="coa-op"><div><span class="coa-part__no">${coaParts(c)[3]}</span><span>${escapeHtml(coaName(rev, c, 'o'))}</span></div></td>
            <td class="coa-cellcode"><strong class="coa-code">${c}</strong>${on ? '' : ' <span class="fp-chip fp-chip--neutral">Inactive</span>'}</td>
            <td class="coa-use">${n ? `${n}<span class="coa-use__word"> implement${n === 1 ? '' : 's'}</span>` : '<span class="fp-muted">—</span>'}</td>
            ${edit ? `<td class="col-actions"><div class="row-actions">
                <button type="button" class="btn-icon" title="Rename" aria-label="Rename ${c}" onclick="openCoaForm('${c}', 'o')"><i class="fas fa-pen" aria-hidden="true"></i></button>
                <button type="button" class="btn-icon" title="${on ? 'Deactivate' : 'Activate'}" aria-label="${on ? 'Deactivate' : 'Activate'} ${c}" onclick="toggleCoaCode('${c}')"><i class="fas ${on ? 'fa-ban' : 'fa-rotate-left'}" aria-hidden="true"></i></button>
            </div></td>` : ''}</tr>`;
    }).join('');
    document.getElementById('coaActionsHead').hidden = !edit;
}
function pickCoa(i, key) {
    _coaSel = _coaSel.map((k, j) => j < i ? k : j === i ? key : '');
    const inSelect = document.activeElement && document.activeElement.id === 'coaSel_' + COA_LEVELS[i].key;
    renderCoaRows();
    // The lists are drawn again: give the keyboard its place back.
    const el = inSelect ? document.getElementById('coaSel_' + COA_LEVELS[i].key) : document.querySelector(`.coa-col__item[data-coa-key="${key}"]`);
    if (el) el.focus({ preventScroll: true });
}

// ---- Saving: every change is a new revision ----
function _coaCopy(rev) {
    return rev ? { active: rev.active.slice(), inactive: rev.inactive.slice(), names: { p: { ...rev.names.p }, s: { ...rev.names.s }, g: { ...rev.names.g }, o: { ...rev.names.o } } }
        : { active: [], inactive: [], names: { p: {}, s: {}, g: {}, o: {} } };
}
// What `next` changes: codes added, switched on/off, and names changed (with the codes each one touches).
function coaDiff(cur, next) {
    cur = cur || _coaCopy(null);
    const on = new Set(cur.active), off = new Set(cur.inactive);
    const d = { added: [], off: [], on: [], renamed: [] };
    next.active.forEach(c => { if (off.has(c)) d.on.push(c); else if (!on.has(c)) d.added.push(c); });
    next.inactive.forEach(c => { if (on.has(c)) d.off.push(c); else if (!off.has(c)) d.added.push(c); });
    const codes = cur.active.concat(cur.inactive);
    COA_LEVELS.forEach(l => Object.keys(cur.names[l.key]).sort().forEach(k => {
        const from = cur.names[l.key][k], to = next.names[l.key][k];
        if (to && to !== from) d.renamed.push({ level: l, key: k, from, to, codes: codes.filter(c => coaKeys(c)[l.key] === k) });
    }));
    return d;
}
function coaDiffCount(d) { return d.added.length + d.off.length + d.on.length + d.renamed.length; }
async function saveCoa(next, note, source, base) {
    if (!isOwner()) { showToast('Only the Super Admin can revise the COA', 'warning'); return false; }
    if (_coaSaving) return false;
    if ((base || 0) !== (coaCurrent ? coaCurrent.rev : 0)) { showToast('The COA was revised by someone else in the meantime — open this again', 'warning'); return false; }
    if (navigator.onLine === false) { showToast('Revising the COA needs a connection', 'warning'); return false; }
    if (next.active.length + next.inactive.length > COA_MAX) { showToast(`The COA can hold at most ${COA_MAX} codes`, 'warning'); return false; }
    const d = coaDiff(coaCurrent, next);
    if (!coaDiffCount(d)) { showToast('Nothing changed', 'info'); return false; }
    const rec = {
        rev: (base || 0) + 1, active: next.active.slice().sort(), inactive: next.inactive.slice().sort(), names: next.names,
        note: _toolNorm(note).slice(0, 300), source, at: Date.now(),
        byUid: (currentUser && currentUser.uid) || '', byEmail: (currentUser && currentUser.email) || '',
        byName: (currentUserDoc && currentUserDoc.name) || (currentUser && currentUser.displayName) || '',
        summary: { added: d.added.length, renamed: d.renamed.length, off: d.off.length, on: d.on.length }
    };
    _coaSaving = true;
    try {
        await cloudCall('saveCoaRevision', rec);
        logEvent({ action: 'update', unitName: '[Master] COA', field: `Revision ${rec.rev}`, before: '', after: `${coaSummaryText(rec.summary)} — ${rec.note}` });
        if (!coaCurrent || coaCurrent.rev < rec.rev) applyCoaSnapshot(rec);
        showToast(`COA revision ${rec.rev} saved`, 'success');
        return true;
    } catch (err) {
        console.error('[coa] save failed:', err);
        showToast(err && err.code === 'permission-denied' ? 'Refused by the server — publish the latest firestore.rules (COA) and check your access'
            : err && err.code === 'coa/conflict' ? 'The COA was revised by someone else in the meantime — open this again'
            : 'The COA was not saved — check the connection and try again', 'error');
        return false;
    } finally { _coaSaving = false; }
}
function coaSummaryText(s) {
    return [[s.added, 'added'], [s.renamed, 'renamed'], [s.off, 'deactivated'], [s.on, 'reactivated']]
        .filter(x => x[0]).map(x => `${x[0]} ${x[1]}`).join(', ') || 'no change';
}
async function toggleCoaCode(code) {
    if (!isOwner() || !coaCurrent) return;
    const on = coaCurrent.active.includes(code), used = coaUsage().get(code) || 0, base = coaCurrent.rev;
    if (!confirm(`${on ? 'Deactivate' : 'Activate'} ${coaText(code)}?\n\n${on
        ? `It can no longer be picked.${used ? ` ${used} implement(s) that use it keep it, marked inactive.` : ''}`
        : 'It can be picked again.'}\nThis is saved as revision ${base + 1}.`)) return;
    const next = _coaCopy(coaCurrent);
    next.active = next.active.filter(c => c !== code); next.inactive = next.inactive.filter(c => c !== code);
    (on ? next.inactive : next.active).push(code);
    await saveCoa(next, `${on ? 'Deactivated' : 'Activated'} ${coaText(code)}`, 'form', base);
}

// ---- Add a code / rename ----
let _coaFormBase = 0;
// No code: add one. With a code: rename one of its parts (level p, s, g or o); the other parts stay
// in the form, hidden, so the code is still read as a whole.
function openCoaForm(code, level) {
    level = level || 'o';
    const part = COA_LEVELS.find(l => l.key === level);
    if (!isOwner()) return;
    _coaFormCode = code || '';
    _coaFormBase = coaCurrent ? coaCurrent.rev : 0;
    document.getElementById('coaFormTitle').textContent = code ? `Rename ${part.label.toLowerCase()} ${coaKeys(code)[level].slice(-part.digits)}` : 'Add COA code';
    document.getElementById('coaFormHelp').textContent = code
        ? 'Only the name changes. The number is part of the COA, so a different number needs a new code.'
        : 'Pick each part, or choose “New” to add one. The code is built from the four parts.';
    document.getElementById('coaFormNote').value = '';
    const parts = code ? coaParts(code) : ['', '', '', ''];
    document.getElementById('coaFormParts').innerHTML = COA_LEVELS.map((l, i) => `<div class="coa-form__row" data-level="${l.key}"${code && l.key !== level ? ' hidden' : ''}>
        ${code ? `<span class="form-label">${l.label}</span>` : `<label class="form-label" for="coaPick_${l.key}">${l.label}</label>
        <select class="form-select" id="coaPick_${l.key}" onchange="_coaPicked('${l.key}')"></select>`}
        <div class="coa-form__new" id="coaNew_${l.key}">
            <input class="form-input coa-form__no" id="coaNo_${l.key}" inputmode="numeric" maxlength="${l.digits}" placeholder="${'0'.repeat(l.digits)}" aria-label="${l.label} number" value="${parts[i]}" ${code ? 'disabled' : ''} oninput="_coaFormPreview()">
            <input class="form-input" id="coaNm_${l.key}" maxlength="80" placeholder="${l.label} name" aria-label="${l.label} name" value="${code ? escapeHtml(coaName(coaCurrent, code, l.key)) : ''}" oninput="_coaFormPreview()">
        </div>
        ${code ? `<small class="coa-form__hint">${_coaSharedBy(l, code)}</small>` : ''}</div>`).join('');
    if (!code) _coaFillPicks(0);
    document.getElementById('coaFormOut').hidden = !!code && level !== 'o';
    _coaFormPreview();
    document.getElementById('coaFormModal').classList.add('open');
}
function _coaSharedBy(l, code) {
    const k = coaKeys(code)[l.key], n = coaCurrent.active.concat(coaCurrent.inactive).filter(c => coaKeys(c)[l.key] === k).length;
    return n > 1 ? `Changes the name in ${n} codes` : 'Used by this code only';
}
function _coaFillPicks(from) {
    for (let i = from; i < COA_LEVELS.length; i++) {
        const l = COA_LEVELS[i], sel = document.getElementById('coaPick_' + l.key);
        // Operations are shared by every group; the other parts belong to the part above them.
        const above = l.key === 'o' || i === 0 ? '' : document.getElementById('coaPick_' + COA_LEVELS[i - 1].key).value;
        const names = coaCurrent ? coaCurrent.names[l.key] : {};
        const keys = above === 'new' ? [] : Object.keys(names).filter(k => k.startsWith(above)).sort();
        const prev = sel.value;
        sel.innerHTML = keys.map(k => `<option value="${escapeHtml(k)}">${escapeHtml(k.slice(-l.digits))} ${escapeHtml(names[k])}</option>`).join('') + `<option value="new">New ${l.label.toLowerCase()}…</option>`;
        if (keys.includes(prev)) sel.value = prev;
        document.getElementById('coaNew_' + l.key).hidden = sel.value !== 'new';
    }
}
function _coaPicked(level) {
    const i = COA_LEVELS.findIndex(l => l.key === level);
    document.getElementById('coaNew_' + level).hidden = document.getElementById('coaPick_' + level).value !== 'new';
    if (level !== 'o') _coaFillPicks(i + 1);
    _coaFormPreview();
}
// Reads the form: { code, names } or { error }.
function _coaFormRead() {
    const next = _coaCopy(coaCurrent);
    let prefix = '', code = '';
    for (const l of COA_LEVELS) {
        const pick = document.getElementById('coaPick_' + l.key);
        const isNew = !_coaFormCode && pick.value === 'new';
        let no;
        if (!_coaFormCode && !isNew) no = pick.value.slice(-l.digits);
        else {
            no = document.getElementById('coaNo_' + l.key).value.trim();
            if (!/^\d+$/.test(no) || !Number(no)) return { error: `Fill in the ${l.label.toLowerCase()} number` };
            no = no.padStart(l.digits, '0');
        }
        const key = l.key === 'o' ? no : prefix + no;
        if (_coaFormCode || isNew) {
            const name = _toolNorm(document.getElementById('coaNm_' + l.key).value);
            if (isNew && next.names[l.key][key]) return { error: `${l.label} ${no} already exists: ${next.names[l.key][key]}` };
            if (!name) return { error: `Fill in the ${l.label.toLowerCase()} name` };
            next.names[l.key][key] = name;
        }
        prefix += no; code += no;
    }
    if (!_coaFormCode) {
        if (coaHas(code)) return { error: `${code} is already in the list${coaCurrent.inactive.includes(code) ? ' (inactive)' : ''}`, code };
        next.active.push(code);
    }
    return { code, next };
}
function _coaFormPreview() {
    const r = _coaFormRead();
    document.getElementById('coaFormCode').textContent = r.code || '— — — —';
    const msg = document.getElementById('coaFormMsg');
    msg.textContent = r.error || '';
}
async function submitCoaForm(event) {
    event.preventDefault();
    const r = _coaFormRead();
    if (r.error) { showToast(r.error, 'warning'); return; }
    const note = _toolNorm(document.getElementById('coaFormNote').value);
    if (!note) { showToast('Write what this revision is for', 'warning'); document.getElementById('coaFormNote').focus(); return; }
    if (!await saveCoa(r.next, note, 'form', _coaFormBase)) return;
    closeCoaForm();
    // Show the group of the code that was added or renamed.
    _coaSel = ['p', 's', 'g'].map(l => coaKeys(r.code)[l]);
    if (currentView === 'coa') renderCoaView();
}
function closeCoaForm() { document.getElementById('coaFormModal').classList.remove('open'); }

// ---- Import: the COA Excel ----
const COA_COLS = {
    pNo: /^process$/, pNm: /^process name$/, sNo: /^sub ?proces+$/, sNm: /^sub ?process name$/,
    gNo: /^group$/, gNm: /^group name$/, oNo: /^operation$/, oNm: /^operation name$/, coa: /^coa$/, status: /^status$/
};
// Rows → { active, inactive, names, errors, skipped } or null when the columns are not there.
// Total rows and "(Blank)" rows of the pivot are skipped; anything else that breaks the one
// structure is an error, and a file with errors cannot be saved.
function coaFromRows(rows) {
    const cell = v => _toolNorm(v == null ? '' : v);
    const col = {};
    const h = rows.findIndex(r => {
        const head = (r || []).map(c => cell(c).toLowerCase());
        Object.keys(COA_COLS).forEach(k => { col[k] = head.findIndex(c => COA_COLS[k].test(c)); });
        return Object.keys(COA_COLS).every(k => k === 'coa' || k === 'status' || col[k] >= 0);
    });
    if (h < 0) return null;
    const out = { ..._coaCopy(null), errors: [], skipped: [], hasCoa: col.coa >= 0 };
    const seen = new Map(), first = {};
    rows.slice(h + 1).forEach((r, i) => {
        const row = h + i + 2, get = k => col[k] >= 0 ? cell((r || [])[col[k]]) : '';
        const vals = Object.keys(COA_COLS).map(get);
        if (vals.every(v => !v)) return;
        const op = get('oNo'), nm = get('oNm');
        if (/total$/i.test(get('pNo')) || /total$/i.test(get('pNm')) || (/^\(blank\)$/i.test(get('gNm')) && !Number(op))) { out.skipped.push(row); return; }
        const bad = m => { out.errors.push({ row, text: m }); };
        const nums = [];
        for (const [l, no, name] of [[COA_LEVELS[0], get('pNo'), get('pNm')], [COA_LEVELS[1], get('sNo'), get('sNm')], [COA_LEVELS[2], get('gNo'), get('gNm')], [COA_LEVELS[3], op, nm]]) {
            if (!/^\d+$/.test(no) || !Number(no) || String(Number(no)).length > l.digits) { bad(`${l.label} number "${no || 'empty'}" must be 1 to ${'9'.repeat(l.digits)}`); return; }
            if (!name || /^#|^\(blank\)$/i.test(name)) { bad(`${l.label} name is ${name ? `"${name}"` : 'empty'}`); return; }
            if (name.length > 80) { bad(`${l.label} name is longer than 80 characters`); return; }
            nums.push(String(Number(no)).padStart(l.digits, '0'));
        }
        const code = nums.join(''), keys = coaKeys(code), typed = get('coa');
        if (typed && typed.padStart(9, '0') !== code) { bad(`COA is ${typed}, but its parts make ${code}`); return; }
        if (seen.has(code)) { bad(`${code} is already on row ${seen.get(code)}`); return; }
        const names = { p: get('pNm'), s: get('sNm'), g: get('gNm'), o: nm };
        for (const l of COA_LEVELS) {
            const k = keys[l.key], had = out.names[l.key][k];
            if (had && had !== names[l.key]) { bad(`${l.label} ${k.slice(-l.digits)} is "${names[l.key]}" here but "${had}" on row ${first[l.key + k]}`); return; }
        }
        COA_LEVELS.forEach(l => { const k = keys[l.key]; if (!out.names[l.key][k]) { out.names[l.key][k] = names[l.key]; first[l.key + k] = row; } });
        seen.set(code, row);
        (/^inactive$/i.test(get('status')) ? out.inactive : out.active).push(code);
    });
    return out;
}
// The list after the import: names and codes of the file win; a code the file does not have is kept,
// inactive when `offMissing`, untouched otherwise.
function coaMerge(cur, file, offMissing) {
    const next = _coaCopy(cur);
    COA_LEVELS.forEach(l => Object.assign(next.names[l.key], file.names[l.key]));
    const inFile = new Set(file.active.concat(file.inactive));
    const keptOn = next.active.filter(c => !inFile.has(c)), keptOff = next.inactive.filter(c => !inFile.has(c));
    next.active = file.active.concat(offMissing ? [] : keptOn).sort();
    next.inactive = file.inactive.concat(keptOff, offMissing ? keptOn : []).sort();
    return next;
}
async function importCoaFile(event) {
    const file = event.target.files && event.target.files[0];
    event.target.value = '';
    if (!file || !isOwner()) return;
    try {
        let sheets;
        if (isXlsxFile(file)) {
            const XLSX = await loadSheetJs();
            const wb = XLSX.read(await file.arrayBuffer(), { type: 'array' });
            // The rows from A1 on, blank ones included, so an error names the row Excel shows.
            sheets = wb.SheetNames.map((name, i) => {
                const ws = wb.Sheets[name];
                if (!ws || !ws['!ref']) return { name, rows: [] };
                const range = XLSX.utils.decode_range(ws['!ref']); range.s = { r: 0, c: 0 };
                const meta = wb.Workbook && wb.Workbook.Sheets && wb.Workbook.Sheets[i];
                return { name, hidden: !!(meta && meta.Hidden), rows: XLSX.utils.sheet_to_json(ws, { header: 1, raw: true, defval: '', blankrows: true, range }) };
            });
        } else {
            sheets = [{ name: file.name, rows: await new Promise((res, rej) => Papa.parse(file, { complete: r => res(r.data), error: rej })) }];
        }
        // A workbook can hold the same table twice (a pivot source on a hidden sheet): visible first, then the one with a COA column.
        const found = sheets.map(s => ({ ...s, data: coaFromRows(s.rows) })).filter(s => s.data)
            .sort((a, b) => (a.hidden ? 1 : 0) - (b.hidden ? 1 : 0) || (b.data.hasCoa ? 1 : 0) - (a.data.hasCoa ? 1 : 0));
        if (!found.length) { showToast('No COA table found — the file needs the columns Process, SubProces, Group and Operation, each with its name', 'warning'); return; }
        openCoaImport(file.name, found[0].name, found[0].data);
    } catch (err) {
        console.error('[coa] import failed:', err);
        showToast(err && err.code === 'xlsx/load' ? err.message : 'Could not read that file', 'error');
    }
}
function openCoaImport(fileName, sheet, data) {
    _coaImport = { fileName, sheet, data, base: coaCurrent ? coaCurrent.rev : 0, offMissing: true };
    document.getElementById('coaImportNote').value = '';
    renderCoaImport();
    document.getElementById('coaImportModal').classList.add('open');
}
function renderCoaImport() {
    const im = _coaImport;
    if (!im) return;
    const codes = im.data.active.length + im.data.inactive.length, errs = im.data.errors;
    document.getElementById('coaImportFile').textContent = `${im.fileName} · sheet ${im.sheet} · ${codes} code${codes === 1 ? '' : 's'}`
        + (im.data.skipped.length ? ` · ${im.data.skipped.length} total or blank rows skipped (row ${im.data.skipped.join(', ')})` : '');
    const box = document.getElementById('coaImportBody'), save = document.getElementById('coaImportSave'), form = document.getElementById('coaImportFoot');
    const list = (items, fn) => `<ul class="coa-diff__list">${items.map(x => `<li>${fn(x)}</li>`).join('')}</ul>`;
    if (errs.length || !codes) {
        form.hidden = true; save.hidden = true; save.disabled = true;
        box.innerHTML = `<div class="coa-note coa-note--bad"><i class="fas fa-circle-exclamation" aria-hidden="true"></i>
            <span>${errs.length ? `${errs.length} row${errs.length === 1 ? ' breaks' : 's break'} the COA structure. Fix the file, then import it again. Nothing was saved.` : 'The file has no codes.'}</span></div>
            ${errs.length ? list(errs, e => `<b>Row ${e.row}</b> ${escapeHtml(e.text)}`) : ''}`;
        return;
    }
    im.next = coaMerge(coaCurrent, im.data, im.offMissing);
    im.diff = coaDiff(coaCurrent, im.next);
    const d = im.diff, inFile = new Set(im.data.active.concat(im.data.inactive));
    const missing = coaCurrent ? coaCurrent.active.filter(c => !inFile.has(c)) : [];
    const label = rev => c => `<b class="coa-code">${c}</b> ${escapeHtml(coaName(rev, c, 'o'))} <small>${escapeHtml(coaPath(c, rev))}</small>`;
    const block = (title, items, fn, open) => items.length ? `<details class="coa-diff"${open ? ' open' : ''}><summary>${title}<span class="coa-diff__n">${items.length}</span></summary>${list(items, fn)}</details>` : '';
    const use = coaUsage();
    box.innerHTML = (coaDiffCount(d) || missing.length ? '' : `<div class="coa-note"><i class="fas fa-circle-check" aria-hidden="true"></i><span>The file is the same as revision ${im.base}. There is nothing to save.</span></div>`)
        + block('Names changed', d.renamed, r => `${r.level.label} <b>${r.key.slice(-r.level.digits)}</b>: ${escapeHtml(r.from)} <i class="fas fa-arrow-right" aria-label="becomes"></i> <b>${escapeHtml(r.to)}</b> <small>${r.codes.length} code${r.codes.length === 1 ? '' : 's'}</small>`, true)
        + (d.renamed.length ? `<label class="coa-check coa-note coa-note--warn"><input type="checkbox" id="coaRenameOk" onchange="_coaImportReady()">
            <span>These are corrections of the same activity. If a number now means a <b>different</b> activity, cancel and give it a new number: records that use it would change meaning.</span></label>` : '')
        + block('New codes', d.added, label(im.next), !!coaCurrent && d.added.length <= 20)
        + block('Active again', d.on, label(im.next), true)
        + block(im.offMissing ? 'Will be deactivated' : 'Not in the file, kept active', im.offMissing ? d.off : missing,
            c => label(im.next)(c) + (use.get(c) ? ` <span class="fp-chip fp-chip--warn">${use.get(c)} implement${use.get(c) === 1 ? '' : 's'}</span>` : ''), true)
        + (missing.length ? `<label class="coa-check"><input type="checkbox" id="coaOffMissing"${im.offMissing ? ' checked' : ''} onchange="_coaImport.offMissing = this.checked; renderCoaImport()">
            <span>Deactivate the ${missing.length} code${missing.length === 1 ? '' : 's'} that ${missing.length === 1 ? 'is' : 'are'} not in this file. Turn this off if the file is only a part of the list.</span></label>` : '');
    form.hidden = save.hidden = !coaDiffCount(d);
    save.textContent = `Save revision ${im.base + 1}`;
    _coaImportReady();
}
function _coaImportReady() {
    const ok = document.getElementById('coaRenameOk');
    document.getElementById('coaImportSave').disabled = !_coaImport || !_coaImport.diff || !coaDiffCount(_coaImport.diff) || !!(ok && !ok.checked);
}
async function saveCoaImport() {
    const im = _coaImport;
    if (!im || !im.next) return;
    const note = _toolNorm(document.getElementById('coaImportNote').value);
    if (!note) { showToast('Write what this revision is for', 'warning'); document.getElementById('coaImportNote').focus(); return; }
    if (await saveCoa(im.next, note, 'import', im.base)) closeCoaImport();
}
function closeCoaImport() { _coaImport = null; document.getElementById('coaImportModal').classList.remove('open'); }

// ---- Revision history ----
async function openCoaHistory() {
    const box = document.getElementById('coaHistoryBody');
    box.innerHTML = '<p class="fp-muted">Loading…</p>';
    document.getElementById('coaHistoryModal').classList.add('open');
    try {
        _coaHistory = (await cloudCall('listCoaRevisions')).map(_coaRev);
        box.innerHTML = `<ol class="coa-hist">${_coaHistory.map((r, i) => `<li class="coa-hist__item">
            <div class="coa-hist__text"><strong>Revision ${r.rev}</strong>${i === 0 ? ' <span class="fp-chip fp-chip--good">In use</span>' : ''}
                <span class="coa-hist__note">${escapeHtml(r.note || '')}</span>
                <small>${escapeHtml([_coaWhen(r.at), r.byName || r.byEmail, coaSummaryText(r.summary), `${r.active.length} active`].filter(Boolean).join(' · '))}</small></div>
            <div class="coa-hist__act">
                ${i === 0 ? '' : `<button type="button" class="btn-icon" title="Open" aria-label="Open revision ${r.rev}" onclick="viewCoaRevision(${r.rev})"><i class="fas fa-eye" aria-hidden="true"></i></button>`}
                <button type="button" class="btn-icon csv-export" title="Export to Excel" aria-label="Export revision ${r.rev} to Excel" onclick="exportCoa(${r.rev})"><i class="fas fa-file-export" aria-hidden="true"></i></button>
            </div></li>`).join('')}</ol>`;
    } catch (err) {
        console.error('[coa] history failed:', err);
        box.innerHTML = '<div class="coa-note coa-note--bad"><i class="fas fa-circle-exclamation" aria-hidden="true"></i><span>The history could not be loaded. Check the connection and open it again.</span></div>';
    }
}
function closeCoaHistory() { document.getElementById('coaHistoryModal').classList.remove('open'); }
function viewCoaRevision(n) {
    _coaViewing = _coaHistory.find(r => r.rev === n) || null;
    document.getElementById('coaStatusFilter').value = 'active';
    closeCoaHistory(); renderCoaView();
}
function closeCoaRevision() { _coaViewing = null; renderCoaView(); }

// ---- Export: the same columns the import reads ----
async function exportCoa(n) {
    if (!canCsv('export')) return;
    const rev = n ? _coaHistory.find(r => r.rev === n) : (_coaViewing || coaCurrent);
    if (!rev) return;
    const off = new Set(rev.inactive);
    const rows = rev.active.concat(rev.inactive).sort().map(c => {
        const p = coaParts(c);
        return [...COA_LEVELS.flatMap((l, i) => [Number(p[i]), coaName(rev, c, l.key)]), c, off.has(c) ? 'Inactive' : 'Active'];
    });
    const headers = ['Process', 'Process Name', 'SubProces', 'Subprocess Name', 'Group', 'Group Name', 'Operation', 'Operation Name', 'COA', 'Status'];
    if (!await exportXlsx(otFileName('COA', { scope: `Rev${rev.rev}` }), headers, rows, 'COA', { area: 'COA' })) return;
    showToast(`${rows.length} COA codes exported to Excel`, 'success');
}

// ---- Picker in the Implements form (used by js/implements.js) ----
let _coaPick = [];
function renderCoaPicker(values) {
    _coaPick = [...new Set((values || []).map(v => String(v || '').trim()).filter(Boolean))];
    document.getElementById('implCoaSearch').value = '';
    _renderCoaPicked(); renderCoaChoices();
}
function _renderCoaPicked() {
    document.getElementById('implChartOfAccountsList').innerHTML = _coaPick.map((v, i) => {
        const known = coaHas(v), off = known && coaCurrent.inactive.includes(v);
        return `<div class="coa-pick" data-coa="${escapeHtml(v)}">
            <span class="coa-pick__text">${known ? `<span><b class="coa-code">${v}</b> ${escapeHtml(coaName(coaCurrent, v, 'o'))}</span>${off ? ' <span class="fp-chip fp-chip--warn">Inactive</span>' : ''}<small>${escapeHtml(coaPath(v))}</small>`
                : `<span>${escapeHtml(v)}</span> <span class="fp-chip fp-chip--warn">Old format</span><small>Pick the new code, then remove this</small>`}</span>
            <button type="button" class="btn-icon" title="Remove" aria-label="Remove ${escapeHtml(v)}" onclick="removeCoaPick(${i})"><i class="fas fa-xmark" aria-hidden="true"></i></button></div>`;
    }).join('');
}
const COA_CHOICES = 30;
function renderCoaChoices() {
    const q = document.getElementById('implCoaSearch').value.toLowerCase().trim(), box = document.getElementById('implCoaResults');
    if (!q) { box.innerHTML = ''; box.hidden = true; return; }
    const hits = coaReady() ? coaCurrent.active.filter(c => !_coaPick.includes(c) && _coaSearchHit(coaCurrent, c, q)) : [];
    box.hidden = false;
    box.innerHTML = hits.slice(0, COA_CHOICES).map(c => `<button type="button" class="coa-choice" onclick="addCoaPick('${c}')">
        <span><b class="coa-code">${c}</b> ${escapeHtml(coaName(coaCurrent, c, 'o'))}</span><small>${escapeHtml(coaPath(c))}</small></button>`).join('')
        + (hits.length > COA_CHOICES ? `<p class="coa-choice__more">${hits.length - COA_CHOICES} more. Type more words to narrow down.</p>` : '')
        + (hits.length ? '' : '<p class="coa-choice__more">No active code matches.</p>');
}
function addCoaPick(code) {
    if (!_coaPick.includes(code)) _coaPick.push(code);
    const s = document.getElementById('implCoaSearch');
    s.value = ''; _renderCoaPicked(); renderCoaChoices(); s.focus();
}
function removeCoaPick(i) { _coaPick.splice(i, 1); _renderCoaPicked(); renderCoaChoices(); }
// Enter in the search picks the only match instead of saving the whole form.
function coaSearchKey(event) {
    if (event.key !== 'Enter') return;
    event.preventDefault();
    const hits = document.querySelectorAll('#implCoaResults .coa-choice');
    if (hits.length === 1) hits[0].click();
}

__otPartLoaded('coa');
