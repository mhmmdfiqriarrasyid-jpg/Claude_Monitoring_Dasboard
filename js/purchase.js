// @part purchase — Purchase requests
// ============================================================
// PURCHASE REQUESTS (2.9.0)
// ------------------------------------------------------------
// A request as the office system writes it (title, company, PR no., date,
// Normal/Urgent, CAPEX/Expense, the items), followed here from submission
// to PO to the goods arriving — with receipt photos, and the goods booked
// into Warehouse stock in the same step. Cloud only, like the warehouse.
// Access area 'purchase': 'edit' manages every request; 'own' files its own
// and may change them only while they are drafts.
// ============================================================
const PR_STATUSES = [
    { key: 'draft',     label: 'Draft',              tone: 'neutral' },
    { key: 'submitted', label: 'Submitted',          tone: 'info' },
    { key: 'approved',  label: 'Approved',           tone: 'teal' },
    { key: 'po',        label: 'PO issued',          tone: 'info' },
    { key: 'partial',   label: 'Partially received', tone: 'warn' },
    { key: 'received',  label: 'Received',           tone: 'good' },
    { key: 'rejected',  label: 'Rejected',           tone: 'bad' },
    { key: 'cancelled', label: 'Cancelled',          tone: 'neutral' }
];
const PR_CLOSED = ['received', 'rejected', 'cancelled'];
const PR_STALL_DAYS = 7;           // a step waiting this long shows in the inbox
const PR_UOMS = ['pcs', 'set', 'unit', 'box', 'pack', 'roll', 'm', 'kg', 'liter'];
// 2.27.0: Master lists → Item Units, when filled; the built-in nine otherwise.
function prUomChoices() { return masterListActive('uom') ? masterLists.uom.slice() : PR_UOMS.slice(); }
let _prItems = [];                 // the form's item rows

function prStatusDef(k) { return PR_STATUSES.find(s => s.key === k) || PR_STATUSES[0]; }
function prStatusChip(k) {
    const d = prStatusDef(k);
    return `<span class="pr-status pr-status--${d.tone}"><span class="pr-dot" aria-hidden="true"></span>${escapeHtml(d.label)}</span>`;
}
// Access 'own': only this account's own requests, changes only to drafts.
function purchaseOwnOnly() { return !isOwner() && effectiveAccess('purchase') === 'own'; }
function canManagePurchase() { return !purchaseOwnOnly() && hasAccess('purchase', 'edit'); }
function canEditPurchaseRecord(r) {
    if (!r) return canManagePurchase() || purchaseOwnOnly();
    if (canManagePurchase()) return true;
    return purchaseOwnOnly() && isMyRecord(r) && r.status === 'draft';
}
function prItemsTotal(items) {
    return (items || []).reduce((sum, it) => sum + (Number(it.qty) || 0) * (Number(it.price) || 0), 0);
}
function prMoney(n) { return n ? 'Rp ' + Math.round(n).toLocaleString('id-ID') : '—'; }
function prLastChange(r) {
    const h = Array.isArray(r.statusHistory) ? r.statusHistory : [];
    return (h.length && h[h.length - 1].at) || r.updatedAt || r.createdAt || 0;
}
function prCompanyChoices(keep) {
    const list = companySuggestions().slice();
    purchaseRequests.forEach(r => { if (r.company && !list.includes(r.company)) list.push(r.company); });
    if (keep && !list.includes(keep)) list.push(keep);
    return list.sort((a, b) => a.localeCompare(b));
}

function applyCloudPurchaseSnapshot(list) {
    purchaseRequests = withPendingEdits('purchaseRequests', (list || []).slice()).sort((a, b) =>
        String(b.prDate || '').localeCompare(String(a.prDate || '')) || ((b.createdAt || 0) - (a.createdAt || 0)));
    if (currentView === 'purchase') renderPurchaseView();
    updatePurchaseBadge();
    if (typeof scheduleDecisionRefresh === 'function') scheduleDecisionRefresh();
}
function updatePurchaseBadge() {
    const b = document.getElementById('purchaseBadge');
    if (!b) return;
    const n = canManagePurchase() ? purchaseRequests.filter(r => r.status === 'submitted').length : 0;
    b.textContent = String(n);
    b.style.display = n ? '' : 'none';
}

// ---- List ----
function getFilteredPurchase() {
    const q = (document.getElementById('prSearch')?.value || '').toLowerCase().trim();
    const co = document.getElementById('prCompanyFilter')?.value || '';
    const st = document.getElementById('prStatusFilter')?.value || '';
    const ty = document.getElementById('prTypeFilter')?.value || '';
    return purchaseRequests.filter(r => {
        if (co && r.company !== co) return false;
        if (st === 'open' ? PR_CLOSED.includes(r.status) : (st && r.status !== st)) return false;
        if (ty && r.budgetType !== ty) return false;
        if (q) {
            const hay = [r.prNo, r.title, r.company, r.poNo, ...(r.items || []).map(i => i.spec)].join(' ').toLowerCase();
            if (!hay.includes(q)) return false;
        }
        return true;
    });
}
function renderPurchaseView() {
    const coSel = document.getElementById('prCompanyFilter');
    if (coSel) {
        const cur = coSel.value;
        const cos = [...new Set(purchaseRequests.map(r => r.company).filter(Boolean))].sort((a, b) => a.localeCompare(b));
        coSel.innerHTML = '<option value="">All companies</option>' + cos.map(c => `<option value="${escapeHtml(c)}">${escapeHtml(c)}</option>`).join('');
        coSel.value = cos.includes(cur) ? cur : '';
    }
    const stSel = document.getElementById('prStatusFilter');
    if (stSel && stSel.options.length < 3) {
        stSel.insertAdjacentHTML('beforeend', PR_STATUSES.map(s => `<option value="${s.key}">${escapeHtml(s.label)}</option>`).join(''));
    }
    const newBtn = document.getElementById('btnNewPr');
    if (newBtn) newBtn.style.display = canEditPurchaseRecord(null) ? '' : 'none';

    // Tiles: a standing summary of all requests, not of the filtered slice.
    const open = purchaseRequests.filter(r => !PR_CLOSED.includes(r.status));
    const month = toISODate().slice(0, 7);
    const receivedMonth = purchaseRequests.filter(r => r.status === 'received'
        && (r.receipts || []).some(x => String(x.date || '').startsWith(month))).length;
    const tile = (n, label, sub, tone) => `<div class="wh-tile pr-tile--${tone}"><span class="wh-tile__label">${label}</span><span class="wh-tile__value">${n}</span><span class="wh-tile__sub">${sub}</span></div>`;
    const tiles = document.getElementById('prTiles');
    if (tiles) tiles.innerHTML =
        tile(open.length, 'Open', 'Not yet received or closed', 'teal') +
        tile(open.filter(r => r.requestType === 'Urgent').length, 'Urgent', 'Open and marked urgent', 'bad') +
        tile(purchaseRequests.filter(r => r.status === 'submitted' || r.status === 'approved').length, 'Waiting for PO', 'Submitted or approved', 'info') +
        tile(purchaseRequests.filter(r => r.status === 'po' || r.status === 'partial').length, 'Waiting for goods', 'PO issued, not all received', 'warn') +
        tile(receivedMonth, 'Received this month', 'Fully received', 'good');

    const rows = getFilteredPurchase();
    const cnt = document.getElementById('prCount');
    if (cnt) cnt.textContent = `${rows.length} request${rows.length === 1 ? '' : 's'}`;
    const tbody = document.getElementById('prBody');
    if (!tbody) return;
    if (!rows.length) {
        tbody.innerHTML = `<tr><td colspan="7" class="adm-empty">${purchaseRequests.length ? 'No requests match the filter'
            : `No purchase requests yet.${canEditPurchaseRecord(null) ? ' Use <strong>New request</strong> to add one.' : ''}`}</td></tr>`;
        return;
    }
    tbody.innerHTML = rows.map(r => {
        const items = r.items || [];
        const recv = items.reduce((n, i) => n + (Number(i.receivedQty) || 0), 0);
        const ordered = items.reduce((n, i) => n + (Number(i.qty) || 0), 0);
        const canEdit = canEditPurchaseRecord(r);
        return `<tr class="pr-row" onclick="showPurchaseDetail(${jsArg(r.id)})">
            <td data-label="PR"><span class="adm-stack"><strong>${escapeHtml(r.prNo || '(no PR no. yet)')}</strong>
                <span class="adm-sub">${escapeHtml(r.title || '')}</span>
                ${r.requestType === 'Urgent' ? '<span class="pr-urgent">Urgent</span>' : ''}</span></td>
            <td data-label="Company">${escapeHtml(r.company || '—')}</td>
            <td data-label="Date" class="adm-nowrap">${escapeHtml(r.prDate || '—')}</td>
            <td data-label="Type"><span class="pr-budget pr-budget--${r.budgetType === 'CAPEX' ? 'capex' : 'expense'}">${escapeHtml(r.budgetType || 'Expense')}</span></td>
            <td data-label="Items" class="num">${items.length}${ordered ? `<span class="adm-sub">${recv}/${ordered} received</span>` : ''}</td>
            <td data-label="Status">${prStatusChip(r.status)}${(r.photoIds || []).length ? whPhotoChip(r.photoIds, r.prNo || r.title || 'request', 'pr') : ''}</td>
            <td class="col-actions">${canEdit ? `<div class="row-actions">
                <button class="btn btn-secondary" title="Edit" aria-label="Edit ${escapeHtml(r.prNo || r.title || 'request')}" onclick="event.stopPropagation(); editPurchase(${jsArg(r.id)})"><i class="fas fa-pen" aria-hidden="true"></i></button>
                <button class="btn btn-secondary" title="Delete" aria-label="Delete ${escapeHtml(r.prNo || r.title || 'request')}" onclick="event.stopPropagation(); deletePurchase(${jsArg(r.id)})"><i class="fas fa-trash" aria-hidden="true"></i></button>
            </div>` : ''}</td>
        </tr>`;
    }).join('');
}

// ---- Form ----
function _prNewItem() { return { id: 'it_' + Date.now().toString(36) + Math.random().toString(36).slice(2, 6), spec: '', qty: 1, uom: 'pcs', price: '', note: '', receivedQty: 0 }; }
function renderPurchaseItems() {
    const box = document.getElementById('prItems');
    if (!box) return;
    box.innerHTML = `<div class="pr-item pr-item--head" aria-hidden="true"><span>#</span><span>Specification</span><span>Qty</span><span>Unit</span><span>Est. price / unit</span><span></span></div>` +
        _prItems.map((it, i) => `
        <div class="pr-item">
            <span class="pr-item__no">${i + 1}</span>
            <input class="form-input" aria-label="Item ${i + 1} specification" value="${escapeHtml(it.spec)}" maxlength="300" placeholder="Brand, type, size…" oninput="_prItems[${i}].spec = this.value">
            <input class="form-input" aria-label="Item ${i + 1} quantity" type="number" min="1" step="1" value="${escapeHtml(String(it.qty))}" oninput="_prItems[${i}].qty = this.value; updatePurchaseTotal()">
            <input class="form-input" aria-label="Item ${i + 1} unit" list="prUomList" value="${escapeHtml(it.uom || '')}" maxlength="20" oninput="_prItems[${i}].uom = this.value">
            <input class="form-input" aria-label="Item ${i + 1} estimated price per unit" type="number" min="0" step="1" value="${escapeHtml(String(it.price || ''))}" placeholder="optional" oninput="_prItems[${i}].price = this.value; updatePurchaseTotal()">
            <button type="button" class="btn btn-secondary btn-icon" aria-label="Remove item ${i + 1}" onclick="removePurchaseItemRow(${i})" ${(Number(it.receivedQty) || 0) > 0 ? 'disabled title="Already partly received"' : ''}><i class="fas fa-xmark" aria-hidden="true"></i></button>
        </div>`).join('') + `<datalist id="prUomList">${prUomChoices().map(u => `<option value="${escapeHtml(u)}"></option>`).join('')}</datalist>`;
    updatePurchaseTotal();
}
function updatePurchaseTotal() {
    const el = document.getElementById('prTotal');
    if (el) { const t = prItemsTotal(_prItems); el.textContent = t ? `Estimated total ${prMoney(t)}` : ''; }
}
function addPurchaseItemRow() { _prItems.push(_prNewItem()); renderPurchaseItems(); }
function removePurchaseItemRow(i) { _prItems.splice(i, 1); if (!_prItems.length) _prItems.push(_prNewItem()); renderPurchaseItems(); }

function _fillPurchaseCompanies(keep) {
    const sel = document.getElementById('prCompany');
    sel.innerHTML = '<option value="">Select company…</option>' + prCompanyChoices(keep).map(c => `<option value="${escapeHtml(c)}">${escapeHtml(c)}</option>`).join('');
    sel.value = keep || '';
}
function showAddPurchaseForm() {
    if (!canEditPurchaseRecord(null)) { showToast('You cannot file purchase requests', 'warning'); return; }
    document.getElementById('prModalTitle').textContent = 'New purchase request';
    document.getElementById('prForm').reset();
    document.getElementById('prId').value = '';
    _fillPurchaseCompanies('');
    document.getElementById('prDate').value = toISODate();
    _prItems = [_prNewItem()];
    renderPurchaseItems();
    whPhotoReset('prDoc', []);
    document.getElementById('prSaveDraft').style.display = '';
    document.getElementById('prModal').classList.add('open');
}
function editPurchase(id) {
    const r = purchaseRequests.find(x => x.id === id);
    if (!r) return;
    if (!canEditPurchaseRecord(r)) { showToast('This request can no longer be changed', 'warning'); return; }
    closePurchaseDetail();
    _prFormBase = r;
    document.getElementById('prModalTitle').textContent = `Edit ${r.prNo || 'purchase request'}`;
    document.getElementById('prId').value = r.id;
    document.getElementById('prTitle').value = r.title || '';
    _fillPurchaseCompanies(r.company || '');
    document.getElementById('prNo').value = r.prNo || '';
    document.getElementById('prDate').value = r.prDate || '';
    document.getElementById('prRequestType').value = r.requestType === 'Urgent' ? 'Urgent' : 'Normal';
    document.getElementById('prBudget').value = r.budgetType === 'CAPEX' ? 'CAPEX' : 'Expense';
    document.getElementById('prNotes').value = r.notes || '';
    _prItems = (r.items || []).map(it => ({ ...it }));
    if (!_prItems.length) _prItems.push(_prNewItem());
    renderPurchaseItems();
    whPhotoReset('prDoc', r.photoIds);
    // Only a draft has a draft to keep; a submitted one is saved as it stands.
    document.getElementById('prSaveDraft').style.display = r.status === 'draft' ? '' : 'none';
    document.getElementById('prModal').classList.add('open');
}
function closePurchaseModal() { document.getElementById('prModal').classList.remove('open'); }

// 2.55.4: a change to an existing request goes out as that change only (js/pending-edits.js).
// base = the record the change was made on, when that is not `existing`.
let _prFormBase = null;   // the request as it was when its form opened
function _prPush(rec, msg, existing, base) {
    const i = purchaseRequests.findIndex(x => x.id === rec.id);
    let sent;
    if (existing) { const e = saveEdit('purchaseRequests', base || existing, rec, i >= 0 ? purchaseRequests[i] : existing, 'savePurchaseRequest'); rec = e.rec; sent = e.promise; }
    else sent = cloudCall('savePurchaseRequest', rec);
    if (i >= 0) purchaseRequests[i] = rec; else purchaseRequests.unshift(rec);
    cloudWrite(
        { action: existing ? 'update' : 'create', unitName: `[Purchase] ${rec.prNo || rec.title}`, field: 'Purchase request',
          before: existing ? prStatusDef(existing.status).label : '', after: prStatusDef(rec.status).label },
        sent,
        msg,
        err => {
            console.error('[purchase] save failed:', err);
            showToast(pendingEditRefusal(err) || (err && err.code === 'permission-denied' ? 'Purchase requests need the new firestore.rules — publish them first' : 'Failed to save the purchase request'), 'error');
        }
    );
    if (currentView === 'purchase') renderPurchaseView();
    updatePurchaseBadge();
}
function _prWithStatus(rec, status, note) {
    const hist = Array.isArray(rec.statusHistory) ? rec.statusHistory.slice() : [];
    if (rec.status !== status || !hist.length) hist.push({ status, at: Date.now(), by: (currentUser && currentUser.email) || '', note: note || '' });
    return { ...rec, status, statusHistory: hist.slice(-50), updatedAt: Date.now() };
}

function savePurchaseRequest(event, mode) {
    if (event) event.preventDefault();
    const id = document.getElementById('prId').value;
    const existing = id ? purchaseRequests.find(x => x.id === id) : null;
    if (!canEditPurchaseRecord(existing)) { showToast('This request can no longer be changed', 'warning'); return; }
    const title = (document.getElementById('prTitle').value || '').trim();
    const company = document.getElementById('prCompany').value;
    const prNo = (document.getElementById('prNo').value || '').trim();
    if (!title) { showToast('Fill in the title of the purchase request', 'warning'); return; }
    if (!company) { showToast('Pick the company', 'warning'); return; }
    const items = _prItems.map(it => ({ ...it, spec: (it.spec || '').trim(), qty: Math.max(0, parseInt(it.qty, 10) || 0),
        uom: (it.uom || '').trim(), price: it.price === '' || it.price == null ? '' : Math.max(0, Number(it.price) || 0),
        receivedQty: Number(it.receivedQty) || 0 })).filter(it => it.spec);
    if (!items.length) { showToast('Add at least one item with its specification', 'warning'); return; }
    if (items.some(it => it.qty < 1)) { showToast('Every item needs a quantity of at least 1', 'warning'); return; }
    if (items.some(it => it.receivedQty > it.qty)) { showToast('An item cannot be fewer than what was already received', 'warning'); return; }
    if (prNo) {
        const clash = purchaseRequests.find(r => r.id !== id && (r.prNo || '').toLowerCase() === prNo.toLowerCase());
        if (clash) { showToast(`PR No. "${prNo}" is already used`, 'warning'); return; }
    }
    const recId = id || 'pr_' + generateId();
    const photoIds = whPhotoCommit('prDoc', recId);
    let rec = {
        ...(existing || {}),
        id: recId, prNo, title, company,
        prDate: document.getElementById('prDate').value || toISODate(),
        requestType: document.getElementById('prRequestType').value === 'Urgent' ? 'Urgent' : 'Normal',
        budgetType: document.getElementById('prBudget').value === 'CAPEX' ? 'CAPEX' : 'Expense',
        notes: (document.getElementById('prNotes').value || '').trim(),
        items, photoIds,
        receipts: existing ? (existing.receipts || []) : [],
        createdByUid: existing ? existing.createdByUid : myUid(),
        createdBy: existing ? existing.createdBy : ((currentUserDoc && (currentUserDoc.displayName || currentUserDoc.email)) || ''),
        createdAt: existing ? (existing.createdAt || Date.now()) : Date.now(),
        updatedAt: Date.now()
    };
    const status = mode === 'draft' ? 'draft' : (!existing || existing.status === 'draft' ? 'submitted' : existing.status);
    rec = _prWithStatus(rec, status);
    _prPush(rec, status === 'draft' ? 'Draft saved' : existing && existing.status !== 'draft' ? 'Request updated' : 'Request submitted', existing,
        // Status and receipts are not in the form: those are the list's.
        existing && _prFormBase && _prFormBase.id === existing.id
            ? { ..._prFormBase, status: existing.status, statusHistory: existing.statusHistory, receipts: existing.receipts } : null);
    closePurchaseModal();
}

function deletePurchase(id) {
    const r = purchaseRequests.find(x => x.id === id);
    if (!r || !canEditPurchaseRecord(r)) return;
    if (!confirm(`Delete purchase request ${r.prNo || r.title}?\n\nIts photos are deleted too. Stock already booked in Warehouse stays.`)) return;
    deleteWhPhotos([...(r.photoIds || []), ...(r.receipts || []).flatMap(x => x.photoIds || [])], 'pr', r.id);
    purchaseRequests = purchaseRequests.filter(x => x.id !== id);
    dropPendingEdits('purchaseRequests', id);
    cloudWrite({ action: 'delete', unitName: `[Purchase] ${r.prNo || r.title}`, field: 'Purchase request', before: prStatusDef(r.status).label, after: '' },
        cloudCall('deletePurchaseRequest', id), 'Request deleted',
        err => { console.error('[purchase] delete failed:', err); showToast('Failed to delete the request', 'error'); });
    closePurchaseDetail();
    if (currentView === 'purchase') renderPurchaseView();
    updatePurchaseBadge();
}

// ---- Detail ----
function showPurchaseDetail(id) {
    const r = purchaseRequests.find(x => x.id === id);
    if (!r) return;
    const dash = '<span class="adm-muted">—</span>';
    const row = (label, html) => `<div class="profile-row"><span class="profile-row__label">${label}</span><span>${html || dash}</span></div>`;
    const items = r.items || [];
    const total = prItemsTotal(items);
    const receipts = (r.receipts || []).slice().sort((a, b) => String(b.date).localeCompare(String(a.date)));
    const hist = (r.statusHistory || []).slice().reverse();
    document.getElementById('prDetailTitle').textContent = r.prNo || r.title || 'Purchase request';
    document.getElementById('prDetailBody').innerHTML = `
        <div class="pr-section-title">Purchase request</div>
        <div class="profile-section">
            ${row('Title purchase request', escapeHtml(r.title || ''))}
            ${row('Company', escapeHtml(r.company || ''))}
            ${row('PR No.', escapeHtml(r.prNo || ''))}
            ${row('PR date', escapeHtml(r.prDate || ''))}
            ${row('Request type', r.requestType === 'Urgent' ? '<span class="pr-urgent">Urgent</span>' : 'Normal')}
            ${row('Status', prStatusChip(r.status))}
            ${r.poNo || r.poDate ? row('PO', escapeHtml([r.poNo, r.poDate].filter(Boolean).join(' · '))) : ''}
            ${row('Requested by', escapeHtml(r.createdBy || ''))}
            ${r.notes ? row('Notes', escapeHtml(r.notes)) : ''}
        </div>
        <div class="pr-section-title">Purchase details</div>
        <div class="table-wrapper" style="max-height:none"><table class="data-table pr-detail-items">
            <thead><tr><th>#</th><th>Specification</th><th class="num">Qty</th><th>Unit</th><th class="num">Received</th><th class="num">Est. price</th></tr></thead>
            <tbody>${items.map((it, i) => `<tr><td>${i + 1}</td><td class="pr-spec">${escapeHtml(it.spec || '')}</td><td class="num">${Number(it.qty) || 0}</td><td>${escapeHtml(it.uom || '')}</td>
                <td class="num">${Number(it.receivedQty) || 0}</td><td class="num">${it.price !== '' && it.price != null ? prMoney((Number(it.qty) || 0) * (Number(it.price) || 0)) : dash}</td></tr>`).join('')}</tbody>
        </table></div>
        ${total ? `<div class="pr-total">Estimated total ${prMoney(total)}</div>` : ''}
        <div class="pr-section-title">CAPEX / Expense</div>
        <div class="profile-section">${row('CAPEX / Expense', escapeHtml(r.budgetType || 'Expense'))}</div>
        ${(r.photoIds || []).length ? `<div class="pr-section-title">Documents</div>${whPhotoChip(r.photoIds, r.prNo || 'request', 'pr')}` : ''}
        ${receipts.length ? `<div class="pr-section-title">Goods received</div>
            <div class="pr-receipts">${receipts.map(x => `<div class="pr-receipt">
                <div><strong>${escapeHtml(x.date || '')}</strong>${x.by ? ` · ${escapeHtml(x.by)}` : ''}${(x.stockIds || []).length ? ' · <span class="pr-budget pr-budget--expense">In Warehouse stock</span>' : ''}</div>
                <div class="adm-sub">${(x.items || []).map(ri => { const it = items.find(i => i.id === ri.itemId); return `${escapeHtml(it ? it.spec : 'item')} × ${Number(ri.qty) || 0}`; }).join(' · ')}</div>
                ${x.note ? `<div class="adm-sub">${escapeHtml(x.note)}</div>` : ''}
                ${whPhotoChip(x.photoIds, 'receipt ' + (x.date || ''), 'pr')}
                ${canManagePurchase() && r.status !== 'cancelled' ? `<button type="button" class="adm-link pr-receipt__edit" onclick="showPurchaseReceive(${jsArg(r.id)}, ${jsArg(x.id)})"><i class="fas fa-pen" aria-hidden="true"></i> Edit receipt</button>` : ''}
            </div>`).join('')}</div>` : ''}
        ${hist.length ? `<div class="pr-section-title">History</div>
            <ol class="pr-timeline">${hist.map(h => `<li>${prStatusChip(h.status)} <span class="adm-sub">${escapeHtml(formatUserTime(h.at))}${h.by ? ' · ' + escapeHtml(shortActor(h.by)) : ''}${h.note ? ' · ' + escapeHtml(h.note) : ''}</span></li>`).join('')}</ol>` : ''}`;
    // What can happen next, for who may do it.
    const acts = [];
    const btn = (label, fn, primary) => `<button type="button" class="btn ${primary ? 'btn-primary' : 'btn-secondary'}" onclick="${fn}">${label}</button>`;
    // jsArg is already attribute-safe; escaping it again broke every button here (2.27.1).
    const idArg = jsArg(r.id);
    if (canEditPurchaseRecord(r)) acts.push(btn('<i class="fas fa-pen" aria-hidden="true"></i> Edit', `editPurchase(${idArg})`));
    if (r.status === 'draft' && canEditPurchaseRecord(r)) acts.push(btn('Submit', `setPurchaseStatus(${idArg}, 'submitted')`, true));
    if (canManagePurchase()) {
        if (r.status === 'submitted') { acts.push(btn('Reject', `setPurchaseStatus(${idArg}, 'rejected')`)); acts.push(btn('Approve', `setPurchaseStatus(${idArg}, 'approved')`, true)); }
        if (r.status === 'approved' || r.status === 'po') acts.push(btn(r.status === 'po' ? 'Edit PO' : 'Record PO', `recordPurchasePO(${idArg})`, r.status === 'approved'));
        if (r.status === 'po' || r.status === 'partial') acts.push(btn('<i class="fas fa-box-open" aria-hidden="true"></i> Receive goods', `showPurchaseReceive(${idArg})`, true));
        if (!PR_CLOSED.includes(r.status)) acts.push(btn('Cancel request', `setPurchaseStatus(${idArg}, 'cancelled')`));
    }
    // 2.28.0: a paper checklist for whoever checks the goods as they arrive.
    if (['approved', 'po', 'partial', 'received'].includes(r.status))
        acts.push(btn('<i class="fas fa-print" aria-hidden="true"></i> Print checklist', `printPurchaseChecklist(${idArg})`));
    acts.push(btn('Close', 'closePurchaseDetail()'));
    document.getElementById('prDetailActions').innerHTML = acts.join('');
    document.getElementById('prDetailModal').classList.add('open');
}
// ---- Goods receiving checklist (2.28.0) ----
// Printed from the detail: every item with what was ordered, what came
// already and what is still due, boxes to fill in by hand, the receipts so
// far, and signature lines. Rendered into #printSheet and printed alone.
function purchaseChecklistHtml(r) {
    const items = r.items || [];
    const receipts = (r.receipts || []).slice().sort((a, b) => String(a.date).localeCompare(String(b.date)));
    const meta = (label, v) => `<tr><th>${label}</th><td>${escapeHtml(v || '—')}</td></tr>`;
    const due = items.reduce((n, it) => n + Math.max(0, (Number(it.qty) || 0) - (Number(it.receivedQty) || 0)), 0);
    const unitsAll = items.reduce((n, it) => n + (Number(it.qty) || 0), 0);
    const unitsGot = items.reduce((n, it) => n + Math.min(Number(it.qty) || 0, Number(it.receivedQty) || 0), 0);
    const itemsDone = items.filter(it => (Number(it.receivedQty) || 0) >= (Number(it.qty) || 0)).length;
    const who = (currentUserDoc && currentUserDoc.displayName) || ((currentUser && currentUser.email) ? shortActor(currentUser.email) : '');
    return `
    <header class="ps-head">
        <img class="ps-logo" src="./icons/icon-192.png" alt="Operation Technology logo">
        <div class="ps-title"><div class="ps-kicker">Operation Technology</div><h1>Goods receiving checklist</h1></div>
        <div class="ps-printed">Printed ${escapeHtml(formatUserTime(Date.now()))}${who ? `<br>by ${escapeHtml(who)}` : ''}</div>
    </header>
    <table class="ps-meta"><tbody>
        ${meta('PR No.', r.prNo)}${meta('Title', r.title)}${meta('Company', r.company)}
        ${meta('PR date', r.prDate)}${meta('PO', [r.poNo, r.poDate].filter(Boolean).join(' · '))}
        ${meta('Requested by', r.createdBy)}
        <tr><th>Status</th><td><span class="ps-status ps-status--${escapeHtml(r.status || '')}">${escapeHtml(prStatusDef(r.status).label)}</span></td></tr>
        ${meta('Progress', `${itemsDone} of ${items.length} item${items.length === 1 ? '' : 's'} complete · ${unitsGot} of ${unitsAll} received (${unitsAll ? Math.floor(100 * unitsGot / unitsAll) : 0}%)`)}
        ${meta('Last delivery', receipts.length ? `${receipts[receipts.length - 1].date || '—'} (delivery ${receipts.length})` : 'none yet')}
        ${meta('This check', PR_CLOSED.includes(r.status) ? 'all goods received — for the record' : `delivery ${receipts.length + 1}`)}
    </tbody></table>
    <h2>Items <span class="ps-sub">${due ? `${due} still to receive` : 'all received'}</span></h2>
    <table class="ps-items">
        <colgroup><col class="ps-c-no"><col><col class="ps-c-unit"><col class="ps-c-n"><col class="ps-c-n"><col class="ps-c-n"><col class="ps-c-fill"><col class="ps-c-ok"><col class="ps-c-note"></colgroup>
        <thead><tr><th>#</th><th>Specification</th><th>Unit</th><th class="num">Ordered</th><th class="num">Before</th><th class="num">Due</th>
            <th>Received now</th><th class="ps-ok">OK</th><th>Condition / notes</th></tr></thead>
        <tbody>${items.map((it, i) => {
            const q = Number(it.qty) || 0, got = Number(it.receivedQty) || 0, left = Math.max(0, q - got);
            return `<tr class="${left ? '' : 'ps-done'}"><td>${i + 1}</td><td>${escapeHtml(it.spec || '')}</td><td>${escapeHtml(it.uom || '')}</td>
                <td class="num">${q}</td><td class="num">${got}</td><td class="num"><b>${left}</b></td>
                <td class="ps-fill">${left ? '' : 'Complete'}</td><td class="ps-ok">${left ? '<span class="ps-box"></span>' : '✓'}</td><td class="ps-note"></td></tr>`;
        }).join('')}</tbody>
    </table>
    <h2>Received so far <span class="ps-sub">${receipts.length ? `${receipts.length} ${receipts.length === 1 ? 'delivery' : 'deliveries'}` : 'nothing yet'}</span></h2>
    ${receipts.length ? `<table class="ps-items ps-hist"><thead><tr><th>Date</th><th>By</th><th>Items</th><th>Note</th></tr></thead><tbody>${receipts.map(x => `<tr>
        <td>${escapeHtml(x.date || '')}</td><td>${escapeHtml(x.by ? shortActor(x.by) : '')}</td>
        <td>${(x.items || []).map(ri => { const it = items.find(i => i.id === ri.itemId); return `${escapeHtml(it ? it.spec : 'item')} × ${Number(ri.qty) || 0}`; }).join('<br>')}</td>
        <td>${escapeHtml(x.note || '')}</td></tr>`).join('')}</tbody></table>` : '<p class="ps-sub">No goods received yet.</p>'}
    <p class="ps-foot">Fill in <b>Received now</b> for what arrived, tick <b>OK</b> when it is in good condition, then record it in the dashboard: Purchase Requests → ${escapeHtml(r.prNo || r.title || 'this request')} → Receive goods.</p>
    <div class="ps-sign">
        ${['Checked by', 'Received by', 'Acknowledged by'].map(l => `<div class="ps-sign__box"><div class="ps-sign__label">${l}</div><div class="ps-sign__line"></div><div class="ps-sign__sub">Name / signature / date</div></div>`).join('')}
    </div>
`;
}
function printPurchaseChecklist(id) {
    const r = purchaseRequests.find(x => x.id === id);
    const sheet = document.getElementById('printSheet');
    if (!r || !sheet) return;
    sheet.innerHTML = purchaseChecklistHtml(r);
    document.body.classList.add('printing-sheet');
    const done = () => { document.body.classList.remove('printing-sheet'); window.removeEventListener('afterprint', done); };
    window.addEventListener('afterprint', done);
    logEvent({ action: 'print', unitId: r.id, unitName: `[Purchase] ${r.prNo || r.title}`, field: 'Receiving checklist', after: prStatusDef(r.status).label });
    setTimeout(() => { try { window.print(); } finally { setTimeout(done, 1000); } }, 50);
}
function closePurchaseDetail() { document.getElementById('prDetailModal').classList.remove('open'); }

function setPurchaseStatus(id, status) {
    const r = purchaseRequests.find(x => x.id === id);
    if (!r) return;
    const own = status === 'submitted' && canEditPurchaseRecord(r);
    if (!own && !canManagePurchase()) { showToast('You cannot change this request', 'warning'); return; }
    let note = '';
    if (status === 'rejected' || status === 'cancelled') {
        note = prompt(status === 'rejected' ? 'Why is it rejected?' : 'Why is it cancelled?', '');
        if (note == null) return;
        note = note.trim();
        if (!note) { showToast('Write the reason first', 'warning'); return; }
    }
    _prPush(_prWithStatus(r, status, note), `Request ${prStatusDef(status).label.toLowerCase()}`, r);
    showPurchaseDetail(id);
}
function recordPurchasePO(id) {
    const r = purchaseRequests.find(x => x.id === id);
    if (!r || !canManagePurchase()) return;
    const no = prompt('PO number:', r.poNo || '');
    if (no == null) return;
    if (!no.trim()) { showToast('Fill in the PO number', 'warning'); return; }
    const date = prompt('PO date (YYYY-MM-DD):', r.poDate || toISODate());
    if (date == null) return;
    if (!/^\d{4}-\d{2}-\d{2}$/.test(date.trim())) { showToast('Write the date as YYYY-MM-DD', 'warning'); return; }
    const next = { ...r, poNo: no.trim(), poDate: date.trim() };
    _prPush(r.status === 'approved' ? _prWithStatus(next, 'po', next.poNo) : { ...next, updatedAt: Date.now() }, 'PO recorded', r);
    showPurchaseDetail(id);
}

// ---- Receiving: quantities, photos, and the same goods into Warehouse ----
// 2.32.1: a receipt already saved can be opened again (receiptId) to correct
// its quantities, date, note and photos, or be deleted; the items' received
// totals, the request's status and the Warehouse stock-in rows follow.
function _prReceiptStockRows(rc) {
    const ids = new Set((rc && rc.stockIds) || []);
    return (typeof stockLedger !== 'undefined' ? stockLedger : []).filter(s => ids.has(s.id));
}
function showPurchaseReceive(id, receiptId) {
    const r = purchaseRequests.find(x => x.id === id);
    if (!r || !canManagePurchase()) return;
    const rc = receiptId ? (r.receipts || []).find(x => x.id === receiptId) : null;
    if (receiptId && !rc) return;
    closePurchaseDetail();
    document.getElementById('prReceiveForm').reset();
    document.getElementById('prReceiveId').value = r.id;
    document.getElementById('prReceiveReceiptId').value = rc ? rc.id : '';
    document.getElementById('prReceiveDate').value = rc ? (rc.date || toISODate()) : toISODate();
    document.getElementById('prReceiveTitle').textContent = `${rc ? 'Edit receipt' : 'Receive goods'} — ${r.prNo || r.title}`;
    document.getElementById('prReceiveQtyTitle').textContent = rc ? `Quantity in this receipt (${rc.date || ''})` : 'Quantity received now';
    document.getElementById('prReceiveSubmitLabel').textContent = rc ? 'Save changes' : 'Record receipt';
    document.getElementById('prReceiveDeleteBtn').hidden = !rc;
    const toStock = document.getElementById('prReceiveToStock');
    toStock.checked = hasAccess('warehouse', 'edit');
    toStock.disabled = !hasAccess('warehouse', 'edit');
    // Editing: the stock rows of this receipt follow it, nothing to choose.
    document.getElementById('prReceiveToStockRow').hidden = !!rc;
    const hint = document.getElementById('prReceiveEditHint');
    const rows = _prReceiptStockRows(rc);
    hint.hidden = !rc;
    if (rc) hint.textContent = (rc.stockIds || []).length
        ? (hasAccess('warehouse', 'edit') ? `The ${rc.stockIds.length} Warehouse stock-in row(s) of this receipt are corrected too.` : 'This receipt is in Warehouse stock — its stock rows need Warehouse edit access to follow; ask someone who has it.')
        : 'This receipt was not recorded in Warehouse stock.';
    if (typeof populateWarehouseFilters === 'function') populateWarehouseFilters();
    if (rc && rows[0]) document.getElementById('prReceiveLocation').value = rows[0].location || '';
    document.getElementById('prReceiveNote').value = rc ? (rc.note || '') : '';
    document.getElementById('prReceiveItems').innerHTML = (r.items || []).map((it, i) => {
        const mine = rc ? Number(((rc.items || []).find(x => x.itemId === it.id) || {}).qty) || 0 : 0;
        const others = (Number(it.receivedQty) || 0) - mine;
        const left = Math.max(0, (Number(it.qty) || 0) - others);
        const val = rc ? mine : left;
        return `<div class="pr-recv">
            <span class="pr-recv__spec">${escapeHtml(it.spec || '')}<span class="adm-sub">Ordered ${Number(it.qty) || 0} ${escapeHtml(it.uom || '')} · received ${rc ? `${others} in other receipts` : Number(it.receivedQty) || 0}</span></span>
            <input class="form-input" type="number" min="0" max="${left}" step="1" value="${val}" data-item="${escapeHtml(it.id)}" data-was="${mine}" aria-label="${rc ? 'In this receipt' : 'Received now'}: ${escapeHtml(it.spec || 'item ' + (i + 1))}" ${left ? '' : 'disabled'}>
        </div>`;
    }).join('');
    whPhotoReset('prReceipt', rc ? (rc.photoIds || []) : []);
    document.getElementById('prReceiveModal').classList.add('open');
}
function closePurchaseReceive() { document.getElementById('prReceiveModal').classList.remove('open'); }

function savePurchaseReceipt(event) {
    if (event) event.preventDefault();
    const id = document.getElementById('prReceiveId').value;
    const r = purchaseRequests.find(x => x.id === id);
    if (!r || !canManagePurchase()) return;
    const date = document.getElementById('prReceiveDate').value || toISODate();
    if (date > toISODate()) { showToast('The receipt date cannot be in the future', 'warning'); return; }
    const receiptEditId = document.getElementById('prReceiveReceiptId').value;
    if (receiptEditId) { _savePurchaseReceiptEdit(r, receiptEditId, date); return; }
    const got = [];
    for (const inp of document.querySelectorAll('#prReceiveItems input[data-item]')) {
        const it = (r.items || []).find(x => x.id === inp.dataset.item);
        if (!it) continue;
        const q = parseInt(inp.value, 10) || 0;
        const left = (Number(it.qty) || 0) - (Number(it.receivedQty) || 0);
        if (q < 0 || q > left) { showToast(`"${it.spec}": at most ${left} left to receive`, 'warning'); return; }
        if (q > 0) got.push({ it, q });
    }
    if (!got.length) { showToast('Enter what arrived', 'warning'); return; }
    const receiptId = 'rc_' + Date.now().toString(36) + Math.random().toString(36).slice(2, 6);
    const photoIds = whPhotoCommit('prReceipt', `${r.id}__${receiptId}`);
    // The same goods into Warehouse stock, one IN row per item.
    const stockIds = [];
    const toStock = document.getElementById('prReceiveToStock').checked && hasAccess('warehouse', 'edit');
    if (toStock) {
        const location = (document.getElementById('prReceiveLocation').value || '').trim();
        got.forEach(({ it, q }) => {
            const rec = { id: generateStockId(), date, txnType: 'IN', itemName: it.spec, qty: q, location,
                unitId: '', unitName: '', note: `${r.prNo ? 'PR ' + r.prNo : 'Purchase request'}${r.poNo ? ' · PO ' + r.poNo : ''}`,
                photoIds: [], purchaseId: r.id, purchaseItemId: it.id, createdAt: Date.now(), updatedAt: Date.now() };
            stockIds.push(rec.id);
            cloudWrite({ action: 'create', unitName: `[Inventory] ${rec.itemName}`, field: 'Stock in', before: '', after: `IN ${q} (purchase)` },
                cloudCall('saveStockItem', rec), null,
                err => { console.error('[purchase] stock in failed:', err); showToast('Goods received, but the Warehouse stock was not recorded', 'warning'); });
        });
    }
    const items = (r.items || []).map(it => {
        const g = got.find(x => x.it.id === it.id);
        return g ? { ...it, receivedQty: (Number(it.receivedQty) || 0) + g.q } : it;
    });
    const all = items.every(it => (Number(it.receivedQty) || 0) >= (Number(it.qty) || 0));
    const receipt = { id: receiptId, date, items: got.map(g => ({ itemId: g.it.id, qty: g.q })), photoIds,
        note: (document.getElementById('prReceiveNote').value || '').trim(), stockIds,
        by: (currentUser && currentUser.email) || '', at: Date.now() };
    const next = _prWithStatus({ ...r, items, receipts: [...(r.receipts || []), receipt] }, all ? 'received' : 'partial');
    _prPush(next, all ? 'All goods received' : 'Partial receipt recorded', r);
    closePurchaseReceive();
    showPurchaseDetail(r.id);
}

// The request after a receipt changed: items' received totals and the status.
function _prAfterReceipts(r, receipts) {
    const items = (r.items || []).map(it => ({ ...it, receivedQty: receipts.reduce((n, rc) => n + (((rc.items || []).find(x => x.itemId === it.id) || {}).qty || 0), 0) }));
    const got = items.reduce((n, it) => n + (Number(it.receivedQty) || 0), 0);
    const all = items.length && items.every(it => (Number(it.receivedQty) || 0) >= (Number(it.qty) || 0));
    const status = all ? 'received' : got ? 'partial' : (r.poNo || r.poDate ? 'po' : 'approved');
    return _prWithStatus({ ...r, items, receipts }, status, status !== r.status ? 'receipt corrected' : '');
}
// Stock-in rows of a receipt follow its new quantities (changed, removed or added).
function _prSyncReceiptStock(r, rc, got, date, location) {
    if (!(rc.stockIds || []).length || !hasAccess('warehouse', 'edit')) return rc.stockIds || [];
    const rows = _prReceiptStockRows(rc);
    const keep = [];
    (r.items || []).forEach(it => {
        const q = (got.find(g => g.it.id === it.id) || {}).q || 0;
        const row = rows.find(s => s.purchaseItemId === it.id && !keep.includes(s.id)) || rows.find(s => !s.purchaseItemId && s.itemName === it.spec && !keep.includes(s.id));
        if (row && q > 0) {
            keep.push(row.id);
            if (row.qty !== q || row.date !== date || (location != null && row.location !== location)) {
                const rec = { ...row, qty: q, date, location: location != null ? location : row.location, updatedAt: Date.now() };
                cloudWrite({ action: 'update', unitName: `[Inventory] ${rec.itemName}`, field: 'Stock in', before: `IN ${row.qty} (${row.date})`, after: `IN ${q} (${date}) — receipt corrected` },
                    cloudCall('saveStockItem', rec), null, err => { console.error('[purchase] stock fix failed:', err); showToast('Receipt saved, but the Warehouse stock was not corrected', 'warning'); });
            }
        } else if (row && !q) {
            cloudWrite({ action: 'delete', unitName: `[Inventory] ${row.itemName}`, field: 'Stock transaction', before: `IN ${row.qty}`, after: '' },
                cloudCall('deleteStockItem', row.id), null, err => { console.error('[purchase] stock delete failed:', err); showToast('Receipt saved, but a Warehouse stock row was not removed', 'warning'); });
        } else if (!row && q > 0) {
            const rec = { id: generateStockId(), date, txnType: 'IN', itemName: it.spec, qty: q, location: location || '',
                unitId: '', unitName: '', note: `${r.prNo ? 'PR ' + r.prNo : 'Purchase request'}${r.poNo ? ' · PO ' + r.poNo : ''}`,
                photoIds: [], purchaseId: r.id, purchaseItemId: it.id, createdAt: Date.now(), updatedAt: Date.now() };
            keep.push(rec.id);
            cloudWrite({ action: 'create', unitName: `[Inventory] ${rec.itemName}`, field: 'Stock in', before: '', after: `IN ${q} (purchase, receipt corrected)` },
                cloudCall('saveStockItem', rec), null, err => { console.error('[purchase] stock in failed:', err); showToast('Receipt saved, but the Warehouse stock was not recorded', 'warning'); });
        }
    });
    return keep;
}
function _savePurchaseReceiptEdit(r, receiptId, date) {
    const rc = (r.receipts || []).find(x => x.id === receiptId);
    if (!rc) return;
    const got = [];
    for (const inp of document.querySelectorAll('#prReceiveItems input[data-item]')) {
        const it = (r.items || []).find(x => x.id === inp.dataset.item);
        if (!it) continue;
        const q = parseInt(inp.value, 10) || 0;
        const max = Number(inp.max) || 0;
        if (q < 0 || q > max) { showToast(`"${it.spec}": at most ${max} in this receipt (ordered ${Number(it.qty) || 0})`, 'warning'); return; }
        if (q > 0) got.push({ it, q });
    }
    if (!got.length) { deletePurchaseReceipt(); return; }
    const location = (document.getElementById('prReceiveLocation').value || '').trim();
    const stockIds = _prSyncReceiptStock(r, rc, got, date, location);
    const fixed = { ...rc, date, items: got.map(g => ({ itemId: g.it.id, qty: g.q })), note: (document.getElementById('prReceiveNote').value || '').trim(),
        photoIds: whPhotoCommit('prReceipt', `${r.id}__${rc.id}`), stockIds, editedBy: (currentUser && currentUser.email) || '', editedAt: Date.now() };
    const next = _prAfterReceipts(r, (r.receipts || []).map(x => x.id === rc.id ? fixed : x));
    _prPush(next, 'Receipt corrected', r);
    closePurchaseReceive();
    showPurchaseDetail(r.id);
}
function deletePurchaseReceipt() {
    const r = purchaseRequests.find(x => x.id === document.getElementById('prReceiveId').value);
    const rc = r && (r.receipts || []).find(x => x.id === document.getElementById('prReceiveReceiptId').value);
    if (!rc || !canManagePurchase()) return;
    const stock = (rc.stockIds || []).length;
    if (!confirm(`Delete the receipt of ${rc.date}? Its quantities go back to "still due"${stock ? ` and its ${stock} Warehouse stock-in row(s) are removed` : ''}.`)) return;
    _prSyncReceiptStock(r, rc, [], rc.date, null);
    deleteWhPhotos(rc.photoIds || [], 'pr', `${r.id}__${rc.id}`);
    const next = _prAfterReceipts(r, (r.receipts || []).filter(x => x.id !== rc.id));
    _prPush(next, 'Receipt deleted', r);
    closePurchaseReceive();
    showPurchaseDetail(r.id);
}

// ---- Decision inbox ----
function purchaseDecisionGroup() {
    if (!canManagePurchase()) return null;
    const now = Date.now();
    const stalled = r => ['submitted', 'approved', 'po', 'partial'].includes(r.status) && now - prLastChange(r) >= PR_STALL_DAYS * 86400000;
    const list = purchaseRequests.filter(r => r.status === 'submitted' || (!PR_CLOSED.includes(r.status) && r.status !== 'draft'
        && (r.requestType === 'Urgent' || stalled(r))));
    const why = r => r.status === 'submitted' ? 'waiting for approval' : stalled(r) ? `${prStatusDef(r.status).label.toLowerCase()} for ${Math.floor((now - prLastChange(r)) / 86400000)} days` : prStatusDef(r.status).label.toLowerCase();
    return {
        key: 'purchase', icon: 'file-invoice', tone: list.some(r => r.requestType === 'Urgent') ? 'danger' : 'warning',
        title: 'Purchase requests to act on',
        total: list.length,
        items: list.map(r => ({
            open: `showPurchaseDetail(${jsArg(r.id)})`,
            text: `${r.prNo || r.title}${r.requestType === 'Urgent' ? ' · Urgent' : ''}`,
            sub: `${r.company || ''} · ${why(r)}`
        })),
        goto: 'purchase',
        since: _oldestMs(list, prLastChange)
    };
}

// ---- Warehouse photos (v185): devices and stock movements ----
// Up to ten per item, one Firestore document each (warehousePhotos/{id}), so
// no item can outgrow the 1 MB document limit. The item itself keeps only the
// list of photo ids; photos load when a form, profile or gallery opens.
const WH_PHOTO_MAX = 10;
const _whPhotoCache = new Map();               // photo id → data URL
const _whPh = { device: { items: [], removed: [] }, stock: { items: [], removed: [] },
                prDoc: { items: [], removed: [] }, prReceipt: { items: [], removed: [] },
                pjUpdate: { items: [], removed: [] }, otJob: { items: [], removed: [] }, ticket: { items: [], removed: [] }, ticketUpd: { items: [], removed: [] } };
const _WH_PH_EL = { device: 'dev', stock: 'stk', prDoc: 'prDoc', prReceipt: 'prRcv', pjUpdate: 'pjUpd', otJob: 'otJob', ticket: 'tk', ticketUpd: 'tkUpd' };
// Where each kind's photos live: warehousePhotos ('wh') or purchasePhotos ('pr').
const _PH_STORE = { device: 'wh', stock: 'wh', prDoc: 'pr', prReceipt: 'pr', pjUpdate: 'pj', otJob: 'pj', ticket: 'tk', ticketUpd: 'tk' };
const _PH_FN = {
    wh: { get: 'getWhPhoto', save: 'saveWhPhoto', del: 'deleteWhPhoto' },
    pr: { get: 'getPurchasePhoto', save: 'savePurchasePhoto', del: 'deletePurchasePhoto' },
    pj: { get: 'getProjectPhoto', save: 'saveProjectPhoto', del: 'deleteProjectPhoto' },
    tk: { get: 'getTicketPhoto', save: 'saveTicketPhoto', del: 'deleteTicketPhoto' }
};
function _whPhotoId(ownerId) { return `${ownerId}__p${Date.now().toString(36)}${Math.random().toString(36).slice(2, 6)}`; }
async function loadWhPhoto(id, store) {
    if (_whPhotoCache.has(id)) return _whPhotoCache.get(id);
    const fn = _PH_FN[store || 'wh'].get;
    let src = '';
    try { src = window.cloud && window.cloud[fn] ? await window.cloud[fn](id) : ''; } catch (e) { console.warn('[photos] not loaded', id, e && e.code); }
    if (src && !_isWaitingPh(src)) _whPhotoCache.set(id, src);
    return src;
}
// A form opens: its photos are the item's stored ones, loaded in the background.
function whPhotoReset(kind, ids) {
    const st = _whPh[kind];
    st.items = (Array.isArray(ids) ? ids : []).slice(0, WH_PHOTO_MAX).map(id => ({ id, src: _whPhotoCache.get(id) || '', isNew: false }));
    st.removed = [];
    whPhotoRender(kind);
    st.items.filter(it => !it.src).forEach(it => loadWhPhoto(it.id, _PH_STORE[kind]).then(src => { it.src = src; it.missing = !src; whPhotoRender(kind); }));
}
function whPhotoRender(kind) {
    const k = _WH_PH_EL[kind];
    const grid = document.getElementById(k + 'PhotoGrid');
    if (!grid) return;
    const st = _whPh[kind];
    grid.innerHTML = st.items.map((it, i) => `
        <div class="wh-photo">
            ${it.src ? `<img ${/^data:/.test(it.src) ? `src="${escapeHtml(it.src)}"` : thumbAttrs(it.src)} alt="Photo ${i + 1}" onclick="whPhotoView('${kind}', ${i})">`
                     : `<span class="wh-photo__wait">${it.missing ? 'Not found' : 'Loading…'}</span>`}
            <button type="button" class="wh-photo__del" aria-label="Remove photo ${i + 1}" onclick="whPhotoRemove('${kind}', ${i})"><i class="fas fa-xmark" aria-hidden="true"></i></button>
        </div>`).join('') + (st.items.length < WH_PHOTO_MAX ? `
        <button type="button" class="wh-photo wh-photo--add" onclick="document.getElementById('${k}PhotoInput').click()">
            <i class="fas fa-camera" aria-hidden="true"></i><span>Add photo</span>
        </button>` : '');
    const c = document.getElementById(k + 'PhotoCount');
    if (c) c.textContent = st.items.length ? `${st.items.length}/${WH_PHOTO_MAX}` : '';
}
async function whPhotoAdd(kind, event) {
    const input = event && event.target;
    const files = input ? [...(input.files || [])] : [];
    if (input) input.value = '';
    const st = _whPh[kind];
    const room = WH_PHOTO_MAX - st.items.length;
    if (files.length > room) showToast(`Up to ${WH_PHOTO_MAX} photos — ${files.length - room} not added`, 'warning');
    for (const f of files.slice(0, Math.max(0, room))) {
        if (!/^image\//.test(f.type || '')) continue;
        try {
            const src = await compressImageToDataURL(f, { maxBytes: 250 * 1024 });
            st.items.push({ id: '', src, isNew: true });
            whPhotoRender(kind);
        } catch (e) { showToast('A photo could not be read', 'warning'); }
    }
}
function whPhotoRemove(kind, i) {
    const st = _whPh[kind];
    const it = st.items[i];
    if (!it) return;
    if (!it.isNew && it.id) st.removed.push(it.id);
    st.items.splice(i, 1);
    whPhotoRender(kind);
}
function whPhotoView(kind, i) {
    const srcs = _whPh[kind].items.map(it => it.src).filter(Boolean);
    openPhotoLightbox(srcs, Math.min(i, srcs.length - 1));
}
// Save: new photos get ids and are written, removed ones deleted. Returns the
// ids the item should keep, in order.
function whPhotoCommit(kind, ownerId) {
    const st = _whPh[kind];
    const ids = [];
    st.items.forEach(it => {
        if (it.isNew) {
            it.id = _whPhotoId(ownerId);
            it.isNew = false;
            _whPhotoCache.set(it.id, it.src);
            const saveFn = _PH_FN[_PH_STORE[kind]].save;
            if (window.cloud && window.cloud[saveFn] && !suppressCloudWrites) {
                window.cloud[saveFn](it.id, ownerId, it.src).catch(err => {
                    console.error('[photos] not saved:', err);
                    showToast(err && err.code === 'permission-denied' ? 'Photos need the new firestore.rules — publish them first' : 'A photo was not saved — try again', 'error');
                });
            }
        }
        if (it.id) ids.push(it.id);
    });
    deleteWhPhotos(st.removed, _PH_STORE[kind], ownerId);
    st.removed = [];
    return ids;
}
// 2.43.0: ownerId — only photos named after that record (<record>__p…) are deleted.
// A record's photo list is written by whoever edits it, so ids of another record's
// photos placed there must not be deleted with the rights of whoever deletes it.
function deleteWhPhotos(ids, store, ownerId) {
    const fn = _PH_FN[store || 'wh'].del;
    (ids || []).filter(id => ownerId == null || String(id).startsWith(`${ownerId}__`)).forEach(id => {
        _whPhotoCache.delete(id);
        if (window.cloud && window.cloud[fn] && !suppressCloudWrites) window.cloud[fn](id).catch(() => {});
    });
}
// Gallery from a table row or a profile: load them all, then open.
async function openWhPhotos(ids, start, store) {
    if (!ids || !ids.length) return;
    showToast(`Loading ${ids.length} photo${ids.length === 1 ? '' : 's'}…`, 'info');
    const srcs = (await Promise.all(ids.map(id => loadWhPhoto(id, store)))).filter(Boolean);
    if (!srcs.length) { showToast('Photos could not be loaded', 'warning'); return; }
    openPhotoLightbox(srcs, start || 0);
}
function whPhotoChip(ids, label, store) {
    const n = Array.isArray(ids) ? ids.length : 0;
    if (!n) return '';
    return `<button type="button" class="wh-photo-chip" aria-label="View ${n} photo${n === 1 ? '' : 's'} of ${escapeHtml(label)}" onclick="event.stopPropagation(); openWhPhotos(${escapeHtml(JSON.stringify(ids))}, 0, '${store || 'wh'}')"><i class="fas fa-camera" aria-hidden="true"></i> ${n}</button>`;
}

__otPartLoaded('purchase');
