// @part stock — Stock (counted by quantity)
// ============================================================
// STOCK (counted by quantity)
// ============================================================

// Remaining per item, optionally within one location. IN adds, OUT removes.
// Warns, but lets the owner through: a stocktake can legitimately find the
// ledger behind reality. Editing an existing OUT adds its old quantity back to
// what is available, or the edit would warn about a shortage it is itself
// creating.
function checkStockBalance(itemName, qty, existing) {
    const key = (itemName || '').trim().toLowerCase();
    const row = stockSummary().find(s => s.name.toLowerCase() === key);
    let available = row ? row.qty : 0;
    if (existing && existing.txnType === 'OUT' &&
        (existing.itemName || '').trim().toLowerCase() === key) {
        available += Number(existing.qty) || 0;
    }
    if (qty <= available) return true;
    return confirm(`Only ${available} of "${itemName}" left in stock, but ${qty} going out.\n\n`
        + 'The balance will go negative. Usually this is because the item name differs slightly '
        + 'from an existing one.\n\nSave anyway?');
}

function checkStockEdit(existing, itemName, qty, txnType) {
    const k = v => (v || '').trim().toLowerCase();
    const sign = (t, q) => (Number(q) || 0) * (t === 'OUT' ? -1 : 1);
    const now = new Map(stockSummary().map(r => [r.name.toLowerCase(), r.qty]));
    const after = new Map(now);
    after.set(k(existing.itemName), (after.get(k(existing.itemName)) || 0) - sign(existing.txnType, existing.qty));
    after.set(k(itemName), (after.get(k(itemName)) || 0) + sign(txnType, qty));
    const bad = [...new Set([k(existing.itemName), k(itemName)])].filter(n => n && after.get(n) < 0 && after.get(n) < (now.get(n) || 0));
    if (!bad.length) return true;
    return confirm(`After this change the stock of ${bad.map(n => `"${n}" is ${after.get(n)}`).join(' and ')} — below zero, because more has already gone out.\n\nSave anyway?`);
}
function stockSummary(location) {
    const totals = new Map();
    stockLedger.forEach(r => {
        if (location && (r.location || '') !== location) return;
        const name = (r.itemName || '').trim();
        if (!name) return;
        const key = name.toLowerCase();
        const qty = (Number(r.qty) || 0) * (r.txnType === 'OUT' ? -1 : 1);
        const cur = totals.get(key) || { name, qty: 0 };
        cur.qty += qty;
        totals.set(key, cur);
    });
    return [...totals.values()].sort((a, b) => a.name.localeCompare(b.name));
}

function getFilteredStock() {
    const from = (document.getElementById('stkFrom')?.value || '').trim();
    const to = (document.getElementById('stkTo')?.value || '').trim();
    const item = document.getElementById('stkItemFilter')?.value || '';
    const loc = document.getElementById('stkLocationFilter')?.value || '';
    const type = document.getElementById('stkTypeFilter')?.value || '';
    const q = (document.getElementById('stkSearch')?.value || '').toLowerCase().trim();
    return stockLedger.filter(r => {
        if (from && String(r.date || '') < from) return false;
        if (to && String(r.date || '') > to) return false;
        if (item && (r.itemName || '') !== item) return false;
        if (loc && (r.location || '') !== loc) return false;
        if (type && r.txnType !== type) return false;
        if (q) {
            const hay = [r.itemName, r.location, r.unitName, r.note].join(' ').toLowerCase();
            if (!hay.includes(q)) return false;
        }
        return true;
    });
}

function renderStockView() {
    const loc = document.getElementById('stkLocationFilter')?.value || '';
    const summary = stockSummary(loc);
    const sumEl = document.getElementById('stockSummary');
    if (sumEl) {
        sumEl.innerHTML = summary.length
            ? summary.map(s => {
                const state = s.qty <= 0 ? 'out' : (s.qty <= STOCK_LOW_THRESHOLD ? 'low' : '');
                return `
                <div class="stock-chip${state ? ' stock-chip--' + state : ''}">
                    <span class="stock-chip__name">${escapeHtml(s.name)}</span>
                    <span class="stock-chip__qty">${s.qty}</span>
                    <span class="stock-chip__state">${state === 'out' ? 'Out of stock' : state === 'low' ? 'Running low' : 'In stock'}</span>
                </div>`;
            }).join('')
            : '<div class="stock-empty">No items recorded yet.</div>';
    }
    const sub = document.getElementById('stockSummarySub');
    if (sub) sub.textContent = `${loc ? loc + ' · ' : ''}running low at ${STOCK_LOW_THRESHOLD} or fewer`;

    const rows = getFilteredStock();
    const tbody = document.getElementById('stockBody');
    if (!tbody) return;
    const countEl = document.getElementById('stockCount');
    if (countEl) countEl.textContent = `${rows.length} transaction${rows.length === 1 ? '' : 's'}`;

    const canEdit = hasAccess('warehouse', 'edit');
    if (rows.length === 0) {
        tbody.innerHTML = `<tr><td colspan="7" class="adm-empty">${stockLedger.length
            ? 'No stock movements match the filter'
            : `No stock movements yet.${canEdit ? ' Use <strong>Record in / out</strong> to get started.' : ''}`}</td></tr>`;
        return;
    }

    const dash = '<span class="adm-muted">—</span>';
    tbody.innerHTML = rows.map(r => `
        <tr>
            <td data-label="Date" class="adm-nowrap">${escapeHtml(r.date || '')}</td>
            <td data-label="Movement"><span class="wh-txn wh-txn--${r.txnType === 'OUT' ? 'out' : 'in'}">${r.txnType === 'OUT' ? 'Out' : 'In'}</span></td>
            <td data-label="Item"><span class="adm-stack"><strong>${escapeHtml(r.itemName || '')}</strong>${r.note ? `<span class="adm-sub">${escapeHtml(r.note)}</span>` : ''}${whPhotoChip(r.photoIds, r.itemName || 'item')}</span></td>
            <td data-label="Quantity" class="num">${r.txnType === 'OUT' ? '−' : '+'}${Number(r.qty) || 0}</td>
            <td data-label="Location">${escapeHtml(r.location || '') || dash}</td>
            <td data-label="For unit">${escapeHtml(r.unitName || '') || dash}</td>
            <td class="col-actions">
                ${canEdit ? `<div class="row-actions">
                    <button class="btn btn-secondary" title="Edit" aria-label="Edit transaction" onclick="editStockItem(${jsArg(r.id)})"><i class="fas fa-pen" aria-hidden="true"></i></button>
                    <button class="btn btn-secondary" title="Delete" aria-label="Delete transaction" onclick="deleteStockItem(${jsArg(r.id)})"><i class="fas fa-trash" aria-hidden="true"></i></button>
                </div>` : ''}
            </td>
        </tr>`).join('');
}

function clearStockFilter() {
    ['stkFrom', 'stkTo', 'stkSearch'].forEach(id => {
        const el = document.getElementById(id); if (el) el.value = '';
    });
    ['stkItemFilter', 'stkLocationFilter', 'stkTypeFilter'].forEach(id => {
        const el = document.getElementById(id); if (el) el.value = '';
    });
    renderStockView();
}

function onStockTxnChange() {
    const isOut = document.getElementById('stkTxnType').value === 'OUT';
    const g = document.getElementById('stkUnitGroup');
    if (g) g.style.display = isOut ? '' : 'none';
}

function showAddStockForm() {
    if (!requireEdit('warehouse')) return;
    document.getElementById('stockModalTitle').textContent = 'Record stock in / out';
    document.getElementById('editStockId').value = '';
    document.getElementById('stockForm').reset();
    populateWarehouseFilters();
    document.getElementById('stkDate').value = toISODate();
    document.getElementById('stkTxnType').value = 'IN';
    onStockTxnChange();
    whPhotoReset('stock', []);
    document.getElementById('stockModal').classList.add('open');
}

function editStockItem(id) {
    if (!requireEdit('warehouse')) return;
    const r = stockLedger.find(x => x.id === id);
    if (!r) return;
    document.getElementById('stockModalTitle').textContent = 'Edit stock movement';
    document.getElementById('editStockId').value = r.id;
    populateWarehouseFilters();
    document.getElementById('stkDate').value = r.date || '';
    document.getElementById('stkTxnType').value = r.txnType || 'IN';
    document.getElementById('stkItem').value = r.itemName || '';
    document.getElementById('stkQty').value = Number(r.qty) || 1;
    document.getElementById('stkLocation').value = r.location || '';
    const live = r.unitId ? globalData.find(u => u.id === r.unitId) : null;
    document.getElementById('stkUnit').value = live ? damageUnitLabel(live) : (r.unitName || '');
    document.getElementById('stkNote').value = r.note || '';
    onStockTxnChange();
    whPhotoReset('stock', r.photoIds);
    document.getElementById('stockModal').classList.add('open');
}

function closeStockModal() {
    document.getElementById('stockModal').classList.remove('open');
}

function saveStockItem(event) {
    event.preventDefault();
    if (!requireEdit('warehouse')) return;

    const id = document.getElementById('editStockId').value;
    const itemName = (document.getElementById('stkItem').value || '').trim();
    if (!itemName) { showToast('Fill in the item name', 'warning'); return; }
    const qty = Math.max(1, parseInt(document.getElementById('stkQty').value, 10) || 1);
    const txnType = document.getElementById('stkTxnType').value === 'OUT' ? 'OUT' : 'IN';

    let unit = null;
    const unitRaw = (document.getElementById('stkUnit').value || '').trim();
    const before = id ? stockLedger.find(r => r.id === id) : null;
    if (txnType === 'OUT' && unitRaw) {
        unit = resolveDamageUnit(unitRaw);
        if (!unit && before && before.unitId && unitRaw === (before.unitName || '') && unitOutsideScope(before.unitId)) unit = { id: before.unitId, name: before.unitName };
        if (!unit) {
            showToast(`Unit "${unitRaw}" not found — clear it or pick one from the list`, 'warning');
            return;
        }
    }

    const existing = id ? stockLedger.find(r => r.id === id) : null;

    // Taking out more than the ledger holds means either a miscount or, more
    // often, a typo in the item name that created a phantom item whose real
    // counterpart never gets decremented. The licence ledger already warns
    // like this (saveLicenseStock); the warehouse one did not, and
    // stockSummary would happily render a negative balance.
    // 2.48.0: an edit (of an IN too — made smaller, or moved to another item name) is checked
    // on the balances it leaves behind.
    if (existing ? !checkStockEdit(existing, itemName, qty, txnType) : (txnType === 'OUT' && !checkStockBalance(itemName, qty, null))) return;

    const stkId = id || generateStockId();
    const photoIds = whPhotoCommit('stock', stkId);
    const rec = {
        id: stkId,
        photoIds,
        date: document.getElementById('stkDate').value,
        txnType,
        itemName,
        qty,
        location: (document.getElementById('stkLocation').value || '').trim(),
        unitId: unit ? unit.id : '',
        unitName: unit ? (unit.name || '') : '',
        note: (document.getElementById('stkNote').value || '').trim(),
        createdAt: existing ? (existing.createdAt || Date.now()) : Date.now(),
        updatedAt: Date.now()
    };

    cloudWrite(
        {
            action: existing ? 'update' : 'create',
            unitId: rec.unitId,
            unitName: `[Inventory] ${rec.itemName}`,
            field: txnType === 'OUT' ? 'Stock out' : 'Stock in',
            before: existing ? `${existing.txnType} ${existing.qty}` : '',
            after: `${txnType} ${qty}${rec.location ? ' @ ' + rec.location : ''}`
        },
        cloudCall('saveStockItem', rec),
        existing ? 'Transaction updated' : 'Transaction recorded',
        err => {
            console.error('[warehouse] stock save failed:', err);
            if (err && err.code === 'permission-denied') showWarehouseRulesBanner('saving a stock transaction');
            showToast('Failed to save transaction', 'error');
        }
    );

    closeStockModal();
}

function deleteStockItem(id) {
    if (!requireEdit('warehouse')) return;
    const r = stockLedger.find(x => x.id === id);
    if (!r) return;
    if (!confirm(`Delete stock-${r.txnType === 'OUT' ? 'out' : 'in'} transaction ${r.qty} ${r.itemName} (${r.date})?`)) return;
    deleteWhPhotos(r.photoIds, 'wh', r.id);
    cloudWrite(
        { action: 'delete',
          unitName: `[Inventory] ${r.itemName}`,
          field: 'Stock transaction',
          before: `${r.txnType} ${r.qty}`,
          after: '' },
        cloudCall('deleteStockItem', id),
        'Transaction deleted',
        err => {
            console.error('[warehouse] stock delete failed:', err);
            showToast('Failed to delete transaction', 'error');
        }
    );
}

function exportStockCSV() {
    if (!canCsv('export')) return;
    const rows = getFilteredStock();
    if (rows.length === 0) { showToast('No transactions to export', 'warning'); return; }
    const headers = ['No', 'Date', 'Type', 'Item', 'Quantity', 'Location', 'For Unit', 'Notes'];
    const dataRows = rows.map((r, i) => [
        i + 1, r.date || '', r.txnType === 'OUT' ? 'Out' : 'In',
        r.itemName || '', Number(r.qty) || 0, r.location || '', r.unitName || '', r.note || ''
    ]);
    const csv = toCSV(headers, dataRows);
    const blob = new Blob(['﻿' + csv], { type: 'text/csv;charset=utf-8;' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `stok_gudang_${toISODate()}.csv`;
    a.click();
    URL.revokeObjectURL(url);
    showToast(`Exported ${rows.length} transactions to CSV`, 'success');
}


__otPartLoaded('stock');
