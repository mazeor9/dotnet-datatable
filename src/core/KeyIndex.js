'use strict';

const DataTypes = require('./DataTypes');

/**
 * Lookup indexes over the *current* version of the rows of a table, for an arbitrary list
 * of columns (used by relations, foreign keys and DataView.find). An index is built
 * lazily on first use and then maintained incrementally by DataTable._indexReplace(), so
 * cascades and relation navigation stay O(1) per row. Schema changes (column rename /
 * type change, caseSensitive, Clear) invalidate every index of the table through
 * `table._indexEpoch`.
 */
function ensureStore(table) {
    if (!table._lookupIndexes) {
        Object.defineProperty(table, '_lookupIndexes', { value: new Map(), enumerable: false, writable: true });
    }
    return table._lookupIndexes;
}

function keyFor(names, record, caseSensitive) {
    const values = names.map(name => record[name]);
    if (values.some(value => value === null || value === undefined)) {
        return null;
    }
    return DataTypes.keyOfValues(values, caseSensitive);
}

function getEntry(table, columns) {
    const store = ensureStore(table);
    const caseSensitive = table.caseSensitive;
    const names = columns.map(column => column.columnName);
    const cacheKey = `${caseSensitive ? 1 : 0}|${names.join('\u0001')}`;
    let entry = store.get(cacheKey);
    if (entry && entry.epoch === table._indexEpoch) {
        return entry;
    }
    const map = new Map();
    for (const row of table.rows._rows) {
        if (!row._current) continue;
        const key = keyFor(names, row._current, caseSensitive);
        if (key === null) continue;
        const bucket = map.get(key);
        if (bucket) bucket.push(row);
        else map.set(key, [row]);
    }
    entry = { epoch: table._indexEpoch, names, caseSensitive, map };
    store.set(cacheKey, entry);
    return entry;
}

function getIndex(table, columns) {
    return getEntry(table, columns).map;
}

/** Keeps the live indexes of a table in sync when a row's current record changes. */
function update(table, row, oldRecord, newRecord) {
    const store = table._lookupIndexes;
    if (!store || store.size === 0) return;
    for (const entry of store.values()) {
        if (entry.epoch !== table._indexEpoch) continue;
        const oldKey = oldRecord ? keyFor(entry.names, oldRecord, entry.caseSensitive) : null;
        const newKey = newRecord ? keyFor(entry.names, newRecord, entry.caseSensitive) : null;
        if (oldKey === newKey && oldKey !== null) continue;
        if (oldKey !== null) {
            const bucket = entry.map.get(oldKey);
            if (bucket) {
                const index = bucket.indexOf(row);
                if (index !== -1) bucket.splice(index, 1);
                if (bucket.length === 0) entry.map.delete(oldKey);
            }
        }
        if (newKey !== null) {
            const bucket = entry.map.get(newKey);
            if (bucket) {
                if (!bucket.includes(row)) bucket.push(row);
            } else {
                entry.map.set(newKey, [row]);
            }
        }
    }
}

/** Returns the current-version rows of `table` whose `columns` equal `values` (in table order). */
function lookup(table, columns, values) {
    if (values.some(value => value === null || value === undefined)) {
        return [];
    }
    const coerced = values.map((value, i) => DataTypes.tryCoerce(value, columns[i].dataType));
    const rows = getIndex(table, columns).get(DataTypes.keyOfValues(coerced, table.caseSensitive));
    if (!rows || rows.length === 0) return [];
    return rows.length === 1 ? [rows[0]] : [...rows].sort((a, b) => a._rowId - b._rowId);
}

module.exports = { getIndex, lookup, update };
