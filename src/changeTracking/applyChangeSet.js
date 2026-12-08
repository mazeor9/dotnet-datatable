'use strict';

const DataRowState = require('../enums/DataRowState');
const DataTypes = require('../core/DataTypes');
const { DataRowAction } = require('../enums');
const { SchemaMismatchError } = require('../errors');

/**
 * Applies a DataTableChangeSet (or its plain-object form) to a table, matching rows by
 * primary key. Used to replay changes captured on another table / process.
 */
function applyTableChangeSet(table, changeSet, options = {}) {
    const opts = normalizeOptions(options);
    const normalized = normalizeTableChangeSet(changeSet);
    const tablePk = table.getPrimaryKey();

    if (opts.strict) {
        if (normalized.tableName && table.tableName && normalized.tableName !== table.tableName) {
            throw new SchemaMismatchError(`applyChangeSet() tableName mismatch: '${normalized.tableName}' -> '${table.tableName}'`);
        }
        if (normalized.primaryKey.length > 0 && tablePk.length > 0 && normalized.primaryKey.join('|') !== tablePk.join('|')) {
            throw new SchemaMismatchError(`applyChangeSet() primaryKey mismatch: '${normalized.primaryKey.join(',')}' -> '${tablePk.join(',')}'`);
        }
    }
    if (tablePk.length === 0) {
        throw new SchemaMismatchError('applyChangeSet() requires a primary key on the target DataTable.');
    }

    const summary = { tableName: table.tableName, appliedAdded: 0, appliedModified: 0, appliedDeleted: 0, skipped: 0 };
    const run = (changes, counter) => {
        for (const change of changes) {
            if (applyRowChange(table, change, tablePk, opts) === 'applied') summary[counter]++;
            else summary.skipped++;
        }
    };
    run(normalized.added, 'appliedAdded');
    run(normalized.modified, 'appliedModified');
    run(normalized.deleted, 'appliedDeleted');
    return summary;
}

function applyDataSetChangeSet(dataSet, changeSet, options = {}) {
    const raw = changeSet && typeof changeSet.toObject === 'function' ? changeSet.toObject() : changeSet;
    if (!raw || typeof raw !== 'object') {
        throw new SchemaMismatchError('Invalid changeSet for applyChangeSet().');
    }
    const missingTableAction = String(options.missingTableAction || 'ignore').toLowerCase();
    if (!['ignore', 'error'].includes(missingTableAction)) {
        throw new SchemaMismatchError(`Invalid missingTableAction '${options.missingTableAction}'. Expected: ignore, error`);
    }
    if (options.strict === true && raw.dataSetName && dataSet.dataSetName && raw.dataSetName !== dataSet.dataSetName) {
        throw new SchemaMismatchError(`applyChangeSet() dataSetName mismatch: '${raw.dataSetName}' -> '${dataSet.dataSetName}'`);
    }
    const result = { dataSetName: dataSet.dataSetName, appliedTables: [], skippedTables: [] };
    for (const tableChangeSet of Array.isArray(raw.tables) ? raw.tables : []) {
        const tableName = tableChangeSet.tableName || '';
        if (!dataSet.tables.contains(tableName)) {
            if (missingTableAction === 'error') {
                throw new SchemaMismatchError(`Missing target table '${tableName}'.`);
            }
            result.skippedTables.push(tableName);
            continue;
        }
        const summary = applyTableChangeSet(dataSet.tables.get(tableName), tableChangeSet, options);
        result.appliedTables.push({ tableName, summary });
    }
    return result;
}

function normalizeOptions(options) {
    const opts = options || {};
    const missingRowAction = String(opts.missingRowAction || 'ignore').toLowerCase();
    const conflictPolicy = String(opts.conflictPolicy || 'overwrite').toLowerCase();
    if (!['ignore', 'add', 'error'].includes(missingRowAction)) {
        throw new SchemaMismatchError(`Invalid missingRowAction '${opts.missingRowAction}'. Expected: ignore, add, error`);
    }
    if (!['overwrite', 'preserve', 'error'].includes(conflictPolicy)) {
        throw new SchemaMismatchError(`Invalid conflictPolicy '${opts.conflictPolicy}'. Expected: overwrite, preserve, error`);
    }
    return { missingRowAction, conflictPolicy, strict: opts.strict === true };
}

function normalizeTableChangeSet(changeSet) {
    const raw = changeSet && typeof changeSet.toObject === 'function' ? changeSet.toObject() : changeSet;
    if (!raw || typeof raw !== 'object') {
        throw new SchemaMismatchError('Invalid changeSet for applyChangeSet().');
    }
    return {
        tableName: raw.tableName || '',
        primaryKey: Array.isArray(raw.primaryKey) ? raw.primaryKey.map(String) : [],
        added: Array.isArray(raw.added) ? raw.added : [],
        modified: Array.isArray(raw.modified) ? raw.modified : [],
        deleted: Array.isArray(raw.deleted) ? raw.deleted : []
    };
}

function findByKeyObject(table, primaryKey, keyObject) {
    const values = primaryKey.map(name => keyObject[name]);
    if (values.some(value => value === null || value === undefined)) {
        return null;
    }
    return table.find(values.length === 1 ? values[0] : values);
}

function toRecord(table, values, options, base) {
    const record = { ...(base || table._createDefaultRecord()) };
    for (const [name, value] of Object.entries(values || {})) {
        const column = table.columns.find(name);
        if (!column) {
            if (options.strict) {
                throw new SchemaMismatchError(`Column '${name}' does not exist in target DataTable.`);
            }
            continue;
        }
        if (column.isComputed || value === undefined) continue;
        record[column.columnName] = value === null ? null : column._coerce(value);
    }
    return record;
}

function applyValues(table, row, values, options) {
    for (const [name, value] of Object.entries(values || {})) {
        const column = table.columns.find(name);
        if (!column) {
            if (options.strict) {
                throw new SchemaMismatchError(`Column '${name}' does not exist in target DataTable.`);
            }
            continue;
        }
        if (column.isComputed || value === undefined) continue;
        if (!DataTypes.equals(row.get(column), value)) {
            row.set(column, value);
        }
    }
}

function applyRowChange(table, change, primaryKey, options) {
    const state = String((change && change.state) || '').toUpperCase();
    if (![DataRowState.ADDED, DataRowState.MODIFIED, DataRowState.DELETED].includes(state)) {
        if (options.strict) {
            throw new SchemaMismatchError(`Invalid change state '${change && change.state}'`);
        }
        return 'skipped';
    }
    const isObject = value => value && typeof value === 'object';
    const key = isObject(change.key) ? change.key : null;
    const originalKey = isObject(change.originalKey) ? change.originalKey : null;
    const values = isObject(change.values) ? change.values : {};
    const originalValues = isObject(change.originalValues) ? change.originalValues : null;

    let row = null;
    if (originalKey) row = findByKeyObject(table, primaryKey, originalKey);
    if (!row && key) row = findByKeyObject(table, primaryKey, key);

    if (!row) {
        if (state === DataRowState.ADDED) {
            table.rows.add(toRecord(table, values, options, {}));
            return 'applied';
        }
        if (options.missingRowAction === 'error') {
            throw new SchemaMismatchError(`Missing target row for ${state} change.`);
        }
        if (options.missingRowAction !== 'add') {
            return 'skipped';
        }
        if (state === DataRowState.DELETED) {
            const original = toRecord(table, originalValues || values, options);
            const created = new table._RowClass(table, undefined, true);
            table._attachRow(created, null, original, undefined, DataRowAction.Add, false);
            return 'applied';
        }
        const current = toRecord(table, values, options);
        const original = originalValues ? toRecord(table, originalValues, options) : { ...current };
        const created = new table._RowClass(table, undefined, true);
        table._attachRow(created, current, original, undefined, DataRowAction.Add, true);
        return 'applied';
    }

    if (row.hasChanges()) {
        if (options.conflictPolicy === 'preserve') return 'skipped';
        if (options.conflictPolicy === 'error') throw new SchemaMismatchError('Row has local changes.');
    }

    if (state === DataRowState.DELETED) {
        row.delete();
        return 'applied';
    }

    const beforeState = row.rowState;
    applyValues(table, row, values, options);
    if (state === DataRowState.MODIFIED && originalValues && beforeState === DataRowState.UNCHANGED && row._current) {
        table._setRecords(row, toRecord(table, originalValues, options, row._original), row._current, DataRowAction.ChangeOriginal);
    }
    return 'applied';
}

module.exports = {
    applyDataSetChangeSet,
    applyTableChangeSet
};
