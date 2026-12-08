'use strict';

const DataTypes = require('./DataTypes');
const DataRowState = require('../enums/DataRowState');
const { DataViewRowState } = require('../enums');
const { DataExpression } = require('../expression/DataExpression');
const { ColumnNotFoundError } = require('../errors');

/**
 * Shared filtering / sorting engine used by DataTable.select(), DataTable.compute()
 * and DataView. Works on "entries": `{ row, version }` pairs, because a DataView with
 * RowStateFilter = OriginalRows shows the Original version of the rows.
 */

/**
 * Compiles a filter into `(row, version) => boolean`.
 * Accepts an ADO.NET expression string, a predicate `(row) => boolean` or a criteria
 * object (`{ age: { $gt: 18 }, name: /^M/ }`).
 */
function compileFilter(filter, table) {
    if (filter === null || filter === undefined || filter === '') {
        return null;
    }
    if (typeof filter === 'function') {
        return (row) => Boolean(filter(row, row));
    }
    if (typeof filter === 'string') {
        const expression = new DataExpression(filter);
        if (table) {
            expression.validate(table);
        }
        const compiled = (row, version) => expression.test({ table: row._table, row, version });
        compiled.expression = expression;
        return compiled;
    }
    if (filter instanceof DataExpression) {
        return (row, version) => filter.test({ table: row._table, row, version });
    }
    if (typeof filter === 'object') {
        return (row, version) => matchesCriteria(row, filter, version);
    }
    throw new TypeError('Unsupported filter: expected an expression string, a function or a criteria object.');
}

function readForFilter(row, columnName, version) {
    const column = row._table.columns.find(columnName);
    if (!column) {
        if (String(columnName).includes('.')) {
            const [head, ...rest] = String(columnName).split('.');
            let value = readForFilter(row, head, version);
            for (const part of rest) {
                if (value === null || value === undefined) return null;
                value = value[part];
            }
            return value === undefined ? null : value;
        }
        throw new ColumnNotFoundError(`Column '${columnName}' does not exist`);
    }
    return row._readValue(column, version === 'default' ? row._displayRecordVersion() : version);
}

function matchesCriteria(row, criteria, version = 'default') {
    const options = { caseSensitive: row._table.caseSensitive, locale: row._table.locale };
    return Object.entries(criteria).every(([columnName, expected]) => {
        const actual = readForFilter(row, columnName, version);
        return matchValue(actual, expected, options);
    });
}

function matchValue(actual, expected, options) {
    if (expected instanceof RegExp) {
        return actual !== null && actual !== undefined && expected.test(String(actual));
    }
    if (typeof expected === 'function') {
        return Boolean(expected(actual));
    }
    if (expected && typeof expected === 'object' && !(expected instanceof Date) && !Array.isArray(expected) && !DataTypes.isBuffer(expected)) {
        return Object.entries(expected).every(([operator, value]) => applyOperator(actual, operator, value, options));
    }
    return DataTypes.equals(actual, expected, options);
}

function applyOperator(actual, operator, value, options) {
    const cmp = () => (actual === null || actual === undefined || value === null || value === undefined
        ? null
        : DataTypes.compare(actual, DataTypes.tryCoerce(value, typeof actual === 'number' ? 'number' : 'any'), options));
    switch (String(operator).toLowerCase()) {
        case '$eq': case '=': case '==': case '===':
            return DataTypes.equals(actual, value, options);
        case '$ne': case '!=': case '!==': case '<>':
            return !DataTypes.equals(actual, value, options);
        case '$gt': case '>': { const c = cmp(); return c !== null && c > 0; }
        case '$gte': case '>=': { const c = cmp(); return c !== null && c >= 0; }
        case '$lt': case '<': { const c = cmp(); return c !== null && c < 0; }
        case '$lte': case '<=': { const c = cmp(); return c !== null && c <= 0; }
        case '$in': case 'in':
            return Array.isArray(value) && value.some(item => DataTypes.equals(actual, item, options));
        case '$nin': case 'notin':
            return Array.isArray(value) && !value.some(item => DataTypes.equals(actual, item, options));
        case '$between': case 'between':
            return Array.isArray(value) && applyOperator(actual, '$gte', value[0], options) && applyOperator(actual, '$lte', value[1], options);
        case '$contains': case 'contains':
            return actual !== null && actual !== undefined && normalizeCase(String(actual), options).includes(normalizeCase(String(value), options));
        case '$startswith': case 'startswith':
            return actual !== null && actual !== undefined && normalizeCase(String(actual), options).startsWith(normalizeCase(String(value), options));
        case '$endswith': case 'endswith':
            return actual !== null && actual !== undefined && normalizeCase(String(actual), options).endsWith(normalizeCase(String(value), options));
        case '$like': case 'like': {
            const { DataExpression: Expr } = require('../expression/DataExpression');
            return new Expr('v LIKE p').test({ row: { v: actual, p: value }, caseSensitive: options.caseSensitive });
        }
        case '$regex':
            return actual !== null && actual !== undefined && (value instanceof RegExp ? value : new RegExp(value)).test(String(actual));
        case '$exists':
            return value ? actual !== null && actual !== undefined : actual === null || actual === undefined;
        case '$isnull':
            return value ? actual === null || actual === undefined : actual !== null && actual !== undefined;
        default:
            return false;
    }
}

function normalizeCase(text, options) {
    return options.caseSensitive ? text : text.toLowerCase();
}

/**
 * Parses an ADO.NET sort string ("Name ASC, [Order Date] DESC"), a comparer, a key
 * selector or an array of `{ column, order }` into sort descriptors.
 */
function parseSort(sort, table, defaultOrder = 'asc') {
    if (sort === null || sort === undefined || sort === '') {
        return [];
    }
    if (typeof sort === 'function') {
        return sort.length >= 2
            ? [{ comparer: sort }]
            : [{ selector: sort, desc: normalizeDirection(defaultOrder) }];
    }
    if (Array.isArray(sort)) {
        return sort.flatMap(item => {
            if (typeof item === 'string') return parseSort(item, table, defaultOrder);
            if (typeof item === 'function') return parseSort(item, table, defaultOrder);
            const columnName = item.column || item.columnName || item.name;
            return [{ column: resolveSortColumn(table, columnName), desc: normalizeDirection(item.order || item.direction || defaultOrder) }];
        });
    }
    const parts = splitSortString(String(sort));
    return parts.map(part => {
        const match = /^(\[(?:[^\]\\]|\\.)*\]|`[^`]*`|.+?)(?:\s+(ASC|DESC|ASCENDING|DESCENDING))?$/i.exec(part.trim());
        if (!match) {
            throw new ColumnNotFoundError(`Invalid sort expression '${part}'.`);
        }
        let name = match[1].trim();
        if ((name.startsWith('[') && name.endsWith(']')) || (name.startsWith('`') && name.endsWith('`'))) {
            name = name.slice(1, -1).replace(/\\(.)/g, '$1');
        }
        const direction = match[2] ? match[2] : defaultOrder;
        return { column: resolveSortColumn(table, name), desc: normalizeDirection(direction) };
    });
}

function splitSortString(text) {
    const parts = [];
    let depth = 0;
    let current = '';
    for (const ch of text) {
        if (ch === '[') depth++;
        if (ch === ']') depth = Math.max(0, depth - 1);
        if (ch === ',' && depth === 0) {
            if (current.trim()) parts.push(current);
            current = '';
            continue;
        }
        current += ch;
    }
    if (current.trim()) parts.push(current);
    return parts;
}

function resolveSortColumn(table, name) {
    if (!table) {
        return { columnName: name };
    }
    const column = table.columns.find(name);
    if (!column) {
        throw new ColumnNotFoundError(`Cannot find column ${name}.`);
    }
    return column;
}

function normalizeDirection(direction) {
    return /^desc/i.test(String(direction || 'asc'));
}

function describeSort(sorts) {
    return sorts
        .filter(sort => sort.column)
        .map(sort => `${/[\s,\]]/.test(sort.column.columnName) ? `[${sort.column.columnName}]` : sort.column.columnName} ${sort.desc ? 'DESC' : 'ASC'}`)
        .join(', ');
}

function compareEntries(a, b, sorts, table) {
    const options = { caseSensitive: table.caseSensitive, locale: table.locale };
    for (const sort of sorts) {
        let result;
        if (sort.comparer) {
            result = sort.comparer(a.row, b.row);
        } else if (sort.selector) {
            result = DataTypes.compare(sort.selector(a.row), sort.selector(b.row), options);
            if (sort.desc) result = -result;
        } else {
            result = DataTypes.compare(
                a.row._readValue(sort.column, a.version),
                b.row._readValue(sort.column, b.version),
                options
            );
            if (sort.desc) result = -result;
        }
        if (result !== 0) {
            return result;
        }
    }
    return 0; // Array.prototype.sort is stable: ties keep the table order.
}

/** Expands rows into view entries according to a DataViewRowState flags value. */
function entriesFor(rows, rowStateFilter) {
    const flags = DataViewRowState.normalize(rowStateFilter);
    const entries = [];
    for (const row of rows) {
        switch (row.rowState) {
            case DataRowState.UNCHANGED:
                if (flags & DataViewRowState.Unchanged) entries.push({ row, version: 'current' });
                break;
            case DataRowState.ADDED:
                if (flags & DataViewRowState.Added) entries.push({ row, version: 'current' });
                break;
            case DataRowState.MODIFIED:
                if (flags & DataViewRowState.ModifiedCurrent) entries.push({ row, version: 'current' });
                else if (flags & DataViewRowState.ModifiedOriginal) entries.push({ row, version: 'original' });
                break;
            case DataRowState.DELETED:
                if (flags & DataViewRowState.Deleted) entries.push({ row, version: 'original' });
                break;
            default:
                break;
        }
    }
    return entries;
}

/**
 * Filters + sorts the rows of a table.
 * @returns {{row: DataRow, version: string}[]}
 */
function selectEntries(table, { filter = null, sorts = [], rowStateFilter = DataViewRowState.CurrentRows } = {}) {
    let entries = entriesFor(table.rows._rows, rowStateFilter);
    if (filter) {
        entries = entries.filter(entry => filter(entry.row, entry.version));
    }
    if (sorts.length > 0) {
        entries.sort((a, b) => compareEntries(a, b, sorts, table));
    }
    return entries;
}

module.exports = {
    compareEntries,
    compileFilter,
    describeSort,
    entriesFor,
    matchesCriteria,
    matchValue,
    parseSort,
    selectEntries
};
