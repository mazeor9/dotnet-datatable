'use strict';

const DataRow = require('../DataRow');
const DataRowState = require('../enums/DataRowState');
const { createIndexer } = require('../core/indexer');
const { DebugTableSerializer, NodeInspectFormatter } = require('../debug');
const {
    ColumnNotFoundError,
    InvalidRowStateError,
    MissingPrimaryKeyError,
    ReadOnlyColumnError
} = require('../errors');

/**
 * DataRowCollection (System.Data.DataRowCollection) — `table.rows`.
 * Indexable like an array: `table.rows[0]`, and callable for 2.x code: `table.rows(0)`.
 */
class DataRowCollection {
    constructor(table) {
        const target = function rowAt(index) {
            return target._rows[index];
        };
        Object.setPrototypeOf(target, DataRowCollection.prototype);
        // Function own props would shadow the prototype getters (length / name).
        delete target.length;
        delete target.name;
        target._table = table;
        target._rows = [];
        return new Proxy(createIndexer(target, (t, index) => t._rows[index]), {
            apply(_fn, _thisArg, args) {
                return target._rows[args[0]];
            }
        });
    }

    /**
     * Adds a row. Accepts a detached DataRow created by `table.newRow()`, an object
     * `{ column: value }` or an array of values in column order (Rows.Add(params object[])).
     * @returns {DataRow}
     */
    add(row) {
        const table = this._table;
        let dataRow;
        if (row instanceof DataRow) {
            dataRow = row;
            if (dataRow._table !== table) {
                throw new InvalidRowStateError('This row already belongs to another table (or was created for a different table).');
            }
            if (dataRow.rowState !== DataRowState.DETACHED) {
                throw new InvalidRowStateError(`This row already belongs to this table (state: ${dataRow.rowState}).`);
            }
        } else {
            dataRow = table.newRow();
            fillRow(table, dataRow, row);
        }
        table._addRow(dataRow, this._rows.length);
        return dataRow;
    }

    /** Inserts a new row at a position (DataRowCollection.InsertAt). */
    insertAt(row, position) {
        const table = this._table;
        const dataRow = row instanceof DataRow ? row : fillRow(table, table.newRow(), row);
        if (dataRow._table !== table || dataRow.rowState !== DataRowState.DETACHED) {
            throw new InvalidRowStateError('Only a detached row created by this table can be inserted.');
        }
        const index = Math.max(0, Math.min(Number(position) || 0, this._rows.length));
        table._addRow(dataRow, index);
        return dataRow;
    }

    /** Removes the row from the collection (no Deleted state; the row becomes Detached). */
    remove(row) {
        if (!(row instanceof DataRow) || row._table !== this._table || !this._rows.includes(row)) {
            throw new InvalidRowStateError('The given DataRow is not in the current DataRowCollection.');
        }
        this._table._removeRow(row);
    }

    removeAt(index) {
        const row = this._rows[index];
        if (!row) {
            throw new RangeError(`There is no row at position ${index}.`);
        }
        this._table._removeRow(row);
    }

    clear() {
        this._table.clear();
    }

    /** Finds a row by primary key value(s) (DataRowCollection.Find). */
    find(key) {
        if (typeof key === 'function') {
            return this._rows.find(key) || null;
        }
        const table = this._table;
        const pk = table.constraints._primaryKey();
        if (!pk) {
            throw new MissingPrimaryKeyError('Table doesn\'t have a primary key.');
        }
        const columns = pk.columns;
        let values;
        if (columns.length === 1) {
            values = [Array.isArray(key) && key.length === 1 ? key[0] : key];
        } else if (Array.isArray(key)) {
            values = key;
        } else if (key && typeof key === 'object' && !(key instanceof Date)) {
            values = columns.map(column => {
                const match = Object.keys(key).find(name => table.columns.find(name) === column);
                return match === undefined ? undefined : key[match];
            });
        } else {
            throw new InvalidRowStateError(`Expecting ${columns.length} value(s) for the key being indexed, but received 1 value.`);
        }
        if (values.length !== columns.length) {
            throw new InvalidRowStateError(`Expecting ${columns.length} value(s) for the key being indexed, but received ${values.length} value(s).`);
        }
        return pk._find(values);
    }

    /** True when a row with the given primary key exists. */
    contains(key) {
        return this.find(key) !== null;
    }

    indexOf(row) {
        return this._rows.indexOf(row);
    }

    get(index) {
        return this._rows[index];
    }

    item(index) {
        return this._rows[index];
    }

    get count() {
        return this._rows.length;
    }

    get length() {
        return this._rows.length;
    }

    countRows() {
        return this._rows.length;
    }

    toArray() {
        return [...this._rows];
    }

    copyTo(array, index = 0) {
        this._rows.forEach((row, i) => { array[index + i] = row; });
        return array;
    }

    map(fn) {
        return this._rows.map(fn);
    }

    filter(fn) {
        return this._rows.filter(fn);
    }

    forEach(fn) {
        this._rows.forEach(fn);
    }

    some(fn) {
        return this._rows.some(fn);
    }

    every(fn) {
        return this._rows.every(fn);
    }

    reduce(fn, initial) {
        return arguments.length > 1 ? this._rows.reduce(fn, initial) : this._rows.reduce(fn);
    }

    toJSON() {
        return this._rows
            .filter(row => row.rowState !== DataRowState.DELETED)
            .map(row => row.toObject());
    }

    toDebugView(options = {}) {
        const columns = this._table ? this._table.columns.toArray() : [];
        const rows = this._rows
            .filter(row => options.includeDeleted === true || row.rowState !== DataRowState.DELETED)
            .map(row => DebugTableSerializer.rowToObject(row, { columns, serializeValues: true }));
        return {
            type: 'DataRowCollection',
            tableName: this._table ? this._table.tableName : undefined,
            rows,
            rowCount: rows.length
        };
    }

    [NodeInspectFormatter.customInspectSymbol](depth, options, inspect) {
        return NodeInspectFormatter.inspectDataRowCollection(this, depth, options, inspect);
    }

    *[Symbol.iterator]() {
        yield* this._rows;
    }
}

function fillRow(table, dataRow, values) {
    if (Array.isArray(values)) {
        const columns = table.columns.toArray();
        if (values.length > columns.length) {
            throw new ColumnNotFoundError('Input array is longer than the number of columns in this table.');
        }
        values.forEach((value, i) => {
            if (value === undefined) return;
            const column = columns[i];
            if (column.isComputed) {
                if (value !== null) throw new ReadOnlyColumnError(`Column '${column.columnName}' is read-only`);
                return;
            }
            if (value === null && column.autoIncrement) return;
            dataRow.set(column, value);
        });
        return dataRow;
    }
    if (values && typeof values === 'object') {
        for (const [key, value] of Object.entries(values)) {
            if (!table.columns.contains(key)) {
                throw new ColumnNotFoundError(`Column '${key}' does not exist`);
            }
            if (value === undefined) continue;
            dataRow.set(key, value);
        }
        return dataRow;
    }
    throw new InvalidRowStateError('Invalid row payload');
}

module.exports = DataRowCollection;
