'use strict';

const Constraint = require('./Constraint');
const DataTypes = require('../core/DataTypes');
const {
    ConstraintViolationError,
    DuplicatePrimaryKeyError,
    InvalidConstraintError,
    SchemaMismatchError
} = require('../errors');

/**
 * UniqueConstraint (System.Data.UniqueConstraint). The primary key of a table is a
 * UniqueConstraint with `isPrimaryKey === true`.
 *
 * Overloads (like .NET):
 *   new UniqueConstraint(column | columns, isPrimaryKey?)
 *   new UniqueConstraint(name, column | columns, isPrimaryKey?)
 *   new UniqueConstraint(name, ['colA', 'colB'], isPrimaryKey?)   // resolved when added
 */
class UniqueConstraint extends Constraint {
    constructor(nameOrColumns, columnsOrPrimaryKey, isPrimaryKey) {
        let name = '';
        let columns = nameOrColumns;
        let primaryKey = columnsOrPrimaryKey;
        if (typeof nameOrColumns === 'string' && columnsOrPrimaryKey !== undefined && typeof columnsOrPrimaryKey !== 'boolean') {
            name = nameOrColumns;
            columns = columnsOrPrimaryKey;
            primaryKey = isPrimaryKey;
        }
        super(name);
        this._pendingColumns = Array.isArray(columns) ? [...columns] : [columns];
        if (this._pendingColumns.length === 0 || this._pendingColumns.some(column => column === null || column === undefined)) {
            throw new SchemaMismatchError('UniqueConstraint requires at least one column.');
        }
        const firstTable = this._pendingColumns.find(column => typeof column === 'object')?.table;
        this._columns = this._pendingColumns.every(column => typeof column === 'object') ? this._pendingColumns : null;
        if (this._columns && this._columns.some(column => column.table !== firstTable)) {
            throw new InvalidConstraintError('All columns of a UniqueConstraint must belong to the same table.');
        }
        this.isPrimaryKey = primaryKey === true;
        this._index = new Map();
    }

    /** @returns {DataColumn[]} */
    get columns() {
        return this._columns ? [...this._columns] : [];
    }

    get columnNames() {
        return this._columns
            ? this._columns.map(column => column.columnName)
            : this._pendingColumns.map(column => (typeof column === 'string' ? column : column.columnName));
    }

    _attach(table) {
        const columns = this._pendingColumns.map(column => (typeof column === 'string' ? table.columns.get(column) : column));
        for (const column of columns) {
            if (column.table !== table) {
                throw new InvalidConstraintError(`Column '${column.columnName}' does not belong to table '${table.tableName}'.`);
            }
            if (column.isComputed) {
                throw new InvalidConstraintError(`Cannot create a constraint on expression column '${column.columnName}'.`);
            }
        }
        this._columns = columns;
        super._attach(table);
        this._rebuild();
        if (table._shouldEnforceConstraints()) {
            const violations = this._findViolations();
            if (violations.length > 0) {
                const sample = this._valuesOf(violations[0]._current);
                const error = this._duplicateError(sample);
                this._index = new Map();
                super._detach();
                throw error;
            }
        }
    }

    _detach() {
        this._index = new Map();
        super._detach();
    }

    _keyOfRecord(record) {
        if (!record) {
            return null;
        }
        const values = this._valuesOf(record);
        if (values.some(value => value === null || value === undefined)) {
            return null;
        }
        return DataTypes.keyOfValues(values, this._table ? this._table.caseSensitive : true);
    }

    _valuesOf(record) {
        return this._columns.map(column => (record ? record[column.columnName] : undefined));
    }

    _rebuild() {
        this._index = new Map();
        if (!this._table) {
            return;
        }
        for (const row of this._table.rows._rows) {
            this._add(row, row._current);
        }
    }

    _add(row, record) {
        const key = this._keyOfRecord(record);
        if (key === null) {
            return;
        }
        const existing = this._index.get(key);
        if (existing === undefined) {
            this._index.set(key, row);
        } else if (Array.isArray(existing)) {
            if (!existing.includes(row)) existing.push(row);
        } else if (existing !== row) {
            this._index.set(key, [existing, row]);
        }
    }

    _remove(row, record) {
        const key = this._keyOfRecord(record);
        if (key === null) {
            return;
        }
        const existing = this._index.get(key);
        if (existing === row) {
            this._index.delete(key);
        } else if (Array.isArray(existing)) {
            const next = existing.filter(item => item !== row);
            if (next.length === 0) this._index.delete(key);
            else this._index.set(key, next.length === 1 ? next[0] : next);
        }
    }

    /** Returns the first row whose key equals the given values (or null). */
    _find(values) {
        if (values.some(value => value === null || value === undefined)) {
            return null;
        }
        const coerced = values.map((value, i) => DataTypes.tryCoerce(value, this._columns[i].dataType));
        const existing = this._index.get(DataTypes.keyOfValues(coerced, this._table.caseSensitive));
        if (!existing) {
            return null;
        }
        return Array.isArray(existing) ? existing[0] : existing;
    }

    _validateRecord(row, record) {
        const key = this._keyOfRecord(record);
        if (key === null) {
            return;
        }
        const existing = this._index.get(key);
        if (existing === undefined || existing === row) {
            return;
        }
        if (Array.isArray(existing) && existing.length === 1 && existing[0] === row) {
            return;
        }
        throw this._duplicateError(this._valuesOf(record));
    }

    _duplicateError(values) {
        const columns = this.columnNames.join(', ');
        const shown = values.map(value => (value instanceof Date ? value.toISOString() : String(value))).join(', ');
        if (this.isPrimaryKey) {
            return new DuplicatePrimaryKeyError(`Duplicate primary key (${columns}): ${shown}`);
        }
        return new ConstraintViolationError(
            `Constraint violation: column${this._columns.length > 1 ? 's' : ''} '${columns}' ${this._columns.length > 1 ? 'are' : 'is'} constrained to be unique (constraint '${this.constraintName}'). Value '${shown}' is already present.`
        );
    }

    _findViolations() {
        const violations = [];
        for (const entry of this._index.values()) {
            if (Array.isArray(entry)) {
                violations.push(...entry.slice(1));
            }
        }
        if (this.isPrimaryKey && this._table) {
            for (const row of this._table.rows._rows) {
                if (row._current && this._valuesOf(row._current).some(value => value === null || value === undefined)) {
                    violations.push(row);
                }
            }
        }
        return violations;
    }

    equals(other) {
        if (!(other instanceof UniqueConstraint)) return false;
        const a = this.columnNames.map(name => name.toLowerCase()).sort();
        const b = other.columnNames.map(name => name.toLowerCase()).sort();
        return a.length === b.length && a.every((name, i) => name === b[i]);
    }
}

module.exports = UniqueConstraint;
