'use strict';

const Constraint = require('./Constraint');
const { DataExpression } = require('../expression/DataExpression');
const { ConstraintViolationError, SchemaMismatchError } = require('../errors');

/**
 * CheckConstraint — extension (SQL-style CHECK, not part of System.Data).
 *
 *   new CheckConstraint('CK_Age', 'Age >= 0 AND Age < 150')
 *   new CheckConstraint('CK_Dates', (row) => row.end >= row.start)
 *
 * Function predicates receive a row-like proxy exposing the *candidate* values as
 * properties, the DataRow and the DataTable.
 */
class CheckConstraint extends Constraint {
    constructor(name, predicate) {
        super(name);
        if (typeof predicate === 'function') {
            this._predicate = predicate;
            this.expression = null;
        } else if (typeof predicate === 'string' && predicate.trim() !== '') {
            this.expression = predicate;
            this._compiled = new DataExpression(predicate);
            this._predicate = null;
        } else {
            throw new SchemaMismatchError('CheckConstraint requires a predicate function or an expression string.');
        }
    }

    /** Kept for 2.x compatibility (constraints used to be plain objects). */
    get name() {
        return this.constraintName;
    }

    get predicate() {
        return this._predicate || ((row) => this._compiled.test({ row, table: this._table }));
    }

    _attach(table) {
        if (this._compiled) {
            this._compiled.validate(table);
        }
        super._attach(table);
        if (table._shouldEnforceConstraints() && this._findViolations().length > 0) {
            super._detach();
            throw new ConstraintViolationError(`Constraint violation: check constraint '${this.constraintName}' failed for existing rows`);
        }
    }

    _test(row, record) {
        const table = this._table;
        if (this._compiled) {
            const values = {};
            for (const column of table.columns) {
                values[column.columnName] = column.isComputed ? row._readValue(column, 'default') : record[column.columnName];
            }
            return this._compiled.test({ row: values, table: null, caseSensitive: table.caseSensitive, locale: table.locale });
        }
        const proxy = new Proxy(row, {
            get(target, prop) {
                if (typeof prop === 'string') {
                    const column = table.columns.find(prop);
                    if (column && !column.isComputed && Object.prototype.hasOwnProperty.call(record, column.columnName)) {
                        return record[column.columnName];
                    }
                }
                const value = Reflect.get(target, prop, target);
                return typeof value === 'function' ? value.bind(target) : value;
            }
        });
        return Boolean(this._predicate(proxy, row, table));
    }

    _validateRecord(row, record) {
        if (!this._test(row, record)) {
            throw new ConstraintViolationError(`Constraint violation: check constraint '${this.constraintName}' failed`);
        }
    }

    _findViolations() {
        return this._table.rows._rows.filter(row => row._current && !this._test(row, row._current));
    }
}

module.exports = CheckConstraint;
