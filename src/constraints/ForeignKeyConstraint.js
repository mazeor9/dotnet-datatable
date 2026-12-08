'use strict';

const Constraint = require('./Constraint');
const KeyIndex = require('../core/KeyIndex');
const DataTypes = require('../core/DataTypes');
const { Rule, AcceptRejectRule } = require('../enums');
const { InvalidConstraintError, SchemaMismatchError } = require('../errors');

/**
 * ForeignKeyConstraint (System.Data.ForeignKeyConstraint).
 *
 * Lives in the *child* table's `constraints`. `relatedColumns` are the parent (key)
 * columns, `columns` the child (foreign key) columns. Defaults follow .NET:
 * DeleteRule = UpdateRule = Cascade, AcceptRejectRule = None.
 *
 *   new ForeignKeyConstraint(parentColumn(s), childColumn(s))
 *   new ForeignKeyConstraint(name, parentColumn(s), childColumn(s))
 */
class ForeignKeyConstraint extends Constraint {
    constructor(nameOrParentColumns, parentOrChildColumns, childColumns) {
        let name = '';
        let parent = nameOrParentColumns;
        let child = parentOrChildColumns;
        if (typeof nameOrParentColumns === 'string' || nameOrParentColumns === null) {
            name = nameOrParentColumns || '';
            parent = parentOrChildColumns;
            child = childColumns;
        }
        super(name);
        this._relatedColumns = Array.isArray(parent) ? [...parent] : [parent];
        this._columns = Array.isArray(child) ? [...child] : [child];
        if (this._relatedColumns.length === 0 || this._relatedColumns.length !== this._columns.length) {
            throw new SchemaMismatchError('ForeignKeyConstraint requires the same (non-zero) number of parent and child columns.');
        }
        if ([...this._relatedColumns, ...this._columns].some(column => !column || typeof column !== 'object' || !column.table)) {
            throw new SchemaMismatchError('ForeignKeyConstraint columns must be DataColumn instances that belong to a table.');
        }
        const parentTable = this._relatedColumns[0].table;
        const childTable = this._columns[0].table;
        if (this._relatedColumns.some(c => c.table !== parentTable) || this._columns.some(c => c.table !== childTable)) {
            throw new InvalidConstraintError('All parent (and all child) columns must belong to the same table.');
        }
        for (let i = 0; i < this._columns.length; i++) {
            if (!DataTypes.areCompatible(this._relatedColumns[i].dataType, this._columns[i].dataType)) {
                throw new InvalidConstraintError(
                    `Parent column '${this._relatedColumns[i].columnName}' and child column '${this._columns[i].columnName}' don't have type-matching columns.`
                );
            }
        }
        this._deleteRule = Rule.Cascade;
        this._updateRule = Rule.Cascade;
        this._acceptRejectRule = AcceptRejectRule.None;
        this._relation = null;
    }

    /** Child (foreign key) columns. */
    get columns() {
        return [...this._columns];
    }

    /** Parent (referenced) columns. */
    get relatedColumns() {
        return [...this._relatedColumns];
    }

    get relatedTable() {
        return this._relatedColumns[0].table;
    }

    get deleteRule() {
        return this._deleteRule;
    }

    set deleteRule(value) {
        this._deleteRule = normalizeRule(value);
    }

    get updateRule() {
        return this._updateRule;
    }

    set updateRule(value) {
        this._updateRule = normalizeRule(value);
    }

    get acceptRejectRule() {
        return this._acceptRejectRule;
    }

    set acceptRejectRule(value) {
        this._acceptRejectRule = AcceptRejectRule.normalize(value);
    }

    _attach(table) {
        if (this._columns[0].table !== table) {
            throw new InvalidConstraintError(`ForeignKeyConstraint '${this.constraintName}' must be added to the child table '${this._columns[0].table.tableName}'.`);
        }
        const parentTable = this.relatedTable;
        if (table.dataSet !== parentTable.dataSet) {
            throw new InvalidConstraintError('Parent and child tables of a ForeignKeyConstraint must belong to the same DataSet.');
        }
        if (!parentTable.constraints._findUnique(this._relatedColumns)) {
            const UniqueConstraint = require('./UniqueConstraint');
            parentTable.constraints.add(new UniqueConstraint(this._relatedColumns));
        }
        super._attach(table);
        if (table._shouldEnforceConstraints()) {
            const violations = this._findViolations();
            if (violations.length > 0) {
                super._detach();
                throw new InvalidConstraintError(
                    `This constraint cannot be enabled as not all values have corresponding parent values (ForeignKeyConstraint '${this.constraintName}').`
                );
            }
        }
        parentTable._referencingForeignKeys.add(this);
    }

    _detach() {
        this.relatedTable._referencingForeignKeys.delete(this);
        super._detach();
    }

    _childKey(record) {
        return this._columns.map(column => (record ? record[column.columnName] : undefined));
    }

    _parentKey(record) {
        return this._relatedColumns.map(column => (record ? record[column.columnName] : undefined));
    }

    /** Finds the parent row of a child record (null when not found, undefined when the key contains nulls). */
    _findParent(childRecord) {
        const values = this._childKey(childRecord);
        if (values.some(value => value === null || value === undefined)) {
            return undefined;
        }
        const parentTable = this.relatedTable;
        const unique = parentTable.constraints._findUnique(this._relatedColumns);
        if (unique) {
            const ordered = unique.columns.map(column => values[this._relatedColumns.indexOf(column)]);
            return unique._find(ordered);
        }
        return KeyIndex.lookup(parentTable, this._relatedColumns, values)[0] || null;
    }

    /** Current (non-deleted) child rows referencing the given parent record. */
    _findChildren(parentRecord) {
        const values = this._parentKey(parentRecord);
        if (values.some(value => value === null || value === undefined)) {
            return [];
        }
        return KeyIndex.lookup(this.table, this._columns, values);
    }

    _validateRecord(row, record) {
        const parent = this._findParent(record);
        if (parent === null) {
            const values = this._childKey(record).map(String).join(', ');
            throw new InvalidConstraintError(
                `ForeignKeyConstraint ${this.constraintName} requires the child key values (${values}) to exist in the parent table '${this.relatedTable.tableName}'.`
            );
        }
    }

    _findViolations() {
        const violations = [];
        for (const row of this.table.rows._rows) {
            if (row._current && this._findParent(row._current) === null) {
                violations.push(row);
            }
        }
        return violations;
    }
}

function normalizeRule(value) {
    const text = String(value ?? 'Cascade').replace(/[\s_-]+/g, '').toLowerCase();
    if (text === 'restrict' || text === 'noaction' || text === 'none') return Rule.None;
    return Rule.normalize(value);
}

ForeignKeyConstraint.normalizeRule = normalizeRule;

module.exports = ForeignKeyConstraint;
