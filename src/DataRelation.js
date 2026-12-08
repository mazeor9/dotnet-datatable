'use strict';

const PropertyCollection = require('./core/PropertyCollection');
const KeyIndex = require('./core/KeyIndex');
const DataTypes = require('./core/DataTypes');
const { normalizeRowVersion } = require('./enums');
const { InvalidConstraintError, SchemaMismatchError } = require('./errors');

/**
 * DataRelation (System.Data.DataRelation): a parent/child relationship between two
 * tables of the same DataSet, through one or more matching columns.
 *
 *   new DataRelation(name, parentColumn(s), childColumn(s), createConstraints = true)
 *
 * When `createConstraints` is true (the .NET default) adding the relation to a DataSet
 * creates a UniqueConstraint on the parent columns and a ForeignKeyConstraint (named
 * after the relation) on the child columns.
 */
class DataRelation {
    constructor(relationName, parentColumns, childColumns, createConstraints = true) {
        this._relationName = relationName === null || relationName === undefined ? '' : String(relationName);
        this._parentColumns = Array.isArray(parentColumns) ? [...parentColumns] : [parentColumns];
        this._childColumns = Array.isArray(childColumns) ? [...childColumns] : [childColumns];
        this._createConstraints = createConstraints !== false;
        this._nested = false;
        this._dataSet = null;
        this._parentKeyConstraint = null;
        this._childKeyConstraint = null;
        this.extendedProperties = new PropertyCollection();

        const all = [...this._parentColumns, ...this._childColumns];
        if (this._parentColumns.length === 0 || this._parentColumns.length !== this._childColumns.length) {
            throw new SchemaMismatchError('DataRelation requires the same (non-zero) number of parent and child columns.');
        }
        if (all.some(column => !column || typeof column !== 'object' || !column.table)) {
            throw new SchemaMismatchError('DataRelation columns must be DataColumn instances that belong to a table.');
        }
        const parentTable = this._parentColumns[0].table;
        const childTable = this._childColumns[0].table;
        if (this._parentColumns.some(column => column.table !== parentTable) || this._childColumns.some(column => column.table !== childTable)) {
            throw new InvalidConstraintError('All parent (and all child) columns of a relation must belong to the same table.');
        }
        if (parentTable === childTable && this._parentColumns.every((column, i) => column === this._childColumns[i])) {
            throw new InvalidConstraintError('A relation cannot be created between a column and itself.');
        }
        for (let i = 0; i < this._parentColumns.length; i++) {
            if (!DataTypes.areCompatible(this._parentColumns[i].dataType, this._childColumns[i].dataType)) {
                throw new InvalidConstraintError(
                    `Parent column '${this._parentColumns[i].columnName}' and child column '${this._childColumns[i].columnName}' don't have type-matching columns.`
                );
            }
        }
    }

    get relationName() {
        return this._relationName;
    }

    set relationName(value) {
        const name = value === null || value === undefined ? '' : String(value);
        if (name === this._relationName) return;
        if (this._dataSet) {
            this._dataSet.relations._rename(this, name);
        } else {
            this._relationName = name;
        }
    }

    get parentColumns() {
        return [...this._parentColumns];
    }

    get childColumns() {
        return [...this._childColumns];
    }

    /** First parent column (2.x single-column API). */
    get parentColumn() {
        return this._parentColumns[0];
    }

    /** First child column (2.x single-column API). */
    get childColumn() {
        return this._childColumns[0];
    }

    get parentTable() {
        return this._parentColumns[0].table;
    }

    get childTable() {
        return this._childColumns[0].table;
    }

    get dataSet() {
        return this._dataSet;
    }

    /** The UniqueConstraint on the parent columns (null when no constraints were created). */
    get parentKeyConstraint() {
        return this._parentKeyConstraint;
    }

    /** The ForeignKeyConstraint on the child columns (null when no constraints were created). */
    get childKeyConstraint() {
        return this._childKeyConstraint;
    }

    /** Child rows are nested inside the parent element when writing XML. */
    get nested() {
        return this._nested;
    }

    set nested(value) {
        this._nested = value === true;
    }

    /** Called by DataRelationCollection.add(). */
    _attach(dataSet) {
        const parentTable = this.parentTable;
        const childTable = this.childTable;
        if (parentTable.dataSet !== dataSet || childTable.dataSet !== dataSet) {
            throw new InvalidConstraintError('Cannot create a relation between tables in different DataSets.');
        }
        this._dataSet = dataSet;
        if (!this._createConstraints) {
            this._parentKeyConstraint = parentTable.constraints._findUnique(this._parentColumns);
            return;
        }
        const UniqueConstraint = require('./constraints/UniqueConstraint');
        const ForeignKeyConstraint = require('./constraints/ForeignKeyConstraint');
        let createdUnique = null;
        try {
            let unique = parentTable.constraints._findUnique(this._parentColumns);
            if (!unique) {
                unique = new UniqueConstraint(this._parentColumns);
                parentTable.constraints.add(unique);
                createdUnique = unique;
            }
            this._parentKeyConstraint = unique;

            let fk = childTable.constraints._foreignKeys().find(item =>
                item._relation === null
                && item._columns.length === this._childColumns.length
                && item._columns.every((column, i) => column === this._childColumns[i])
                && item._relatedColumns.every((column, i) => column === this._parentColumns[i]));
            if (!fk) {
                const name = childTable.constraints.contains(this._relationName) ? '' : this._relationName;
                fk = new ForeignKeyConstraint(name, this._parentColumns, this._childColumns);
                childTable.constraints.add(fk);
            }
            fk._relation = this;
            this._childKeyConstraint = fk;
        } catch (error) {
            if (createdUnique) parentTable.constraints._removeInternal(createdUnique);
            this._dataSet = null;
            this._parentKeyConstraint = null;
            throw error;
        }
    }

    /** Called by DataRelationCollection.remove(). The constraints stay in place, like .NET. */
    _detach() {
        if (this._childKeyConstraint) {
            this._childKeyConstraint._relation = null;
        }
        this._dataSet = null;
    }

    _keyOf(row, columns, version) {
        const resolved = version === 'default' ? row._displayRecordVersion() : version;
        return columns.map(column => row._readValue(column, resolved));
    }

    /**
     * Child rows of a parent row (DataRow.GetChildRows).
     * version 'default'/'current': non-deleted children matching the parent's current key.
     * version 'original': children whose Original version matches the parent's Original key.
     */
    getChildRows(parentRow, version = 'default') {
        if (!parentRow) return [];
        const v = normalizeRowVersion(version);
        if (v === 'original') {
            if (!parentRow.hasVersion('original')) return [];
            const key = this._keyOf(parentRow, this._parentColumns, 'original');
            if (key.some(value => value === null || value === undefined)) return [];
            return this.childTable.rows._rows.filter(child => child._original && this._childColumns.every((column, i) =>
                DataTypes.equals(child._original[column.columnName], key[i], { caseSensitive: this.childTable.caseSensitive })));
        }
        const key = this._keyOf(parentRow, this._parentColumns, v === 'proposed' && parentRow.hasVersion('proposed') ? 'proposed' : 'default');
        return KeyIndex.lookup(this.childTable, this._childColumns, key);
    }

    /** Parent row of a child row (DataRow.GetParentRow), or null. */
    getParentRow(childRow, version = 'default') {
        return this.getParentRows(childRow, version)[0] || null;
    }

    /** Parent rows of a child row (DataRow.GetParentRows). */
    getParentRows(childRow, version = 'default') {
        if (!childRow) return [];
        const v = normalizeRowVersion(version);
        if (v === 'original') {
            if (!childRow.hasVersion('original')) return [];
            const key = this._keyOf(childRow, this._childColumns, 'original');
            if (key.some(value => value === null || value === undefined)) return [];
            return this.parentTable.rows._rows.filter(parent => parent._original && this._parentColumns.every((column, i) =>
                DataTypes.equals(parent._original[column.columnName], key[i], { caseSensitive: this.parentTable.caseSensitive })));
        }
        const key = this._keyOf(childRow, this._childColumns, v === 'proposed' && childRow.hasVersion('proposed') ? 'proposed' : 'default');
        return KeyIndex.lookup(this.parentTable, this._parentColumns, key);
    }

    /** True when the child row references the parent row (2.x helper). */
    isValid(parentRow, childRow) {
        if (!parentRow || !childRow) return false;
        const parentKey = this._keyOf(parentRow, this._parentColumns, 'default');
        const childKey = this._keyOf(childRow, this._childColumns, 'default');
        return parentKey.every((value, i) => value !== null && value !== undefined
            && DataTypes.equals(value, childKey[i], { caseSensitive: this.childTable.caseSensitive }));
    }

    toString() {
        return this.relationName;
    }

    toJSON() {
        return {
            relationName: this.relationName,
            parentTable: this.parentTable.tableName,
            parentColumns: this._parentColumns.map(column => column.columnName),
            childTable: this.childTable.tableName,
            childColumns: this._childColumns.map(column => column.columnName),
            nested: this._nested
        };
    }
}

module.exports = DataRelation;
