'use strict';

const DataTypes = require('./core/DataTypes');
const DataRowState = require('./enums/DataRowState');
const { DataRowAction, normalizeRowVersion } = require('./enums');
const { DebugTableSerializer, NodeInspectFormatter } = require('./debug');
const {
    ColumnNotFoundError,
    ConstraintViolationError,
    DeletedRowInaccessibleError,
    InvalidRowStateError,
    ReadOnlyColumnError,
    RowNotInTableError,
    SchemaMismatchError,
    VersionNotFoundError
} = require('./errors');

/**
 * DataRow (System.Data.DataRow).
 *
 * Internally a row owns up to three value records, exactly like ADO.NET:
 *  - `_original`  the Original version (null for Added / Detached rows)
 *  - `_current`   the Current version  (null for Deleted / Detached rows)
 *  - `_proposed`  the Proposed version (during BeginEdit, or the values of a Detached row)
 * An Unchanged row shares the same object for Original and Current. The RowState is
 * derived from the records, never stored.
 *
 * Every row created by `table.newRow()` also exposes its columns as properties:
 * `row.Name` / `row.Name = 'x'` (like a strongly typed DataRow), unless the name
 * collides with a DataRow member.
 */
class DataRow {
    /**
     * @param {DataTable} table
     * @param {string} [_initialState] ignored (kept for 2.x signature compatibility)
     * @param {boolean} [skipDefaults=false] internal: do not create the default record
     */
    constructor(table, _initialState = undefined, skipDefaults = false) {
        this._table = table;
        this._original = null;
        this._current = null;
        this._proposed = skipDefaults || !table ? null : table._createDefaultRecord();
        this._inEdit = false;
        this._rowError = '';
        this._columnErrors = null;
        this._rowId = -1;
    }

    // ---- state ---------------------------------------------------------------

    get table() {
        return this._table;
    }

    /** DataRowState (derived from the internal records). */
    get rowState() {
        const current = this._current;
        if (current === null) {
            return this._original === null ? DataRowState.DETACHED : DataRowState.DELETED;
        }
        if (this._original === null) {
            return DataRowState.ADDED;
        }
        return this._original === current ? DataRowState.UNCHANGED : DataRowState.MODIFIED;
    }

    getRowState() {
        return this.rowState;
    }

    hasChanges() {
        return DataRowState.isChanged(this.rowState);
    }

    _records() {
        const records = [];
        if (this._original) records.push(this._original);
        if (this._current && this._current !== this._original) records.push(this._current);
        if (this._proposed && this._proposed !== this._current && this._proposed !== this._original) records.push(this._proposed);
        return records;
    }

    _isDetached() {
        return this._current === null && this._original === null;
    }

    _getRecord(version) {
        switch (normalizeRowVersion(version)) {
            case 'original':
                if (!this._original) {
                    throw new VersionNotFoundError('There is no Original data to access.');
                }
                return this._original;
            case 'current':
                if (!this._current) {
                    if (this._original) {
                        throw new DeletedRowInaccessibleError('Deleted row information cannot be accessed through the row.');
                    }
                    throw new VersionNotFoundError('There is no Current data to access.');
                }
                return this._current;
            case 'proposed':
                if (this._proposed && (this._inEdit || this._isDetached())) {
                    return this._proposed;
                }
                throw new VersionNotFoundError('There is no Proposed data to access.');
            default:
                if (this._proposed && (this._inEdit || this._isDetached())) {
                    return this._proposed;
                }
                if (this._current) {
                    return this._current;
                }
                if (this._original) {
                    throw new DeletedRowInaccessibleError('Deleted row information cannot be accessed through the row.');
                }
                throw new RowNotInTableError('This row has been removed from a table and does not have any data.');
        }
    }

    /** Reads a column value at a version. Expression columns are evaluated. */
    _readValue(column, version = 'default', stack = null) {
        if (column.isComputed) {
            return column._evaluate(this, version, stack);
        }
        const value = this._getRecord(version)[column._columnName];
        return value === undefined ? null : value;
    }

    /** Values used for display / serialization: Original for Deleted rows, otherwise Default. */
    _displayRecordVersion() {
        return this._current === null && this._original !== null ? 'original' : 'default';
    }

    _resolveColumn(columnOrName) {
        try {
            return this._table.columns.get(columnOrName);
        } catch (error) {
            throw new ColumnNotFoundError(`Column '${columnOrName && columnOrName.columnName ? columnOrName.columnName : columnOrName}' does not exist`);
        }
    }

    // ---- value access ----------------------------------------------------------

    /**
     * Gets a value (DataRow[column, version]).
     * @param {string|number|DataColumn} column
     * @param {'original'|'current'|'proposed'|'default'} [version]
     */
    get(column, version = undefined) {
        return this._readValue(this._resolveColumn(column), version);
    }

    /** .NET indexer alias: item(column[, version]). */
    item(column, version = undefined) {
        return this.get(column, version);
    }

    /** DataRowExtensions.Field<T>(). */
    field(column, version = undefined) {
        return this.get(column, version);
    }

    /** DataRowExtensions.SetField(). */
    setField(column, value) {
        this.set(column, value);
        return this;
    }

    /** Values of all columns in ordinal order (DataRow.ItemArray). */
    get itemArray() {
        const version = this._displayRecordVersion();
        return this._table.columns.toArray().map(column => this._readValue(column, version));
    }

    set itemArray(values) {
        if (!Array.isArray(values)) {
            throw new TypeError('itemArray expects an array of values.');
        }
        const columns = this._table.columns.toArray();
        if (values.length > columns.length) {
            throw new SchemaMismatchError(`Input array is longer than the number of columns in this table.`);
        }
        const attached = !this._isDetached();
        const startedEdit = attached && !this._inEdit;
        if (startedEdit) this.beginEdit();
        try {
            values.forEach((value, i) => {
                if (value === undefined) return;
                const column = columns[i];
                if (column.isComputed) {
                    if (value !== null) throw new ReadOnlyColumnError(`Column '${column.columnName}' is read-only`);
                    return;
                }
                this.set(column, value);
            });
            if (startedEdit) this.endEdit();
        } catch (error) {
            if (startedEdit) this.cancelEdit();
            throw error;
        }
    }

    isNull(column, version = undefined) {
        const value = this.get(column, version);
        return value === null || value === undefined;
    }

    hasVersion(version) {
        switch (normalizeRowVersion(version)) {
            case 'original':
                return this._original !== null;
            case 'current':
                return this._current !== null;
            case 'proposed':
                return this._proposed !== null && (this._inEdit || this._isDetached());
            default:
                return this._original !== null || this._current !== null || this._proposed !== null;
        }
    }

    /**
     * Sets a value (DataRow[column] = value). Outside BeginEdit the change is validated
     * and committed immediately; inside BeginEdit it goes to the Proposed version.
     */
    set(columnName, value) {
        const table = this._table;
        const column = this._resolveColumn(columnName);
        const name = column._columnName;
        const state = this.rowState;

        if (state === DataRowState.DELETED) {
            throw new DeletedRowInaccessibleError('Cannot set values on a DELETED row');
        }
        if (column.isComputed) {
            throw new ReadOnlyColumnError(`Column '${name}' is read-only`);
        }

        let coerced = column._coerce(value);
        const detached = state === DataRowState.DETACHED;
        const toProposed = detached || this._inEdit;
        if (detached && !this._proposed) {
            this._proposed = table._createDefaultRecord();
        }
        const target = toProposed ? this._proposed : this._current;
        const previous = target[name] === undefined ? null : target[name];

        if (column.readOnly && !detached && !table._suspendReadOnly) {
            if (!DataTypes.equals(previous, coerced)) {
                throw new ReadOnlyColumnError(`Column '${name}' is read-only`);
            }
            return;
        }

        if (DataTypes.equals(previous, coerced) && (previous === null) === (coerced === null || coerced === undefined)) {
            return;
        }

        if (table._hasListeners('columnChanging') && table._eventsEnabled()) {
            const args = { row: this, column, columnName: name, proposedValue: coerced, oldValue: previous };
            table._emit('columnChanging', args);
            if (args.proposedValue !== coerced) {
                coerced = column._coerce(args.proposedValue);
            }
        }

        if (column.maxLength !== null && coerced !== null && coerced !== undefined && typeof coerced === 'string' && coerced.length > column.maxLength) {
            throw new ConstraintViolationError(
                `Cannot set column '${name}'. The value violates the MaxLength limit of this column (${column.maxLength}).`
            );
        }

        if (toProposed) {
            this._proposed[name] = coerced === undefined ? null : coerced;
            if (!detached) {
                table._notifyChanged();
            }
        } else {
            const proposed = { ...this._current, [name]: coerced === undefined ? null : coerced };
            table._commitRowChange(this, proposed, DataRowAction.Change, column);
        }

        if (table._hasListeners('columnChanged') && table._eventsEnabled()) {
            table._emit('columnChanged', { row: this, column, columnName: name, proposedValue: coerced, value: coerced, oldValue: previous });
        }
    }

    // ---- editing -----------------------------------------------------------------

    beginEdit() {
        const state = this.rowState;
        if (state === DataRowState.DELETED) {
            throw new DeletedRowInaccessibleError('Cannot edit a DELETED row');
        }
        if (this._inEdit) {
            return this;
        }
        if (state !== DataRowState.DETACHED) {
            this._proposed = { ...this._current };
        }
        this._inEdit = true;
        return this;
    }

    endEdit() {
        if (!this._inEdit) {
            return this;
        }
        if (this._isDetached()) {
            this._inEdit = false;
            return this;
        }
        const proposed = this._proposed;
        const current = this._current;
        const changed = this._table.columns.toArray().some(column =>
            !column.isComputed && !DataTypes.equals(current[column._columnName], proposed[column._columnName]));
        this._inEdit = false;
        this._proposed = null;
        if (!changed) {
            return this;
        }
        try {
            this._table._commitRowChange(this, proposed, DataRowAction.Change, null);
        } catch (error) {
            this._inEdit = true;
            this._proposed = proposed;
            throw error;
        }
        return this;
    }

    cancelEdit() {
        if (!this._inEdit) {
            return this;
        }
        this._inEdit = false;
        if (!this._isDetached()) {
            this._proposed = null;
            this._table._notifyChanged();
        }
        return this;
    }

    /** True while the row is between BeginEdit and EndEdit/CancelEdit. */
    get isEditing() {
        return this._inEdit;
    }

    // ---- state management ----------------------------------------------------------

    acceptChanges() {
        this._table._acceptRow(this);
    }

    rejectChanges() {
        this._table._rejectRow(this);
    }

    delete() {
        this._table._deleteRow(this);
    }

    /** Marks an Unchanged row as Added (DataRow.SetAdded). */
    setAdded() {
        if (this.rowState !== DataRowState.UNCHANGED) {
            throw new InvalidRowStateError('SetAdded and SetModified can only be called on DataRows with Unchanged DataRowState.');
        }
        this._original = null;
        this._table._notifyChanged();
    }

    /** Marks an Unchanged row as Modified (DataRow.SetModified). */
    setModified() {
        if (this.rowState !== DataRowState.UNCHANGED) {
            throw new InvalidRowStateError('SetAdded and SetModified can only be called on DataRows with Unchanged DataRowState.');
        }
        this._current = { ...this._original };
        this._table._notifyChanged();
    }

    // ---- errors --------------------------------------------------------------------

    get rowError() {
        return this._rowError;
    }

    set rowError(value) {
        this._rowError = value === null || value === undefined ? '' : String(value);
    }

    get hasErrors() {
        return this._rowError !== '' || (this._columnErrors !== null && this._columnErrors.size > 0);
    }

    setColumnError(column, error) {
        const name = this._resolveColumn(column).columnName;
        if (error === null || error === undefined || error === '') {
            if (this._columnErrors) this._columnErrors.delete(name);
            return;
        }
        if (!this._columnErrors) this._columnErrors = new Map();
        this._columnErrors.set(name, String(error));
    }

    getColumnError(column) {
        const name = this._resolveColumn(column).columnName;
        return (this._columnErrors && this._columnErrors.get(name)) || '';
    }

    /** @returns {DataColumn[]} */
    getColumnsInError() {
        if (!this._columnErrors) return [];
        return [...this._columnErrors.keys()].map(name => this._table.columns.get(name));
    }

    clearErrors() {
        this._rowError = '';
        this._columnErrors = null;
    }

    // ---- relations -----------------------------------------------------------------

    _resolveRelation(relation, direction) {
        if (relation && typeof relation === 'object') {
            return relation;
        }
        const table = this._table;
        const relations = direction === 'child' ? table.childRelations : table.parentRelations;
        if (relation === null || relation === undefined) {
            if (relations.length !== 1) {
                throw new SchemaMismatchError(`A relation name is required: table '${table.tableName}' has ${relations.length} ${direction} relations.`);
            }
            return relations[0];
        }
        const found = relations.find(rel => rel.relationName.toLowerCase() === String(relation).toLowerCase());
        if (!found) {
            throw new SchemaMismatchError(`Relation '${relation}' does not exist as a ${direction} relation of table '${table.tableName}'.`);
        }
        return found;
    }

    /** DataRow.GetChildRows(relation[, version]) */
    getChildRows(relation, version = undefined) {
        return this._resolveRelation(relation, 'child').getChildRows(this, version);
    }

    /** DataRow.GetParentRow(relation[, version]) */
    getParentRow(relation = undefined, version = undefined) {
        return this._resolveRelation(relation, 'parent').getParentRow(this, version);
    }

    /** DataRow.GetParentRows(relation[, version]) */
    getParentRows(relation = undefined, version = undefined) {
        return this._resolveRelation(relation, 'parent').getParentRows(this, version);
    }

    /** DataRow.SetParentRow(parentRow[, relation]) */
    setParentRow(parentRow, relation = undefined) {
        let rel;
        if (relation === undefined || relation === null) {
            const candidates = this._table.parentRelations.filter(r => !parentRow || r.parentTable === parentRow._table);
            if (candidates.length !== 1) {
                throw new SchemaMismatchError('A relation is required to call setParentRow() when the tables have zero or several relations.');
            }
            rel = candidates[0];
        } else {
            rel = this._resolveRelation(relation, 'parent');
        }
        const startedEdit = !this._isDetached() && !this._inEdit;
        if (startedEdit) this.beginEdit();
        try {
            rel.childColumns.forEach((childColumn, i) => {
                this.set(childColumn, parentRow ? parentRow.get(rel.parentColumns[i]) : null);
            });
            if (startedEdit) this.endEdit();
        } catch (error) {
            if (startedEdit) this.cancelEdit();
            throw error;
        }
    }

    // ---- conversion ------------------------------------------------------------------

    /** Plain object with every column value (Original values for Deleted rows). */
    toObject(version = undefined) {
        const resolved = version === undefined ? this._displayRecordVersion() : version;
        const output = {};
        for (const column of this._table.columns) {
            output[column._columnName] = this._readValue(column, resolved);
        }
        return output;
    }

    toJSON() {
        return this.toObject();
    }

    toString() {
        try {
            return JSON.stringify(this.toObject(), DataTypes.jsonReplacer);
        } catch (_) {
            return '[DataRow]';
        }
    }

    get currentValues() {
        if (this._current) return { ...this._current };
        if (this._isDetached() && this._proposed) return { ...this._proposed };
        return null;
    }

    get originalValues() {
        return this._original ? { ...this._original } : null;
    }

    get proposedValues() {
        return this._proposed && (this._inEdit || this._isDetached()) ? { ...this._proposed } : null;
    }

    /** @deprecated internal 2.x field, kept read-only for compatibility. */
    get _values() {
        return this._current || this._proposed || this._original || {};
    }

    toDebugView() {
        return DebugTableSerializer.rowToDebugView(this);
    }

    [NodeInspectFormatter.customInspectSymbol]() {
        return NodeInspectFormatter.inspectDataRow(this);
    }
}

/** Names that typed column accessors must never shadow. */
DataRow.RESERVED_NAMES = new Set([
    ...Object.getOwnPropertyNames(DataRow.prototype),
    ...Object.getOwnPropertyNames(Object.prototype),
    '_table', '_original', '_current', '_proposed', '_inEdit', '_rowError', '_columnErrors', '_rowId', '_values', 'then'
]);

module.exports = DataRow;
