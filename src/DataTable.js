'use strict';

const EventEmitter = require('./core/EventEmitter');
const PropertyCollection = require('./core/PropertyCollection');
const DataTypes = require('./core/DataTypes');
const changeCounter = require('./core/changeCounter');
const rowSelector = require('./core/rowSelector');
const KeyIndex = require('./core/KeyIndex');
const DataColumnCollection = require('./collections/DataColumnCollection');
const DataRowCollection = require('./collections/DataRowCollection');
const ConstraintCollection = require('./collections/ConstraintCollection');
const DataColumn = require('./DataColumn');
const DataRow = require('./DataRow');
const UniqueConstraint = require('./constraints/UniqueConstraint');
const CheckConstraint = require('./constraints/CheckConstraint');
const DataRowState = require('./enums/DataRowState');
const {
    DataRowAction,
    DataViewRowState,
    LoadOption,
    MissingSchemaAction,
    Rule,
    AcceptRejectRule,
    SerializationFormat,
    normalizeRowStates
} = require('./enums');
const { DataExpression } = require('./expression/DataExpression');
const {
    DebugFormatter,
    DebugPreview,
    DebugSchemaSerializer,
    DebugTableSerializer,
    NodeInspectFormatter
} = require('./debug');
const {
    ConstraintViolationError,
    DeletedRowInaccessibleError,
    InvalidConstraintError,
    NoNullAllowedError,
    RowNotInTableError,
    SchemaMismatchError
} = require('./errors');

/**
 * DataTable (System.Data.DataTable).
 *
 * Events (subscribe with `table.on(name, handler)`):
 *   columnChanging / columnChanged  { row, column, columnName, proposedValue, oldValue }
 *   rowChanging / rowChanged        { row, action }   (action: DataRowAction)
 *   rowDeleting / rowDeleted        { row, action: 'Delete' }
 *   tableNewRow                     { row }
 *   tableClearing / tableCleared    { table }
 *   initialized                     { table }
 *   columnAdded / columnRemoved, rowAdding / rowAdded, rowRemoving / rowRemoved (2.x)
 * Throwing inside a "-ing" handler cancels the operation.
 */
class DataTable extends EventEmitter {
    /**
     * @param {string} [tableName='']
     * @param {string} [tableNamespace='']
     */
    constructor(tableName = '', tableNamespace = '') {
        super();
        this._tableName = tableName === null || tableName === undefined ? '' : String(tableName);
        this._namespace = tableNamespace || null;
        this.prefix = '';
        this._caseSensitive = null;
        this._locale = null;
        this.displayExpression = '';
        this.minimumCapacity = 50;
        this.remotingFormat = SerializationFormat.Xml;
        this.extendedProperties = new PropertyCollection();
        this._dataSet = null;
        this._inLoad = 0;
        this._suspendEnforce = 0;
        this._suspendReadOnly = false;
        this._suspendExpressionValidation = 0;
        this._initializing = false;
        this._version = 0;
        this._indexEpoch = 0;
        this._nextRowId = 0;
        this._defaultView = null;
        this._referencingForeignKeys = new Set();
        this._createTypedClasses();

        this.rows = new DataRowCollection(this);
        this.columns = new DataColumnCollection(this);
        this.constraints = new ConstraintCollection(this);
    }

    // =====================================================================
    // Properties
    // =====================================================================

    get tableName() {
        return this._tableName;
    }

    set tableName(value) {
        const name = value === null || value === undefined ? '' : String(value);
        if (name === this._tableName) {
            return;
        }
        if (this._dataSet) {
            this._dataSet.tables._rename(this, name);
        } else {
            this._tableName = name;
        }
    }

    get namespace() {
        if (this._namespace !== null) return this._namespace;
        return this._dataSet ? this._dataSet.namespace : '';
    }

    set namespace(value) {
        this._namespace = value === null || value === undefined ? null : String(value);
    }

    /** String comparisons (Select, Compute, unique keys, sort). Inherits from the DataSet unless set. */
    get caseSensitive() {
        if (this._caseSensitive !== null) return this._caseSensitive;
        return this._dataSet ? this._dataSet.caseSensitive === true : false;
    }

    set caseSensitive(value) {
        const previous = this.caseSensitive;
        this._caseSensitive = value === true;
        if (previous !== this.caseSensitive) {
            this._onCaseSensitiveChanged();
        }
    }

    _onCaseSensitiveChanged() {
        this._invalidateIndexes();
        this.columns._rebuildNameIndex();
        for (const constraint of this.constraints._uniques()) {
            constraint._rebuild();
        }
        this._notifyChanged();
    }

    /** Locale (BCP 47 tag) used for string comparisons. Inherits from the DataSet unless set. */
    get locale() {
        if (this._locale !== null) return this._locale;
        return this._dataSet ? this._dataSet.locale : undefined;
    }

    set locale(value) {
        this._locale = value === null || value === undefined || value === '' ? null : String(value);
        this._notifyChanged();
    }

    get dataSet() {
        return this._dataSet;
    }

    /** Primary key columns (DataTable.PrimaryKey). Accepts DataColumn[] or column names. */
    get primaryKey() {
        return this._primaryKeyColumns();
    }

    set primaryKey(columns) {
        this._setPrimaryKey(columns);
    }

    /** Relations where this table is the parent. */
    get childRelations() {
        return this._dataSet ? this._dataSet.relations._list.filter(relation => relation.parentTable === this) : [];
    }

    /** Relations where this table is the child. */
    get parentRelations() {
        return this._dataSet ? this._dataSet.relations._list.filter(relation => relation.childTable === this) : [];
    }

    get hasErrors() {
        return this.rows._rows.some(row => row.hasErrors);
    }

    get isInitialized() {
        return !this._initializing;
    }

    /** The default DataView of the table (always the same instance, like .NET). */
    get defaultView() {
        if (!this._defaultView) {
            const DataView = require('./DataView');
            this._defaultView = new DataView(this);
        }
        return this._defaultView;
    }

    // =====================================================================
    // Infrastructure
    // =====================================================================

    _createTypedClasses() {
        const DataRowView = require('./DataRowView');
        const label = String(this._tableName || 'Data').replace(/[^A-Za-z0-9_$]/g, '_') || 'Data';
        class TypedDataRow extends DataRow {}
        class TypedDataRowView extends DataRowView {}
        Object.defineProperty(TypedDataRow, 'name', { value: `${label}Row` });
        Object.defineProperty(TypedDataRowView, 'name', { value: `${label}RowView` });
        this._RowClass = TypedDataRow;
        this._RowViewClass = TypedDataRowView;
    }

    _installAccessor(column) {
        const name = column.columnName;
        const DataRowView = require('./DataRowView');
        if (!DataRow.RESERVED_NAMES.has(name)) {
            Object.defineProperty(this._RowClass.prototype, name, {
                configurable: true,
                enumerable: false,
                get() {
                    return this._readValue(column, this._displayRecordVersion());
                },
                set(value) {
                    this.set(column, value);
                }
            });
        }
        if (!DataRowView.RESERVED_NAMES.has(name)) {
            Object.defineProperty(this._RowViewClass.prototype, name, {
                configurable: true,
                enumerable: false,
                get() {
                    return this.get(column);
                },
                set(value) {
                    this.set(column, value);
                }
            });
        }
    }

    _removeAccessor(name) {
        if (Object.prototype.hasOwnProperty.call(this._RowClass.prototype, name)) {
            delete this._RowClass.prototype[name];
        }
        if (Object.prototype.hasOwnProperty.call(this._RowViewClass.prototype, name)) {
            delete this._RowViewClass.prototype[name];
        }
    }

    _notifyChanged() {
        this._version += 1;
        changeCounter.bump();
        if (this._events && this._events.has('_changed')) {
            this.emit('_changed', this);
        }
    }

    /** Drops the lookup indexes (after changes that bypass _indexReplace, e.g. schema changes). */
    _invalidateIndexes() {
        this._indexEpoch += 1;
    }

    _eventsEnabled() {
        return this._inLoad === 0;
    }

    _emit(eventName, payload) {
        if (this._inLoad > 0) {
            return;
        }
        this.emit(eventName, payload);
    }

    _shouldEnforceConstraints() {
        if (this._inLoad > 0 || this._suspendEnforce > 0) {
            return false;
        }
        if (this._dataSet && this._dataSet.enforceConstraints === false) {
            return false;
        }
        return true;
    }

    _createDefaultRecord() {
        const record = {};
        for (const column of this.columns._list) {
            if (!column.isComputed) {
                record[column._columnName] = column._createDefaultValue();
            }
        }
        return record;
    }

    /** Rows that have a Current version (not Deleted / Detached). */
    _currentRows() {
        return this.rows._rows.filter(row => row._current !== null);
    }

    _primaryKeyColumns() {
        const pk = this.constraints._primaryKey();
        return pk ? pk.columns : [];
    }

    _setPrimaryKey(columns) {
        const list = columns === null || columns === undefined ? [] : (Array.isArray(columns) ? columns : [columns]);
        const resolved = list.map(column => this.columns.get(column));
        const current = this.constraints._primaryKey();

        if (resolved.length === 0) {
            if (current) {
                if (this.constraints.canRemove(current)) {
                    this.constraints._removeInternal(current);
                } else {
                    current.isPrimaryKey = false;
                }
                this._notifyChanged();
            }
            return;
        }
        if (current && current.columns.length === resolved.length && current.columns.every((column, i) => column === resolved[i])) {
            return;
        }
        if (resolved.some(column => column.isComputed)) {
            throw new InvalidConstraintError('Cannot use an expression column in a primary key.');
        }

        const existing = this.constraints._findUnique(resolved);
        if (existing && existing !== current) {
            if (this._shouldEnforceConstraints()) {
                for (const row of this.rows._rows) {
                    if (row._current && resolved.some(column => row._current[column._columnName] === null || row._current[column._columnName] === undefined)) {
                        throw new ConstraintViolationError(`Primary key '${resolved.map(c => c.columnName).join(',')}' cannot contain null values`);
                    }
                }
            }
            if (current) {
                if (this.constraints.canRemove(current)) this.constraints._removeInternal(current);
                else current.isPrimaryKey = false;
            }
            existing.isPrimaryKey = true;
            existing._columns = resolved;
            existing._rebuild();
            for (const column of resolved) column._allowNull = false;
            this._notifyChanged();
            return;
        }

        if (current && !this.constraints.canRemove(current)) {
            current.isPrimaryKey = false;
        }
        const constraint = new UniqueConstraint(resolved, true);
        this.constraints.add(constraint);
    }

    _trackAutoIncrement(record) {
        if (!record) return;
        for (const column of this.columns._list) {
            if (column._autoIncrement) {
                column._trackAutoIncrement(record[column._columnName]);
            }
        }
    }

    // ---- validation & indexes ----------------------------------------------------

    _validateRecord(row, record) {
        for (const column of this.columns._list) {
            if (!column._allowNull && !column.isComputed) {
                const value = record[column._columnName];
                if (value === null || value === undefined) {
                    throw new NoNullAllowedError(`Column '${column._columnName}' does not allow null values`);
                }
            }
        }
        for (const constraint of this.constraints._list) {
            constraint._validateRecord(row, record);
        }
    }

    _indexReplace(row, oldRecord, newRecord) {
        const uniques = this.constraints._list;
        for (const constraint of uniques) {
            if (constraint instanceof UniqueConstraint) {
                if (oldRecord) constraint._remove(row, oldRecord);
                if (newRecord) constraint._add(row, newRecord);
            }
        }
        KeyIndex.update(this, row, oldRecord, newRecord);
    }

    /** Renumbers the row ids after the physical order of the rows changed (in-place sorts). */
    _renumberRows() {
        this.rows._rows.forEach((row, i) => { row._rowId = i + 1; });
        this._nextRowId = this.rows._rows.length;
    }

    /**
     * Replaces the records of a row (validation, index maintenance, events).
     * The single choke point used by load / merge / import / reject.
     */
    _setRecords(row, original, current, action = DataRowAction.Change) {
        const enforce = this._shouldEnforceConstraints();
        if (this._eventsEnabled() && this._hasListeners('rowChanging')) {
            this._emit('rowChanging', { row, action });
        }
        if (enforce && current && current !== row._current) {
            this._validateRecord(row, current);
        }
        if (row._current !== current) {
            this._indexReplace(row, row._current, current);
        }
        row._original = original;
        row._current = current;
        this._trackAutoIncrement(current);
        this._notifyChanged();
        this._emit('rowChanged', { row, action });
    }

    _attachRow(row, current, original, index, action = DataRowAction.Add, validate = true) {
        const enforce = validate && this._shouldEnforceConstraints();
        if (this._eventsEnabled()) {
            if (action === DataRowAction.Add) this._emit('rowAdding', { row });
            this._emit('rowChanging', { row, action });
        }
        if (enforce && current) {
            this._validateRecord(row, current);
        }
        row._proposed = null;
        row._inEdit = false;
        row._current = current;
        row._original = original;
        const list = this.rows._rows;
        if (index === undefined || index >= list.length) list.push(row);
        else list.splice(index, 0, row);
        this._nextRowId += 1;
        row._rowId = this._nextRowId;
        if (current) this._indexReplace(row, null, current);
        this._trackAutoIncrement(current);
        this._trackAutoIncrement(original);
        this._notifyChanged();
        if (this._eventsEnabled()) {
            this._emit('rowChanged', { row, action });
            if (action === DataRowAction.Add) this._emit('rowAdded', { row });
        }
        return row;
    }

    _addRow(row, index) {
        const record = row._proposed || this._createDefaultRecord();
        return this._attachRow(row, record, null, index, DataRowAction.Add, true);
    }

    /** Physically removes a row: it becomes Detached (its last values stay readable). */
    _detachRow(row) {
        const list = this.rows._rows;
        const index = list.indexOf(row);
        if (index === -1) return;
        this._emit('rowRemoving', { row });
        if (row._current) this._indexReplace(row, row._current, null);
        list.splice(index, 1);
        const last = row._current || row._original || row._proposed;
        row._proposed = last ? { ...last } : null;
        row._current = null;
        row._original = null;
        row._inEdit = false;
        this._notifyChanged();
        this._emit('rowRemoved', { row });
    }

    /** DataRowCollection.Remove semantics: Delete() + AcceptChanges(). */
    _removeRow(row) {
        if (row.rowState === DataRowState.DETACHED) return;
        if (row.rowState !== DataRowState.DELETED) {
            this._deleteRow(row);
        }
        if (row.rowState === DataRowState.DELETED) {
            this._detachRow(row);
        }
    }

    _commitRowChange(row, proposed, action, _column) {
        const enforce = this._shouldEnforceConstraints();
        if (this._eventsEnabled() && this._hasListeners('rowChanging')) {
            this._emit('rowChanging', { row, action, proposedValues: proposed });
        }
        const old = row._current;
        if (enforce) {
            this._validateRecord(row, proposed);
        }
        const cascades = enforce && this._referencingForeignKeys.size > 0
            ? this._collectUpdateCascades(old, proposed)
            : null;

        this._indexReplace(row, old, proposed);
        row._current = proposed;
        this._trackAutoIncrement(proposed);
        this._notifyChanged();

        if (cascades && cascades.length > 0) {
            try {
                for (const cascade of cascades) {
                    for (const child of cascade.children) {
                        if (!child._current) continue;
                        const next = { ...child._current };
                        cascade.fk._columns.forEach((column, i) => { next[column._columnName] = cascade.values[i]; });
                        child._table._commitRowChange(child, next, DataRowAction.Change, null);
                    }
                }
            } catch (error) {
                this._indexReplace(row, proposed, old);
                row._current = old;
                this._notifyChanged();
                throw error;
            }
        }
        if (this._eventsEnabled()) {
            this._emit('rowChanged', { row, action });
        }
    }

    _collectUpdateCascades(oldRecord, newRecord) {
        const cascades = [];
        for (const fk of this._referencingForeignKeys) {
            const oldKey = fk._parentKey(oldRecord);
            const newKey = fk._parentKey(newRecord);
            if (oldKey.every((value, i) => DataTypes.equals(value, newKey[i], { caseSensitive: true }))) {
                continue;
            }
            const children = fk._findChildren(oldRecord).filter(child => child._current);
            if (children.length === 0) {
                continue;
            }
            switch (fk.updateRule) {
                case Rule.None:
                    throw new InvalidConstraintError(
                        `Cannot make this change because constraints are enforced on relation ${fk.constraintName}, and changing this value will strand child rows.`
                    );
                case Rule.SetNull:
                    cascades.push({ fk, children, values: fk._columns.map(() => null) });
                    break;
                case Rule.SetDefault:
                    cascades.push({ fk, children, values: fk._columns.map(column => (typeof column.defaultValue === 'function' ? column.defaultValue() : column.defaultValue)) });
                    break;
                default:
                    cascades.push({ fk, children, values: newKey });
                    break;
            }
        }
        return cascades;
    }

    _deleteRow(row) {
        const state = row.rowState;
        if (state === DataRowState.DETACHED) {
            throw new RowNotInTableError('Cannot delete a DETACHED row (it does not belong to a table).');
        }
        if (state === DataRowState.DELETED) {
            return;
        }
        this._emit('rowDeleting', { row, action: DataRowAction.Delete });
        if (row._inEdit) {
            row.cancelEdit();
        }

        if (this._shouldEnforceConstraints() && this._referencingForeignKeys.size > 0) {
            for (const fk of this._referencingForeignKeys) {
                const children = fk._findChildren(row._current).filter(child => child !== row && child._current);
                if (children.length === 0) continue;
                switch (fk.deleteRule) {
                    case Rule.None:
                        throw new InvalidConstraintError(
                            `Cannot delete this row because constraints are enforced on relation ${fk.constraintName}, and deleting this row will strand child rows.`
                        );
                    case Rule.SetNull:
                    case Rule.SetDefault:
                        for (const child of children) {
                            const next = { ...child._current };
                            for (const column of fk._columns) {
                                next[column._columnName] = fk.deleteRule === Rule.SetNull
                                    ? null
                                    : (typeof column.defaultValue === 'function' ? column.defaultValue() : column.defaultValue);
                            }
                            child._table._commitRowChange(child, next, DataRowAction.Change, null);
                        }
                        break;
                    default:
                        for (const child of children) {
                            if (child._current) child._table._deleteRow(child);
                        }
                        break;
                }
            }
        }

        if (state === DataRowState.ADDED) {
            this._detachRow(row);
        } else {
            this._indexReplace(row, row._current, null);
            row._current = null;
            this._notifyChanged();
        }
        this._emit('rowDeleted', { row, action: DataRowAction.Delete });
    }

    _cascadeAcceptReject(row, keyRecord, method) {
        for (const fk of this._referencingForeignKeys) {
            if (fk.acceptRejectRule !== AcceptRejectRule.Cascade) continue;
            const key = fk._parentKey(keyRecord);
            if (key.some(value => value === null || value === undefined)) continue;
            for (const child of [...fk.table.rows._rows]) {
                const childRecord = child._current || child._original;
                if (!childRecord || child === row) continue;
                const childKey = fk._childKey(childRecord);
                if (childKey.every((value, i) => DataTypes.equals(value, key[i])) && child.hasChanges()) {
                    child[method]();
                }
            }
        }
    }

    _acceptRow(row) {
        const state = row.rowState;
        if (state === DataRowState.DETACHED) {
            throw new RowNotInTableError('Cannot accept changes on a DETACHED row');
        }
        if (row._inEdit) {
            row.endEdit();
        }
        const keyRecord = row._current || row._original;
        if (state !== DataRowState.UNCHANGED) {
            this._emit('rowChanging', { row, action: DataRowAction.Commit });
            if (state === DataRowState.DELETED) {
                this._detachRow(row);
            } else {
                row._original = row._current;
                this._notifyChanged();
            }
            this._emit('rowChanged', { row, action: DataRowAction.Commit });
        }
        if (this._referencingForeignKeys.size > 0) {
            this._cascadeAcceptReject(row, keyRecord, 'acceptChanges');
        }
    }

    _rejectRow(row) {
        if (row._inEdit) {
            row.cancelEdit();
        }
        const state = row.rowState;
        if (state === DataRowState.DETACHED || state === DataRowState.UNCHANGED) {
            return;
        }
        const keyRecord = row._current || row._original;
        this._emit('rowChanging', { row, action: DataRowAction.Rollback });
        if (state === DataRowState.ADDED) {
            this._detachRow(row);
        } else {
            if (state === DataRowState.DELETED && this._shouldEnforceConstraints()) {
                for (const constraint of this.constraints._uniques()) {
                    constraint._validateRecord(row, row._original);
                }
            }
            this._indexReplace(row, row._current, row._original);
            row._current = row._original;
            this._notifyChanged();
        }
        this._emit('rowChanged', { row, action: DataRowAction.Rollback });
        if (this._referencingForeignKeys.size > 0) {
            this._cascadeAcceptReject(row, keyRecord, 'rejectChanges');
        }
    }

    /** Validates every row against every constraint (used by EndLoadData / EnforceConstraints). */
    _validateAllRows(setRowErrors = false) {
        let firstError = null;
        for (const row of this.rows._rows) {
            if (!row._current) continue;
            try {
                this._validateRecord(row, row._current);
            } catch (error) {
                if (!firstError) firstError = error;
                if (setRowErrors) row.rowError = error.message;
                else break;
            }
        }
        return firstError;
    }

    // =====================================================================
    // .NET API
    // =====================================================================

    /** Creates a new Detached row with the table schema (DataTable.NewRow). */
    newRow() {
        const row = new this._RowClass(this);
        this._emit('tableNewRow', { row });
        return row;
    }

    acceptChanges() {
        for (const row of [...this.rows._rows]) {
            if (row._inEdit) row.endEdit();
            if (row.rowState !== DataRowState.UNCHANGED) {
                this._acceptRow(row);
            }
        }
    }

    rejectChanges() {
        for (const row of [...this.rows._rows]) {
            if (row._inEdit || row.rowState !== DataRowState.UNCHANGED) {
                this._rejectRow(row);
            }
        }
    }

    beginInit() {
        this._initializing = true;
        this._suspendExpressionValidation += 1;
    }

    endInit() {
        this._initializing = false;
        this._suspendExpressionValidation = Math.max(0, this._suspendExpressionValidation - 1);
        for (const column of this.columns._list) {
            if (column._expression) column._expression.validate(this);
        }
        this._emit('initialized', { table: this });
    }

    /** Turns off notifications, index maintenance and constraints while loading data. */
    beginLoadData() {
        this._inLoad += 1;
        return this;
    }

    /** Re-enables constraints and validates the loaded rows. */
    endLoadData() {
        if (this._inLoad === 0) {
            return this;
        }
        this._inLoad -= 1;
        if (this._inLoad === 0) {
            for (const constraint of this.constraints._uniques()) {
                constraint._rebuild();
            }
            if (this._shouldEnforceConstraints()) {
                const error = this._validateAllRows(false);
                if (error) throw error;
            }
            this._notifyChanged();
        }
        return this;
    }

    /** Removes all rows (DataTable.Clear). */
    clear() {
        if (this._shouldEnforceConstraints()) {
            for (const fk of this._referencingForeignKeys) {
                if (fk.table === this) continue;
                const hasChildren = fk.table.rows._rows.some(child => child._current && fk._findParent(child._current));
                if (hasChildren) {
                    throw new InvalidConstraintError(
                        `Cannot clear table ${this.tableName} because ForeignKeyConstraint ${fk.constraintName} enforces constraints and there are child rows in ${fk.table.tableName}.`
                    );
                }
            }
        }
        this._emit('tableClearing', { table: this });
        for (const row of this.rows._rows) {
            const last = row._current || row._original || row._proposed;
            row._proposed = last ? { ...last } : null;
            row._current = null;
            row._original = null;
            row._inEdit = false;
        }
        this.rows._rows = [];
        this._invalidateIndexes();
        for (const constraint of this.constraints._uniques()) {
            constraint._rebuild();
        }
        this._notifyChanged();
        this._emit('tableCleared', { table: this });
    }

    /** Resets the table: removes rows, constraints, relations and columns (DataTable.Reset). */
    reset() {
        if (this._dataSet) {
            for (const relation of [...this.childRelations, ...this.parentRelations]) {
                this._dataSet.relations.remove(relation);
            }
        }
        this._suspendEnforce += 1;
        try {
            this.clear();
        } finally {
            this._suspendEnforce -= 1;
        }
        for (const constraint of [...this.constraints._list].reverse()) {
            this.constraints._removeInternal(constraint);
        }
        for (const column of [...this.columns._list].reverse()) {
            this.columns.remove(column);
        }
        this._defaultView = null;
    }

    /** Copies the schema only (DataTable.Clone): columns, constraints and properties. */
    clone() {
        const table = new DataTable(this._tableName);
        table._namespace = this._namespace;
        table.prefix = this.prefix;
        table._caseSensitive = this._dataSet ? this.caseSensitive : this._caseSensitive;
        table._locale = this._locale;
        table.displayExpression = this.displayExpression;
        table.minimumCapacity = this.minimumCapacity;
        table.remotingFormat = this.remotingFormat;
        table.extendedProperties = this.extendedProperties.clone();
        table._suspendExpressionValidation += 1;
        try {
            for (const column of this.columns._list) {
                const copy = column.clone();
                table.columns.add(copy);
                copy._autoIncrementCurrent = column._autoIncrementCurrent;
            }
        } finally {
            table._suspendExpressionValidation -= 1;
        }
        for (const constraint of this.constraints._list) {
            if (constraint instanceof UniqueConstraint) {
                table.constraints.add(new UniqueConstraint(constraint.constraintName, constraint.columnNames.map(name => table.columns.get(name)), constraint.isPrimaryKey));
            } else if (constraint instanceof CheckConstraint) {
                table.constraints.add(new CheckConstraint(constraint.constraintName, constraint.expression || constraint._predicate));
            }
        }
        return table;
    }

    /** Copies schema and data, preserving row states and versions (DataTable.Copy). */
    copy() {
        const table = this.clone();
        table._suspendEnforce += 1;
        try {
            for (const row of this.rows._rows) {
                table._importRowInternal(row, false);
            }
        } finally {
            table._suspendEnforce -= 1;
        }
        return table;
    }

    _mapRecordFrom(sourceTable, record) {
        const result = {};
        for (const column of this.columns._list) {
            if (column.isComputed) continue;
            const sourceColumn = sourceTable === this ? column : sourceTable.columns.find(column._columnName);
            if (sourceColumn && !sourceColumn.isComputed && Object.prototype.hasOwnProperty.call(record, sourceColumn._columnName)) {
                const value = record[sourceColumn._columnName];
                result[column._columnName] = value === null || value === undefined
                    ? null
                    : DataTypes.cloneValue(DataTypes.tryCoerce(value, column._dataType));
            } else {
                result[column._columnName] = typeof column._defaultValue === 'function' ? column._defaultValue() : DataTypes.cloneValue(column._defaultValue);
            }
        }
        return result;
    }

    _importRowInternal(source, validate = true) {
        const original = source._original ? this._mapRecordFrom(source._table, source._original) : null;
        const current = source._current
            ? (source._current === source._original ? original : this._mapRecordFrom(source._table, source._current))
            : null;
        if (!original && !current) {
            return null;
        }
        const row = new this._RowClass(this, undefined, true);
        row._rowError = source._rowError;
        if (source._columnErrors) {
            row._columnErrors = new Map([...source._columnErrors].filter(([name]) => this.columns.contains(name)));
        }
        this._attachRow(row, current, original, undefined, DataRowAction.Add, validate);
        return row;
    }

    /**
     * Copies a row (with its versions, state and errors) into this table (DataTable.ImportRow).
     * Detached rows are ignored, like in .NET.
     * @returns {DataRow|null} the imported row
     */
    importRow(row) {
        if (!row || row.rowState === DataRowState.DETACHED) {
            return null;
        }
        return this._importRowInternal(row, true);
    }

    /**
     * Computes an aggregate expression over the rows that pass the filter (DataTable.Compute).
     * @example table.compute('Sum(Total)', "Country = 'IT'")
     */
    compute(expression, filter = null) {
        const rows = this.select(filter);
        return new DataExpression(expression).evaluate({ table: this, rows, row: null });
    }

    /**
     * Returns a copy of the table containing only changed rows, or null (DataTable.GetChanges).
     * @param {string|string[]} [rowStates] e.g. 'Added', ['Added', 'Modified'], 'Added|Deleted'
     * @returns {DataTable|null}
     */
    getChanges(rowStates = null) {
        const rows = this.getChangedRows(rowStates);
        if (rows.length === 0) {
            return null;
        }
        const table = this.clone();
        table._suspendEnforce += 1;
        try {
            for (const row of rows) {
                table._importRowInternal(row, false);
            }
        } finally {
            table._suspendEnforce -= 1;
        }
        return table;
    }

    /** Changed rows as an array (2.x `getChanges()` behavior). */
    getChangedRows(rowStates = null) {
        const states = normalizeRowStates(rowStates);
        return this.rows._rows.filter(row => (states ? states.has(row.rowState) : row.hasChanges()));
    }

    /** Rows with errors (DataTable.GetErrors). */
    getErrors() {
        return this.rows._rows.filter(row => row.hasErrors);
    }

    hasChanges(rowStates = null) {
        return this.getChangedRows(rowStates).length > 0;
    }

    /**
     * Selects rows (DataTable.Select).
     * @param {string|Function|object} [filter] ADO.NET expression, predicate or criteria object
     * @param {string|Function|Array} [sort] e.g. 'Name ASC, Age DESC'
     * @param {number|string} [recordStates=DataViewRowState.CurrentRows]
     * @returns {DataRow[]}
     */
    select(filter = null, sort = null, recordStates = DataViewRowState.CurrentRows) {
        const entries = rowSelector.selectEntries(this, {
            filter: rowSelector.compileFilter(filter, this),
            sorts: rowSelector.parseSort(sort, this),
            rowStateFilter: DataViewRowState.normalize(recordStates)
        });
        return entries.map(entry => entry.row);
    }

    /**
     * Finds or creates a row from values and loads it (DataTable.LoadDataRow).
     * @param {Array|object} values values in column order (undefined = keep / default) or an object
     * @param {boolean|string} [acceptChangesOrLoadOption=true] true = OverwriteChanges, false = Upsert, or a LoadOption
     */
    loadDataRow(values, acceptChangesOrLoadOption = true) {
        const option = typeof acceptChangesOrLoadOption === 'boolean'
            ? (acceptChangesOrLoadOption ? LoadOption.OverwriteChanges : LoadOption.Upsert)
            : LoadOption.normalize(acceptChangesOrLoadOption, LoadOption.OverwriteChanges);
        return this._loadRecord(this._recordFromValues(values), option, null);
    }

    _recordFromValues(values) {
        const record = {};
        if (Array.isArray(values)) {
            const columns = this.columns._list;
            if (values.length > columns.length) {
                throw new SchemaMismatchError('Input array is longer than the number of columns in this table.');
            }
            values.forEach((value, i) => {
                const column = columns[i];
                if (value === undefined || column.isComputed) return;
                record[column._columnName] = column._coerce(value);
            });
            return record;
        }
        for (const [name, value] of Object.entries(values || {})) {
            const column = this.columns.get(name);
            if (value === undefined || column.isComputed) continue;
            record[column._columnName] = column._coerce(value);
        }
        return record;
    }

    _buildOriginalKeyIndex(pk) {
        const map = new Map();
        for (const row of this.rows._rows) {
            if (!row._original || row._original === row._current) continue;
            const values = pk._valuesOf(row._original);
            if (values.some(value => value === null || value === undefined)) continue;
            map.set(DataTypes.keyOfValues(values, this.caseSensitive), row);
        }
        return map;
    }

    _loadRecord(incoming, option, context) {
        const pk = this.constraints._primaryKey();
        let row = null;
        if (pk) {
            const values = pk._valuesOf(incoming);
            if (values.every(value => value !== null && value !== undefined)) {
                const ctx = context || {};
                if (!ctx.originalIndex) ctx.originalIndex = this._buildOriginalKeyIndex(pk);
                const key = DataTypes.keyOfValues(values.map((v, i) => DataTypes.tryCoerce(v, pk._columns[i]._dataType)), this.caseSensitive);
                const byOriginal = ctx.originalIndex.get(key) || null;
                const byCurrent = pk._find(values);
                if (option === LoadOption.Upsert) {
                    row = byCurrent || (byOriginal && !byOriginal._current ? byOriginal : null);
                } else {
                    row = byOriginal || (byCurrent && (!byCurrent._original || byCurrent._original === byCurrent._current) ? byCurrent : null) || byCurrent;
                }
            }
        }

        const mergeInto = (base) => ({ ...(base || this._createDefaultRecord()), ...incoming });

        if (!row || (option === LoadOption.Upsert && row.rowState === DataRowState.DELETED)) {
            const record = mergeInto(null);
            const created = new this._RowClass(this, undefined, true);
            if (option === LoadOption.Upsert) {
                this._attachRow(created, record, null, undefined, DataRowAction.Add, true);
            } else {
                this._attachRow(created, record, record, undefined, DataRowAction.Add, true);
            }
            return created;
        }

        const state = row.rowState;
        if (row._inEdit) row.cancelEdit();
        switch (option) {
            case LoadOption.Upsert: {
                const next = mergeInto(row._current);
                if (state === DataRowState.UNCHANGED) {
                    const changed = this.columns._list.some(column => !column.isComputed && !DataTypes.equals(next[column._columnName], row._original[column._columnName]));
                    if (changed) this._setRecords(row, row._original, next, DataRowAction.Change);
                } else {
                    this._setRecords(row, row._original, next, DataRowAction.Change);
                }
                break;
            }
            case LoadOption.OverwriteChanges: {
                const next = mergeInto(row._current || row._original);
                this._setRecords(row, next, next, DataRowAction.ChangeCurrentAndOriginal);
                break;
            }
            default: { // PreserveChanges
                const original = mergeInto(row._original || row._current);
                if (state === DataRowState.UNCHANGED) {
                    this._setRecords(row, original, original, DataRowAction.ChangeCurrentAndOriginal);
                } else if (state === DataRowState.DELETED) {
                    this._setRecords(row, original, null, DataRowAction.ChangeOriginal);
                } else {
                    this._setRecords(row, original, row._current, DataRowAction.ChangeOriginal);
                }
                break;
            }
        }
        return row;
    }

    /**
     * Loads data from a data reader (DataTable.Load). Accepts a DataTableReader, any
     * IDataReader-like object (read/fieldCount/getName/getValue), another DataTable or an
     * array of plain objects. Columns are created from the reader schema when missing.
     * @param {*} reader
     * @param {string} [loadOption=LoadOption.PreserveChanges]
     * @param {Function} [errorHandler] ({ error, values, table }) => set `continue = true` to skip the row
     */
    load(reader, loadOption = LoadOption.PreserveChanges, errorHandler = null) {
        const option = LoadOption.normalize(loadOption, LoadOption.PreserveChanges);
        const DataTableReader = require('./reader/DataTableReader');
        let source = reader;
        if (source instanceof DataTable) {
            source = source.createDataReader();
        } else if (Array.isArray(source)) {
            source = DataTableReader.fromObjects(source);
        }
        if (!source || typeof source.read !== 'function') {
            throw new SchemaMismatchError('load() expects a DataTableReader, an IDataReader-like object, a DataTable or an array of objects.');
        }

        if (this.columns.count === 0) {
            this._createColumnsFromReader(source);
        }

        const fieldCount = source.fieldCount;
        const mapping = [];
        for (let i = 0; i < fieldCount; i++) {
            const name = source.getName(i);
            let column = this.columns.find(name);
            if (!column) {
                const type = typeof source.getDataTypeName === 'function' ? source.getDataTypeName(i) : 'any';
                column = this.columns.add(name, type);
            }
            mapping.push(column.isComputed ? null : column);
        }

        const context = {};
        this.beginLoadData();
        try {
            while (source.read()) {
                const record = {};
                let values = null;
                try {
                    for (let i = 0; i < fieldCount; i++) {
                        const column = mapping[i];
                        if (!column) continue;
                        const value = source.getValue(i);
                        record[column._columnName] = value === undefined ? null : column._coerce(value);
                    }
                    this._loadRecord(record, option, context);
                } catch (error) {
                    if (typeof errorHandler === 'function') {
                        values = [];
                        for (let i = 0; i < fieldCount; i++) values.push(source.getValue(i));
                        const args = { error, values, table: this, continue: false };
                        errorHandler(args);
                        if (args.continue) continue;
                    }
                    throw error;
                }
            }
        } finally {
            this.endLoadData();
        }
        if (typeof source.nextResult === 'function' && source._autoAdvance !== false) {
            source.nextResult();
        }
        return this;
    }

    _createColumnsFromReader(reader) {
        let schema = null;
        if (typeof reader.getSchemaTable === 'function') {
            schema = reader.getSchemaTable();
        }
        const keyColumns = [];
        for (let i = 0; i < reader.fieldCount; i++) {
            const name = reader.getName(i);
            const info = schema ? schema.rows._rows[i] : null;
            const type = info ? info.get('DataType') : (typeof reader.getDataTypeName === 'function' ? reader.getDataTypeName(i) : 'any');
            const column = this.columns.add(name, type);
            if (info) {
                column.allowNull = info.get('AllowDBNull') !== false;
                if (info.get('IsAutoIncrement') === true) {
                    column.autoIncrement = true;
                    column.autoIncrementSeed = info.get('AutoIncrementSeed') ?? 0;
                    column.autoIncrementStep = info.get('AutoIncrementStep') ?? 1;
                }
                if (info.get('IsReadOnly') === true) column.readOnly = true;
                if (info.get('ColumnSize') > 0 && DataTypes.getType(column.dataType).kind === 'string') column.maxLength = info.get('ColumnSize');
                if (info.get('IsKey') === true) keyColumns.push(column);
                else if (info.get('IsUnique') === true) column.unique = true;
                if (info.get('DefaultValue') !== null && info.get('DefaultValue') !== undefined) column.defaultValue = info.get('DefaultValue');
            }
        }
        if (keyColumns.length > 0) {
            this._setPrimaryKey(keyColumns);
        }
    }

    /**
     * Merges another table into this one (DataTable.Merge), matching rows by primary key.
     *   merge(table)
     *   merge(table, preserveChanges)
     *   merge(table, preserveChanges, missingSchemaAction)
     *   merge(table, { preserveChanges, missingSchemaAction })
     * preserveChanges = false: incoming Current/Original overwrite the existing row.
     * preserveChanges = true : incoming values only overwrite the Original version.
     * @returns {object} merge summary
     */
    merge(sourceTable, preserveChangesOrOptions = false, missingSchemaAction = MissingSchemaAction.Add) {
        if (!(sourceTable instanceof DataTable)) {
            throw new SchemaMismatchError('DataTable.merge() expects a DataTable source');
        }
        let preserveChanges = false;
        let action = missingSchemaAction;
        if (preserveChangesOrOptions && typeof preserveChangesOrOptions === 'object') {
            preserveChanges = preserveChangesOrOptions.preserveChanges === true;
            action = preserveChangesOrOptions.missingSchemaAction ?? MissingSchemaAction.Add;
        } else {
            preserveChanges = preserveChangesOrOptions === true;
        }
        action = MissingSchemaAction.normalize(action, MissingSchemaAction.Add);

        const result = {
            tableName: this.tableName,
            addedColumns: [],
            ignoredColumns: [],
            updatedRows: 0,
            insertedRows: 0,
            preservedRows: 0,
            skippedRows: 0,
            primaryKeyAdded: null
        };

        const run = () => {
            this._mergeSchema(sourceTable, action, result);
            this._mergeRows(sourceTable.rows._rows, preserveChanges, result);
        };

        if (this._dataSet) {
            const previous = this._dataSet.enforceConstraints;
            this._dataSet._enforceConstraints = false;
            try {
                run();
            } finally {
                if (previous) this._dataSet.enforceConstraints = true;
            }
        } else {
            this._suspendEnforce += 1;
            try {
                run();
            } finally {
                this._suspendEnforce -= 1;
            }
            const error = this._validateAllRows(false);
            if (error) throw error;
        }
        return result;
    }

    _raiseMergeFailed(conflict) {
        const args = { table: this, conflict };
        if (this._dataSet && this._dataSet._hasListeners('mergeFailed')) {
            this._dataSet.emit('mergeFailed', args);
            return;
        }
        if (this._hasListeners('mergeFailed')) {
            this.emit('mergeFailed', args);
            return;
        }
        throw new SchemaMismatchError(conflict);
    }

    _mergeSchema(sourceTable, action, result) {
        for (const sourceColumn of sourceTable.columns._list) {
            const target = this.columns.find(sourceColumn.columnName);
            if (!target) {
                if (action === MissingSchemaAction.Add || action === MissingSchemaAction.AddWithKey) {
                    const copy = sourceColumn.clone();
                    this._suspendExpressionValidation += 1;
                    try {
                        this.columns.add(copy);
                    } finally {
                        this._suspendExpressionValidation -= 1;
                    }
                    result.addedColumns.push(sourceColumn.columnName);
                } else if (action === MissingSchemaAction.Ignore) {
                    result.ignoredColumns.push(sourceColumn.columnName);
                } else {
                    throw new SchemaMismatchError(`Column '${sourceColumn.columnName}' does not exist in target table '${this.tableName}'`);
                }
                continue;
            }
            if (!DataTypes.areCompatible(target.dataType, sourceColumn.dataType)) {
                this._raiseMergeFailed(
                    `<target>.${target.columnName} and <source>.${sourceColumn.columnName} have conflicting properties: DataType property mismatch (target '${target.dataType}', source '${sourceColumn.dataType}').`
                );
            }
        }

        const targetPk = this.getPrimaryKey();
        const sourcePk = sourceTable.getPrimaryKey();
        if (targetPk.length > 0 && sourcePk.length > 0) {
            const same = targetPk.length === sourcePk.length && targetPk.every((name, i) => name.toLowerCase() === sourcePk[i].toLowerCase());
            if (!same) {
                this._raiseMergeFailed(`<target>.PrimaryKey and <source>.PrimaryKey have different columns ('${targetPk.join(',')}' vs '${sourcePk.join(',')}').`);
            }
        } else if (targetPk.length === 0 && sourcePk.length > 0 && action !== MissingSchemaAction.Ignore && action !== MissingSchemaAction.Error) {
            const missing = sourcePk.filter(name => !this.columns.contains(name));
            if (missing.length > 0) {
                throw new SchemaMismatchError(`Cannot add primary key because columns are missing: ${missing.join(', ')}`);
            }
            this.setPrimaryKey(sourcePk);
            result.primaryKeyAdded = this.getPrimaryKey();
        }
        if (this.getPrimaryKey().length > 0) {
            const missingInSource = this.getPrimaryKey().filter(name => !sourceTable.columns.contains(name));
            if (missingInSource.length > 0) {
                throw new SchemaMismatchError(`Source table '${sourceTable.tableName}' is missing primary key columns: ${missingInSource.join(', ')}`);
            }
        }
    }

    _mergeRows(sourceRows, preserveChanges, result) {
        const pk = this.constraints._primaryKey();
        const context = {};
        const recordsEqual = (a, b) => this.columns._list.every(column =>
            column.isComputed || DataTypes.equals(a[column._columnName], b[column._columnName]));

        for (const source of sourceRows) {
            const sourceTable = source._table;
            const sourceOriginal = source._original ? this._mapSourceValues(sourceTable, source._original) : null;
            const sourceCurrent = source._current
                ? (source._current === source._original ? sourceOriginal : this._mapSourceValues(sourceTable, source._current))
                : null;
            if (!sourceOriginal && !sourceCurrent) {
                result.skippedRows++;
                continue;
            }

            let target = null;
            if (pk) {
                const keyRecord = sourceCurrent || sourceOriginal;
                const values = pk._valuesOf(keyRecord);
                if (values.some(value => value === null || value === undefined)) {
                    throw new ConstraintViolationError(`Primary key '${pk.columnNames.join(',')}' cannot contain null values`);
                }
                if (!context.originalIndex) context.originalIndex = this._buildOriginalKeyIndex(pk);
                target = pk._find(values) || context.originalIndex.get(DataTypes.keyOfValues(values, this.caseSensitive)) || null;
                if (sourceOriginal && sourceCurrent && sourceOriginal !== sourceCurrent && !target) {
                    const originalValues = pk._valuesOf(sourceOriginal);
                    target = pk._find(originalValues) || context.originalIndex.get(DataTypes.keyOfValues(originalValues, this.caseSensitive)) || null;
                }
            }

            if (!target) {
                const original = sourceOriginal ? { ...this._createDefaultRecordNoAutoIncrement(), ...sourceOriginal } : null;
                const current = sourceCurrent
                    ? (sourceCurrent === sourceOriginal ? original : { ...this._createDefaultRecordNoAutoIncrement(), ...sourceCurrent })
                    : null;
                const row = new this._RowClass(this, undefined, true);
                this._attachRow(row, current, original, undefined, DataRowAction.Add, false);
                result.insertedRows++;
                continue;
            }

            if (target._inEdit) target.cancelEdit();
            const targetBase = target._current || target._original;
            let newOriginal = sourceOriginal ? { ...(target._original || targetBase), ...sourceOriginal } : target._original;
            let newCurrent;
            if (!preserveChanges) {
                newCurrent = sourceCurrent ? { ...(target._current || targetBase), ...sourceCurrent } : null;
                if (sourceCurrent && sourceCurrent === sourceOriginal) {
                    newOriginal = newCurrent;
                }
            } else {
                newCurrent = target._current
                    ? (target._current === target._original ? { ...target._current } : target._current)
                    : null;
                result.preservedRows++;
            }
            if (newOriginal && newCurrent && newOriginal !== newCurrent && recordsEqual(newOriginal, newCurrent)) {
                newCurrent = newOriginal;
            }
            this._setRecords(target, newOriginal, newCurrent, DataRowAction.ChangeCurrentAndOriginal);
            result.updatedRows++;
        }
    }

    _mapSourceValues(sourceTable, record) {
        const result = {};
        for (const column of this.columns._list) {
            if (column.isComputed) continue;
            const sourceColumn = sourceTable.columns.find(column._columnName);
            if (sourceColumn && !sourceColumn.isComputed && Object.prototype.hasOwnProperty.call(record, sourceColumn._columnName)) {
                const value = record[sourceColumn._columnName];
                result[column._columnName] = value === null || value === undefined ? null : DataTypes.cloneValue(DataTypes.tryCoerce(value, column._dataType));
            }
        }
        return result;
    }

    _createDefaultRecordNoAutoIncrement() {
        const record = {};
        for (const column of this.columns._list) {
            if (!column.isComputed) {
                record[column._columnName] = column._autoIncrement ? null : (typeof column._defaultValue === 'function' ? column._defaultValue() : DataTypes.cloneValue(column._defaultValue));
            }
        }
        return record;
    }

    /** Returns a forward-only reader over the rows (DataTable.CreateDataReader). */
    createDataReader() {
        const DataTableReader = require('./reader/DataTableReader');
        return new DataTableReader([this]);
    }

    // ---- XML -------------------------------------------------------------------------

    /** XML representation of the data (like DataSet.GetXml for a single table). */
    getXml(mode = undefined) {
        return require('./xml/XmlSerializer').writeTableXml(this, { mode, declaration: false });
    }

    /**
     * Writes the table as XML (DataTable.WriteXml).
     * @param {string|Function|object} [target] file path, write callback / stream, or omitted to return the string
     * @param {string|object} [modeOrOptions] XmlWriteMode or { mode, writeHierarchy }
     * @returns {string} the XML document
     */
    writeXml(target = undefined, modeOrOptions = undefined) {
        const xml = require('./xml/XmlSerializer');
        return xml.output(xml.writeTableXml(this, xml.normalizeWriteOptions(target, modeOrOptions)), target);
    }

    /** XSD schema of the table (DataTable.WriteXmlSchema). */
    writeXmlSchema(target = undefined, options = {}) {
        const xml = require('./xml/XmlSerializer');
        return xml.output(xml.writeTableSchema(this, options), target);
    }

    getXmlSchema() {
        return require('./xml/XmlSerializer').writeTableSchema(this, {});
    }

    /** Reads XML data (and inline schema) into the table (DataTable.ReadXml). */
    readXml(source, mode = undefined) {
        return require('./xml/XmlSerializer').readTableXml(this, source, mode);
    }

    /** Reads an XSD schema into the table (DataTable.ReadXmlSchema). */
    readXmlSchema(source) {
        return require('./xml/XmlSerializer').readTableSchema(this, source);
    }

    // ---- LINQ to DataSet ----------------------------------------------------------------

    /** Returns an Enumerable (LINQ-style) over the non-deleted rows (DataTableExtensions.AsEnumerable). */
    asEnumerable() {
        const Enumerable = require('./linq/Enumerable');
        return Enumerable.from(() => this.rows._rows.filter(row => row._current !== null || row._isDetached()));
    }

    /** Creates a new DataView over the table (DataTableExtensions.AsDataView). */
    asDataView() {
        const DataView = require('./DataView');
        return new DataView(this);
    }

    toString() {
        return this.displayExpression ? `${this.tableName} + ${this.displayExpression}` : this.tableName;
    }

    // =====================================================================
    // 2.x API (extensions kept for compatibility)
    // =====================================================================

    addColumn(columnName, dataType = null, options = undefined) {
        return this.columns.add(columnName, dataType, options);
    }

    removeColumn(columnName) {
        this.columns.remove(columnName);
    }

    columnExists(columnName) {
        return this.columns.contains(columnName);
    }

    addRow(values) {
        return this.rows.add(values);
    }

    removeRow(index) {
        this.rows.removeAt(index);
    }

    deleteRow(index) {
        const row = this.rows._rows[index];
        if (row) {
            row.delete();
        }
    }

    setPrimaryKey(columnNames) {
        this._setPrimaryKey(columnNames);
    }

    /** @returns {string[]} primary key column names */
    getPrimaryKey() {
        return this._primaryKeyColumns().map(column => column.columnName);
    }

    /** Finds a row by primary key (DataRowCollection.Find). */
    find(key) {
        return this.rows.find(key);
    }

    findByPrimaryKey(key) {
        return this.find(key);
    }

    addUniqueConstraint(columns, name = undefined) {
        const list = (Array.isArray(columns) ? columns : [columns]).map(column => this.columns.get(column));
        if (list.length === 0) {
            throw new SchemaMismatchError('UniqueConstraint requires at least one column.');
        }
        const constraint = new UniqueConstraint(name || '', list);
        this.constraints.add(constraint);
        return constraint;
    }

    getUniqueConstraints() {
        return this.constraints._uniques();
    }

    addCheckConstraint(predicate, name = undefined) {
        let fn = predicate;
        let constraintName = name;
        if (typeof predicate === 'string' && (typeof name === 'function' || (typeof name === 'string' && /[<>=]|\bAND\b|\bOR\b/i.test(name)))) {
            fn = name;
            constraintName = predicate;
        }
        if (typeof fn !== 'function' && typeof fn !== 'string') {
            throw new SchemaMismatchError('CheckConstraint predicate must be a function or an expression string.');
        }
        const constraint = new CheckConstraint(constraintName || '', fn);
        this.constraints.add(constraint);
        return constraint;
    }

    getCheckConstraints() {
        return this.constraints._checks();
    }

    static fromObjects(objects, options = {}) {
        const DataTableLoader = require('./mapping/DataTableLoader');
        const table = new DataTable(options.tableName || options.name || '');
        if (options.caseSensitive !== undefined) {
            table.caseSensitive = options.caseSensitive === true;
        }
        table.beginLoadData();
        try {
            DataTableLoader.load(table, objects, {
                ...options,
                clearBeforeLoad: false,
                rowState: options.rowState || DataRowState.UNCHANGED,
                preserveOriginalValues: options.preserveOriginalValues !== false
            });
        } finally {
            table.endLoadData();
        }
        return table;
    }

    static fromRows(rows, options = {}) {
        return DataTable.fromObjects(rows, options);
    }

    static fromRecords(records, options = {}) {
        return DataTable.fromObjects(records, options);
    }

    static fromQueryResult(queryResult, options = {}) {
        const QueryResultMapper = require('./mapping/QueryResultMapper');
        const mapped = QueryResultMapper.map(queryResult, options);
        return DataTable.fromRows(mapped.rows, {
            ...options,
            provider: options.provider || mapped.provider,
            columnMetadata: options.columnMetadata || mapped.fields,
            rowState: options.rowState || DataRowState.UNCHANGED
        });
    }

    /** 2.x alias of select(filter, sort, rowState). */
    selectRows(filterExpression = null, sortExpression = null, rowStateFilter = null) {
        return this.select(filterExpression, sortExpression, rowStateFilter === null ? DataViewRowState.CurrentRows : rowStateFilter);
    }

    join(otherTable, options = {}) {
        if (!(otherTable instanceof DataTable)) {
            throw new SchemaMismatchError('join() requires a DataTable.');
        }
        const type = String(options.type || 'inner').toLowerCase();
        const leftKey = options.leftKey || options.on;
        const rightKey = options.rightKey || options.on;
        if (!leftKey || !rightKey) {
            throw new SchemaMismatchError('join() requires leftKey/rightKey (or on).');
        }
        const keyFn = (key) => {
            if (typeof key === 'function') return key;
            const keys = Array.isArray(key) ? key : [key];
            return (row) => DataTypes.keyOfValues(keys.map(name => row.get(name)), this.caseSensitive);
        };
        const leftSelector = keyFn(leftKey);
        const rightSelector = keyFn(rightKey);
        const select = typeof options.select === 'function'
            ? options.select
            : (left, right) => ({ ...(left ? left.toObject() : {}), ...(right ? right.toObject() : {}) });

        const index = new Map();
        const matched = new Set();
        for (const row of otherTable._currentRows()) {
            const key = String(typeof rightKey === 'function' ? DataTypes.keyOf(rightSelector(row)) : rightSelector(row));
            if (!index.has(key)) index.set(key, []);
            index.get(key).push(row);
        }

        const output = [];
        for (const left of this._currentRows()) {
            const key = String(typeof leftKey === 'function' ? DataTypes.keyOf(leftSelector(left)) : leftSelector(left));
            const matches = index.get(key) || [];
            if (matches.length === 0) {
                if (type === 'left' || type === 'full' || type === 'outer') output.push(select(left, null));
                continue;
            }
            for (const right of matches) {
                matched.add(right);
                output.push(select(left, right));
            }
        }
        if (type === 'right' || type === 'full' || type === 'outer') {
            for (const right of otherTable._currentRows()) {
                if (!matched.has(right)) output.push(select(null, right));
            }
        }

        return DataTable.fromObjects(output, {
            tableName: options.tableName || `${this.tableName}_join_${otherTable.tableName}`,
            primaryKey: options.primaryKey,
            caseSensitive: options.caseSensitive ?? this.caseSensitive,
            columns: output.length === 0 ? [] : undefined
        });
    }

    groupBy(keys, aggregations = {}) {
        const keyColumns = Array.isArray(keys) ? keys : [keys];
        const groups = new Map();
        for (const row of this._currentRows()) {
            const keyValues = keyColumns.map(key => (typeof key === 'function' ? key(row) : row.get(key)));
            const key = DataTypes.keyOfValues(keyValues, this.caseSensitive);
            if (!groups.has(key)) {
                const base = {};
                keyColumns.forEach((column, i) => {
                    base[typeof column === 'string' ? column : `key${i + 1}`] = keyValues[i];
                });
                groups.set(key, { base, rows: [] });
            }
            groups.get(key).rows.push(row);
        }

        const result = [];
        for (const group of groups.values()) {
            const out = { ...group.base };
            for (const [outName, def] of Object.entries(aggregations)) {
                if (typeof def === 'string') {
                    out[outName] = new DataExpression(def).evaluate({ table: this, rows: group.rows, row: null });
                    continue;
                }
                if (typeof def === 'function') {
                    out[outName] = def(group.rows);
                    continue;
                }
                const fn = String(def.fn || def.function || def.aggregate || 'count').toUpperCase();
                const column = def.column || def.arg || '*';
                const expression = column === '*' ? 'COUNT(*)' : `${fn}([${String(column).replace(/]/g, '\\]')}])`;
                if (!['COUNT', 'SUM', 'AVG', 'MIN', 'MAX', 'STDEV', 'VAR'].includes(fn)) {
                    throw new SchemaMismatchError(`Unsupported aggregate '${fn}' in groupBy()`);
                }
                out[outName] = new DataExpression(column === '*' && fn === 'COUNT' ? 'COUNT(*)' : expression).evaluate({ table: this, rows: group.rows, row: null });
            }
            result.push(out);
        }
        return result;
    }

    distinct(columns) {
        const list = Array.isArray(columns) ? columns : [columns];
        const DataView = require('./DataView');
        const view = new DataView(this);
        const table = view.toTable(`${this.tableName}_distinct`, true, ...list.map(column => this.columns.get(column).columnName));
        if (list.length === this.columns.count) {
            const pk = this.getPrimaryKey();
            if (pk.length > 0) table.setPrimaryKey(pk);
        }
        return table;
    }

    union(otherTable, options = {}) {
        if (!(otherTable instanceof DataTable)) {
            throw new SchemaMismatchError('union() requires a DataTable.');
        }
        for (const column of this.columns._list) {
            if (!otherTable.columnExists(column.columnName)) {
                throw new SchemaMismatchError(`union() schema mismatch: missing column '${column.columnName}'`);
            }
        }
        const table = this.clone();
        table.tableName = options.tableName || `${this.tableName}_union_${otherTable.tableName}`;
        if (options.caseSensitive !== undefined) table.caseSensitive = options.caseSensitive;
        if (options.primaryKey !== undefined) table.setPrimaryKey(options.primaryKey);
        table.beginLoadData();
        try {
            for (const row of [...this._currentRows(), ...otherTable._currentRows()]) {
                const record = table._mapRecordFrom(row._table, row._current);
                const created = new table._RowClass(table, undefined, true);
                table._attachRow(created, record, record, undefined, DataRowAction.Add, false);
            }
        } finally {
            table.endLoadData();
        }
        return table;
    }

    /** In-place sort of the rows collection (extension). Null values sort last. */
    sort(columnNameOrComparer, order = 'asc') {
        if (typeof columnNameOrComparer === 'function') {
            this.rows._rows.sort(columnNameOrComparer);
        } else {
            const column = this.columns.get(columnNameOrComparer);
            const desc = /^desc/i.test(String(order));
            this.rows._rows.sort((a, b) => compareNullsLast(
                a._readValue(column, a._displayRecordVersion()),
                b._readValue(column, b._displayRecordVersion()),
                desc,
                this
            ));
        }
        this._renumberRows();
        this._notifyChanged();
        return this;
    }

    sortBy(expression) {
        this.rows._rows.sort((a, b) => compareNullsLast(expression(a), expression(b), false, this));
        this._renumberRows();
        this._notifyChanged();
        return this;
    }

    sortMultiple(...sortCriteria) {
        const criteria = sortCriteria.map(({ column, order = 'asc' }) => ({ column: this.columns.get(column), desc: /^desc/i.test(order) }));
        this.rows._rows.sort((a, b) => {
            for (const { column, desc } of criteria) {
                const result = compareNullsLast(
                    a._readValue(column, a._displayRecordVersion()),
                    b._readValue(column, b._displayRecordVersion()),
                    desc,
                    this
                );
                if (result !== 0) return result;
            }
            return 0;
        });
        this._renumberRows();
        this._notifyChanged();
        return this;
    }

    *[Symbol.iterator]() {
        yield* this.rows._rows;
    }

    /** Rows (non-deleted) matching a predicate or a criteria object ({ age: { $gt: 18 } }). */
    findRows(criteria) {
        const filter = rowSelector.compileFilter(criteria, this);
        return this._currentRows().filter(row => !filter || filter(row, 'current'));
    }

    findOne(criteria) {
        const filter = rowSelector.compileFilter(criteria, this);
        return this._currentRows().find(row => !filter || filter(row, 'current')) || null;
    }

    loadFromQuery(queryResults) {
        if (!Array.isArray(queryResults) || queryResults.length === 0) {
            return this;
        }
        return this.loadRows(queryResults, {
            clearBeforeLoad: true,
            inferSchema: true,
            autoCreateColumns: true,
            rowState: DataRowState.UNCHANGED,
            preserveOriginalValues: true
        });
    }

    async loadFromQueryAsync(queryPromise) {
        return this.loadFromQuery(await queryPromise);
    }

    loadRows(rows, options = {}) {
        const DataTableLoader = require('./mapping/DataTableLoader');
        this.beginLoadData();
        try {
            return DataTableLoader.load(this, rows, options);
        } finally {
            this.endLoadData();
        }
    }

    /**
     * Upserts plain objects by primary key (extension).
     * markModified = false: rows end Unchanged (OverwriteChanges); true: rows end Modified (Upsert).
     */
    mergeRows(rows, options = {}) {
        const DataTableLoader = require('./mapping/DataTableLoader');
        const primaryKey = normalizeList(options.primaryKey || this.getPrimaryKey());
        if (primaryKey.length === 0) {
            throw new SchemaMismatchError('mergeRows() requires a primary key.');
        }
        for (const name of primaryKey) {
            if (!this.columnExists(name)) {
                throw new SchemaMismatchError(`Missing primary key column: "${name}"`);
            }
        }
        if (normalizeList(this.getPrimaryKey()).join('|').toLowerCase() !== primaryKey.join('|').toLowerCase()) {
            this.setPrimaryKey(primaryKey);
        }

        const opts = {
            updateExisting: options.updateExisting !== false,
            addMissing: options.addMissing !== false,
            markModified: options.markModified === true,
            autoCreateColumns: options.autoCreateColumns === true,
            strict: options.strict === true,
            convertTypes: options.convertTypes !== false,
            validateSchema: options.validateSchema !== false,
            ...options
        };
        const records = DataTableLoader.normalizeRows(rows, {
            ...opts,
            columnNameResolver: (name) => this.columns.resolveName(name) || String(name)
        });
        const result = { updatedRows: 0, insertedRows: 0, skippedRows: 0 };

        for (const record of records) {
            for (const name of primaryKey) {
                const canonical = this.columns.resolveName(name);
                if (!Object.prototype.hasOwnProperty.call(record, canonical)) {
                    throw new SchemaMismatchError(`Missing primary key column: "${name}"`);
                }
            }
            for (const name of Object.keys(record)) {
                if (!this.columnExists(name)) {
                    if (opts.autoCreateColumns) {
                        this.addColumn(name, DataTypes.inferValueType(record[name]) === 'null' ? 'any' : DataTypes.inferValueType(record[name]));
                    } else if (opts.ignoreExtraColumns || !opts.strict) {
                        delete record[name];
                    } else {
                        throw new SchemaMismatchError(`Column "${name}" does not exist in DataTable.`);
                    }
                }
            }
            const key = primaryKey.map(name => record[this.columns.resolveName(name)]);
            const existing = this.find(key.length === 1 ? key[0] : key);
            if (existing && !opts.updateExisting) {
                result.skippedRows++;
                continue;
            }
            if (!existing && !opts.addMissing) {
                result.skippedRows++;
                continue;
            }
            const converted = {};
            for (const [name, value] of Object.entries(record)) {
                const column = this.columns.get(name);
                if (column.isComputed) continue;
                converted[column.columnName] = opts.convertTypes ? DataTypes.tryCoerce(value, column.dataType) : value;
            }
            if (existing) {
                this._loadRecord(converted, opts.markModified ? LoadOption.Upsert : LoadOption.OverwriteChanges, null);
                result.updatedRows++;
            } else {
                this._loadRecord(converted, LoadOption.OverwriteChanges, null);
                result.insertedRows++;
            }
        }
        return result;
    }

    exportSchema() {
        const schema = {
            tableName: this.tableName,
            namespace: this._namespace || undefined,
            prefix: this.prefix || undefined,
            caseSensitive: this.caseSensitive,
            locale: this._locale || undefined,
            displayExpression: this.displayExpression || undefined,
            extendedProperties: this.extendedProperties.size ? this.extendedProperties.toObject() : undefined,
            columns: [],
            primaryKey: null,
            uniqueConstraints: [],
            checkConstraints: []
        };

        for (const column of this.columns._list) {
            schema.columns.push({
                name: column.columnName,
                dataType: column.dataType,
                allowNull: column.allowNull,
                defaultValue: typeof column.defaultValue === 'function' ? null : encodeValue(column.defaultValue),
                expression: column._expressionText,
                readOnly: column._readOnly,
                unique: column.unique,
                ordinal: column.ordinal,
                caption: column.caption,
                isPrimaryKey: column.isPrimaryKey,
                maxLength: column.maxLength,
                sourceColumn: column.sourceColumn,
                metadata: column.metadata,
                autoIncrement: column.autoIncrement || undefined,
                autoIncrementSeed: column.autoIncrement ? column.autoIncrementSeed : undefined,
                autoIncrementStep: column.autoIncrement ? column.autoIncrementStep : undefined,
                columnMapping: column.columnMapping !== 'Element' ? column.columnMapping : undefined,
                namespace: column.namespace || undefined,
                prefix: column.prefix || undefined,
                dateTimeMode: column.dateTimeMode !== 'UnspecifiedLocal' ? column.dateTimeMode : undefined,
                extendedProperties: column.extendedProperties.size ? column.extendedProperties.toObject() : undefined
            });
        }

        const pk = this.constraints._primaryKey();
        if (pk) {
            schema.primaryKey = pk.columnNames;
            schema.primaryKeyName = pk.constraintName;
        }
        for (const constraint of this.constraints._list) {
            if (constraint instanceof UniqueConstraint && !constraint.isPrimaryKey) {
                schema.uniqueConstraints.push({ name: constraint.constraintName, columns: constraint.columnNames });
            } else if (constraint instanceof CheckConstraint && constraint.expression) {
                schema.checkConstraints.push({ name: constraint.constraintName, expression: constraint.expression });
            }
        }
        return schema;
    }

    static importSchema(schema) {
        const table = new DataTable(schema.tableName || '');
        if (schema.caseSensitive !== undefined) table.caseSensitive = schema.caseSensitive === true;
        if (schema.namespace) table.namespace = schema.namespace;
        if (schema.prefix) table.prefix = schema.prefix;
        if (schema.locale) table.locale = schema.locale;
        if (schema.displayExpression) table.displayExpression = schema.displayExpression;
        if (schema.extendedProperties) table.extendedProperties.assign(schema.extendedProperties);

        table._suspendExpressionValidation += 1;
        try {
            for (const def of schema.columns || []) {
                const name = def.name || def.columnName;
                const column = new DataColumn(name, def.dataType || def.type, {
                    allowNull: def.allowNull !== undefined ? def.allowNull : true,
                    readOnly: def.readOnly === true,
                    maxLength: def.maxLength,
                    sourceColumn: def.sourceColumn,
                    metadata: def.metadata,
                    columnMapping: def.columnMapping,
                    namespace: def.namespace,
                    prefix: def.prefix,
                    dateTimeMode: def.dateTimeMode,
                    extendedProperties: def.extendedProperties
                });
                if (def.caption && def.caption !== name) column.caption = def.caption;
                if (def.autoIncrement) {
                    column.autoIncrementSeed = def.autoIncrementSeed ?? 0;
                    column.autoIncrementStep = def.autoIncrementStep ?? 1;
                    column.autoIncrement = true;
                } else if (def.defaultValue !== undefined && def.defaultValue !== null) {
                    column.defaultValue = decodeValue(def.defaultValue);
                }
                if (def.expression) {
                    column._expression = new DataExpression(def.expression);
                    column._expressionText = def.expression;
                }
                table.columns.add(column);
            }
        } finally {
            table._suspendExpressionValidation -= 1;
        }

        if (Array.isArray(schema.primaryKey) && schema.primaryKey.length > 0) {
            table.setPrimaryKey(schema.primaryKey);
            if (schema.primaryKeyName) table.constraints._primaryKey()._constraintName = schema.primaryKeyName;
        }
        for (const def of schema.columns || []) {
            if (def.unique && !(Array.isArray(schema.primaryKey) && schema.primaryKey.length === 1 && schema.primaryKey[0] === (def.name || def.columnName))) {
                const column = table.columns.get(def.name || def.columnName);
                if (!column.unique) column.unique = true;
            }
        }
        for (const def of schema.uniqueConstraints || []) {
            const columns = (def.columns || []).map(name => table.columns.get(name));
            if (columns.length === 0) continue;
            const existing = table.constraints._findUnique(columns);
            if (existing) {
                if (def.name && !table.constraints.contains(def.name)) existing._constraintName = def.name;
                continue;
            }
            table.constraints.add(new UniqueConstraint(def.name || '', columns));
        }
        for (const def of schema.checkConstraints || []) {
            table.constraints.add(new CheckConstraint(def.name || '', def.expression));
        }
        return table;
    }

    compareSchema(otherTable) {
        const differences = {
            missingColumns: [],
            extraColumns: [],
            typeMismatches: [],
            nullabilityDifferences: []
        };
        for (const column of this.columns._list) {
            const other = otherTable.columns.find(column.columnName);
            if (!other) {
                differences.missingColumns.push(column.columnName);
                continue;
            }
            if (column.dataType !== other.dataType) {
                differences.typeMismatches.push({ column: column.columnName, thisType: column.dataType, otherType: other.dataType });
            }
            if (column.allowNull !== other.allowNull) {
                differences.nullabilityDifferences.push({ column: column.columnName, thisAllowNull: column.allowNull, otherAllowNull: other.allowNull });
            }
        }
        for (const column of otherTable.columns._list) {
            if (!this.columns.contains(column.columnName)) {
                differences.extraColumns.push(column.columnName);
            }
        }
        return differences;
    }

    updateSchema(sourceTable, addMissingColumns = true, removeExtraColumns = false) {
        const result = { addedColumns: [], removedColumns: [], modifiedColumns: [] };
        const differences = this.compareSchema(sourceTable);
        if (addMissingColumns) {
            for (const name of differences.extraColumns) {
                const copy = sourceTable.columns.get(name).clone();
                this.columns.add(copy);
                result.addedColumns.push(name);
            }
        }
        if (removeExtraColumns) {
            for (const name of differences.missingColumns) {
                this.removeColumn(name);
                result.removedColumns.push(name);
            }
        }
        for (const mismatch of differences.typeMismatches) {
            this.columns.get(mismatch.column)._changeDataType(mismatch.otherType, { convert: true });
            result.modifiedColumns.push({ column: mismatch.column, change: 'dataType', from: mismatch.thisType, to: mismatch.otherType });
        }
        for (const diff of differences.nullabilityDifferences) {
            this.columns.get(diff.column).allowNull = diff.otherAllowNull;
            result.modifiedColumns.push({ column: diff.column, change: 'allowNull', from: diff.thisAllowNull, to: diff.otherAllowNull });
        }
        return result;
    }

    serializeSchema() {
        return JSON.stringify(this.exportSchema());
    }

    static deserializeSchema(schemaJson) {
        return DataTable.importSchema(JSON.parse(schemaJson));
    }

    /** Creates a DataView ({ filter, sort, rowStateFilter }). */
    createView(options = {}) {
        const DataView = require('./DataView');
        return new DataView(this, options.filter ?? null, options.sort ?? null, options.rowStateFilter ?? DataViewRowState.CurrentRows);
    }

    toObjects(options = {}) {
        const {
            includeDeleted = false,
            includeRowState = false,
            includeOriginalValues = false,
            onlyChanged = false,
            columnNameMapping = null,
            dateMode = 'date',
            bigIntMode = 'bigint'
        } = options;

        const output = [];
        const columns = this.columns._list;
        for (const row of this.rows._rows) {
            const state = row.rowState;
            if (!includeDeleted && state === DataRowState.DELETED) continue;
            if (onlyChanged && !row.hasChanges()) continue;
            const version = row._displayRecordVersion();
            const item = {};
            for (const column of columns) {
                item[mapOutputColumnName(column.columnName, columnNameMapping)] = serializeOutputValue(row._readValue(column, version), dateMode, bigIntMode);
            }
            if (includeRowState) {
                item.rowState = state;
            }
            if (includeOriginalValues) {
                if (row._original) {
                    item.originalValues = {};
                    for (const column of columns) {
                        item.originalValues[mapOutputColumnName(column.columnName, columnNameMapping)] = serializeOutputValue(row._readValue(column, 'original'), dateMode, bigIntMode);
                    }
                } else {
                    item.originalValues = null;
                }
            }
            output.push(item);
        }
        return output;
    }

    toArray(options = {}) {
        return this.toObjects(options);
    }

    getSchema() {
        return DebugSchemaSerializer.getTableSchema(this);
    }

    getPreview(maxRows = DebugPreview.DEFAULT_MAX_ROWS) {
        return DebugPreview.getTablePreview(this, maxRows);
    }

    toConsoleTable() {
        return DebugTableSerializer.tableToArray(this, { serializeValues: true });
    }

    toDebugView(options = {}) {
        return DebugTableSerializer.tableToDebugView(this, options);
    }

    toDebugString(options = {}) {
        return DebugFormatter.formatDataTable(this, options);
    }

    toJSON() {
        return {
            tableName: this.tableName,
            columns: this.columns._list.map(column => ({
                name: column.columnName,
                dataType: column.dataType,
                allowNull: column.allowNull,
                primaryKey: column.isPrimaryKey,
                unique: column.unique,
                readOnly: column.readOnly,
                maxLength: column.maxLength,
                sourceColumn: column.sourceColumn
            })),
            rows: this.toObjects({ dateMode: 'iso-string', bigIntMode: 'string' })
        };
    }

    /**
     * Serializes schema + rows (with row states and versions) to JSON.
     * Dates, BigInts and Buffers round-trip exactly.
     */
    serialize(options = {}) {
        const payload = {
            format: 'dotnet-datatable',
            version: 3,
            schema: this.exportSchema(),
            rows: this.rows._rows.map(row => serializeRow(row))
        };
        if (options.asObject === true) {
            return payload;
        }
        return JSON.stringify(payload, serializationReplacer, options.space);
    }

    static deserialize(input) {
        const payload = typeof input === 'string' ? JSON.parse(input, serializationReviver) : input;
        if (!payload || typeof payload !== 'object' || !payload.schema) {
            throw new SchemaMismatchError('Invalid DataTable serialized payload.');
        }
        const table = DataTable.importSchema(payload.schema);
        table._loadSerializedRows(payload.rows);
        return table;
    }

    _loadSerializedRows(rows) {
        const decodeRecord = (values) => {
            if (!values || typeof values !== 'object') return null;
            const record = {};
            for (const column of this.columns._list) {
                if (column.isComputed) continue;
                const raw = Object.prototype.hasOwnProperty.call(values, column.columnName) ? decodeValue(values[column.columnName]) : null;
                record[column.columnName] = raw === null || raw === undefined ? null : DataTypes.tryCoerce(raw, column.dataType);
            }
            return record;
        };
        this._suspendEnforce += 1;
        try {
            for (const item of Array.isArray(rows) ? rows : []) {
                const state = DataRowState.normalize(item.rowState, DataRowState.UNCHANGED);
                let current = decodeRecord(item.values);
                let original = decodeRecord(item.originalValues);
                switch (state) {
                    case DataRowState.UNCHANGED:
                        original = current = current || original;
                        break;
                    case DataRowState.ADDED:
                        original = null;
                        break;
                    case DataRowState.MODIFIED:
                        original = original || { ...current };
                        break;
                    case DataRowState.DELETED:
                        original = original || current;
                        current = null;
                        break;
                    default:
                        continue;
                }
                if (!current && !original) continue;
                const row = new this._RowClass(this, undefined, true);
                this._attachRow(row, current, original, undefined, DataRowAction.Add, false);
                if (item.proposedValues && current) {
                    row._proposed = decodeRecord(item.proposedValues);
                    row._inEdit = true;
                }
                if (item.rowError) row._rowError = item.rowError;
                if (item.columnErrors) row._columnErrors = new Map(Object.entries(item.columnErrors));
            }
        } finally {
            this._suspendEnforce -= 1;
        }
        for (const column of this.columns._list) column._resetAutoIncrement();
    }

    [NodeInspectFormatter.customInspectSymbol](depth, options, inspect) {
        return NodeInspectFormatter.inspectDataTable(this, depth, options, inspect);
    }

    // ---- 2.x row state helpers -------------------------------------------------------

    acceptAllChanges() {
        this.acceptChanges();
    }

    rejectAllChanges() {
        this.rejectChanges();
    }

    getChangeSet(options = {}) {
        const { DataTableChangeSet } = require('./changeTracking');
        return DataTableChangeSet.fromTable(this, options);
    }

    getCommands(options = {}) {
        const changeSet = this.getChangeSet(options);
        return {
            tableName: this.tableName,
            primaryKey: [...changeSet.primaryKey],
            inserts: changeSet.added.map(change => ({ tableName: change.tableName, key: change.key, values: change.values })),
            updates: changeSet.modified.map(change => ({
                tableName: change.tableName,
                key: change.key,
                originalKey: change.originalKey,
                values: change.values,
                originalValues: change.originalValues,
                changedColumns: change.changedColumns
            })),
            deletes: changeSet.deleted.map(change => ({ tableName: change.tableName, key: change.key, originalValues: change.originalValues }))
        };
    }

    applyChangeSet(changeSet, options = {}) {
        return require('./changeTracking/applyChangeSet').applyTableChangeSet(this, changeSet, options);
    }

    getRowsByState(state) {
        const normalized = DataRowState.normalize(state, state);
        return this.rows._rows.filter(row => row.rowState === normalized);
    }

    getChangesSummary() {
        const summary = {
            totalRows: this.rows._rows.length,
            addedCount: 0,
            modifiedCount: 0,
            deletedCount: 0,
            unchangedCount: 0,
            hasChanges: false,
            addedRows: [],
            modifiedRows: [],
            deletedRows: []
        };
        for (const row of this.rows._rows) {
            switch (row.rowState) {
                case DataRowState.ADDED:
                    summary.addedCount++;
                    summary.addedRows.push(row);
                    break;
                case DataRowState.MODIFIED:
                    summary.modifiedCount++;
                    summary.modifiedRows.push(row);
                    break;
                case DataRowState.DELETED:
                    summary.deletedCount++;
                    summary.deletedRows.push(row);
                    break;
                case DataRowState.UNCHANGED:
                    summary.unchangedCount++;
                    break;
                default:
                    break;
            }
        }
        summary.hasChanges = summary.addedCount + summary.modifiedCount + summary.deletedCount > 0;
        return summary;
    }

    /** Marks every non-deleted row as Unchanged keeping its current values (extension). */
    clearChanges() {
        for (const row of this.rows._rows) {
            if (row._current) {
                row._original = row._current;
            }
        }
        this._notifyChanged();
    }
}

function compareNullsLast(a, b, desc, table) {
    const aNull = a === null || a === undefined;
    const bNull = b === null || b === undefined;
    if (aNull || bNull) {
        return aNull && bNull ? 0 : (aNull ? 1 : -1);
    }
    const result = DataTypes.compare(a, b, { caseSensitive: table.caseSensitive, locale: table.locale });
    return desc ? -result : result;
}

function normalizeList(value) {
    if (!value) return [];
    return Array.isArray(value) ? value : [value];
}

function mapOutputColumnName(columnName, mapping) {
    if (typeof mapping === 'function') {
        return mapping(columnName);
    }
    if (mapping && Object.prototype.hasOwnProperty.call(mapping, columnName)) {
        return mapping[columnName];
    }
    return columnName;
}

function serializeOutputValue(value, dateMode, bigIntMode = 'bigint') {
    if (value instanceof Date) {
        return dateMode === 'iso-string' ? value.toISOString() : new Date(value.getTime());
    }
    if (typeof value === 'bigint') {
        return bigIntMode === 'string' ? value.toString() : value;
    }
    return DataTypes.cloneValue(value);
}

function serializeRow(row) {
    const state = row.rowState;
    const item = { rowState: state };
    const copy = (record) => {
        if (!record) return null;
        const output = {};
        for (const [key, value] of Object.entries(record)) output[key] = DataTypes.cloneValue(value);
        return output;
    };
    item.values = state === DataRowState.DELETED ? null : copy(row._current);
    item.originalValues = state === DataRowState.MODIFIED || state === DataRowState.DELETED ? copy(row._original) : null;
    if (row._inEdit && row._proposed) item.proposedValues = copy(row._proposed);
    if (row._rowError) item.rowError = row._rowError;
    if (row._columnErrors && row._columnErrors.size > 0) item.columnErrors = Object.fromEntries(row._columnErrors);
    return item;
}

function encodeValue(value) {
    if (value instanceof Date) return { $type: 'date', value: value.toISOString() };
    if (typeof value === 'bigint') return { $type: 'bigint', value: value.toString() };
    if (DataTypes.isBuffer(value)) return { $type: 'buffer', value: value.toString('base64') };
    return value;
}

function decodeValue(value) {
    if (value && typeof value === 'object' && typeof value.$type === 'string' && 'value' in value) {
        switch (value.$type) {
            case 'date': return new Date(value.value);
            case 'bigint': return BigInt(value.value);
            case 'buffer': return Buffer.from(value.value, 'base64');
            default: return value;
        }
    }
    return value;
}

function serializationReplacer(key, value) {
    const raw = this && Object.prototype.hasOwnProperty.call(this, key) ? this[key] : value;
    if (raw instanceof Date || typeof raw === 'bigint' || DataTypes.isBuffer(raw)) {
        return encodeValue(raw);
    }
    if (value && value.type === 'Buffer' && Array.isArray(value.data)) {
        return { $type: 'buffer', value: Buffer.from(value.data).toString('base64') };
    }
    return value;
}

function serializationReviver(_key, value) {
    return decodeValue(value);
}

DataTable._serializationReplacer = serializationReplacer;
DataTable._serializationReviver = serializationReviver;
DataTable._encodeValue = encodeValue;
DataTable._decodeValue = decodeValue;

module.exports = DataTable;
