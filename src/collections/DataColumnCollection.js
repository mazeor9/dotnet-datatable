'use strict';

const DataColumn = require('../DataColumn');
const EventEmitter = require('../core/EventEmitter');
const { createIndexer } = require('../core/indexer');
const { DebugTableSerializer, NodeInspectFormatter } = require('../debug');
const { CollectionChangeAction } = require('../enums');
const {
    ColumnNotFoundError,
    DuplicateNameError,
    SchemaMismatchError
} = require('../errors');

/**
 * DataColumnCollection (System.Data.DataColumnCollection).
 * Indexable: `table.columns[0]`, `table.columns.get('Name')`.
 * Emits `collectionChanged` ({ action: 'Add' | 'Remove' | 'Refresh', element }).
 */
class DataColumnCollection extends EventEmitter {
    constructor(table) {
        super();
        this._table = table;
        this._list = [];
        this._byName = new Map();
        return createIndexer(this, (target, index) => target._list[index]);
    }

    _key(name) {
        const text = String(name);
        return this._table && this._table.caseSensitive === true ? text : text.toLowerCase();
    }

    _rebuildNameIndex() {
        const next = new Map();
        for (const column of this._list) {
            const key = this._key(column.columnName);
            if (next.has(key)) {
                throw new DuplicateNameError(`A column named '${column.columnName}' already belongs to this DataTable.`);
            }
            next.set(key, column);
        }
        this._byName = next;
    }

    /**
     * add() / add(column) / add(name, dataType?, optionsOrExpression?)
     * @returns {DataColumn}
     */
    add(columnOrName = undefined, dataType = null, options = undefined) {
        let column;
        if (columnOrName instanceof DataColumn) {
            column = columnOrName;
        } else {
            column = new DataColumn(columnOrName ?? '', dataType, options);
        }
        this._addColumn(column);
        if (options && typeof options === 'object' && !(columnOrName instanceof DataColumn) && options.caption !== undefined) {
            column.caption = options.caption;
        }
        return column;
    }

    addRange(columns) {
        for (const column of columns || []) {
            this.add(column);
        }
        return this;
    }

    _addColumn(column) {
        const table = this._table;
        if (column._table) {
            throw new SchemaMismatchError(`Column '${column.columnName}' already belongs to ${column._table === table ? 'this' : 'another'} DataTable.`);
        }
        if (!column._columnName) {
            let i = 1;
            while (this.contains(`Column${i}`)) i++;
            column._columnName = `Column${i}`;
        }
        const key = this._key(column.columnName);
        if (this._byName.has(key)) {
            throw new DuplicateNameError(`A column named '${column.columnName}' already belongs to this DataTable.`);
        }

        column._table = table;
        column._ordinal = this._list.length;
        this._list.push(column);
        this._byName.set(key, column);

        try {
            if (column._expression) {
                column._expression.validate(table);
            }
            if (!column.isComputed) {
                column._resetAutoIncrement();
                for (const row of table.rows._rows) {
                    const value = column._createDefaultValue();
                    for (const record of row._records()) {
                        if (!Object.prototype.hasOwnProperty.call(record, column._columnName)) {
                            record[column._columnName] = value;
                        }
                    }
                }
            }
            if (column._pendingPrimaryKey) {
                const pk = table._primaryKeyColumns();
                table._setPrimaryKey([...pk, column]);
            } else if (column._unique) {
                const UniqueConstraint = require('../constraints/UniqueConstraint');
                table.constraints.add(new UniqueConstraint(column));
            }
        } catch (error) {
            this._list.pop();
            this._byName.delete(key);
            column._table = null;
            column._ordinal = -1;
            for (const row of table.rows._rows) {
                for (const record of row._records()) {
                    delete record[column._columnName];
                }
            }
            throw error;
        }
        column._pendingPrimaryKey = false;
        column._unique = false;

        table._installAccessor(column);
        table._invalidateIndexes();
        table._notifyChanged();
        this.emit('collectionChanged', { action: CollectionChangeAction.Add, element: column });
        table._emit('columnAdded', { column, table });
        return column;
    }

    /** True when the column can be removed (no relation, multi-column constraint or expression depends on it). */
    canRemove(columnOrName) {
        try {
            const column = this._resolve(columnOrName, false);
            if (!column) return false;
            this._assertCanRemove(column);
            return true;
        } catch (_) {
            return false;
        }
    }

    _assertCanRemove(column) {
        const table = this._table;
        for (const relation of [...table.parentRelations, ...table.childRelations]) {
            if (relation.parentColumns.includes(column) || relation.childColumns.includes(column)) {
                throw new SchemaMismatchError(`Cannot remove column '${column.columnName}' because it is part of relation '${relation.relationName}'.`);
            }
        }
        for (const constraint of table.constraints) {
            const columns = constraint.columns || [];
            if (constraint.relatedColumns !== undefined && columns.includes(column)) {
                throw new SchemaMismatchError(`Cannot remove column '${column.columnName}' because it is part of constraint '${constraint.constraintName}'.`);
            }
            if (constraint.isPrimaryKey === false && columns.length > 1 && columns.includes(column)) {
                throw new SchemaMismatchError(`Cannot remove column '${column.columnName}' because it is part of constraint '${constraint.constraintName}'.`);
            }
        }
        for (const fk of table._referencingForeignKeys) {
            if (fk.relatedColumns.includes(column)) {
                throw new SchemaMismatchError(`Cannot remove column '${column.columnName}' because it is referenced by constraint '${fk.constraintName}'.`);
            }
        }
        for (const other of this._list) {
            if (other !== column && other._expression && other._expression.referencesColumn(column.columnName, table.caseSensitive)) {
                throw new SchemaMismatchError(`Cannot remove column '${column.columnName}' because it is referenced by the expression of column '${other.columnName}'.`);
            }
        }
    }

    remove(columnOrName) {
        const column = this._resolve(columnOrName, true);
        const table = this._table;
        this._assertCanRemove(column);

        for (const constraint of [...table.constraints]) {
            const columns = constraint.columns || [];
            if (columns.includes(column)) {
                table.constraints._removeInternal(constraint);
            }
        }

        const index = this._list.indexOf(column);
        this._list.splice(index, 1);
        this._byName.delete(this._key(column.columnName));
        this._list.forEach((item, i) => { item._ordinal = i; });

        for (const row of table.rows._rows) {
            for (const record of row._records()) {
                delete record[column._columnName];
            }
            if (row._columnErrors) row._columnErrors.delete(column._columnName);
        }

        table._removeAccessor(column.columnName);
        column._table = null;
        column._ordinal = -1;
        table._invalidateIndexes();
        table._notifyChanged();
        this.emit('collectionChanged', { action: CollectionChangeAction.Remove, element: column });
        table._emit('columnRemoved', { column, table });
    }

    removeAt(index) {
        const column = this._list[index];
        if (!column) {
            throw new ColumnNotFoundError(`Cannot find column ${index}.`);
        }
        this.remove(column);
    }

    clear() {
        for (const column of [...this._list].reverse()) {
            this.remove(column);
        }
    }

    _resolve(columnOrName, throwIfMissing) {
        if (columnOrName instanceof DataColumn) {
            if (columnOrName._table !== this._table) {
                if (throwIfMissing) throw new ColumnNotFoundError(`Column '${columnOrName.columnName}' does not belong to table '${this._table.tableName}'.`);
                return null;
            }
            return columnOrName;
        }
        if (typeof columnOrName === 'number') {
            const column = this._list[columnOrName];
            if (!column && throwIfMissing) throw new ColumnNotFoundError(`Column at index ${columnOrName} does not exist`);
            return column || null;
        }
        const column = this._byName.get(this._key(columnOrName));
        if (!column && throwIfMissing) {
            throw new ColumnNotFoundError(`Column '${columnOrName}' does not exist`);
        }
        return column || null;
    }

    _rename(column, newName) {
        const oldName = column._columnName;
        const key = this._key(newName);
        const existing = this._byName.get(key);
        if (existing && existing !== column) {
            throw new DuplicateNameError(`A column named '${newName}' already belongs to this DataTable.`);
        }
        this._byName.delete(this._key(oldName));
        column._columnName = newName;
        this._byName.set(key, column);
        for (const row of this._table.rows._rows) {
            for (const record of row._records()) {
                if (Object.prototype.hasOwnProperty.call(record, oldName)) {
                    record[newName] = record[oldName];
                    delete record[oldName];
                }
            }
            if (row._columnErrors && row._columnErrors.has(oldName)) {
                row._columnErrors.set(newName, row._columnErrors.get(oldName));
                row._columnErrors.delete(oldName);
            }
        }
        this._table._removeAccessor(oldName);
        this._table._installAccessor(column);
        this._table._invalidateIndexes();
        this._table._notifyChanged();
        this.emit('collectionChanged', { action: CollectionChangeAction.Refresh, element: column });
    }

    _move(column, ordinal) {
        if (!Number.isInteger(ordinal) || ordinal < 0 || ordinal >= this._list.length) {
            throw new RangeError(`Ordinal '${ordinal}' exceeds the maximum number of columns.`);
        }
        const index = this._list.indexOf(column);
        this._list.splice(index, 1);
        this._list.splice(ordinal, 0, column);
        this._list.forEach((item, i) => { item._ordinal = i; });
        this._table._invalidateIndexes();
        this._table._notifyChanged();
        this.emit('collectionChanged', { action: CollectionChangeAction.Refresh, element: column });
    }

    /** Returns the column (by name, index or instance) or throws ColumnNotFoundError. */
    get(columnNameOrIndex) {
        return this._resolve(columnNameOrIndex, true);
    }

    /** .NET indexer alias of get(). */
    item(columnNameOrIndex) {
        return this.get(columnNameOrIndex);
    }

    /** Returns the column or null (never throws). */
    find(columnName) {
        if (columnName === null || columnName === undefined) return null;
        return this._resolve(columnName, false);
    }

    resolveName(name) {
        const column = this.find(name);
        return column ? column.columnName : null;
    }

    contains(columnName) {
        if (columnName instanceof DataColumn) {
            return columnName._table === this._table;
        }
        return this._byName.has(this._key(columnName));
    }

    has(columnName) {
        return this.contains(columnName);
    }

    indexOf(columnOrName) {
        const column = this._resolve(columnOrName, false);
        return column ? this._list.indexOf(column) : -1;
    }

    get count() {
        return this._list.length;
    }

    get length() {
        return this._list.length;
    }

    toArray() {
        return [...this._list];
    }

    map(fn) {
        return this._list.map(fn);
    }

    forEach(fn) {
        this._list.forEach(fn);
    }

    filter(fn) {
        return this._list.filter(fn);
    }

    copyTo(array, index = 0) {
        this._list.forEach((column, i) => { array[index + i] = column; });
        return array;
    }

    // 2.x compatibility -------------------------------------------------------

    setPrimaryKey(columnNames) {
        this._table.setPrimaryKey(columnNames);
    }

    getPrimaryKey() {
        return this._table.getPrimaryKey();
    }

    clearPrimaryKey() {
        this._table.primaryKey = [];
    }

    toJSON() {
        return this._list.map(column => column.toJSON());
    }

    toDebugView() {
        return {
            type: 'DataColumnCollection',
            tableName: this._table ? this._table.tableName : undefined,
            columns: this._list.map(column => DebugTableSerializer.columnToDebugView(column)),
            columnCount: this.count
        };
    }

    [NodeInspectFormatter.customInspectSymbol]() {
        return NodeInspectFormatter.inspectDataColumnCollection(this);
    }

    *[Symbol.iterator]() {
        yield* this._list;
    }
}

module.exports = DataColumnCollection;
