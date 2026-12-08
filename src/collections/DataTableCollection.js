'use strict';

const EventEmitter = require('../core/EventEmitter');
const { createIndexer } = require('../core/indexer');
const { CollectionChangeAction } = require('../enums');
const { DuplicateNameError, InvalidConstraintError, SchemaMismatchError } = require('../errors');

/**
 * DataTableCollection (System.Data.DataTableCollection) — `dataSet.tables`.
 *
 * Indexable (`ds.tables[0]`), iterable (yields DataTable) and, for 2.x code, Map-like:
 * `get(name)`, `has(name)`, `size`, `keys()`, `values()`, `entries()`, `forEach()`.
 *
 * Name lookups are case-insensitive unless several tables differ only by case (then the
 * exact name is required), like .NET.
 */
class DataTableCollection extends EventEmitter {
    constructor(dataSet) {
        super();
        this._dataSet = dataSet;
        this._list = [];
        this._nameCounter = 0;
        return createIndexer(this, (target, index) => target._list[index]);
    }

    /**
     * Adds a table: `add()` (auto-named "TableN"), `add(name)`, `add(name, namespace)` or `add(table)`.
     * @returns {DataTable}
     */
    add(tableOrName = undefined, tableNamespace = undefined) {
        const DataTable = require('../DataTable');
        let table = tableOrName;
        if (!(tableOrName instanceof DataTable)) {
            table = new DataTable(tableOrName === undefined || tableOrName === null ? '' : String(tableOrName), tableNamespace);
        }
        if (table._dataSet === this._dataSet) {
            throw new SchemaMismatchError(`DataTable '${table.tableName}' already belongs to this DataSet.`);
        }
        if (table._dataSet) {
            throw new SchemaMismatchError(`DataTable '${table.tableName}' already belongs to another DataSet.`);
        }
        if (!table.tableName) {
            table._tableName = this._nextName();
        } else {
            this._assertNameAvailable(table.tableName, table._namespace, table);
        }
        this.emit('collectionChanging', { action: CollectionChangeAction.Add, element: table });
        const previousCaseSensitive = table.caseSensitive;
        table._dataSet = this._dataSet;
        this._list.push(table);
        if (previousCaseSensitive !== table.caseSensitive) {
            table._onCaseSensitiveChanged();
        }
        this.emit('collectionChanged', { action: CollectionChangeAction.Add, element: table });
        return table;
    }

    addRange(tables) {
        for (const table of tables || []) {
            if (table) this.add(table);
        }
    }

    _nextName() {
        let name;
        do {
            this._nameCounter += 1;
            name = `Table${this._nameCounter}`;
        } while (this._find(name));
        return name;
    }

    _assertNameAvailable(name, tableNamespace, self) {
        // .NET allows names that differ only by case; the same name needs distinct namespaces.
        const ns = tableNamespace === undefined || tableNamespace === null ? null : tableNamespace;
        const clash = this._list.find(table => table !== self
            && table.tableName === String(name)
            && (ns === null || table._namespace === null || table.namespace === ns));
        if (clash) {
            throw new DuplicateNameError(`A DataTable named '${name}' already belongs to this DataSet.`);
        }
    }

    _rename(table, newName) {
        if (newName === '') {
            throw new SchemaMismatchError('TableName is required when it is part of a DataSet.');
        }
        this._assertNameAvailable(newName, table._namespace, table);
        table._tableName = newName;
        this.emit('collectionChanged', { action: CollectionChangeAction.Refresh, element: table });
    }

    _find(name, tableNamespace = undefined) {
        if (name === null || name === undefined) return null;
        const text = String(name);
        const matchNs = table => tableNamespace === undefined || table.namespace === tableNamespace;
        const exact = this._list.find(table => table.tableName === text && matchNs(table));
        if (exact) return exact;
        const lower = text.toLowerCase();
        const matches = this._list.filter(table => table.tableName.toLowerCase() === lower && matchNs(table));
        return matches.length === 1 ? matches[0] : null;
    }

    /** True when the table is not referenced by relations or foreign keys of other tables. */
    canRemove(tableOrName) {
        const table = this._resolve(tableOrName);
        if (!table) return false;
        try {
            this._assertCanRemove(table);
            return true;
        } catch (_) {
            return false;
        }
    }

    _assertCanRemove(table) {
        for (const relation of this._dataSet.relations._list) {
            if (relation.parentTable === table || relation.childTable === table) {
                throw new InvalidConstraintError(`Cannot remove table '${table.tableName}', because it is referenced in relation '${relation.relationName}'.`);
            }
        }
        for (const fk of table._referencingForeignKeys) {
            if (fk.table !== table) {
                throw new InvalidConstraintError(`Cannot remove table '${table.tableName}', because it is referenced in ForeignKeyConstraint '${fk.constraintName}'. Remove the constraint first.`);
            }
        }
    }

    /**
     * Removes a table (DataTableCollection.Remove). Relations and foreign keys must be
     * removed first; pass `{ force: true }` to remove them automatically.
     */
    remove(tableOrName, options = {}) {
        const table = this._resolve(tableOrName);
        if (!table) {
            throw new SchemaMismatchError(`Table '${tableOrName && tableOrName.tableName ? tableOrName.tableName : tableOrName}' does not belong to this DataSet.`);
        }
        if (options.force === true) {
            for (const relation of [...this._dataSet.relations._list]) {
                if (relation.parentTable === table || relation.childTable === table) {
                    this._dataSet.relations.remove(relation);
                }
            }
            for (const fk of [...table._referencingForeignKeys]) {
                if (fk.table !== table) fk.table.constraints._removeInternal(fk);
            }
            for (const fk of table.constraints._foreignKeys()) {
                table.constraints._removeInternal(fk);
            }
        }
        this._assertCanRemove(table);
        for (const fk of table.constraints._foreignKeys()) {
            table.constraints._removeInternal(fk);
        }
        this.emit('collectionChanging', { action: CollectionChangeAction.Remove, element: table });
        const previousCaseSensitive = table.caseSensitive;
        this._list.splice(this._list.indexOf(table), 1);
        table._dataSet = null;
        if (previousCaseSensitive !== table.caseSensitive) {
            table._onCaseSensitiveChanged();
        }
        this.emit('collectionChanged', { action: CollectionChangeAction.Remove, element: table });
        return table;
    }

    removeAt(index) {
        const table = this._list[index];
        if (!table) throw new RangeError(`Cannot find table ${index}.`);
        return this.remove(table);
    }

    clear() {
        for (const relation of [...this._dataSet.relations._list]) {
            this._dataSet.relations.remove(relation);
        }
        for (const table of [...this._list]) {
            this.remove(table, { force: true });
        }
    }

    _resolve(tableOrName, tableNamespace = undefined) {
        if (tableOrName && typeof tableOrName === 'object') {
            return this._list.includes(tableOrName) ? tableOrName : null;
        }
        if (typeof tableOrName === 'number') {
            return this._list[tableOrName] || null;
        }
        return this._find(tableOrName, tableNamespace);
    }

    /** Table by name or index; returns undefined when missing (Map.get semantics). */
    get(nameOrIndex, tableNamespace = undefined) {
        return this._resolve(nameOrIndex, tableNamespace) || undefined;
    }

    /** Table by name or index (DataTableCollection[name]); returns null when missing. */
    item(nameOrIndex, tableNamespace = undefined) {
        return this._resolve(nameOrIndex, tableNamespace);
    }

    contains(name, tableNamespace = undefined) {
        return this._find(name, tableNamespace) !== null;
    }

    has(name) {
        return this.contains(name);
    }

    indexOf(tableOrName) {
        const table = this._resolve(tableOrName);
        return table ? this._list.indexOf(table) : -1;
    }

    get count() {
        return this._list.length;
    }

    get length() {
        return this._list.length;
    }

    get size() {
        return this._list.length;
    }

    keys() {
        return this._list.map(table => table.tableName)[Symbol.iterator]();
    }

    values() {
        return [...this._list][Symbol.iterator]();
    }

    entries() {
        return this._list.map(table => [table.tableName, table])[Symbol.iterator]();
    }

    /** Map-style forEach: callback(table, tableName, collection). */
    forEach(callback, thisArg = undefined) {
        for (const table of [...this._list]) {
            callback.call(thisArg, table, table.tableName, this);
        }
    }

    toArray() {
        return [...this._list];
    }

    map(fn) {
        return this._list.map(fn);
    }

    filter(fn) {
        return this._list.filter(fn);
    }

    find(fn) {
        return typeof fn === 'function' ? this._list.find(fn) : this._find(fn);
    }

    copyTo(array, index = 0) {
        this._list.forEach((table, i) => { array[index + i] = table; });
        return array;
    }

    *[Symbol.iterator]() {
        yield* [...this._list];
    }
}

module.exports = DataTableCollection;
