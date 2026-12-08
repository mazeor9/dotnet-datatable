'use strict';

const EventEmitter = require('../core/EventEmitter');
const { createIndexer } = require('../core/indexer');
const { CollectionChangeAction } = require('../enums');
const { DuplicateNameError, SchemaMismatchError } = require('../errors');

/**
 * DataRelationCollection (System.Data.DataRelationCollection) — `dataSet.relations`.
 *
 *   relations.add(relation)
 *   relations.add(parentColumn(s), childColumn(s))
 *   relations.add(name, parentColumn(s), childColumn(s), createConstraints = true)
 *
 * Indexable and iterable, with array-like helpers (find, filter, map, some...) for 2.x code.
 */
class DataRelationCollection extends EventEmitter {
    constructor(dataSet) {
        super();
        this._dataSet = dataSet;
        this._list = [];
        this._nameCounter = 0;
        return createIndexer(this, (target, index) => target._list[index]);
    }

    add(relationOrName, parentColumns = undefined, childColumns = undefined, createConstraints = true) {
        const DataRelation = require('../DataRelation');
        let relation = relationOrName;
        if (!(relationOrName instanceof DataRelation)) {
            if (typeof relationOrName === 'string' || relationOrName === null || relationOrName === undefined) {
                relation = new DataRelation(relationOrName || '', parentColumns, childColumns, createConstraints);
            } else {
                relation = new DataRelation('', relationOrName, parentColumns, childColumns !== false);
            }
        }
        if (relation._dataSet) {
            throw new SchemaMismatchError(`Relation '${relation.relationName}' already belongs to a DataSet.`);
        }
        if (!relation.relationName) {
            relation._relationName = this._nextName();
        } else {
            this._assertNameAvailable(relation.relationName, relation);
        }
        this.emit('collectionChanging', { action: CollectionChangeAction.Add, element: relation });
        relation._attach(this._dataSet);
        this._list.push(relation);
        this.emit('collectionChanged', { action: CollectionChangeAction.Add, element: relation });
        return relation;
    }

    addRange(relations) {
        for (const relation of relations || []) {
            if (relation) this.add(relation);
        }
    }

    _nextName() {
        let name;
        do {
            this._nameCounter += 1;
            name = `Relation${this._nameCounter}`;
        } while (this.contains(name));
        return name;
    }

    _assertNameAvailable(name, self) {
        const caseSensitive = this._dataSet.caseSensitive;
        const clash = this._list.find(item => item !== self
            && (caseSensitive ? item.relationName === name : item.relationName.toLowerCase() === String(name).toLowerCase()));
        if (clash) {
            throw new DuplicateNameError(`A Relation named '${name}' already belongs to this DataSet.`);
        }
    }

    _rename(relation, name) {
        this._assertNameAvailable(name, relation);
        relation._relationName = name;
    }

    canRemove(relationOrName) {
        return this._resolve(relationOrName) !== null;
    }

    /** Removes the relation. Its constraints stay on the tables (like .NET). */
    remove(relationOrName) {
        const relation = this._resolve(relationOrName);
        if (!relation) {
            throw new SchemaMismatchError(`Relation '${relationOrName}' does not belong to this DataSet.`);
        }
        this.emit('collectionChanging', { action: CollectionChangeAction.Remove, element: relation });
        this._list.splice(this._list.indexOf(relation), 1);
        relation._detach();
        relation.childTable._notifyChanged();
        this.emit('collectionChanged', { action: CollectionChangeAction.Remove, element: relation });
        return relation;
    }

    removeAt(index) {
        const relation = this._list[index];
        if (!relation) throw new RangeError(`Cannot find relation ${index}.`);
        return this.remove(relation);
    }

    clear() {
        for (const relation of [...this._list].reverse()) {
            this.remove(relation);
        }
    }

    _resolve(relationOrName) {
        if (relationOrName && typeof relationOrName === 'object') {
            return this._list.includes(relationOrName) ? relationOrName : null;
        }
        if (typeof relationOrName === 'number') {
            return this._list[relationOrName] || null;
        }
        if (relationOrName === null || relationOrName === undefined) return null;
        const text = String(relationOrName);
        const exact = this._list.find(item => item.relationName === text);
        if (exact) return exact;
        const matches = this._list.filter(item => item.relationName.toLowerCase() === text.toLowerCase());
        return matches.length === 1 ? matches[0] : null;
    }

    get(nameOrIndex) {
        return this._resolve(nameOrIndex);
    }

    item(nameOrIndex) {
        return this._resolve(nameOrIndex);
    }

    contains(name) {
        return this._resolve(name) !== null;
    }

    indexOf(relationOrName) {
        const relation = this._resolve(relationOrName);
        return relation ? this._list.indexOf(relation) : -1;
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

    find(fn) {
        return typeof fn === 'function' ? this._list.find(fn) : this._resolve(fn) || undefined;
    }

    findIndex(fn) {
        return this._list.findIndex(fn);
    }

    filter(fn) {
        return this._list.filter(fn);
    }

    map(fn) {
        return this._list.map(fn);
    }

    forEach(fn) {
        this._list.forEach(fn);
    }

    some(fn) {
        return this._list.some(fn);
    }

    every(fn) {
        return this._list.every(fn);
    }

    copyTo(array, index = 0) {
        this._list.forEach((relation, i) => { array[index + i] = relation; });
        return array;
    }

    toJSON() {
        return this._list.map(relation => relation.toJSON());
    }

    *[Symbol.iterator]() {
        yield* [...this._list];
    }
}

module.exports = DataRelationCollection;
