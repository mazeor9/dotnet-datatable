'use strict';

const DataTypes = require('../core/DataTypes');
const { InvalidRowStateError } = require('../errors');

/**
 * Lazy LINQ-style sequence (System.Linq.Enumerable + System.Data.DataSetExtensions).
 * Every operator returns a new Enumerable; nothing runs until the sequence is
 * enumerated (for...of, toArray(), first(), count()...).
 *
 *   table.asEnumerable()
 *       .where(r => r.field('Age') >= 18)
 *       .orderBy(r => r.field('Name'))
 *       .select(r => ({ name: r.field('Name') }))
 *       .toArray();
 *
 * Key selectors may also be column names: orderBy('Name'), groupBy('Country').
 */
class Enumerable {
    constructor(factory) {
        this._factory = factory;
    }

    /** Wraps an iterable, an array-returning function or a generator function. */
    static from(source) {
        if (source instanceof Enumerable) return source;
        if (typeof source === 'function') {
            return new Enumerable(() => source()[Symbol.iterator]());
        }
        if (source && typeof source[Symbol.iterator] === 'function') {
            return new Enumerable(() => source[Symbol.iterator]());
        }
        throw new TypeError('Enumerable.from() expects an iterable.');
    }

    static range(start, count) {
        return new Enumerable(function* range() {
            for (let i = 0; i < count; i++) yield start + i;
        });
    }

    static repeat(value, count) {
        return new Enumerable(function* repeat() {
            for (let i = 0; i < count; i++) yield value;
        });
    }

    static empty() {
        return new Enumerable(function* empty() {});
    }

    [Symbol.iterator]() {
        return this._factory();
    }

    _wrap(generator) {
        const self = this;
        return new Enumerable(() => generator(self));
    }

    // ---- projection & filtering ------------------------------------------------------

    where(predicate) {
        return this._wrap(function* where(source) {
            let i = 0;
            for (const item of source) if (predicate(item, i++)) yield item;
        });
    }

    select(selector) {
        const fn = toSelector(selector);
        return this._wrap(function* select(source) {
            let i = 0;
            for (const item of source) yield fn(item, i++);
        });
    }

    selectMany(collectionSelector, resultSelector = undefined) {
        return this._wrap(function* selectMany(source) {
            let i = 0;
            for (const item of source) {
                for (const child of collectionSelector(item, i++)) {
                    yield resultSelector ? resultSelector(item, child) : child;
                }
            }
        });
    }

    ofType(type) {
        return this.where(item => (typeof type === 'string' ? typeof item === type : item instanceof type));
    }

    cast() {
        return this;
    }

    distinct(comparer = undefined) {
        return this.distinctBy(item => item, comparer);
    }

    distinctBy(keySelector, comparer = undefined) {
        const fn = toSelector(keySelector);
        return this._wrap(function* distinctBy(source) {
            const seen = new KeySet(comparer);
            for (const item of source) {
                if (seen.add(fn(item))) yield item;
            }
        });
    }

    // ---- set operations ------------------------------------------------------------

    concat(other) {
        return this._wrap(function* concat(source) {
            yield* source;
            yield* other;
        });
    }

    append(value) {
        return this.concat([value]);
    }

    prepend(value) {
        return Enumerable.from([value]).concat(this);
    }

    union(other, comparer = undefined) {
        return this.concat(other).distinct(comparer);
    }

    intersect(other, comparer = undefined) {
        return this._wrap(function* intersect(source) {
            const set = new KeySet(comparer);
            for (const item of other) set.add(item);
            const yielded = new KeySet(comparer);
            for (const item of source) {
                if (set.has(item) && yielded.add(item)) yield item;
            }
        });
    }

    except(other, comparer = undefined) {
        return this._wrap(function* except(source) {
            const set = new KeySet(comparer);
            for (const item of other) set.add(item);
            for (const item of source) {
                if (set.add(item)) yield item;
            }
        });
    }

    zip(other, resultSelector = (a, b) => [a, b]) {
        return this._wrap(function* zip(source) {
            const it = other[Symbol.iterator]();
            for (const item of source) {
                const next = it.next();
                if (next.done) return;
                yield resultSelector(item, next.value);
            }
        });
    }

    // ---- ordering ------------------------------------------------------------------

    orderBy(keySelector, comparer = undefined) {
        return new OrderedEnumerable(this, [{ key: toSelector(keySelector), desc: false, comparer }]);
    }

    orderByDescending(keySelector, comparer = undefined) {
        return new OrderedEnumerable(this, [{ key: toSelector(keySelector), desc: true, comparer }]);
    }

    reverse() {
        return this._wrap(function* reverse(source) {
            yield* [...source].reverse();
        });
    }

    // ---- partitioning ----------------------------------------------------------------

    skip(count) {
        return this._wrap(function* skip(source) {
            let i = 0;
            for (const item of source) if (i++ >= count) yield item;
        });
    }

    take(count) {
        return this._wrap(function* take(source) {
            if (count <= 0) return;
            let i = 0;
            for (const item of source) {
                yield item;
                if (++i >= count) return;
            }
        });
    }

    skipWhile(predicate) {
        return this._wrap(function* skipWhile(source) {
            let skipping = true;
            let i = 0;
            for (const item of source) {
                if (skipping && predicate(item, i++)) continue;
                skipping = false;
                yield item;
            }
        });
    }

    takeWhile(predicate) {
        return this._wrap(function* takeWhile(source) {
            let i = 0;
            for (const item of source) {
                if (!predicate(item, i++)) return;
                yield item;
            }
        });
    }

    chunk(size) {
        return this._wrap(function* chunk(source) {
            let buffer = [];
            for (const item of source) {
                buffer.push(item);
                if (buffer.length >= size) {
                    yield buffer;
                    buffer = [];
                }
            }
            if (buffer.length > 0) yield buffer;
        });
    }

    defaultIfEmpty(defaultValue = null) {
        return this._wrap(function* defaultIfEmpty(source) {
            let any = false;
            for (const item of source) {
                any = true;
                yield item;
            }
            if (!any) yield defaultValue;
        });
    }

    // ---- grouping & joins ------------------------------------------------------------

    /** Groups by key; yields Grouping objects ({ key, ...Enumerable }). */
    groupBy(keySelector, elementSelector = undefined, comparer = undefined) {
        const keyFn = toSelector(keySelector);
        const elementFn = elementSelector ? toSelector(elementSelector) : (item => item);
        return this._wrap(function* groupBy(source) {
            const groups = new KeyMap(comparer);
            for (const item of source) {
                const key = keyFn(item);
                let bucket = groups.get(key);
                if (!bucket) {
                    bucket = [];
                    groups.set(key, bucket);
                }
                bucket.push(elementFn(item));
            }
            for (const [key, items] of groups.entries()) yield new Grouping(key, items);
        });
    }

    join(inner, outerKeySelector, innerKeySelector, resultSelector, comparer = undefined) {
        const outerKey = toSelector(outerKeySelector);
        const innerKey = toSelector(innerKeySelector);
        return this._wrap(function* join(source) {
            const lookup = new KeyMap(comparer);
            for (const item of inner) {
                const key = innerKey(item);
                if (key === null || key === undefined) continue;
                const bucket = lookup.get(key);
                if (bucket) bucket.push(item);
                else lookup.set(key, [item]);
            }
            for (const item of source) {
                const key = outerKey(item);
                if (key === null || key === undefined) continue;
                for (const match of lookup.get(key) || []) yield resultSelector(item, match);
            }
        });
    }

    groupJoin(inner, outerKeySelector, innerKeySelector, resultSelector, comparer = undefined) {
        const outerKey = toSelector(outerKeySelector);
        const innerKey = toSelector(innerKeySelector);
        return this._wrap(function* groupJoin(source) {
            const lookup = new KeyMap(comparer);
            for (const item of inner) {
                const key = innerKey(item);
                const bucket = lookup.get(key);
                if (bucket) bucket.push(item);
                else lookup.set(key, [item]);
            }
            for (const item of source) {
                yield resultSelector(item, Enumerable.from(lookup.get(outerKey(item)) || []));
            }
        });
    }

    // ---- element operators -----------------------------------------------------------

    first(predicate = undefined) {
        for (const item of this) if (!predicate || predicate(item)) return item;
        throw new InvalidRowStateError('Sequence contains no matching element.');
    }

    firstOrDefault(predicate = undefined, defaultValue = null) {
        for (const item of this) if (!predicate || predicate(item)) return item;
        return defaultValue;
    }

    last(predicate = undefined) {
        let found = false;
        let result;
        for (const item of this) {
            if (!predicate || predicate(item)) {
                found = true;
                result = item;
            }
        }
        if (!found) throw new InvalidRowStateError('Sequence contains no matching element.');
        return result;
    }

    lastOrDefault(predicate = undefined, defaultValue = null) {
        let result = defaultValue;
        for (const item of this) if (!predicate || predicate(item)) result = item;
        return result;
    }

    single(predicate = undefined) {
        const matches = this.where(item => !predicate || predicate(item)).take(2).toArray();
        if (matches.length !== 1) {
            throw new InvalidRowStateError(matches.length === 0 ? 'Sequence contains no matching element.' : 'Sequence contains more than one matching element.');
        }
        return matches[0];
    }

    singleOrDefault(predicate = undefined, defaultValue = null) {
        const matches = this.where(item => !predicate || predicate(item)).take(2).toArray();
        if (matches.length > 1) throw new InvalidRowStateError('Sequence contains more than one matching element.');
        return matches.length === 1 ? matches[0] : defaultValue;
    }

    elementAt(index) {
        let i = 0;
        for (const item of this) if (i++ === index) return item;
        throw new RangeError(`Index ${index} is out of range.`);
    }

    elementAtOrDefault(index, defaultValue = null) {
        let i = 0;
        for (const item of this) if (i++ === index) return item;
        return defaultValue;
    }

    // ---- quantifiers & aggregates ------------------------------------------------------

    any(predicate = undefined) {
        for (const item of this) if (!predicate || predicate(item)) return true;
        return false;
    }

    all(predicate) {
        for (const item of this) if (!predicate(item)) return false;
        return true;
    }

    contains(value, comparer = undefined) {
        for (const item of this) {
            if (comparer ? comparer(item, value) : DataTypes.equals(item, value, { caseSensitive: true })) return true;
        }
        return false;
    }

    count(predicate = undefined) {
        let n = 0;
        for (const item of this) if (!predicate || predicate(item)) n++;
        return n;
    }

    sum(selector = undefined) {
        const fn = selector ? toSelector(selector) : (x => x);
        let total = 0;
        let isBig = false;
        for (const item of this) {
            const value = fn(item);
            if (value === null || value === undefined) continue;
            if (typeof value === 'bigint') {
                total = isBig ? total + value : BigInt(total) + value;
                isBig = true;
            } else {
                total = isBig ? total + BigInt(value) : total + Number(value);
            }
        }
        return total;
    }

    average(selector = undefined) {
        const fn = selector ? toSelector(selector) : (x => x);
        let total = 0;
        let n = 0;
        for (const item of this) {
            const value = fn(item);
            if (value === null || value === undefined) continue;
            total += Number(value);
            n++;
        }
        return n === 0 ? null : total / n;
    }

    min(selector = undefined) {
        return this._extreme(selector, -1);
    }

    max(selector = undefined) {
        return this._extreme(selector, 1);
    }

    _extreme(selector, sign) {
        const fn = selector ? toSelector(selector) : (x => x);
        let result = null;
        for (const item of this) {
            const value = fn(item);
            if (value === null || value === undefined) continue;
            if (result === null || DataTypes.compare(value, result) * sign > 0) result = value;
        }
        return result;
    }

    minBy(keySelector) {
        return this._extremeBy(keySelector, -1);
    }

    maxBy(keySelector) {
        return this._extremeBy(keySelector, 1);
    }

    _extremeBy(keySelector, sign) {
        const fn = toSelector(keySelector);
        let best = null;
        let bestKey = null;
        for (const item of this) {
            const key = fn(item);
            if (key === null || key === undefined) continue;
            if (bestKey === null || DataTypes.compare(key, bestKey) * sign > 0) {
                best = item;
                bestKey = key;
            }
        }
        return best;
    }

    aggregate(seedOrFunc, func = undefined, resultSelector = undefined) {
        let iterator = this[Symbol.iterator]();
        let accumulator;
        let fn;
        if (func === undefined) {
            fn = seedOrFunc;
            const first = iterator.next();
            if (first.done) throw new InvalidRowStateError('Sequence contains no elements.');
            accumulator = first.value;
        } else {
            fn = func;
            accumulator = seedOrFunc;
        }
        for (let next = iterator.next(); !next.done; next = iterator.next()) {
            accumulator = fn(accumulator, next.value);
        }
        iterator = null;
        return resultSelector ? resultSelector(accumulator) : accumulator;
    }

    sequenceEqual(other, comparer = undefined) {
        const a = this.toArray();
        const b = [...other];
        if (a.length !== b.length) return false;
        return a.every((item, i) => (comparer ? comparer(item, b[i]) : DataTypes.equals(item, b[i], { caseSensitive: true })));
    }

    // ---- conversion ------------------------------------------------------------------

    toArray() {
        return [...this];
    }

    toList() {
        return this.toArray();
    }

    toMap(keySelector, elementSelector = undefined) {
        const keyFn = toSelector(keySelector);
        const elementFn = elementSelector ? toSelector(elementSelector) : (item => item);
        const map = new Map();
        for (const item of this) {
            const key = keyFn(item);
            if (map.has(key)) throw new InvalidRowStateError(`An item with the same key has already been added: ${String(key)}`);
            map.set(key, elementFn(item));
        }
        return map;
    }

    toDictionary(keySelector, elementSelector = undefined) {
        return this.toMap(keySelector, elementSelector);
    }

    toLookup(keySelector, elementSelector = undefined) {
        const map = new Map();
        for (const group of this.groupBy(keySelector, elementSelector)) map.set(group.key, group.toArray());
        return map;
    }

    toSet() {
        return new Set(this);
    }

    forEach(callback) {
        let i = 0;
        for (const item of this) callback(item, i++);
    }

    /**
     * Copies a sequence of DataRows into a new DataTable with the schema of the first row's
     * table (DataTableExtensions.CopyToDataTable). Rows end up Unchanged; Deleted rows
     * throw. Pass a target table (and a LoadOption) to load into an existing table.
     */
    copyToDataTable(table = undefined, loadOption = 'OverwriteChanges') {
        const { LoadOption } = require('../enums');
        const option = LoadOption.normalize(loadOption, LoadOption.OverwriteChanges);
        let target = table || null;
        let count = 0;
        for (const row of this) {
            if (!row || !row._table) {
                throw new InvalidRowStateError('copyToDataTable() requires a sequence of DataRows.');
            }
            if (!row._current) {
                throw new InvalidRowStateError('Cannot copy a Deleted or Detached row (its current values are not accessible).');
            }
            if (!target) {
                target = row._table.clone();
            }
            const record = target._mapRecordFrom(row._table, row._current);
            target._loadRecord(record, option, null);
            count++;
        }
        if (!target) {
            throw new InvalidRowStateError('The source contains no DataRows.');
        }
        return target;
    }

    /** DataView limited to (and ordered like) the DataRows of this sequence. */
    asDataView() {
        const rows = this.toArray();
        if (rows.length === 0 || !rows[0] || !rows[0]._table) {
            throw new InvalidRowStateError('asDataView() requires a non-empty sequence of DataRows.');
        }
        const DataView = require('../DataView');
        const order = new Map(rows.map((row, i) => [row, i]));
        const view = new DataView(rows[0]._table);
        view._parentFilter = row => order.has(row);
        view._parentFilter.expression = { isRelational: false };
        view._sorts = [{ comparer: (a, b) => order.get(a) - order.get(b) }];
        return view;
    }
}

class OrderedEnumerable extends Enumerable {
    constructor(source, keys) {
        super(() => {
            const items = [...source].map((item, index) => ({ item, index, keys: keys.map(k => k.key(item)) }));
            items.sort((a, b) => {
                for (let i = 0; i < keys.length; i++) {
                    const { comparer, desc } = keys[i];
                    let result = comparer ? comparer(a.keys[i], b.keys[i]) : DataTypes.compare(a.keys[i], b.keys[i]);
                    if (desc) result = -result;
                    if (result !== 0) return result;
                }
                return a.index - b.index;
            });
            return items.map(entry => entry.item)[Symbol.iterator]();
        });
        this._source = source;
        this._keys = keys;
    }

    thenBy(keySelector, comparer = undefined) {
        return new OrderedEnumerable(this._source, [...this._keys, { key: toSelector(keySelector), desc: false, comparer }]);
    }

    thenByDescending(keySelector, comparer = undefined) {
        return new OrderedEnumerable(this._source, [...this._keys, { key: toSelector(keySelector), desc: true, comparer }]);
    }
}

class Grouping extends Enumerable {
    constructor(key, items) {
        super(() => items[Symbol.iterator]());
        this.key = key;
        this._items = items;
    }

    get length() {
        return this._items.length;
    }
}

/** Value-based key identity (dates, bigints, buffers and composite object keys). */
function identity(value) {
    if (value && typeof value === 'object' && !(value instanceof Date) && !DataTypes.isBuffer(value) && !Array.isArray(value)) {
        if (value._table && typeof value._readValue === 'function') return value; // DataRow: reference identity
        return `o:${JSON.stringify(value, DataTypes.jsonReplacer)}`;
    }
    if (Array.isArray(value)) return `a:${DataTypes.keyOfValues(value, true)}`;
    return value === null || value === undefined ? value : DataTypes.keyOf(value, true);
}

class KeyMap {
    constructor(comparer) {
        this._comparer = comparer;
        this._map = new Map();
        this._entries = [];
    }

    _find(key) {
        if (this._comparer) return this._entries.find(entry => this._comparer(entry[0], key));
        return this._map.get(identity(key));
    }

    get(key) {
        const entry = this._find(key);
        return entry ? entry[1] : undefined;
    }

    set(key, value) {
        const entry = this._find(key);
        if (entry) {
            entry[1] = value;
            return;
        }
        const created = [key, value];
        this._entries.push(created);
        if (!this._comparer) this._map.set(identity(key), created);
    }

    entries() {
        return this._entries;
    }
}

class KeySet {
    constructor(comparer) {
        this._map = new KeyMap(comparer);
    }

    has(key) {
        return this._map.get(key) !== undefined;
    }

    /** Adds the key; returns false when already present. */
    add(key) {
        if (this.has(key)) return false;
        this._map.set(key, true);
        return true;
    }
}

function toSelector(selector) {
    if (typeof selector === 'function') return selector;
    if (typeof selector === 'string') {
        return item => (item && typeof item.get === 'function' && item._table ? item.get(selector) : (item ? item[selector] : undefined));
    }
    if (Array.isArray(selector)) {
        const fns = selector.map(toSelector);
        return item => {
            const key = {};
            selector.forEach((name, i) => { key[typeof name === 'string' ? name : `key${i}`] = fns[i](item); });
            return key;
        };
    }
    throw new TypeError('A key selector must be a function, a column name or an array of column names.');
}

Enumerable.OrderedEnumerable = OrderedEnumerable;
Enumerable.Grouping = Grouping;

Enumerable.OrderedEnumerable = OrderedEnumerable;
Enumerable.Grouping = Grouping;

module.exports = Enumerable;
