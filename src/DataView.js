'use strict';

const EventEmitter = require('./core/EventEmitter');
const DataTypes = require('./core/DataTypes');
const changeCounter = require('./core/changeCounter');
const rowSelector = require('./core/rowSelector');
const DataRowState = require('./enums/DataRowState');
const { DataViewRowState, ListChangedType, DataRowAction } = require('./enums');
const { DataExpression } = require('./expression/DataExpression');
const { DebugPreview, DebugTableSerializer, NodeInspectFormatter } = require('./debug');
const { InvalidRowStateError, SchemaMismatchError } = require('./errors');

/**
 * DataView (System.Data.DataView): a filtered, sorted, state-filtered live view of a
 * DataTable. The view is recomputed lazily whenever the table changes.
 *
 *   new DataView(table)
 *   new DataView(table, "Country = 'IT'", 'Name ASC', DataViewRowState.CurrentRows)
 *
 * Iterating a view yields DataRowView objects; `getRows()` returns the DataRows.
 */
class DataView extends EventEmitter {
    /**
     * @param {DataTable} [table]
     * @param {string|Function|object} [rowFilter]
     * @param {string|Function|Array} [sort]
     * @param {number|string} [rowState=DataViewRowState.CurrentRows] (or 'asc'/'desc' for 2.x code)
     */
    constructor(table = null, rowFilter = null, sort = null, rowState = DataViewRowState.CurrentRows) {
        super();
        this._table = null;
        this._rowFilter = null;
        this._filterFn = null;
        this._extraFilters = [];
        this._parentFilter = null;
        this._sortSource = null;
        this._sorts = [];
        this._rowStateFilter = DataViewRowState.CurrentRows;
        this._skip = 0;
        this._take = null;
        this._applyDefaultSort = false;
        this.allowNew = true;
        this.allowEdit = true;
        this.allowDelete = true;
        this._addNewView = null;
        this._cache = null;
        this._configVersion = 0;
        this._views = new Map();
        this._tableListener = null;
        this._closed = false;

        let sortOrder = 'asc';
        let state = rowState;
        if (typeof rowState === 'string' && /^(asc|desc)/i.test(rowState)) {
            sortOrder = rowState;
            state = DataViewRowState.CurrentRows;
        }
        if (table) {
            this.table = table;
        }
        this._rowStateFilter = DataViewRowState.normalize(state);
        if (rowFilter !== null && rowFilter !== undefined && rowFilter !== '') {
            this.rowFilter = rowFilter;
        }
        if (sort !== null && sort !== undefined && sort !== '') {
            this.setSort(sort, sortOrder);
        }
    }

    // ---- properties ----------------------------------------------------------------

    get table() {
        return this._table;
    }

    set table(value) {
        if (this._table === value) return;
        if (this._table && this._table._defaultView === this) {
            throw new SchemaMismatchError('Cannot change the Table of a DefaultView.');
        }
        this._unsubscribe();
        this._table = value || null;
        this._invalidate();
        if (this._events && this._events.has('listChanged')) this._subscribe();
    }

    /**
     * Row filter: an ADO.NET expression string ("Age > 18 AND Name LIKE 'M*'"), a predicate
     * `(row) => boolean` or a criteria object. Reading returns the expression text ('' for
     * predicates).
     */
    get rowFilter() {
        return typeof this._rowFilter === 'string' ? this._rowFilter : '';
    }

    set rowFilter(value) {
        if (value === null || value === undefined || value === '') {
            this._rowFilter = null;
            this._filterFn = null;
        } else {
            const compiled = rowSelector.compileFilter(value, this._table);
            this._rowFilter = value;
            this._filterFn = compiled;
        }
        this._extraFilters = [];
        this._invalidate(true);
    }

    /** Sort expression ("Name ASC, Age DESC"). Reading returns the normalized expression. */
    get sort() {
        if (this._sorts.length === 0) {
            return this._applyDefaultSort ? rowSelector.describeSort(this._defaultSorts()) : '';
        }
        return rowSelector.describeSort(this._sorts);
    }

    set sort(value) {
        this.setSort(value);
    }

    /** DataViewRowState flags (numeric). */
    get rowStateFilter() {
        return this._rowStateFilter;
    }

    set rowStateFilter(value) {
        this._rowStateFilter = DataViewRowState.normalize(value);
        this._invalidate(true);
    }

    /** When true and no sort is set, the view is sorted by the primary key. */
    get applyDefaultSort() {
        return this._applyDefaultSort;
    }

    set applyDefaultSort(value) {
        this._applyDefaultSort = value === true;
        this._invalidate(true);
    }

    get count() {
        return this._entries().length;
    }

    get length() {
        return this.count;
    }

    get isOpen() {
        return !this._closed;
    }

    // ---- computation ---------------------------------------------------------------

    _defaultSorts() {
        if (!this._table) return [];
        return this._table._primaryKeyColumns().map(column => ({ column, desc: false }));
    }

    _effectiveSorts() {
        if (this._sorts.length > 0) return this._sorts;
        return this._applyDefaultSort ? this._defaultSorts() : [];
    }

    _isDynamic() {
        const filters = [this._filterFn, ...this._extraFilters, this._parentFilter].filter(Boolean);
        if (filters.some(fn => !fn.expression || fn.expression.isRelational || fn.dynamic)) return true;
        return this._sorts.some(sort => sort.comparer || sort.selector);
    }

    _invalidate(config = false) {
        this._cache = null;
        if (config) {
            this._configVersion += 1;
            this._emitListChanged(ListChangedType.Reset);
        }
    }

    _entries() {
        const table = this._table;
        if (!table) return [];
        const stamp = this._isDynamic() ? `g${changeCounter.value}` : `t${table._version}`;
        if (this._cache && this._cache.stamp === stamp && this._cache.config === this._configVersion) {
            return this._cache.entries;
        }
        const filters = [this._filterFn, ...this._extraFilters, this._parentFilter].filter(Boolean);
        const filter = filters.length === 0 ? null : (row, version) => filters.every(fn => fn(row, version));
        let entries = rowSelector.selectEntries(table, {
            filter,
            sorts: this._effectiveSorts(),
            rowStateFilter: this._rowStateFilter
        });
        if (this._skip > 0) entries = entries.slice(this._skip);
        if (this._take !== null) entries = entries.slice(0, this._take);
        if (this._addNewView) {
            entries = [...entries, { row: this._addNewView._row, version: 'proposed', view: this._addNewView }];
        }
        this._cache = { stamp, config: this._configVersion, entries };
        return entries;
    }

    _viewFor(entry) {
        if (entry.view) return entry.view;
        let byVersion = this._views.get(entry.row);
        if (!byVersion) {
            byVersion = {};
            this._views.set(entry.row, byVersion);
        }
        if (!byVersion[entry.version]) {
            const ViewClass = entry.row._table._RowViewClass;
            byVersion[entry.version] = new ViewClass(this, entry.row, entry.version);
        }
        return byVersion[entry.version];
    }

    // ---- .NET API ------------------------------------------------------------------

    /** DataRowView at a position (DataView[index]). */
    get(index) {
        const entry = this._entries()[index];
        if (!entry) {
            throw new RangeError(`Index ${index} is either negative or above rows count.`);
        }
        return this._viewFor(entry);
    }

    item(index) {
        return this.get(index);
    }

    /** Adds a new row to the view (DataView.AddNew). Commit it with rowView.endEdit(). */
    addNew() {
        if (!this.allowNew) {
            throw new InvalidRowStateError('Cannot add a new row on a DataView where AllowNew is false.');
        }
        if (this._addNewView) {
            this._finishAddNew(true);
        }
        const row = this._table.newRow();
        const ViewClass = this._table._RowViewClass;
        this._addNewView = new ViewClass(this, row, 'proposed');
        this._cache = null;
        this._emitListChanged(ListChangedType.ItemAdded, this.count - 1);
        return this._addNewView;
    }

    _finishAddNew(commit) {
        const view = this._addNewView;
        if (!view) return;
        this._addNewView = null;
        this._cache = null;
        if (commit) {
            try {
                this._table.rows.add(view._row);
            } catch (error) {
                this._addNewView = view;
                throw error;
            }
        } else {
            this._emitListChanged(ListChangedType.ItemDeleted);
        }
    }

    /** Deletes the row at a position (DataView.Delete). */
    delete(index) {
        this.get(index).delete();
    }

    _keyValues(key) {
        const sorts = this._effectiveSorts();
        if (sorts.length === 0 || sorts.some(sort => !sort.column)) {
            throw new SchemaMismatchError('Find finds a row based on a Sort order, and no Sort order is specified.');
        }
        const values = Array.isArray(key) ? key : [key];
        if (values.length !== sorts.length) {
            throw new SchemaMismatchError(`Expecting ${sorts.length} value(s) for the key being indexed, but received ${values.length} value(s).`);
        }
        return { sorts, values: values.map((value, i) => DataTypes.tryCoerce(value, sorts[i].column.dataType)) };
    }

    _matchingEntries(key) {
        const { sorts, values } = this._keyValues(key);
        const options = { caseSensitive: this._table.caseSensitive, locale: this._table.locale };
        return this._entries().map((entry, index) => ({ entry, index })).filter(({ entry }) => sorts.every((sort, i) =>
            DataTypes.equals(entry.row._readValue(sort.column, entry.version), values[i], options)));
    }

    /** Index of the first row whose sort key equals `key` (DataView.Find), or -1. */
    find(key) {
        const match = this._matchingEntries(key)[0];
        return match ? match.index : -1;
    }

    /** Rows whose sort key equals `key` (DataView.FindRows). */
    findRows(key) {
        return this._matchingEntries(key).map(({ entry }) => this._viewFor(entry));
    }

    /**
     * Creates a new DataTable from the rows of the view (DataView.ToTable).
     *   toTable()
     *   toTable(tableName)
     *   toTable(distinct, ...columnNames)
     *   toTable(tableName, distinct, ...columnNames)
     * Rows of the new table are in the Added state, like .NET.
     */
    toTable(...args) {
        const DataTable = require('./DataTable');
        let tableName = this._table.tableName;
        let distinct = false;
        let columnNames = [];
        if (typeof args[0] === 'string' || args[0] === null) {
            tableName = args.shift() || tableName;
        }
        if (typeof args[0] === 'boolean') {
            distinct = args.shift();
        }
        for (const arg of args) {
            if (Array.isArray(arg)) columnNames.push(...arg);
            else if (arg !== undefined && arg !== null) columnNames.push(arg);
        }
        const sourceColumns = columnNames.length > 0
            ? columnNames.map(name => this._table.columns.get(name))
            : this._table.columns.toArray();

        const table = new DataTable(tableName, this._table._namespace || undefined);
        table._caseSensitive = this._table.caseSensitive;
        table._locale = this._table._locale;
        for (const column of sourceColumns) {
            const copy = column.clone();
            copy._expression = null;
            copy._expressionText = null;
            copy._expressionFn = null;
            copy._unique = false;
            copy._pendingPrimaryKey = false;
            copy._autoIncrement = false;
            table.columns.add(copy);
        }
        if (columnNames.length === 0) {
            const pk = this._table.getPrimaryKey();
            if (pk.length > 0 && !distinct) table.setPrimaryKey(pk);
        }

        const seen = new Set();
        table.beginLoadData();
        try {
            for (const entry of this._entries()) {
                if (entry.view && entry.view.isNew) continue;
                const values = sourceColumns.map(column => entry.row._readValue(column, entry.version));
                if (distinct) {
                    const key = DataTypes.keyOfValues(values, this._table.caseSensitive);
                    if (seen.has(key)) continue;
                    seen.add(key);
                }
                const record = {};
                table.columns._list.forEach((column, i) => { record[column.columnName] = DataTypes.cloneValue(values[i]); });
                const row = new table._RowClass(table, undefined, true);
                table._attachRow(row, record, null, undefined, DataRowAction.Add, false);
            }
        } finally {
            table.endLoadData();
        }
        return table;
    }

    /** Stops listening to the table (DataView.Close / Dispose). */
    close() {
        this._unsubscribe();
        this._closed = true;
    }

    dispose() {
        this.close();
    }

    open() {
        this._closed = false;
        if (this._events && this._events.has('listChanged')) this._subscribe();
    }

    // ---- listChanged plumbing --------------------------------------------------------

    _onListenerAdded(name) {
        if (name === 'listChanged') this._subscribe();
    }

    _onListenerRemoved(name) {
        if (name === 'listChanged' && !(this._events && this._events.has('listChanged'))) this._unsubscribe();
    }

    _subscribe() {
        if (this._tableListener || !this._table || this._closed) return;
        const table = this._table;
        const onChanged = (args) => {
            const index = this.getRows().indexOf(args.row);
            const type = args.action === DataRowAction.Add ? ListChangedType.ItemAdded
                : (args.action === DataRowAction.Delete ? ListChangedType.ItemDeleted : ListChangedType.ItemChanged);
            this._emitListChanged(type, index);
        };
        const onReset = () => this._emitListChanged(ListChangedType.Reset);
        const onSchema = () => this._emitListChanged(ListChangedType.PropertyDescriptorChanged);
        table.on('rowChanged', onChanged);
        table.on('rowDeleted', onChanged);
        table.on('tableCleared', onReset);
        table.on('columnAdded', onSchema);
        table.on('columnRemoved', onSchema);
        this._tableListener = { table, onChanged, onReset, onSchema };
    }

    _unsubscribe() {
        const listener = this._tableListener;
        if (!listener) return;
        listener.table.off('rowChanged', listener.onChanged);
        listener.table.off('rowDeleted', listener.onChanged);
        listener.table.off('tableCleared', listener.onReset);
        listener.table.off('columnAdded', listener.onSchema);
        listener.table.off('columnRemoved', listener.onSchema);
        this._tableListener = null;
    }

    _emitListChanged(listChangedType, newIndex = -1) {
        this._cache = null;
        if (this._events && this._events.has('listChanged')) {
            this.emit('listChanged', { listChangedType, newIndex, view: this });
        }
    }

    // ---- 2.x fluent API (extensions) -------------------------------------------------

    setFilter(filter) {
        this.rowFilter = filter;
        return this;
    }

    filter(filter) {
        return this.setFilter(filter);
    }

    /** Adds a condition (AND) to the current filter: where('age', '>', 18). */
    where(columnName, operator, value) {
        const op = String(operator).trim().toLowerCase();
        const map = {
            '=': '$eq', '==': '$eq', '===': '$eq', 'eq': '$eq',
            '!=': '$ne', '!==': '$ne', '<>': '$ne', 'ne': '$ne',
            '>': '$gt', 'gt': '$gt', '>=': '$gte', 'gte': '$gte',
            '<': '$lt', 'lt': '$lt', '<=': '$lte', 'lte': '$lte',
            'in': '$in', 'not in': '$nin', 'nin': '$nin', 'like': '$like',
            'contains': '$contains', 'startswith': '$startsWith', 'endswith': '$endsWith', 'between': '$between'
        };
        const mapped = map[op];
        if (!mapped) {
            throw new SchemaMismatchError(`Unsupported operator '${operator}' in where().`);
        }
        this._extraFilters.push(rowSelector.compileFilter({ [columnName]: { [mapped]: value } }, this._table));
        this._invalidate(true);
        return this;
    }

    setSort(sort, order = 'asc') {
        this._sortSource = sort;
        this._sorts = rowSelector.parseSort(sort, this._table, order);
        this._invalidate(true);
        return this;
    }

    orderBy(columnName, direction = 'asc') {
        return this.setSort([{ column: columnName, order: direction }]);
    }

    thenBy(columnName, direction = 'asc') {
        this._sorts = [...this._sorts, ...rowSelector.parseSort([{ column: columnName, order: direction }], this._table)];
        this._invalidate(true);
        return this;
    }

    take(count) {
        this._take = Math.max(0, Number(count) || 0);
        this._invalidate(true);
        return this;
    }

    skip(count) {
        this._skip = Math.max(0, Number(count) || 0);
        this._invalidate(true);
        return this;
    }

    /** DataRows of the view, in view order. */
    getRows() {
        return this._entries().filter(entry => !entry.view).map(entry => entry.row);
    }

    toDataTable() {
        return this.toTable();
    }

    toObjects(options = {}) {
        const columns = this._table.columns.toArray();
        return this._entries()
            .filter(entry => !entry.view)
            .filter(entry => options.includeDeleted === true || entry.row.rowState !== DataRowState.DELETED || this._rowStateFilter & DataViewRowState.Deleted)
            .map(entry => {
                const output = {};
                for (const column of columns) {
                    output[column.columnName] = DataTypes.cloneValue(entry.row._readValue(column, entry.version));
                }
                return output;
            });
    }

    toArray() {
        return this.toObjects();
    }

    toJSON() {
        return this.toObjects();
    }

    getPreview(maxRows = DebugPreview.DEFAULT_MAX_ROWS) {
        return DebugPreview.getViewPreview(this, maxRows);
    }

    toDebugView(options = {}) {
        return DebugTableSerializer.viewToDebugView(this, options);
    }

    get firstRow() {
        const rows = this.getRows();
        return rows.length > 0 ? rows[0] : null;
    }

    /** DataRow at a position (2.x API). */
    row(index) {
        const rows = this.getRows();
        if (index < 0 || index >= rows.length) {
            throw new RangeError(`Index ${index} out of range [0, ${rows.length - 1}]`);
        }
        return rows[index];
    }

    /** Aggregate over the rows of the view: view.compute('Sum(Total)'). */
    compute(expression) {
        return new DataExpression(expression).evaluate({ table: this._table, rows: this.getRows(), row: null });
    }

    [NodeInspectFormatter.customInspectSymbol](depth, options, inspect) {
        return NodeInspectFormatter.inspectDataView(this, depth, options, inspect);
    }

    *[Symbol.iterator]() {
        for (const entry of this._entries()) {
            yield this._viewFor(entry);
        }
    }
}

module.exports = DataView;
