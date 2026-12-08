'use strict';

const { normalizeRowVersion } = require('./enums');
const { InvalidRowStateError, ReadOnlyColumnError } = require('./errors');

/**
 * DataRowView (System.Data.DataRowView): a row as seen through a DataView.
 * Exposes the version of the row selected by the view (Original for deleted rows in an
 * OriginalRows view, Proposed while editing). Column values are also available as
 * properties (`rowView.name`) through typed accessors.
 */
class DataRowView {
    constructor(dataView, row, version = 'current') {
        this._dataView = dataView;
        this._row = row;
        this._version = version;
    }

    get dataView() {
        return this._dataView;
    }

    get row() {
        return this._row;
    }

    /** The version of the row exposed by this view ('current', 'original' or 'proposed'). */
    get rowVersion() {
        if (this.isNew || this.isEdit) return 'proposed';
        return this._version;
    }

    /** True for a row created by DataView.addNew() and not yet committed with endEdit(). */
    get isNew() {
        return this._dataView._addNewView === this;
    }

    get isEdit() {
        return this._row._inEdit === true && !this.isNew;
    }

    _resolve(column) {
        return this._row._resolveColumn(column);
    }

    /** Value of a column in the view's row version (DataRowView[column]). */
    get(column, version = undefined) {
        const resolved = this._resolve(column);
        let v = version === undefined ? this.rowVersion : normalizeRowVersion(version);
        if (v === 'proposed' && !this._row.hasVersion('proposed')) v = this._version;
        if (v === 'default') v = this._row._displayRecordVersion();
        return this._row._readValue(resolved, v);
    }

    item(column) {
        return this.get(column);
    }

    set(column, value) {
        const view = this._dataView;
        if (!this.isNew && !view.allowEdit) {
            throw new ReadOnlyColumnError('Cannot edit on a DataSource where AllowEdit is false.');
        }
        if (this._version === 'original' && !this.isNew) {
            throw new InvalidRowStateError('Cannot edit a row shown with its Original version.');
        }
        this._row.set(column, value);
        return this;
    }

    beginEdit() {
        if (!this.isNew) {
            if (!this._dataView.allowEdit) {
                throw new ReadOnlyColumnError('Cannot edit on a DataSource where AllowEdit is false.');
            }
            this._row.beginEdit();
        }
    }

    endEdit() {
        if (this.isNew) {
            this._dataView._finishAddNew(true);
            return;
        }
        this._row.endEdit();
    }

    cancelEdit() {
        if (this.isNew) {
            this._dataView._finishAddNew(false);
            return;
        }
        this._row.cancelEdit();
    }

    delete() {
        if (this.isNew) {
            this._dataView._finishAddNew(false);
            return;
        }
        if (!this._dataView.allowDelete) {
            throw new InvalidRowStateError('Cannot delete on a DataSource where AllowDelete is false.');
        }
        this._row.delete();
    }

    /** DataView of the child rows through a relation (DataRowView.CreateChildView). */
    createChildView(relation, followParent = false) {
        const rel = this._row._resolveRelation(relation, 'child');
        const DataView = require('./DataView');
        const parentRow = this._row;
        const version = this._version;
        const view = new DataView(rel.childTable);
        view._parentFilter = (row) => rel.getChildRows(parentRow, version === 'original' ? 'original' : 'default').includes(row);
        view._parentFilter.dynamic = true;
        view._followParent = followParent === true;
        return view;
    }

    toObject() {
        const output = {};
        for (const column of this._row._table.columns) {
            output[column.columnName] = this.get(column);
        }
        return output;
    }

    toJSON() {
        return this.toObject();
    }

    toString() {
        return `DataRowView(${this._version})`;
    }
}

/** Names that typed column accessors must never shadow. */
DataRowView.RESERVED_NAMES = new Set([
    ...Object.getOwnPropertyNames(DataRowView.prototype),
    ...Object.getOwnPropertyNames(Object.prototype),
    '_dataView', '_row', '_version', 'then'
]);

module.exports = DataRowView;
