'use strict';

const DataRowState = require('./DataRowState');

function defineEnum(name, values) {
    const target = { ...values };
    Object.defineProperty(target, 'normalize', {
        enumerable: false,
        value(input, fallback = undefined) {
            if (input === null || input === undefined || input === '') {
                return fallback;
            }
            const text = String(input).replace(/[\s_-]+/g, '').toLowerCase();
            for (const [key, value] of Object.entries(values)) {
                if (key.toLowerCase() === text || String(value).replace(/[\s_-]+/g, '').toLowerCase() === text) {
                    return value;
                }
            }
            if (fallback !== undefined) {
                return fallback;
            }
            throw new TypeError(`Invalid ${name} value '${input}'. Expected one of: ${Object.keys(values).join(', ')}`);
        }
    });
    return Object.freeze(target);
}

/** System.Data.DataRowVersion */
const DataRowVersion = defineEnum('DataRowVersion', {
    Original: 'original',
    Current: 'current',
    Proposed: 'proposed',
    Default: 'default'
});

/** System.Data.DataRowAction */
const DataRowAction = defineEnum('DataRowAction', {
    Nothing: 'Nothing',
    Delete: 'Delete',
    Change: 'Change',
    Rollback: 'Rollback',
    Commit: 'Commit',
    Add: 'Add',
    ChangeOriginal: 'ChangeOriginal',
    ChangeCurrentAndOriginal: 'ChangeCurrentAndOriginal'
});

/** System.Data.Rule (ForeignKeyConstraint.DeleteRule / UpdateRule) */
const Rule = defineEnum('Rule', {
    None: 'None',
    Cascade: 'Cascade',
    SetNull: 'SetNull',
    SetDefault: 'SetDefault'
});

/** System.Data.AcceptRejectRule */
const AcceptRejectRule = defineEnum('AcceptRejectRule', {
    None: 'None',
    Cascade: 'Cascade'
});

/** System.Data.MissingSchemaAction (values kept lowercase for 2.x compatibility). */
const MissingSchemaAction = defineEnum('MissingSchemaAction', {
    Add: 'add',
    Ignore: 'ignore',
    Error: 'error',
    AddWithKey: 'addwithkey'
});

/** System.Data.LoadOption */
const LoadOption = defineEnum('LoadOption', {
    OverwriteChanges: 'OverwriteChanges',
    PreserveChanges: 'PreserveChanges',
    Upsert: 'Upsert'
});

/** System.Data.MappingType (DataColumn.ColumnMapping) */
const MappingType = defineEnum('MappingType', {
    Element: 'Element',
    Attribute: 'Attribute',
    SimpleContent: 'SimpleContent',
    Hidden: 'Hidden'
});

/** System.Data.XmlWriteMode */
const XmlWriteMode = defineEnum('XmlWriteMode', {
    IgnoreSchema: 'IgnoreSchema',
    WriteSchema: 'WriteSchema',
    DiffGram: 'DiffGram'
});

/** System.Data.XmlReadMode */
const XmlReadMode = defineEnum('XmlReadMode', {
    Auto: 'Auto',
    ReadSchema: 'ReadSchema',
    IgnoreSchema: 'IgnoreSchema',
    InferSchema: 'InferSchema',
    InferTypedSchema: 'InferTypedSchema',
    DiffGram: 'DiffGram',
    Fragment: 'Fragment'
});

/** System.Data.DataSetDateTime (DataColumn.DateTimeMode) */
const DataSetDateTime = defineEnum('DataSetDateTime', {
    Local: 'Local',
    Unspecified: 'Unspecified',
    UnspecifiedLocal: 'UnspecifiedLocal',
    Utc: 'Utc'
});

/** System.Data.SerializationFormat */
const SerializationFormat = defineEnum('SerializationFormat', {
    Xml: 'Xml',
    Binary: 'Binary'
});

/** System.ComponentModel.ListChangedType (DataView.ListChanged) */
const ListChangedType = defineEnum('ListChangedType', {
    Reset: 'Reset',
    ItemAdded: 'ItemAdded',
    ItemDeleted: 'ItemDeleted',
    ItemMoved: 'ItemMoved',
    ItemChanged: 'ItemChanged',
    PropertyDescriptorAdded: 'PropertyDescriptorAdded',
    PropertyDescriptorDeleted: 'PropertyDescriptorDeleted',
    PropertyDescriptorChanged: 'PropertyDescriptorChanged'
});

/** System.ComponentModel.CollectionChangeAction */
const CollectionChangeAction = defineEnum('CollectionChangeAction', {
    Add: 'Add',
    Remove: 'Remove',
    Refresh: 'Refresh'
});

/**
 * System.Data.DataViewRowState — a flags enum, exactly like .NET.
 * Combine values with `|`: `DataViewRowState.Added | DataViewRowState.Deleted`.
 */
const DataViewRowState = {
    None: 0,
    Unchanged: 2,
    Added: 4,
    Deleted: 8,
    ModifiedCurrent: 16,
    ModifiedOriginal: 32,
    OriginalRows: 2 | 8 | 32,
    CurrentRows: 2 | 4 | 16
};
Object.defineProperty(DataViewRowState, 'normalize', {
    enumerable: false,
    /**
     * Accepts a DataViewRowState number, a name ('CurrentRows'), a DataRowState
     * ('ADDED', 'Modified'), a '|'-separated string or an array of those.
     */
    value(input, fallback = DataViewRowState.CurrentRows) {
        if (input === null || input === undefined || input === '') {
            return fallback;
        }
        if (typeof input === 'number') {
            return input;
        }
        if (Array.isArray(input)) {
            return input.reduce((acc, item) => acc | DataViewRowState.normalize(item, 0), 0);
        }
        const parts = String(input).split(/[|,]/).map(part => part.trim()).filter(Boolean);
        let result = 0;
        for (const part of parts) {
            const key = Object.keys(DataViewRowState).find(name => name.toLowerCase() === part.toLowerCase());
            if (key) {
                result |= DataViewRowState[key];
                continue;
            }
            const rowState = DataRowState.normalize(part);
            if (rowState === DataRowState.ADDED) result |= DataViewRowState.Added;
            else if (rowState === DataRowState.DELETED) result |= DataViewRowState.Deleted;
            else if (rowState === DataRowState.MODIFIED) result |= DataViewRowState.ModifiedCurrent;
            else if (rowState === DataRowState.UNCHANGED) result |= DataViewRowState.Unchanged;
            else throw new TypeError(`Invalid DataViewRowState value '${part}'`);
        }
        return result;
    }
});
Object.freeze(DataViewRowState);

/**
 * Normalizes a DataRowVersion-like input ('current', 'Original', DataRowVersion.Proposed...).
 */
function normalizeRowVersion(value, fallback = DataRowVersion.Default) {
    if (value === null || value === undefined || value === '') {
        return fallback;
    }
    return DataRowVersion.normalize(value, fallback);
}

/**
 * Normalizes one or many DataRowState inputs to a Set of canonical values (or null for "any change").
 */
function normalizeRowStates(input) {
    if (input === null || input === undefined || input === '') {
        return null;
    }
    const items = Array.isArray(input) ? input : String(input).split(/[|,]/);
    const states = new Set();
    for (const item of items) {
        const state = DataRowState.normalize(String(item).trim());
        if (!state) {
            throw new TypeError(`Invalid DataRowState value '${item}'`);
        }
        states.add(state);
    }
    return states;
}

module.exports = {
    AcceptRejectRule,
    CollectionChangeAction,
    DataRowAction,
    DataRowState,
    DataRowVersion,
    DataSetDateTime,
    DataViewRowState,
    ListChangedType,
    LoadOption,
    MappingType,
    MissingSchemaAction,
    Rule,
    SerializationFormat,
    XmlReadMode,
    XmlWriteMode,
    normalizeRowStates,
    normalizeRowVersion
};
