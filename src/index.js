'use strict';

const DataTable = require('./DataTable');
const DataRow = require('./DataRow');
const DataColumn = require('./DataColumn');
const DataSet = require('./DataSet');
const DataRelation = require('./DataRelation');
const DataView = require('./DataView');
const DataRowView = require('./DataRowView');
const DataTableReader = require('./reader/DataTableReader');
const Enumerable = require('./linq/Enumerable');
const DataColumnCollection = require('./collections/DataColumnCollection');
const DataRowCollection = require('./collections/DataRowCollection');
const DataTableCollection = require('./collections/DataTableCollection');
const DataRelationCollection = require('./collections/DataRelationCollection');
const ConstraintCollection = require('./collections/ConstraintCollection');
const Constraint = require('./constraints/Constraint');
const UniqueConstraint = require('./constraints/UniqueConstraint');
const ForeignKeyConstraint = require('./constraints/ForeignKeyConstraint');
const CheckConstraint = require('./constraints/CheckConstraint');
const PropertyCollection = require('./core/PropertyCollection');
const EventEmitter = require('./core/EventEmitter');
const DataTypes = require('./core/DataTypes');
const { DataExpression } = require('./expression/DataExpression');
const enums = require('./enums');
const errors = require('./errors');
const QueryResultMapper = require('./mapping/QueryResultMapper');
const SchemaInferer = require('./mapping/SchemaInferer');
const TypeMapper = require('./mapping/TypeMapper');
const ColumnMetadataNormalizer = require('./mapping/ColumnMetadataNormalizer');
const DataTableLoader = require('./mapping/DataTableLoader');
const { DataSetChangeSet, DataTableChangeSet } = require('./changeTracking');

/** System.DBNull.Value equivalent: null is the "no value" marker in this library. */
const DBNull = Object.freeze({ Value: null, isNull: value => value === null || value === undefined });

module.exports = {
    // System.Data core
    DataTable,
    DataRow,
    DataColumn,
    DataSet,
    DataRelation,
    DataView,
    DataRowView,
    DataTableReader,
    // collections
    DataColumnCollection,
    DataRowCollection,
    DataTableCollection,
    DataRelationCollection,
    ConstraintCollection,
    PropertyCollection,
    // constraints
    Constraint,
    UniqueConstraint,
    ForeignKeyConstraint,
    CheckConstraint,
    // expressions & LINQ
    DataExpression,
    Enumerable,
    OrderedEnumerable: Enumerable.OrderedEnumerable,
    Grouping: Enumerable.Grouping,
    EventEmitter,
    // enums (DataRowState, DataRowVersion, DataViewRowState, Rule, LoadOption...)
    ...enums,
    // errors (DataTableError... and .NET aliases: ConstraintException, ...)
    ...errors,
    // types & mapping
    DataTypes,
    DBNull,
    QueryResultMapper,
    SchemaInferer,
    TypeMapper,
    ColumnMetadataNormalizer,
    DataTableLoader,
    // change tracking
    DataSetChangeSet,
    DataTableChangeSet
};
