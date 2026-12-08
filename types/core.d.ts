import type {
  DataColumnCollectionDebugView,
  DataColumnDebugView,
  DataRowCollectionDebugView,
  DataRowDebugView,
  DataSetDebugView,
  DataSetSchemaDebugView,
  DataTableDebugView,
  DataTableSchemaDebugView,
  DataViewDebugView,
  DebugStringOptions,
  DebugViewOptions
} from './debug';
import type {
  ChangeSetOptions,
  DataSetChangeSet,
  DataSetChangeSetObject,
  DataTableChangeSet,
  DataTableChangeSetObject
} from './change-tracking';
import type { QueryResultMapOptions } from './mapping';

export type DataRecord = Record<string, unknown>;

// =====================================================================
// Types & enums
// =====================================================================

/** Canonical column types (aliases such as 'int', 'System.Int32', 'nvarchar', Number, Date are accepted too). */
export type DataTypeName =
  | 'any' | 'string' | 'char' | 'guid'
  | 'number' | 'single' | 'decimal'
  | 'integer' | 'byte' | 'sbyte' | 'int16' | 'int32' | 'uint16' | 'uint32'
  | 'bigint' | 'uint64'
  | 'boolean' | 'date' | 'timespan'
  | 'json' | 'object' | 'array' | 'buffer'
  | 'null' | 'undefined';

export type DataTypeInput = DataTypeName | string | Function | null | undefined;

export type SortDirection = 'asc' | 'desc' | 'ASC' | 'DESC';
export type DataRowStateValue = 'DETACHED' | 'ADDED' | 'MODIFIED' | 'DELETED' | 'UNCHANGED';
export type DataRowVersionValue = 'current' | 'original' | 'proposed' | 'default';
/** @deprecated use DataRowVersionValue */
export type DataRowVersionName = DataRowVersionValue;
export type RuleValue = 'None' | 'Cascade' | 'SetNull' | 'SetDefault';
export type AcceptRejectRuleValue = 'None' | 'Cascade';
export type LoadOptionValue = 'OverwriteChanges' | 'PreserveChanges' | 'Upsert';
export type MissingSchemaActionValue = 'add' | 'ignore' | 'error' | 'addwithkey';
export type MappingTypeValue = 'Element' | 'Attribute' | 'SimpleContent' | 'Hidden';
export type XmlWriteModeValue = 'IgnoreSchema' | 'WriteSchema' | 'DiffGram';
export type XmlReadModeValue = 'Auto' | 'ReadSchema' | 'IgnoreSchema' | 'InferSchema' | 'InferTypedSchema' | 'DiffGram' | 'Fragment';
export type DataRowActionValue = 'Nothing' | 'Delete' | 'Change' | 'Rollback' | 'Commit' | 'Add' | 'ChangeOriginal' | 'ChangeCurrentAndOriginal';
export type DataSetDateTimeValue = 'Local' | 'Unspecified' | 'UnspecifiedLocal' | 'Utc';
export type ListChangedTypeValue = 'Reset' | 'ItemAdded' | 'ItemDeleted' | 'ItemMoved' | 'ItemChanged'
  | 'PropertyDescriptorAdded' | 'PropertyDescriptorDeleted' | 'PropertyDescriptorChanged';

/** DataViewRowState flags, a name ('CurrentRows'), a DataRowState, 'Added|Deleted' or an array of those. */
export type DataViewRowStateInput = number | string | Array<number | string>;
export type RowStateInput = DataRowStateValue | string | Array<DataRowStateValue | string> | null;

interface EnumHelpers<T> {
  normalize(value: unknown, fallback?: T): T;
}

export const DataRowState: {
  readonly DETACHED: 'DETACHED';
  readonly ADDED: 'ADDED';
  readonly MODIFIED: 'MODIFIED';
  readonly DELETED: 'DELETED';
  readonly UNCHANGED: 'UNCHANGED';
  readonly Detached: 'DETACHED';
  readonly Added: 'ADDED';
  readonly Modified: 'MODIFIED';
  readonly Deleted: 'DELETED';
  readonly Unchanged: 'UNCHANGED';
  isChanged(state: DataRowStateValue | string): boolean;
  isUnchanged(state: DataRowStateValue | string): boolean;
  isDetached(state: DataRowStateValue | string): boolean;
  normalize(state: unknown, fallback?: DataRowStateValue): DataRowStateValue;
};

export const DataRowVersion: {
  readonly Original: 'original';
  readonly Current: 'current';
  readonly Proposed: 'proposed';
  readonly Default: 'default';
} & EnumHelpers<DataRowVersionValue>;

export const DataViewRowState: {
  readonly None: 0;
  readonly Unchanged: 2;
  readonly Added: 4;
  readonly Deleted: 8;
  readonly ModifiedCurrent: 16;
  readonly ModifiedOriginal: 32;
  readonly OriginalRows: 42;
  readonly CurrentRows: 22;
  normalize(value: DataViewRowStateInput | null | undefined, fallback?: number): number;
};

export const DataRowAction: { readonly [K in DataRowActionValue]: K } & EnumHelpers<DataRowActionValue>;
export const Rule: { readonly [K in RuleValue]: K } & EnumHelpers<RuleValue>;
export const AcceptRejectRule: { readonly [K in AcceptRejectRuleValue]: K } & EnumHelpers<AcceptRejectRuleValue>;
export const LoadOption: { readonly [K in LoadOptionValue]: K } & EnumHelpers<LoadOptionValue>;
export const MissingSchemaAction: {
  readonly Add: 'add';
  readonly Ignore: 'ignore';
  readonly Error: 'error';
  readonly AddWithKey: 'addwithkey';
} & EnumHelpers<MissingSchemaActionValue>;
export const MappingType: { readonly [K in MappingTypeValue]: K } & EnumHelpers<MappingTypeValue>;
export const XmlWriteMode: { readonly [K in XmlWriteModeValue]: K } & EnumHelpers<XmlWriteModeValue>;
export const XmlReadMode: { readonly [K in XmlReadModeValue]: K } & EnumHelpers<XmlReadModeValue>;
export const DataSetDateTime: { readonly [K in DataSetDateTimeValue]: K } & EnumHelpers<DataSetDateTimeValue>;
export const SerializationFormat: { readonly Xml: 'Xml'; readonly Binary: 'Binary' } & EnumHelpers<'Xml' | 'Binary'>;
export const ListChangedType: { readonly [K in ListChangedTypeValue]: K } & EnumHelpers<ListChangedTypeValue>;
export const CollectionChangeAction: { readonly Add: 'Add'; readonly Remove: 'Remove'; readonly Refresh: 'Refresh' } & EnumHelpers<'Add' | 'Remove' | 'Refresh'>;
export function normalizeRowStates(input: RowStateInput): Set<DataRowStateValue> | null;
export function normalizeRowVersion(value: unknown, fallback?: DataRowVersionValue): DataRowVersionValue;

/** System.DBNull.Value equivalent: null. */
export const DBNull: { readonly Value: null; isNull(value: unknown): boolean };

export interface DataTypeDescriptor {
  name: DataTypeName;
  kind: string;
  netName: string;
  xsd: string;
}

export const DataTypes: {
  TYPES: Record<string, DataTypeDescriptor>;
  normalizeType(type: DataTypeInput): DataTypeName;
  getType(type: DataTypeInput): DataTypeDescriptor;
  coerce(value: unknown, type: DataTypeInput, columnName?: string): unknown;
  tryCoerce(value: unknown, type: DataTypeInput): unknown;
  compare(a: unknown, b: unknown, options?: { caseSensitive?: boolean; locale?: string }): number;
  equals(a: unknown, b: unknown, options?: { caseSensitive?: boolean; locale?: string }): boolean;
  inferValueType(value: unknown): DataTypeName;
  areCompatible(a: DataTypeInput, b: DataTypeInput): boolean;
  isNumericType(type: DataTypeInput): boolean;
  isIntegerType(type: DataTypeInput): boolean;
  cloneValue<T>(value: T): T;
  [key: string]: unknown;
};

// =====================================================================
// Events
// =====================================================================

export interface DataColumnChangeEventArgs<TRow extends object = DataRecord> {
  row: DataRow<TRow>;
  column: DataColumn;
  columnName: string;
  /** May be replaced by a columnChanging handler. */
  proposedValue: unknown;
  oldValue?: unknown;
}

export interface DataRowChangeEventArgs<TRow extends object = DataRecord> {
  row: DataRow<TRow>;
  action: DataRowActionValue;
}

export interface DataTableEvents<TRow extends object = DataRecord> {
  columnChanging: DataColumnChangeEventArgs<TRow>;
  columnChanged: DataColumnChangeEventArgs<TRow>;
  rowChanging: DataRowChangeEventArgs<TRow>;
  rowChanged: DataRowChangeEventArgs<TRow>;
  rowDeleting: DataRowChangeEventArgs<TRow>;
  rowDeleted: DataRowChangeEventArgs<TRow>;
  tableNewRow: { row: DataRow<TRow> };
  tableClearing: { table: DataTable<TRow> };
  tableCleared: { table: DataTable<TRow> };
  initialized: { table: DataTable<TRow> };
  mergeFailed: MergeFailedEventArgs;
  rowAdding: { row: DataRow<TRow> };
  rowAdded: { row: DataRow<TRow> };
  rowRemoving: { row: DataRow<TRow> };
  rowRemoved: { row: DataRow<TRow> };
  columnAdded: { column: DataColumn; table: DataTable<TRow> };
  columnRemoved: { column: DataColumn; table: DataTable<TRow> };
}

export interface MergeFailedEventArgs {
  table: DataTable<any>;
  conflict: string;
}

export class EventEmitter {
  on(eventName: string, handler: (payload: any) => void): this;
  addListener(eventName: string, handler: (payload: any) => void): this;
  once(eventName: string, handler: (payload: any) => void): this;
  off(eventName: string, handler: (payload: any) => void): this;
  removeListener(eventName: string, handler: (payload: any) => void): this;
  removeAllListeners(eventName?: string): this;
  listenerCount(eventName: string): number;
  emit(eventName: string, payload?: unknown): boolean;
}

export class PropertyCollection extends Map<string, unknown> {
  readonly count: number;
  add(key: string, value: unknown): this;
  containsKey(key: string): boolean;
  remove(key: string): boolean;
  assign(values: Record<string, unknown>): this;
  clone(): PropertyCollection;
  toObject(): DataRecord;
  toJSON(): DataRecord;
}

// =====================================================================
// Options & results
// =====================================================================

export type ColumnExpression =
  | string
  | ((row: any, dataRow: DataRow<any>, table: DataTable<any>, version: DataRowVersionValue) => unknown);

export interface DataColumnOptions {
  allowNull?: boolean;
  allowDBNull?: boolean;
  defaultValue?: unknown;
  primaryKey?: boolean;
  isPrimaryKey?: boolean;
  caption?: string;
  expression?: ColumnExpression;
  readOnly?: boolean;
  unique?: boolean;
  maxLength?: number | null;
  autoIncrement?: boolean;
  autoIncrementSeed?: number;
  autoIncrementStep?: number;
  columnMapping?: MappingTypeValue;
  dateTimeMode?: DataSetDateTimeValue;
  namespace?: string;
  prefix?: string;
  sourceColumn?: string | null;
  metadata?: unknown;
  extendedProperties?: Record<string, unknown>;
}

export interface ColumnDefinition extends DataColumnOptions {
  name?: string;
  columnName?: string;
  type?: DataTypeInput;
  dataType?: DataTypeInput;
}

export interface DataTableLoadOptions {
  tableName?: string;
  name?: string;
  primaryKey?: string | string[] | null;
  caseSensitive?: boolean;
  columns?: Array<string | ColumnDefinition> | Record<string, ColumnDefinition | DataTypeName | string> | null;
  includeColumns?: string[] | null;
  excludeColumns?: string[] | null;
  renameColumns?: Record<string, string> | null;
  columnNameTransform?: 'none' | 'camelCase' | 'pascalCase' | 'snakeCase' | string | ((columnName: string) => string);
  inferSchema?: boolean;
  useFieldMetadata?: boolean;
  autoCreateColumns?: boolean;
  validateSchema?: boolean;
  convertTypes?: boolean;
  rowState?: DataRowStateValue | string;
  preserveOriginalValues?: boolean;
  allowNull?: boolean;
  strict?: boolean;
  clearBeforeLoad?: boolean;
  append?: boolean;
  ignoreExtraColumns?: boolean;
  throwOnExtraColumns?: boolean;
  columnMetadata?: unknown;
  provider?: string | null;
  recordsAlreadyNormalized?: boolean;
  recordAlreadyNormalized?: boolean;
}

export interface MergeRowsOptions extends DataTableLoadOptions {
  updateExisting?: boolean;
  addMissing?: boolean;
  /** false (default): rows end Unchanged (OverwriteChanges); true: rows end Modified (Upsert). */
  markModified?: boolean;
}

export interface DataTableMergeOptions {
  /** true: incoming values only overwrite the Original version (.NET PreserveChanges). */
  preserveChanges?: boolean;
  missingSchemaAction?: MissingSchemaActionValue | 'Add' | 'Ignore' | 'Error' | 'AddWithKey' | string;
}

export interface ApplyChangeSetOptions {
  missingRowAction?: 'ignore' | 'add' | 'error' | string;
  conflictPolicy?: 'overwrite' | 'preserve' | 'error' | string;
  strict?: boolean;
}

export interface ApplyChangeSetResult {
  tableName: string;
  appliedAdded: number;
  appliedModified: number;
  appliedDeleted: number;
  skipped: number;
}

export interface ApplyDataSetChangeSetOptions extends ApplyChangeSetOptions {
  missingTableAction?: 'ignore' | 'error' | string;
}

export interface ApplyDataSetChangeSetResult {
  dataSetName: string;
  appliedTables: Array<{ tableName: string; summary: ApplyChangeSetResult }>;
  skippedTables: string[];
}

export interface DataTableMergeResult {
  tableName: string;
  addedColumns: string[];
  ignoredColumns: string[];
  updatedRows: number;
  insertedRows: number;
  preservedRows: number;
  skippedRows: number;
  primaryKeyAdded: string[] | null;
}

export interface MergeRowsResult {
  updatedRows: number;
  insertedRows: number;
  skippedRows: number;
}

export interface SchemaComparison {
  missingColumns: string[];
  extraColumns: string[];
  typeMismatches: Array<{ column: string; thisType?: string | null; otherType?: string | null }>;
  nullabilityDifferences: Array<{ column: string; thisAllowNull?: boolean; otherAllowNull?: boolean }>;
}

export interface SchemaUpdateResult {
  addedColumns: string[];
  removedColumns: string[];
  modifiedColumns: Array<{ column: string; change: string; from: unknown; to: unknown }>;
}

export interface DataTableSchema {
  tableName?: string;
  namespace?: string;
  prefix?: string;
  caseSensitive?: boolean;
  locale?: string;
  displayExpression?: string;
  extendedProperties?: Record<string, unknown>;
  columns: ColumnDefinition[];
  primaryKey?: string[] | null;
  primaryKeyName?: string;
  uniqueConstraints?: Array<{ columns: string[]; name?: string }>;
  checkConstraints?: Array<{ expression: string; name?: string }>;
}

export interface ToObjectsOptions {
  includeDeleted?: boolean;
  includeRowState?: boolean;
  includeOriginalValues?: boolean;
  onlyChanged?: boolean;
  columnNameMapping?: Record<string, string> | ((columnName: string) => string) | null;
  dateMode?: 'date' | 'iso-string';
  bigIntMode?: 'bigint' | 'string';
}

export interface DataTableJson {
  tableName: string;
  columns: Array<{
    name: string;
    dataType?: string | null;
    allowNull?: boolean;
    primaryKey?: boolean;
    unique?: boolean;
    readOnly?: boolean;
    maxLength?: number | null;
    sourceColumn?: string | null;
  }>;
  rows: DataRecord[];
}

export interface DataSetJson {
  dataSetName: string;
  tables: DataTableJson[];
  relations: Array<{
    name?: string;
    parentTable?: string;
    parentColumn?: string;
    childTable?: string;
    childColumn?: string;
    parentColumns?: string[];
    childColumns?: string[];
  }>;
}

export interface DataSetMergeResult {
  dataSetName: string;
  mergedTables: Array<{ tableName: string; result: DataTableMergeResult }>;
  addedTables: string[];
  ignoredTables: string[];
  relationsAdded: string[];
}

export interface RelationDefinition {
  name?: string;
  relationName?: string;
  parentTable: string;
  parentColumn?: string;
  childTable: string;
  childColumn?: string;
  parentColumns?: string[];
  childColumns?: string[];
  createConstraints?: boolean;
  nested?: boolean;
  deleteRule?: RuleValue | string;
  updateRule?: RuleValue | string;
  acceptRejectRule?: AcceptRejectRuleValue | string;
}

export interface DataSetLoadOptions extends DataTableLoadOptions {
  dataSetName?: string;
  tableNames?: Array<string | DataTableLoadOptions>;
  tables?: Array<string | DataTableLoadOptions>;
  tableOptions?: DataTableLoadOptions[];
  relations?: RelationDefinition[];
  /** Default for relations without an explicit createConstraints (default true, like .NET). */
  createConstraints?: boolean;
}

export type RowFilter<TRow extends object = DataRecord> =
  | string
  | DataExpression
  | Partial<Record<keyof TRow | string, unknown>>
  | ((row: TypedDataRow<TRow>) => boolean);
/** @deprecated use RowFilter */
export type DataViewFilter<TRow extends object = DataRecord> = RowFilter<TRow>;

export type SortSpec<TRow extends object = DataRecord> =
  | string
  | ((a: DataRow<TRow>, b: DataRow<TRow>) => number)
  | ((row: DataRow<TRow>) => unknown)
  | Array<string | { column: keyof TRow & string | string; order?: SortDirection }>;

export interface WriteXmlOptions {
  mode?: XmlWriteModeValue;
  writeHierarchy?: boolean;
  declaration?: boolean;
}

/** A file path, a callback receiving the XML, or a writable stream. */
export type XmlTarget = string | ((xml: string) => void) | { write(chunk: string): unknown };
/** An XML string, a Buffer or a file path. */
export type XmlSource = string | Uint8Array;

export interface LoadErrorEventArgs {
  error: Error;
  values: unknown[];
  table: DataTable<any>;
  /** Set to true to skip the failing row. */
  continue: boolean;
}

// =====================================================================
// DataColumn
// =====================================================================

export class DataColumn {
  constructor(
    columnName?: string,
    dataType?: DataTypeInput,
    allowNullOrExpressionOrOptions?: boolean | ColumnExpression | DataColumnOptions,
    defaultValueOrMapping?: unknown
  );

  columnName: string;
  caption: string;
  dataType: DataTypeName;
  readonly dataTypeName: string;
  allowNull: boolean;
  allowDBNull: boolean;
  defaultValue: unknown;
  expression: ColumnExpression | null;
  readOnly: boolean;
  unique: boolean;
  maxLength: number | null;
  autoIncrement: boolean;
  autoIncrementSeed: number;
  autoIncrementStep: number;
  columnMapping: MappingTypeValue;
  dateTimeMode: DataSetDateTimeValue;
  namespace: string;
  prefix: string;
  sourceColumn: string | null;
  metadata: unknown;
  extendedProperties: PropertyCollection;

  readonly ordinal: number;
  readonly table: DataTable<any> | null;
  readonly isComputed: boolean;
  readonly isPrimaryKey: boolean;

  setOrdinal(ordinal: number): void;
  clone(): DataColumn;
  toString(): string;
  toJSON(): Omit<DataColumnDebugView, 'type' | 'tableName'>;
  toDebugView(): DataColumnDebugView;
}

export interface DataColumnCollection extends Iterable<DataColumn>, EventEmitter {
  readonly count: number;
  readonly length: number;
  readonly [index: number]: DataColumn | undefined;

  add(): DataColumn;
  add(column: DataColumn): DataColumn;
  add(columnName: string, dataType?: DataTypeInput, expressionOrOptions?: ColumnExpression | DataColumnOptions): DataColumn;
  addRange(columns: DataColumn[]): void;
  canRemove(column: DataColumn | string): boolean;
  remove(column: DataColumn | string): void;
  removeAt(index: number): void;
  clear(): void;
  contains(columnName: string): boolean;
  has(columnName: string): boolean;
  indexOf(column: DataColumn | string): number;
  /** Throws ColumnNotFoundError when missing. */
  get(columnNameOrIndex: string | number | DataColumn): DataColumn;
  item(columnNameOrIndex: string | number): DataColumn;
  /** Returns null when missing. */
  find(columnName: string): DataColumn | null;
  resolveName(columnName: string): string | null;
  toArray(): DataColumn[];
  map<T>(fn: (column: DataColumn, index: number) => T): T[];
  forEach(fn: (column: DataColumn, index: number) => void): void;
  filter(fn: (column: DataColumn, index: number) => boolean): DataColumn[];
  copyTo(array: DataColumn[], index?: number): DataColumn[];
  toJSON(): Array<Omit<DataColumnDebugView, 'type' | 'tableName'>>;
  toDebugView(): DataColumnCollectionDebugView;
  setPrimaryKey(columnNames: string | string[]): void;
  getPrimaryKey(): string[];
  clearPrimaryKey(): void;
}

// =====================================================================
// Constraints
// =====================================================================

export abstract class Constraint {
  constraintName: string;
  readonly table: DataTable<any> | null;
  extendedProperties: PropertyCollection;
  toString(): string;
}

export class UniqueConstraint extends Constraint {
  constructor(columns: DataColumn | DataColumn[], isPrimaryKey?: boolean);
  constructor(name: string, columns: DataColumn | DataColumn[] | string | string[], isPrimaryKey?: boolean);
  readonly columns: DataColumn[];
  readonly columnNames: string[];
  isPrimaryKey: boolean;
  equals(other: unknown): boolean;
}

export class ForeignKeyConstraint extends Constraint {
  constructor(parentColumns: DataColumn | DataColumn[], childColumns: DataColumn | DataColumn[]);
  constructor(name: string, parentColumns: DataColumn | DataColumn[], childColumns: DataColumn | DataColumn[]);
  /** Child (foreign key) columns. */
  readonly columns: DataColumn[];
  /** Parent (referenced) columns. */
  readonly relatedColumns: DataColumn[];
  readonly relatedTable: DataTable<any>;
  deleteRule: RuleValue;
  updateRule: RuleValue;
  acceptRejectRule: AcceptRejectRuleValue;
}

/** SQL-style CHECK constraint (extension, not part of System.Data). */
export class CheckConstraint extends Constraint {
  constructor(name: string, predicate: string | ((row: any, dataRow: DataRow<any>, table: DataTable<any>) => boolean));
  readonly name: string;
  readonly expression: string | null;
  readonly predicate: (row: any) => boolean;
}

export interface ConstraintCollection extends Iterable<Constraint>, EventEmitter {
  readonly count: number;
  readonly length: number;
  readonly [index: number]: Constraint | undefined;
  add<T extends Constraint>(constraint: T): T;
  add(name: string, columns: DataColumn | DataColumn[] | string | string[], isPrimaryKey?: boolean): UniqueConstraint;
  add(name: string, parentColumns: DataColumn | DataColumn[], childColumns: DataColumn | DataColumn[]): ForeignKeyConstraint;
  add(name: string, predicate: string | ((row: any) => boolean)): CheckConstraint;
  addRange(constraints: Constraint[]): void;
  canRemove(constraint: Constraint | string): boolean;
  remove(constraint: Constraint | string): void;
  removeAt(index: number): void;
  clear(): void;
  contains(name: string): boolean;
  get(nameOrIndex: string | number): Constraint | null;
  item(nameOrIndex: string | number): Constraint | null;
  indexOf(constraint: Constraint | string): number;
  toArray(): Constraint[];
}

// =====================================================================
// DataRow
// =====================================================================

export class DataRow<TRow extends object = DataRecord> {
  constructor(table: DataTable<TRow>);

  readonly table: DataTable<TRow>;
  readonly rowState: DataRowStateValue;
  /** True while the row is between beginEdit() and endEdit()/cancelEdit(). */
  readonly isEditing: boolean;
  itemArray: unknown[];
  rowError: string;
  readonly hasErrors: boolean;

  get<K extends keyof TRow & string>(column: K, version?: DataRowVersionValue): TRow[K];
  get(column: string | number | DataColumn, version?: DataRowVersionValue): unknown;
  item<K extends keyof TRow & string>(column: K, version?: DataRowVersionValue): TRow[K];
  item(column: string | number | DataColumn, version?: DataRowVersionValue): unknown;
  /** Typed accessor (DataRowExtensions.Field<T>). */
  field<T = unknown>(column: string | number | DataColumn, version?: DataRowVersionValue): T;
  set<K extends keyof TRow & string>(column: K, value: TRow[K] | null): void;
  set(column: string | number | DataColumn, value: unknown): void;
  setField(column: string | number | DataColumn, value: unknown): void;
  isNull(column: string | number | DataColumn, version?: DataRowVersionValue): boolean;
  hasVersion(version: DataRowVersionValue): boolean;
  hasChanges(): boolean;
  getRowState(): DataRowStateValue;

  beginEdit(): this;
  endEdit(): this;
  cancelEdit(): this;
  acceptChanges(): void;
  rejectChanges(): void;
  /** Added rows are removed; other rows become Deleted until acceptChanges(). */
  delete(): void;
  setAdded(): void;
  setModified(): void;

  setColumnError(column: string | number | DataColumn, error: string | null): void;
  getColumnError(column: string | number | DataColumn): string;
  getColumnsInError(): DataColumn[];
  clearErrors(): void;

  getChildRows(relation?: DataRelation | string | null, version?: DataRowVersionValue): DataRow<any>[];
  getParentRow(relation?: DataRelation | string | null, version?: DataRowVersionValue): DataRow<any> | null;
  getParentRows(relation?: DataRelation | string | null, version?: DataRowVersionValue): DataRow<any>[];
  setParentRow(parentRow: DataRow<any> | null, relation?: DataRelation | string): void;

  toObject(version?: DataRowVersionValue): TRow & DataRecord;
  toJSON(): TRow & DataRecord;
  toString(): string;
  toDebugView(): DataRowDebugView;

  readonly currentValues: (TRow & DataRecord) | null;
  readonly originalValues: (Partial<TRow> & DataRecord) | null;
  readonly proposedValues: (Partial<TRow> & DataRecord) | null;
}

/** A DataRow with typed column accessors (`row.name`, `row.name = 'x'`). */
export type TypedDataRow<TRow extends object = DataRecord> = DataRow<TRow> & TRow;

export interface DataRowCollection<TRow extends object = DataRecord> extends Iterable<TypedDataRow<TRow>> {
  readonly count: number;
  readonly length: number;
  readonly [index: number]: TypedDataRow<TRow>;
  (index: number): TypedDataRow<TRow> | undefined;

  add(row: DataRow<TRow> | Partial<TRow> | DataRecord | unknown[]): TypedDataRow<TRow>;
  insertAt(row: DataRow<TRow> | Partial<TRow> | unknown[], position: number): TypedDataRow<TRow>;
  /** Delete + AcceptChanges: the row becomes Detached. */
  remove(row: DataRow<TRow>): void;
  removeAt(index: number): void;
  clear(): void;
  /** Finds by primary key value(s); throws MissingPrimaryKeyError when the table has no key. */
  find(key: unknown | unknown[] | Partial<TRow> | ((row: DataRow<TRow>) => boolean)): TypedDataRow<TRow> | null;
  contains(key: unknown): boolean;
  indexOf(row: DataRow<TRow>): number;
  get(index: number): TypedDataRow<TRow> | undefined;
  item(index: number): TypedDataRow<TRow> | undefined;
  countRows(): number;
  toArray(): Array<TypedDataRow<TRow>>;
  copyTo(array: DataRow<TRow>[], index?: number): DataRow<TRow>[];
  map<T>(fn: (row: TypedDataRow<TRow>, index: number) => T): T[];
  filter(fn: (row: TypedDataRow<TRow>, index: number) => boolean): Array<TypedDataRow<TRow>>;
  forEach(fn: (row: TypedDataRow<TRow>, index: number) => void): void;
  some(fn: (row: TypedDataRow<TRow>, index: number) => boolean): boolean;
  every(fn: (row: TypedDataRow<TRow>, index: number) => boolean): boolean;
  reduce<T>(fn: (acc: T, row: TypedDataRow<TRow>, index: number) => T, initial: T): T;
  toJSON(): Array<TRow & DataRecord>;
  toDebugView(options?: DebugViewOptions): DataRowCollectionDebugView;
}

// =====================================================================
// DataTable
// =====================================================================

export class DataTable<TRow extends object = DataRecord> extends EventEmitter implements Iterable<TypedDataRow<TRow>> {
  constructor(tableName?: string, tableNamespace?: string);

  tableName: string;
  namespace: string;
  prefix: string;
  caseSensitive: boolean;
  locale: string | undefined;
  displayExpression: string;
  minimumCapacity: number;
  remotingFormat: 'Xml' | 'Binary';
  extendedProperties: PropertyCollection;
  /** Primary key columns; accepts DataColumn[] or column names. */
  primaryKey: DataColumn[];

  readonly rows: DataRowCollection<TRow>;
  readonly columns: DataColumnCollection;
  readonly constraints: ConstraintCollection;
  readonly dataSet: DataSet | null;
  readonly childRelations: DataRelation[];
  readonly parentRelations: DataRelation[];
  readonly hasErrors: boolean;
  readonly isInitialized: boolean;
  readonly defaultView: DataView<TRow>;

  on<K extends keyof DataTableEvents<TRow>>(eventName: K, handler: (args: DataTableEvents<TRow>[K]) => void): this;
  on(eventName: string, handler: (payload: any) => void): this;

  // ---- .NET API
  newRow(): TypedDataRow<TRow>;
  acceptChanges(): void;
  rejectChanges(): void;
  beginInit(): void;
  endInit(): void;
  beginLoadData(): this;
  endLoadData(): this;
  clear(): void;
  reset(): void;
  /** Copies the schema only. */
  clone(): DataTable<TRow>;
  /** Copies schema and data, preserving row states and versions. */
  copy(): DataTable<TRow>;
  importRow(row: DataRow<any>): TypedDataRow<TRow> | null;
  compute(expression: string, filter?: RowFilter<TRow> | null): any;
  /** A copy containing only the changed rows, or null when there are none. */
  getChanges(rowStates?: RowStateInput): DataTable<TRow> | null;
  getChangedRows(rowStates?: RowStateInput): Array<TypedDataRow<TRow>>;
  getErrors(): Array<TypedDataRow<TRow>>;
  hasChanges(rowStates?: RowStateInput): boolean;
  select(filter?: RowFilter<TRow> | null, sort?: SortSpec<TRow> | null, recordStates?: DataViewRowStateInput): Array<TypedDataRow<TRow>>;
  loadDataRow(values: unknown[] | Partial<TRow>, acceptChangesOrLoadOption?: boolean | LoadOptionValue): TypedDataRow<TRow>;
  load(
    reader: DataTableReader | DataTable<any> | DataRecord[] | IDataReaderLike,
    loadOption?: LoadOptionValue,
    errorHandler?: (args: LoadErrorEventArgs) => void
  ): this;
  merge(table: DataTable<any>, preserveChanges?: boolean, missingSchemaAction?: MissingSchemaActionValue | string): DataTableMergeResult;
  merge(table: DataTable<any>, options: DataTableMergeOptions): DataTableMergeResult;
  createDataReader(): DataTableReader;
  getXml(): string;
  getXmlSchema(): string;
  writeXml(target?: XmlTarget | XmlWriteModeValue | WriteXmlOptions, modeOrOptions?: XmlWriteModeValue | WriteXmlOptions): string;
  writeXmlSchema(target?: XmlTarget): string;
  readXml(source: XmlSource, mode?: XmlReadModeValue): XmlReadModeValue;
  readXmlSchema(source: XmlSource): void;
  asEnumerable(): Enumerable<TypedDataRow<TRow>>;
  asDataView(): DataView<TRow>;
  toString(): string;

  // ---- 2.x extensions
  addColumn(columnName: string, dataType?: DataTypeInput, options?: ColumnExpression | DataColumnOptions): DataColumn;
  removeColumn(columnName: string): void;
  columnExists(columnName: string): boolean;
  addRow(values: DataRow<TRow> | Partial<TRow> | DataRecord | unknown[]): TypedDataRow<TRow>;
  removeRow(index: number): void;
  deleteRow(index: number): void;
  setPrimaryKey(columnNames: string | string[]): void;
  getPrimaryKey(): string[];
  find(key: unknown): TypedDataRow<TRow> | null;
  findByPrimaryKey(key: unknown): TypedDataRow<TRow> | null;
  addUniqueConstraint(columns: string | string[], name?: string): UniqueConstraint;
  getUniqueConstraints(): UniqueConstraint[];
  addCheckConstraint(predicate: string | ((row: any, dataRow?: DataRow<TRow>, table?: DataTable<TRow>) => boolean), name?: string): CheckConstraint;
  addCheckConstraint(name: string, predicate: string | ((row: any) => boolean)): CheckConstraint;
  getCheckConstraints(): CheckConstraint[];

  static fromObjects<TRow extends object = DataRecord>(objects: TRow[], options?: DataTableLoadOptions): DataTable<TRow>;
  static fromRows<TRow extends object = DataRecord>(rows: TRow[], options?: DataTableLoadOptions): DataTable<TRow>;
  static fromRecords<TRow extends object = DataRecord>(records: TRow[], options?: DataTableLoadOptions): DataTable<TRow>;
  static fromQueryResult<TRow extends object = DataRecord>(queryResult: unknown, options?: QueryResultMapOptions): DataTable<TRow>;

  selectRows(filter?: RowFilter<TRow> | null, sort?: SortSpec<TRow> | null, rowStateFilter?: DataViewRowStateInput | null): Array<TypedDataRow<TRow>>;
  join(otherTable: DataTable<any>, options: {
    type?: 'inner' | 'left' | 'right' | 'full' | 'outer';
    on?: string | string[];
    leftKey?: string | string[] | ((row: DataRow<any>) => unknown);
    rightKey?: string | string[] | ((row: DataRow<any>) => unknown);
    select?: (left: DataRow<any> | null, right: DataRow<any> | null) => DataRecord;
    tableName?: string;
    primaryKey?: string | string[];
    caseSensitive?: boolean;
  }): DataTable<any>;
  groupBy(
    keys: string | string[] | ((row: DataRow<TRow>) => unknown),
    aggregations?: Record<string, string | ((rows: Array<DataRow<TRow>>) => unknown) | { fn?: string; column?: string }>
  ): DataRecord[];
  distinct(columns: string | string[]): DataTable<any>;
  union(otherTable: DataTable<any>, options?: { tableName?: string; caseSensitive?: boolean; primaryKey?: string | string[] }): DataTable<TRow>;
  sort(columnNameOrComparer: string | ((a: DataRow<TRow>, b: DataRow<TRow>) => number), order?: SortDirection): this;
  sortBy(expression: (row: DataRow<TRow>) => unknown): this;
  sortMultiple(...sortCriteria: Array<{ column: keyof TRow & string | string; order?: SortDirection }>): this;
  findRows(criteria: Partial<TRow> | DataRecord | ((row: TypedDataRow<TRow>) => boolean)): Array<TypedDataRow<TRow>>;
  findOne(criteria: Partial<TRow> | DataRecord | ((row: TypedDataRow<TRow>) => boolean)): TypedDataRow<TRow> | null;
  loadFromQuery(queryResults: TRow[]): this;
  loadFromQueryAsync(queryPromise: Promise<TRow[]>): Promise<this>;
  loadRows(rows: unknown[], options?: DataTableLoadOptions): this;
  mergeRows(rows: unknown[], options?: MergeRowsOptions): MergeRowsResult;
  exportSchema(): DataTableSchema;
  compareSchema(otherTable: DataTable<any>): SchemaComparison;
  updateSchema(sourceTable: DataTable<any>, addMissingColumns?: boolean, removeExtraColumns?: boolean): SchemaUpdateResult;
  serializeSchema(): string;
  createView(options?: { filter?: RowFilter<TRow>; sort?: SortSpec<TRow>; rowStateFilter?: DataViewRowStateInput }): DataView<TRow>;

  toObjects(options?: ToObjectsOptions): Array<TRow & DataRecord>;
  toArray(options?: ToObjectsOptions): Array<TRow & DataRecord>;
  getSchema(): DataTableSchemaDebugView;
  getPreview(maxRows?: number): DataRecord[];
  toConsoleTable(): DataRecord[];
  toDebugView(options?: DebugViewOptions): DataTableDebugView;
  toDebugString(options?: DebugStringOptions): string;
  toJSON(): DataTableJson;
  serialize(options?: { asObject?: false; space?: number }): string;
  serialize(options: { asObject: true }): DataRecord;

  acceptAllChanges(): void;
  rejectAllChanges(): void;
  getChangeSet(options?: ChangeSetOptions): DataTableChangeSet;
  getCommands(options?: ChangeSetOptions): {
    tableName: string;
    primaryKey: string[];
    inserts: Array<{ tableName: string; key: DataRecord | null; values: DataRecord }>;
    updates: Array<{ tableName: string; key: DataRecord | null; originalKey: DataRecord | null; values: DataRecord; originalValues: DataRecord; changedColumns: string[] }>;
    deletes: Array<{ tableName: string; key: DataRecord | null; originalValues: DataRecord }>;
  };
  applyChangeSet(changeSet: DataTableChangeSet | DataTableChangeSetObject | unknown, options?: ApplyChangeSetOptions): ApplyChangeSetResult;
  getRowsByState(state: DataRowStateValue | string): Array<TypedDataRow<TRow>>;
  getChangesSummary(): {
    totalRows: number;
    addedCount: number;
    modifiedCount: number;
    deletedCount: number;
    unchangedCount: number;
    hasChanges: boolean;
    addedRows: Array<DataRow<TRow>>;
    modifiedRows: Array<DataRow<TRow>>;
    deletedRows: Array<DataRow<TRow>>;
  };
  clearChanges(): void;

  [Symbol.iterator](): IterableIterator<TypedDataRow<TRow>>;

  static importSchema<TRow extends object = DataRecord>(schema: DataTableSchema): DataTable<TRow>;
  static deserializeSchema<TRow extends object = DataRecord>(schemaJson: string): DataTable<TRow>;
  static deserialize<TRow extends object = DataRecord>(input: string | DataRecord): DataTable<TRow>;
}

// =====================================================================
// DataRelation
// =====================================================================

export class DataRelation {
  constructor(relationName: string, parentColumns: DataColumn | DataColumn[], childColumns: DataColumn | DataColumn[], createConstraints?: boolean);

  relationName: string;
  nested: boolean;
  extendedProperties: PropertyCollection;
  readonly parentColumns: DataColumn[];
  readonly childColumns: DataColumn[];
  readonly parentColumn: DataColumn;
  readonly childColumn: DataColumn;
  readonly parentTable: DataTable<any>;
  readonly childTable: DataTable<any>;
  readonly dataSet: DataSet | null;
  readonly parentKeyConstraint: UniqueConstraint | null;
  readonly childKeyConstraint: ForeignKeyConstraint | null;

  getChildRows(parentRow: DataRow<any>, version?: DataRowVersionValue): DataRow<any>[];
  getParentRow(childRow: DataRow<any>, version?: DataRowVersionValue): DataRow<any> | null;
  getParentRows(childRow: DataRow<any>, version?: DataRowVersionValue): DataRow<any>[];
  isValid(parentRow: DataRow<any>, childRow: DataRow<any>): boolean;
  toString(): string;
  toJSON(): DataRecord;
}

// =====================================================================
// DataView / DataRowView
// =====================================================================

export class DataRowView<TRow extends object = DataRecord> {
  readonly dataView: DataView<TRow>;
  readonly row: TypedDataRow<TRow>;
  readonly rowVersion: DataRowVersionValue;
  readonly isNew: boolean;
  readonly isEdit: boolean;
  get<K extends keyof TRow & string>(column: K, version?: DataRowVersionValue): TRow[K];
  get(column: string | number | DataColumn, version?: DataRowVersionValue): unknown;
  item(column: string | number | DataColumn): unknown;
  set(column: string | number | DataColumn, value: unknown): this;
  beginEdit(): void;
  endEdit(): void;
  cancelEdit(): void;
  delete(): void;
  createChildView(relation: DataRelation | string, followParent?: boolean): DataView<any>;
  toObject(): TRow & DataRecord;
  toJSON(): TRow & DataRecord;
}

export type TypedDataRowView<TRow extends object = DataRecord> = DataRowView<TRow> & TRow;

export interface ListChangedEventArgs {
  listChangedType: ListChangedTypeValue;
  newIndex: number;
  view: DataView<any>;
}

export class DataView<TRow extends object = DataRecord> extends EventEmitter implements Iterable<TypedDataRowView<TRow>> {
  constructor(
    table?: DataTable<TRow> | null,
    rowFilter?: RowFilter<TRow> | null,
    sort?: SortSpec<TRow> | null,
    rowState?: DataViewRowStateInput | SortDirection
  );

  table: DataTable<TRow> | null;
  /** ADO.NET filter expression ('' when a predicate is used). Accepts predicates and criteria objects too. */
  rowFilter: string | RowFilter<TRow>;
  /** Sort expression ("Name ASC, Age DESC"). */
  sort: string;
  rowStateFilter: number;
  applyDefaultSort: boolean;
  allowNew: boolean;
  allowEdit: boolean;
  allowDelete: boolean;
  readonly count: number;
  readonly length: number;
  readonly isOpen: boolean;

  on(eventName: 'listChanged', handler: (args: ListChangedEventArgs) => void): this;
  on(eventName: string, handler: (payload: any) => void): this;

  get(index: number): TypedDataRowView<TRow>;
  item(index: number): TypedDataRowView<TRow>;
  addNew(): TypedDataRowView<TRow>;
  delete(index: number): void;
  find(key: unknown | unknown[]): number;
  findRows(key: unknown | unknown[]): Array<TypedDataRowView<TRow>>;
  toTable(): DataTable<TRow>;
  toTable(tableName: string): DataTable<TRow>;
  toTable(distinct: boolean, ...columnNames: Array<string | string[]>): DataTable<any>;
  toTable(tableName: string, distinct: boolean, ...columnNames: Array<string | string[]>): DataTable<any>;
  close(): void;
  dispose(): void;
  open(): void;
  compute(expression: string): any;

  // 2.x fluent API
  setFilter(filter: RowFilter<TRow> | null): this;
  filter(filter: RowFilter<TRow> | null): this;
  where(columnName: keyof TRow & string | string, operator: string, value: unknown): this;
  setSort(sort: SortSpec<TRow> | null, order?: SortDirection): this;
  orderBy(columnName: keyof TRow & string | string, direction?: SortDirection): this;
  thenBy(columnName: keyof TRow & string | string, direction?: SortDirection): this;
  take(count: number): this;
  skip(count: number): this;
  getRows(): Array<TypedDataRow<TRow>>;
  toDataTable(): DataTable<TRow>;
  toArray(): Array<TRow & DataRecord>;
  toJSON(): Array<TRow & DataRecord>;
  toObjects(options?: { includeDeleted?: boolean }): Array<TRow & DataRecord>;
  getPreview(maxRows?: number): DataRecord[];
  toDebugView(options?: DebugViewOptions): DataViewDebugView;
  readonly firstRow: TypedDataRow<TRow> | null;
  row(index: number): TypedDataRow<TRow>;

  [Symbol.iterator](): IterableIterator<TypedDataRowView<TRow>>;
}

// =====================================================================
// DataSet
// =====================================================================

export interface DataTableCollection extends Iterable<DataTable<any>>, EventEmitter {
  readonly count: number;
  readonly length: number;
  readonly size: number;
  readonly [index: number]: DataTable<any> | undefined;
  add<TRow extends object = DataRecord>(table?: DataTable<TRow>): DataTable<TRow>;
  add<TRow extends object = DataRecord>(tableName: string, tableNamespace?: string): DataTable<TRow>;
  addRange(tables: DataTable<any>[]): void;
  canRemove(table: DataTable<any> | string): boolean;
  remove(table: DataTable<any> | string, options?: { force?: boolean }): DataTable<any>;
  removeAt(index: number): DataTable<any>;
  clear(): void;
  contains(name: string, tableNamespace?: string): boolean;
  has(name: string): boolean;
  indexOf(table: DataTable<any> | string): number;
  /** Returns undefined when missing (Map.get semantics). */
  get<TRow extends object = DataRecord>(nameOrIndex: string | number, tableNamespace?: string): DataTable<TRow> | undefined;
  item<TRow extends object = DataRecord>(nameOrIndex: string | number, tableNamespace?: string): DataTable<TRow> | null;
  keys(): IterableIterator<string>;
  values(): IterableIterator<DataTable<any>>;
  entries(): IterableIterator<[string, DataTable<any>]>;
  forEach(callback: (table: DataTable<any>, tableName: string, collection: DataTableCollection) => void): void;
  toArray(): DataTable<any>[];
  map<T>(fn: (table: DataTable<any>, index: number) => T): T[];
  filter(fn: (table: DataTable<any>, index: number) => boolean): DataTable<any>[];
  find(nameOrPredicate: string | ((table: DataTable<any>) => boolean)): DataTable<any> | null | undefined;
}

export interface DataRelationCollection extends Iterable<DataRelation>, EventEmitter {
  readonly count: number;
  readonly length: number;
  readonly [index: number]: DataRelation | undefined;
  add(relation: DataRelation): DataRelation;
  add(parentColumns: DataColumn | DataColumn[], childColumns: DataColumn | DataColumn[]): DataRelation;
  add(name: string, parentColumns: DataColumn | DataColumn[], childColumns: DataColumn | DataColumn[], createConstraints?: boolean): DataRelation;
  addRange(relations: DataRelation[]): void;
  canRemove(relation: DataRelation | string): boolean;
  remove(relation: DataRelation | string): DataRelation;
  removeAt(index: number): DataRelation;
  clear(): void;
  contains(name: string): boolean;
  get(nameOrIndex: string | number): DataRelation | null;
  item(nameOrIndex: string | number): DataRelation | null;
  indexOf(relation: DataRelation | string): number;
  toArray(): DataRelation[];
  find(predicate: string | ((relation: DataRelation) => boolean)): DataRelation | undefined;
  findIndex(predicate: (relation: DataRelation) => boolean): number;
  filter(predicate: (relation: DataRelation) => boolean): DataRelation[];
  map<T>(fn: (relation: DataRelation, index: number) => T): T[];
  forEach(fn: (relation: DataRelation, index: number) => void): void;
  some(fn: (relation: DataRelation) => boolean): boolean;
  every(fn: (relation: DataRelation) => boolean): boolean;
}

export class DataSet extends EventEmitter {
  constructor(dataSetName?: string);

  dataSetName: string;
  namespace: string;
  prefix: string;
  caseSensitive: boolean;
  locale: string | undefined;
  /** Setting it back to true validates every row and throws ConstraintException on violations. */
  enforceConstraints: boolean;
  remotingFormat: 'Xml' | 'Binary';
  extendedProperties: PropertyCollection;
  readonly tables: DataTableCollection;
  readonly relations: DataRelationCollection;
  readonly hasErrors: boolean;
  readonly isInitialized: boolean;

  on(eventName: 'mergeFailed', handler: (args: MergeFailedEventArgs) => void): this;
  on(eventName: string, handler: (payload: any) => void): this;

  static fromRecordsets(recordsets: unknown[][], options?: DataSetLoadOptions): DataSet;
  static fromQueryResult(queryResult: unknown, options?: DataSetLoadOptions & QueryResultMapOptions): DataSet;

  beginInit(): void;
  endInit(): void;
  acceptChanges(): void;
  rejectChanges(): void;
  clear(): void;
  reset(): void;
  /** Copies the structure (tables, relations, constraints) without data. */
  clone(): DataSet;
  /** Copies structure and data. */
  copy(): DataSet;
  /** Changed rows (plus the parent rows they need), or null. */
  getChanges(rowStates?: RowStateInput): DataSet | null;
  hasChanges(rowStates?: RowStateInput): boolean;
  merge(source: DataSet | DataTable<any> | DataRow<any>[], preserveChanges?: boolean, missingSchemaAction?: MissingSchemaActionValue | string): DataSetMergeResult;
  merge(source: DataSet | DataTable<any> | DataRow<any>[], options: DataTableMergeOptions): DataSetMergeResult;
  createDataReader(...tables: Array<DataTable<any> | string>): DataTableReader;
  load(reader: DataTableReader | IDataReaderLike, loadOption: LoadOptionValue, ...tables: Array<DataTable<any> | string>): this;
  getXml(): string;
  getXmlSchema(): string;
  writeXml(target?: XmlTarget | XmlWriteModeValue | WriteXmlOptions, modeOrOptions?: XmlWriteModeValue | WriteXmlOptions): string;
  writeXmlSchema(target?: XmlTarget): string;
  readXml(source: XmlSource, mode?: XmlReadModeValue): XmlReadModeValue;
  readXmlSchema(source: XmlSource): void;
  inferXmlSchema(source: XmlSource): XmlReadModeValue;
  toString(): string;

  // 2.x extensions
  addTable<TRow extends object = DataRecord>(table: DataTable<TRow>): DataTable<TRow>;
  addTable<TRow extends object = DataRecord>(tableName?: string): DataTable<TRow>;
  removeTable(table: string | DataTable<any>): DataTable<any>;
  /** Throws when the table does not exist. */
  table<TRow extends object = DataRecord>(tableName: string): DataTable<TRow>;
  hasTable(tableName: string): boolean;
  addRelation(relationName: string, parentColumns: DataColumn | DataColumn[], childColumns: DataColumn | DataColumn[], createConstraints?: boolean): DataRelation;
  addRelation(
    relationName: string,
    parentTable: string | DataTable<any>,
    childTable: string | DataTable<any>,
    parentColumns: string | string[],
    childColumns: string | string[],
    createConstraints?: boolean
  ): DataRelation;
  removeRelation(relationName: string): void;
  getRelations(tableName?: string | DataTable<any>): DataRelation[];
  getRelation(relationName: string): DataRelation;
  getChildRows(parentRow: DataRow<any>, relationName: string): DataRow<any>[];
  getParentRow(childRow: DataRow<any>, relationName: string): DataRow<any> | null;
  addForeignKeyConstraint(relationName: string, options?: {
    name?: string;
    deleteRule?: RuleValue | string;
    updateRule?: RuleValue | string;
    acceptRejectRule?: AcceptRejectRuleValue | string;
  }): ForeignKeyConstraint;
  getForeignKeyConstraints(): ForeignKeyConstraint[];
  getChangeSet(options?: ChangeSetOptions): DataSetChangeSet;
  getCommands(options?: ChangeSetOptions & { includeUnchangedTables?: boolean }): { dataSetName: string; tables: Array<ReturnType<DataTable['getCommands']>> };
  applyChangeSet(changeSet: DataSetChangeSet | DataSetChangeSetObject | unknown, options?: ApplyDataSetChangeSetOptions): ApplyDataSetChangeSetResult;
  getChangesSummary(): { addedCount: number; modifiedCount: number; deletedCount: number; unchangedCount: number; hasChanges: boolean; tables: DataRecord[] };
  getRowsByState(state: DataRowStateValue | string): DataRow<any>[];
  toJSON(): DataSetJson;
  serialize(options?: { asObject?: false; space?: number }): string;
  serialize(options: { asObject: true }): DataRecord;
  static deserialize(input: string | DataRecord): DataSet;
  toDebugView(options?: DebugViewOptions): DataSetDebugView;
  getSchema(): DataSetSchemaDebugView;
}

// =====================================================================
// DataTableReader
// =====================================================================

/** Minimal IDataReader shape accepted by DataTable.load(). */
export interface IDataReaderLike {
  read(): boolean;
  readonly fieldCount: number;
  getName(ordinal: number): string;
  getValue(ordinal: number): unknown;
  getDataTypeName?(ordinal: number): string;
  getSchemaTable?(): DataTable<any>;
  nextResult?(): boolean;
}

export class DataTableReader implements IDataReaderLike, Iterable<DataRecord> {
  constructor(tables: DataTable<any> | DataTable<any>[]);
  static fromObjects(objects: DataRecord[], options?: DataTableLoadOptions): DataTableReader;
  readonly fieldCount: number;
  readonly hasRows: boolean;
  readonly isClosed: boolean;
  readonly depth: number;
  readonly recordsAffected: number;
  read(): boolean;
  nextResult(): boolean;
  close(): void;
  dispose(): void;
  getName(ordinal: number): string;
  getOrdinal(name: string): number;
  getDataTypeName(ordinal: number): string;
  getFieldType(ordinal: number): string;
  getValue(ordinal: number): unknown;
  getValues(): unknown[];
  getValues(target: unknown[]): number;
  item(ordinalOrName: number | string): unknown;
  get(ordinalOrName: number | string): unknown;
  isDBNull(ordinal: number): boolean;
  getString(ordinal: number): string;
  getChar(ordinal: number): string;
  getBoolean(ordinal: number): boolean;
  getByte(ordinal: number): number;
  getInt16(ordinal: number): number;
  getInt32(ordinal: number): number;
  getInt64(ordinal: number): bigint;
  getFloat(ordinal: number): number;
  getDouble(ordinal: number): number;
  getDecimal(ordinal: number): number;
  getDateTime(ordinal: number): Date;
  getTimeSpan(ordinal: number): number;
  getGuid(ordinal: number): string;
  getBytes(ordinal: number): Uint8Array;
  getSchemaTable(): DataTable<any>;
  [Symbol.iterator](): IterableIterator<DataRecord>;
}

// =====================================================================
// Expressions
// =====================================================================

export interface ExpressionContext {
  table?: DataTable<any> | null;
  row?: DataRow<any> | DataRecord | null;
  version?: DataRowVersionValue;
  rows?: DataRow<any>[];
  caseSensitive?: boolean;
  locale?: string;
}

/** ADO.NET expression language (DataColumn.Expression, Select, Compute, RowFilter). */
export class DataExpression {
  constructor(expression: string);
  readonly expression: string;
  readonly dependencies: {
    columns: Set<string>;
    parent: Array<{ relation: string | null; column: string }>;
    child: Array<{ relation: string | null; column: string }>;
    aggregate: boolean;
  };
  readonly isRelational: boolean;
  static compile(expression: string): DataExpression;
  /** Evaluates an expression against a plain object: DataExpression.evaluate('a + b', { a: 1, b: 2 }). */
  static evaluate(expression: string, values?: DataRecord, options?: { caseSensitive?: boolean; locale?: string }): any;
  static registerFunction(
    name: string,
    /** Receives the evaluated arguments followed by the evaluation context. */
    fn: (...args: any[]) => unknown,
    options?: { minArgs?: number; maxArgs?: number }
  ): void;
  static readonly functions: string[];
  referencesColumn(columnName: string, caseSensitive?: boolean): boolean;
  validate(table: DataTable<any>): this;
  evaluate(context?: ExpressionContext): any;
  test(context?: ExpressionContext): boolean;
  toString(): string;
}

// =====================================================================
// LINQ to DataSet
// =====================================================================

export type KeySelector<T, K = unknown> = ((item: T) => K) | string | string[];

export class Enumerable<T> implements Iterable<T> {
  static from<T>(source: Iterable<T> | (() => Iterable<T>)): Enumerable<T>;
  static range(start: number, count: number): Enumerable<number>;
  static repeat<T>(value: T, count: number): Enumerable<T>;
  static empty<T = never>(): Enumerable<T>;

  where(predicate: (item: T, index: number) => boolean): Enumerable<T>;
  select<R>(selector: ((item: T, index: number) => R) | string): Enumerable<R>;
  selectMany<R>(selector: (item: T, index: number) => Iterable<R>): Enumerable<R>;
  selectMany<C, R>(selector: (item: T, index: number) => Iterable<C>, resultSelector: (item: T, child: C) => R): Enumerable<R>;
  ofType<R>(type: string | (new (...args: any[]) => R)): Enumerable<R>;
  cast<R>(): Enumerable<R>;
  distinct(comparer?: (a: T, b: T) => boolean): Enumerable<T>;
  distinctBy<K>(keySelector: KeySelector<T, K>, comparer?: (a: K, b: K) => boolean): Enumerable<T>;
  concat(other: Iterable<T>): Enumerable<T>;
  append(value: T): Enumerable<T>;
  prepend(value: T): Enumerable<T>;
  union(other: Iterable<T>, comparer?: (a: T, b: T) => boolean): Enumerable<T>;
  intersect(other: Iterable<T>, comparer?: (a: T, b: T) => boolean): Enumerable<T>;
  except(other: Iterable<T>, comparer?: (a: T, b: T) => boolean): Enumerable<T>;
  zip<U, R = [T, U]>(other: Iterable<U>, resultSelector?: (a: T, b: U) => R): Enumerable<R>;
  orderBy<K>(keySelector: KeySelector<T, K>, comparer?: (a: K, b: K) => number): OrderedEnumerable<T>;
  orderByDescending<K>(keySelector: KeySelector<T, K>, comparer?: (a: K, b: K) => number): OrderedEnumerable<T>;
  reverse(): Enumerable<T>;
  skip(count: number): Enumerable<T>;
  take(count: number): Enumerable<T>;
  skipWhile(predicate: (item: T, index: number) => boolean): Enumerable<T>;
  takeWhile(predicate: (item: T, index: number) => boolean): Enumerable<T>;
  chunk(size: number): Enumerable<T[]>;
  defaultIfEmpty(defaultValue?: T | null): Enumerable<T | null>;
  groupBy<K>(keySelector: KeySelector<T, K>): Enumerable<Grouping<K, T>>;
  groupBy<K, E>(keySelector: KeySelector<T, K>, elementSelector: KeySelector<T, E>, comparer?: (a: K, b: K) => boolean): Enumerable<Grouping<K, E>>;
  join<I, K, R>(inner: Iterable<I>, outerKey: KeySelector<T, K>, innerKey: KeySelector<I, K>, resultSelector: (outer: T, inner: I) => R, comparer?: (a: K, b: K) => boolean): Enumerable<R>;
  groupJoin<I, K, R>(inner: Iterable<I>, outerKey: KeySelector<T, K>, innerKey: KeySelector<I, K>, resultSelector: (outer: T, inner: Enumerable<I>) => R, comparer?: (a: K, b: K) => boolean): Enumerable<R>;
  first(predicate?: (item: T) => boolean): T;
  firstOrDefault(predicate?: (item: T) => boolean, defaultValue?: T | null): T | null;
  last(predicate?: (item: T) => boolean): T;
  lastOrDefault(predicate?: (item: T) => boolean, defaultValue?: T | null): T | null;
  single(predicate?: (item: T) => boolean): T;
  singleOrDefault(predicate?: (item: T) => boolean, defaultValue?: T | null): T | null;
  elementAt(index: number): T;
  elementAtOrDefault(index: number, defaultValue?: T | null): T | null;
  any(predicate?: (item: T) => boolean): boolean;
  all(predicate: (item: T) => boolean): boolean;
  contains(value: T, comparer?: (a: T, b: T) => boolean): boolean;
  count(predicate?: (item: T) => boolean): number;
  sum(selector?: KeySelector<T, number | bigint | null>): number;
  average(selector?: KeySelector<T, number | null>): number | null;
  min<R = T>(selector?: KeySelector<T, R>): R | null;
  max<R = T>(selector?: KeySelector<T, R>): R | null;
  minBy<K>(keySelector: KeySelector<T, K>): T | null;
  maxBy<K>(keySelector: KeySelector<T, K>): T | null;
  aggregate(func: (acc: T, item: T) => T): T;
  aggregate<A, R = A>(seed: A, func: (acc: A, item: T) => A, resultSelector?: (acc: A) => R): R;
  sequenceEqual(other: Iterable<T>, comparer?: (a: T, b: T) => boolean): boolean;
  toArray(): T[];
  toList(): T[];
  toMap<K, V = T>(keySelector: KeySelector<T, K>, elementSelector?: KeySelector<T, V>): Map<K, V>;
  toDictionary<K, V = T>(keySelector: KeySelector<T, K>, elementSelector?: KeySelector<T, V>): Map<K, V>;
  toLookup<K, V = T>(keySelector: KeySelector<T, K>, elementSelector?: KeySelector<T, V>): Map<K, V[]>;
  toSet(): Set<T>;
  forEach(callback: (item: T, index: number) => void): void;
  /** DataTableExtensions.CopyToDataTable: rows end Unchanged; Deleted rows throw. */
  copyToDataTable<R extends object = DataRecord>(table?: DataTable<R>, loadOption?: LoadOptionValue): DataTable<R>;
  asDataView<R extends object = DataRecord>(): DataView<R>;
  [Symbol.iterator](): Iterator<T>;
}

export class OrderedEnumerable<T> extends Enumerable<T> {
  thenBy<K>(keySelector: KeySelector<T, K>, comparer?: (a: K, b: K) => number): OrderedEnumerable<T>;
  thenByDescending<K>(keySelector: KeySelector<T, K>, comparer?: (a: K, b: K) => number): OrderedEnumerable<T>;
}

export class Grouping<K, T> extends Enumerable<T> {
  readonly key: K;
  readonly length: number;
}

// =====================================================================
// Collections exported as classes (runtime constructors)
// =====================================================================

export const DataColumnCollection: { new (table: DataTable<any>): DataColumnCollection };
export const DataRowCollection: { new <TRow extends object = DataRecord>(table: DataTable<TRow>): DataRowCollection<TRow> };
export const DataTableCollection: { new (dataSet: DataSet): DataTableCollection };
export const DataRelationCollection: { new (dataSet: DataSet): DataRelationCollection };
export const ConstraintCollection: { new (table: DataTable<any>): ConstraintCollection };
