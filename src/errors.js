'use strict';

/**
 * Error hierarchy modelled after the System.Data exceptions of .NET.
 *
 * Every error extends {@link DataTableError} (alias: DataException) so a single
 * `instanceof` check catches everything thrown by the library. The historical
 * names used by version 2.x are kept and the .NET names are exported as aliases.
 */
class DataTableError extends Error {
    constructor(message) {
        super(message);
        this.name = this.constructor.name;
    }
}

/** Column lookup failed (.NET: ArgumentException / IndexOutOfRangeException). */
class ColumnNotFoundError extends DataTableError {}
/** Value cannot be converted to the column DataType (.NET: ArgumentException / InvalidCastException). */
class TypeMismatchError extends DataTableError {}
/** Base class for every constraint violation (.NET: ConstraintException). */
class ConstraintViolationError extends DataTableError {}
/** Duplicate primary key value. */
class DuplicatePrimaryKeyError extends ConstraintViolationError {}
/** Attempt to change a ReadOnly / expression column (.NET: ReadOnlyException). */
class ReadOnlyColumnError extends ConstraintViolationError {}
/** Null assigned to a column with AllowDBNull = false (.NET: NoNullAllowedException). */
class NoNullAllowedError extends ConstraintViolationError {}
/** Foreign key / constraint definition violated (.NET: InvalidConstraintException). */
class InvalidConstraintError extends ConstraintViolationError {}
/** Operation not valid for the current DataRowState. */
class InvalidRowStateError extends DataTableError {}
/** The row does not belong to a table (.NET: RowNotInTableException). */
class RowNotInTableError extends InvalidRowStateError {}
/** Current values of a Deleted row are not accessible (.NET: DeletedRowInaccessibleException). */
class DeletedRowInaccessibleError extends InvalidRowStateError {}
/** The requested DataRowVersion does not exist (.NET: VersionNotFoundException). */
class VersionNotFoundError extends InvalidRowStateError {}
/** Operation needs a primary key (.NET: MissingPrimaryKeyException). */
class MissingPrimaryKeyError extends InvalidRowStateError {}
/** Schema is incompatible with the requested operation. */
class SchemaMismatchError extends DataTableError {}
/** A name (column, table, relation, constraint) is already in use (.NET: DuplicateNameException). */
class DuplicateNameError extends SchemaMismatchError {}
/** Base class for expression errors (.NET: InvalidExpressionException). */
class InvalidExpressionError extends DataTableError {}
/** Expression text cannot be parsed (.NET: SyntaxErrorException). */
class ExpressionSyntaxError extends InvalidExpressionError {}
/** Expression cannot be evaluated (.NET: EvaluateException). */
class EvaluateError extends InvalidExpressionError {}

module.exports = {
    DataTableError,
    ColumnNotFoundError,
    TypeMismatchError,
    ConstraintViolationError,
    DuplicatePrimaryKeyError,
    ReadOnlyColumnError,
    NoNullAllowedError,
    InvalidConstraintError,
    InvalidRowStateError,
    RowNotInTableError,
    DeletedRowInaccessibleError,
    VersionNotFoundError,
    MissingPrimaryKeyError,
    SchemaMismatchError,
    DuplicateNameError,
    InvalidExpressionError,
    ExpressionSyntaxError,
    EvaluateError,

    // .NET-style aliases
    DataException: DataTableError,
    ConstraintException: ConstraintViolationError,
    ReadOnlyException: ReadOnlyColumnError,
    NoNullAllowedException: NoNullAllowedError,
    InvalidConstraintException: InvalidConstraintError,
    RowNotInTableException: RowNotInTableError,
    DeletedRowInaccessibleException: DeletedRowInaccessibleError,
    VersionNotFoundException: VersionNotFoundError,
    MissingPrimaryKeyException: MissingPrimaryKeyError,
    DuplicateNameException: DuplicateNameError,
    InvalidExpressionException: InvalidExpressionError,
    SyntaxErrorException: ExpressionSyntaxError,
    EvaluateException: EvaluateError
};
