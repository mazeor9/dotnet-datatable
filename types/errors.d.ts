/** Base class of every error thrown by the library (System.Data.DataException). */
export class DataTableError extends Error {}

export class ColumnNotFoundError extends DataTableError {}
export class TypeMismatchError extends DataTableError {}

/** System.Data.ConstraintException */
export class ConstraintViolationError extends DataTableError {
  innerError?: Error;
}
export class DuplicatePrimaryKeyError extends ConstraintViolationError {}
/** System.Data.ReadOnlyException */
export class ReadOnlyColumnError extends ConstraintViolationError {}
/** System.Data.NoNullAllowedException */
export class NoNullAllowedError extends ConstraintViolationError {}
/** System.Data.InvalidConstraintException */
export class InvalidConstraintError extends ConstraintViolationError {}

export class InvalidRowStateError extends DataTableError {}
/** System.Data.RowNotInTableException */
export class RowNotInTableError extends InvalidRowStateError {}
/** System.Data.DeletedRowInaccessibleException */
export class DeletedRowInaccessibleError extends InvalidRowStateError {}
/** System.Data.VersionNotFoundException */
export class VersionNotFoundError extends InvalidRowStateError {}
/** System.Data.MissingPrimaryKeyException */
export class MissingPrimaryKeyError extends InvalidRowStateError {}

export class SchemaMismatchError extends DataTableError {}
/** System.Data.DuplicateNameException */
export class DuplicateNameError extends SchemaMismatchError {}

/** System.Data.InvalidExpressionException */
export class InvalidExpressionError extends DataTableError {}
/** System.Data.SyntaxErrorException */
export class ExpressionSyntaxError extends InvalidExpressionError {}
/** System.Data.EvaluateException */
export class EvaluateError extends InvalidExpressionError {}

// .NET-style aliases
export {
  DataTableError as DataException,
  ConstraintViolationError as ConstraintException,
  ReadOnlyColumnError as ReadOnlyException,
  NoNullAllowedError as NoNullAllowedException,
  InvalidConstraintError as InvalidConstraintException,
  RowNotInTableError as RowNotInTableException,
  DeletedRowInaccessibleError as DeletedRowInaccessibleException,
  VersionNotFoundError as VersionNotFoundException,
  MissingPrimaryKeyError as MissingPrimaryKeyException,
  DuplicateNameError as DuplicateNameException,
  InvalidExpressionError as InvalidExpressionException,
  ExpressionSyntaxError as SyntaxErrorException,
  EvaluateError as EvaluateException
};
