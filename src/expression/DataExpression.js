'use strict';

const DataTypes = require('../core/DataTypes');
const changeCounter = require('../core/changeCounter');
const { EvaluateError, ExpressionSyntaxError } = require('../errors');

/*
 * Implementation of the ADO.NET expression language used by DataColumn.Expression,
 * DataTable.Select(), DataTable.Compute() and DataView.RowFilter.
 *
 * Supported syntax
 *   literals      123  1.5  1e3  'text' ('' escapes a quote)  "text"  #2026-01-31#  TRUE FALSE NULL
 *   columns       Name  [Column With Spaces]  `Name`  json.path (property path into a value)
 *   relations     Parent.Col  Parent(RelationName).Col  Child.Col  Child(RelationName).Col (aggregates only)
 *   operators     AND OR NOT  = <> != < > <= >=  + - * / %  LIKE  NOT LIKE  IN (...)  NOT IN (...)
 *                 IS NULL  IS NOT NULL  BETWEEN x AND y  (also && || ! == === !== for JS developers)
 *   functions     CONVERT LEN ISNULL IIF TRIM SUBSTRING  + UPPER LOWER LTRIM RTRIM REPLACE LEFT RIGHT
 *                 CONCAT COALESCE ABS ROUND CEILING FLOOR POWER SQRT SIGN YEAR MONTH DAY HOUR MINUTE
 *                 SECOND NOW TODAY STARTSWITH ENDSWITH CONTAINS INDEXOF NULLIF (extensible)
 *   aggregates    SUM AVG MIN MAX COUNT STDEV VAR  (COUNT(*) supported)
 */

const KEYWORDS = new Set(['AND', 'OR', 'NOT', 'LIKE', 'IN', 'IS', 'NULL', 'TRUE', 'FALSE', 'BETWEEN']);
const AGGREGATES = new Set(['SUM', 'AVG', 'MIN', 'MAX', 'COUNT', 'STDEV', 'VAR']);

// ---------------------------------------------------------------------------
// Lexer
// ---------------------------------------------------------------------------

function tokenize(text) {
    const tokens = [];
    let i = 0;
    const n = text.length;

    const push = (type, value, pos, extra) => tokens.push({ type, value, pos, ...extra });

    while (i < n) {
        const c = text[i];

        if (/\s/.test(c)) {
            i++;
            continue;
        }

        const start = i;

        // String literal: '...' with '' escape (ADO.NET) and \' escape; "..." accepted too.
        if (c === "'" || c === '"') {
            const quote = c;
            i++;
            let value = '';
            let closed = false;
            while (i < n) {
                const ch = text[i];
                if (ch === '\\' && i + 1 < n && (text[i + 1] === quote || text[i + 1] === '\\')) {
                    value += text[i + 1];
                    i += 2;
                    continue;
                }
                if (ch === quote) {
                    if (text[i + 1] === quote) {
                        value += quote;
                        i += 2;
                        continue;
                    }
                    i++;
                    closed = true;
                    break;
                }
                value += ch;
                i++;
            }
            if (!closed) {
                throw new ExpressionSyntaxError(`The expression contains an unbalanced string literal starting at position ${start}.`);
            }
            push('string', value, start);
            continue;
        }

        // Date literal: #...#
        if (c === '#') {
            const end = text.indexOf('#', i + 1);
            if (end === -1) {
                throw new ExpressionSyntaxError(`The expression contains an invalid date constant starting at position ${start}.`);
            }
            const raw = text.slice(i + 1, end).trim();
            const date = new Date(raw);
            if (Number.isNaN(date.getTime())) {
                throw new ExpressionSyntaxError(`The expression contains an invalid date constant '#${raw}#'.`);
            }
            push('date', date, start);
            i = end + 1;
            continue;
        }

        // Bracketed / back-ticked identifier.
        if (c === '[' || c === '`') {
            const close = c === '[' ? ']' : '`';
            i++;
            let value = '';
            let closed = false;
            while (i < n) {
                const ch = text[i];
                if (ch === '\\' && i + 1 < n) {
                    value += text[i + 1];
                    i += 2;
                    continue;
                }
                if (ch === close) {
                    i++;
                    closed = true;
                    break;
                }
                value += ch;
                i++;
            }
            if (!closed) {
                throw new ExpressionSyntaxError(`The expression contains an unbalanced '${c}' at position ${start}.`);
            }
            push('ident', value, start, { quoted: true });
            continue;
        }

        // Number literal.
        if (/[0-9]/.test(c) || (c === '.' && /[0-9]/.test(text[i + 1] || ''))) {
            while (i < n && /[0-9]/.test(text[i])) i++;
            if (text[i] === '.' && /[0-9]/.test(text[i + 1] || '')) {
                i++;
                while (i < n && /[0-9]/.test(text[i])) i++;
            } else if (text[i] === '.' && !/[A-Za-z_]/.test(text[i + 1] || '')) {
                i++;
            }
            if ((text[i] === 'e' || text[i] === 'E') && /[0-9+-]/.test(text[i + 1] || '')) {
                i++;
                if (text[i] === '+' || text[i] === '-') i++;
                while (i < n && /[0-9]/.test(text[i])) i++;
            }
            push('number', Number(text.slice(start, i)), start);
            continue;
        }

        // Identifier / keyword.
        if (/[\p{L}_$]/u.test(c)) {
            i++;
            while (i < n && /[\p{L}\p{N}_$]/u.test(text[i])) i++;
            const raw = text.slice(start, i);
            const upper = raw.toUpperCase();
            if (KEYWORDS.has(upper)) {
                push('keyword', upper, start);
            } else {
                push('ident', raw, start, { quoted: false });
            }
            continue;
        }

        const three = text.slice(i, i + 3);
        if (three === '===' || three === '!==') {
            push('op', three === '===' ? '=' : '<>', start);
            i += 3;
            continue;
        }
        const two = text.slice(i, i + 2);
        if (['<>', '!=', '<=', '>=', '==', '&&', '||'].includes(two)) {
            const map = { '!=': '<>', '==': '=', '&&': 'AND', '||': 'OR' };
            const value = map[two] || two;
            push(value === 'AND' || value === 'OR' ? 'keyword' : 'op', value, start);
            i += 2;
            continue;
        }
        if ('=<>+-*/%!'.includes(c)) {
            if (c === '!') {
                push('keyword', 'NOT', start);
            } else {
                push('op', c, start);
            }
            i++;
            continue;
        }
        if (c === '(' || c === ')') {
            push(c, c, start);
            i++;
            continue;
        }
        if (c === ',') {
            push(',', c, start);
            i++;
            continue;
        }
        if (c === '.') {
            push('.', c, start);
            i++;
            continue;
        }

        throw new ExpressionSyntaxError(`Cannot interpret token '${c}' at position ${start}.`);
    }

    tokens.push({ type: 'eof', value: null, pos: n });
    return tokens;
}

// ---------------------------------------------------------------------------
// Parser (recursive descent)
// ---------------------------------------------------------------------------

class Parser {
    constructor(text) {
        this.text = text;
        this.tokens = tokenize(text);
        this.pos = 0;
    }

    peek(offset = 0) {
        return this.tokens[this.pos + offset];
    }

    next() {
        return this.tokens[this.pos++];
    }

    isKeyword(value, offset = 0) {
        const token = this.peek(offset);
        return token.type === 'keyword' && token.value === value;
    }

    expect(type, value) {
        const token = this.next();
        if (token.type !== type || (value !== undefined && token.value !== value)) {
            const found = token.type === 'eof' ? 'end of expression' : `'${token.value}'`;
            throw new ExpressionSyntaxError(
                `Syntax error in expression '${this.text}': expected '${value || type}' but found ${found} at position ${token.pos}.`
            );
        }
        return token;
    }

    parse() {
        if (this.peek().type === 'eof') {
            return { type: 'literal', value: null };
        }
        const node = this.parseOr();
        if (this.peek().type !== 'eof') {
            const token = this.peek();
            throw new ExpressionSyntaxError(
                `Syntax error in expression '${this.text}': unexpected '${token.value}' at position ${token.pos}.`
            );
        }
        return node;
    }

    parseOr() {
        let left = this.parseAnd();
        while (this.isKeyword('OR')) {
            this.next();
            left = { type: 'logical', op: 'OR', left, right: this.parseAnd() };
        }
        return left;
    }

    parseAnd() {
        let left = this.parseNot();
        while (this.isKeyword('AND')) {
            this.next();
            left = { type: 'logical', op: 'AND', left, right: this.parseNot() };
        }
        return left;
    }

    parseNot() {
        if (this.isKeyword('NOT')) {
            this.next();
            return { type: 'not', operand: this.parseNot() };
        }
        return this.parseComparison();
    }

    parseComparison() {
        let left = this.parseAdditive();
        for (;;) {
            const token = this.peek();
            if (token.type === 'op' && ['=', '<>', '<', '>', '<=', '>='].includes(token.value)) {
                this.next();
                left = { type: 'compare', op: token.value, left, right: this.parseAdditive() };
                continue;
            }
            let negate = false;
            let offset = 0;
            if (this.isKeyword('NOT') && (this.isKeyword('LIKE', 1) || this.isKeyword('IN', 1) || this.isKeyword('BETWEEN', 1))) {
                negate = true;
                offset = 1;
            }
            if (this.isKeyword('LIKE', offset)) {
                this.pos += offset + 1;
                left = { type: 'like', operand: left, pattern: this.parseAdditive(), negate };
                continue;
            }
            if (this.isKeyword('IN', offset)) {
                this.pos += offset + 1;
                this.expect('(');
                const list = [];
                if (this.peek().type !== ')') {
                    list.push(this.parseOr());
                    while (this.peek().type === ',') {
                        this.next();
                        list.push(this.parseOr());
                    }
                }
                this.expect(')');
                left = { type: 'in', operand: left, list, negate };
                continue;
            }
            if (this.isKeyword('BETWEEN', offset)) {
                this.pos += offset + 1;
                const low = this.parseAdditive();
                this.expect('keyword', 'AND');
                const high = this.parseAdditive();
                left = { type: 'between', operand: left, low, high, negate };
                continue;
            }
            if (this.isKeyword('IS')) {
                this.next();
                let isNot = false;
                if (this.isKeyword('NOT')) {
                    this.next();
                    isNot = true;
                }
                this.expect('keyword', 'NULL');
                left = { type: 'isnull', operand: left, negate: isNot };
                continue;
            }
            return left;
        }
    }

    parseAdditive() {
        let left = this.parseMultiplicative();
        for (;;) {
            const token = this.peek();
            if (token.type === 'op' && (token.value === '+' || token.value === '-')) {
                this.next();
                left = { type: 'arith', op: token.value, left, right: this.parseMultiplicative() };
                continue;
            }
            return left;
        }
    }

    parseMultiplicative() {
        let left = this.parseUnary();
        for (;;) {
            const token = this.peek();
            if (token.type === 'op' && (token.value === '*' || token.value === '/' || token.value === '%')) {
                this.next();
                left = { type: 'arith', op: token.value, left, right: this.parseUnary() };
                continue;
            }
            return left;
        }
    }

    parseUnary() {
        const token = this.peek();
        if (token.type === 'op' && (token.value === '-' || token.value === '+')) {
            this.next();
            const operand = this.parseUnary();
            if (operand.type === 'literal' && typeof operand.value === 'number') {
                return { type: 'literal', value: token.value === '-' ? -operand.value : operand.value };
            }
            return { type: 'negate', op: token.value, operand };
        }
        if (this.isKeyword('NOT')) {
            this.next();
            return { type: 'not', operand: this.parseUnary() };
        }
        return this.parsePrimary();
    }

    parsePrimary() {
        const token = this.next();
        switch (token.type) {
            case 'number':
            case 'string':
            case 'date':
                return { type: 'literal', value: token.value };
            case 'keyword':
                if (token.value === 'TRUE') return { type: 'literal', value: true };
                if (token.value === 'FALSE') return { type: 'literal', value: false };
                if (token.value === 'NULL') return { type: 'literal', value: null };
                break;
            case '(': {
                const inner = this.parseOr();
                this.expect(')');
                return inner;
            }
            case 'ident':
                return this.parseIdentifier(token);
            default:
                break;
        }
        const found = token.type === 'eof' ? 'end of expression' : `'${token.value}'`;
        throw new ExpressionSyntaxError(`Syntax error in expression '${this.text}': unexpected ${found} at position ${token.pos}.`);
    }

    parseIdentifier(token) {
        const name = token.value;
        const upper = name.toUpperCase();

        if (!token.quoted && (upper === 'PARENT' || upper === 'CHILD')) {
            const nextToken = this.peek();
            if (nextToken.type === '.' || nextToken.type === '(') {
                let relation = null;
                if (nextToken.type === '(') {
                    this.next();
                    const relToken = this.next();
                    if (relToken.type !== 'ident' && relToken.type !== 'string') {
                        throw new ExpressionSyntaxError(`Syntax error: expected a relation name after ${name}(.`);
                    }
                    relation = relToken.value;
                    this.expect(')');
                }
                this.expect('.');
                const column = this.expect('ident').value;
                return { type: upper === 'PARENT' ? 'parent' : 'child', relation, column };
            }
        }

        if (!token.quoted && this.peek().type === '(') {
            this.next();
            if (AGGREGATES.has(upper)) {
                let arg;
                if (this.peek().type === 'op' && this.peek().value === '*') {
                    this.next();
                    arg = '*';
                } else {
                    arg = this.parseOr();
                }
                this.expect(')');
                if (arg === '*' && upper !== 'COUNT') {
                    throw new ExpressionSyntaxError(`Only COUNT accepts '*' as argument.`);
                }
                return { type: 'aggregate', fn: upper, arg, id: nextAggregateId++ };
            }
            const args = [];
            if (this.peek().type !== ')') {
                args.push(this.parseOr());
                while (this.peek().type === ',') {
                    this.next();
                    args.push(this.parseOr());
                }
            }
            this.expect(')');
            const fn = FUNCTIONS.get(upper);
            if (!fn) {
                throw new ExpressionSyntaxError(`The expression contains undefined function call ${name}().`);
            }
            if (args.length < fn.minArgs || args.length > fn.maxArgs) {
                throw new ExpressionSyntaxError(`Invalid number of arguments: function ${upper}().`);
            }
            return { type: 'call', name: upper, args };
        }

        const parts = [name];
        while (this.peek().type === '.' && this.peek(1).type === 'ident') {
            this.next();
            parts.push(this.next().value);
        }
        return { type: 'column', parts };
    }
}

let nextAggregateId = 1;

// ---------------------------------------------------------------------------
// Functions
// ---------------------------------------------------------------------------

const FUNCTIONS = new Map();

function registerFunction(name, fn, options = {}) {
    if (typeof fn !== 'function') {
        throw new TypeError('registerFunction() expects a function');
    }
    FUNCTIONS.set(String(name).toUpperCase(), {
        fn,
        minArgs: options.minArgs ?? 0,
        maxArgs: options.maxArgs ?? Infinity,
        lazy: options.lazy === true
    });
}

const str = (value) => (value === null || value === undefined ? null : (value instanceof Date ? value.toISOString() : String(value)));
const num = (value) => (value === null || value === undefined ? null : Number(value));

registerFunction('LEN', ([v]) => (v === null || v === undefined ? 0 : String(v).length), { minArgs: 1, maxArgs: 1 });
registerFunction('ISNULL', ([v, replacement]) => (v === null || v === undefined ? replacement : v), { minArgs: 2, maxArgs: 2 });
registerFunction('IIF', null || ((args, ctx, nodes, evalNode) => {
    const condition = toBoolean(evalNode(nodes[0], ctx));
    return evalNode(condition === true ? nodes[1] : nodes[2], ctx);
}), { minArgs: 3, maxArgs: 3, lazy: true });
registerFunction('TRIM', ([v]) => (v === null || v === undefined ? null : String(v).trim()), { minArgs: 1, maxArgs: 1 });
registerFunction('LTRIM', ([v]) => (v === null || v === undefined ? null : String(v).trimStart()), { minArgs: 1, maxArgs: 1 });
registerFunction('RTRIM', ([v]) => (v === null || v === undefined ? null : String(v).trimEnd()), { minArgs: 1, maxArgs: 1 });
registerFunction('SUBSTRING', ([v, start, length]) => {
    if (v === null || v === undefined) return null;
    const text = String(v);
    const from = Math.max(0, Number(start) - 1);
    if (from > text.length) {
        throw new EvaluateError('SUBSTRING(): start index is out of range.');
    }
    return length === undefined ? text.slice(from) : text.substr(from, Number(length));
}, { minArgs: 2, maxArgs: 3 });
// CONVERT(expr, System.Int32): the type is a (possibly dotted) name, not a column reference.
registerFunction('CONVERT', (_values, ctx, args, evaluate) => {
    const v = evaluate(args[0], ctx);
    const typeNode = args[1];
    const type = typeNode && typeNode.type === 'column' ? typeNode.parts.join('.') : evaluate(typeNode, ctx);
    if (v === null || v === undefined) return null;
    try {
        return DataTypes.coerce(v, type);
    } catch (error) {
        throw new EvaluateError(`CONVERT(): cannot convert '${str(v)}' to ${type}.`);
    }
}, { minArgs: 2, maxArgs: 2, lazy: true });
registerFunction('UPPER', ([v]) => (v === null || v === undefined ? '' : String(v).toUpperCase()), { minArgs: 1, maxArgs: 1 });
registerFunction('LOWER', ([v]) => (v === null || v === undefined ? '' : String(v).toLowerCase()), { minArgs: 1, maxArgs: 1 });
registerFunction('REPLACE', ([v, search, replacement]) => (v === null || v === undefined ? null : String(v).split(String(search)).join(String(replacement ?? ''))), { minArgs: 3, maxArgs: 3 });
registerFunction('LEFT', ([v, count]) => (v === null || v === undefined ? null : String(v).slice(0, Number(count))), { minArgs: 2, maxArgs: 2 });
registerFunction('RIGHT', ([v, count]) => (v === null || v === undefined ? null : (Number(count) <= 0 ? '' : String(v).slice(-Number(count)))), { minArgs: 2, maxArgs: 2 });
registerFunction('CONCAT', (args) => args.map(v => (v === null || v === undefined ? '' : str(v))).join(''), { minArgs: 1 });
registerFunction('COALESCE', (args) => {
    for (const value of args) {
        if (value !== null && value !== undefined) return value;
    }
    return null;
}, { minArgs: 1 });
registerFunction('NULLIF', ([a, b]) => (compareValues(a, b, {}) === 0 ? null : a), { minArgs: 2, maxArgs: 2 });
registerFunction('ABS', ([v]) => (v === null || v === undefined ? null : (typeof v === 'bigint' ? (v < 0n ? -v : v) : Math.abs(Number(v)))), { minArgs: 1, maxArgs: 1 });
registerFunction('ROUND', ([v, digits]) => {
    if (v === null || v === undefined) return null;
    const d = digits === undefined || digits === null ? 0 : Number(digits);
    const factor = 10 ** d;
    return Math.round((Number(v) + Number.EPSILON) * factor) / factor;
}, { minArgs: 1, maxArgs: 2 });
registerFunction('CEILING', ([v]) => (v === null || v === undefined ? null : Math.ceil(Number(v))), { minArgs: 1, maxArgs: 1 });
registerFunction('FLOOR', ([v]) => (v === null || v === undefined ? null : Math.floor(Number(v))), { minArgs: 1, maxArgs: 1 });
registerFunction('POWER', ([a, b]) => (a === null || a === undefined || b === null || b === undefined ? null : Number(a) ** Number(b)), { minArgs: 2, maxArgs: 2 });
registerFunction('SQRT', ([v]) => (v === null || v === undefined ? null : Math.sqrt(Number(v))), { minArgs: 1, maxArgs: 1 });
registerFunction('SIGN', ([v]) => (v === null || v === undefined ? null : Math.sign(Number(v))), { minArgs: 1, maxArgs: 1 });
const datePart = (fn) => ([v]) => {
    if (v === null || v === undefined) return null;
    const date = v instanceof Date ? v : new Date(v);
    return Number.isNaN(date.getTime()) ? null : fn(date);
};
registerFunction('YEAR', datePart(d => d.getFullYear()), { minArgs: 1, maxArgs: 1 });
registerFunction('MONTH', datePart(d => d.getMonth() + 1), { minArgs: 1, maxArgs: 1 });
registerFunction('DAY', datePart(d => d.getDate()), { minArgs: 1, maxArgs: 1 });
registerFunction('HOUR', datePart(d => d.getHours()), { minArgs: 1, maxArgs: 1 });
registerFunction('MINUTE', datePart(d => d.getMinutes()), { minArgs: 1, maxArgs: 1 });
registerFunction('SECOND', datePart(d => d.getSeconds()), { minArgs: 1, maxArgs: 1 });
registerFunction('NOW', () => new Date(), { minArgs: 0, maxArgs: 0 });
registerFunction('TODAY', () => {
    const d = new Date();
    return new Date(d.getFullYear(), d.getMonth(), d.getDate());
}, { minArgs: 0, maxArgs: 0 });
registerFunction('STARTSWITH', ([v, s], ctx) => (v === null || v === undefined ? null : stringOp(v, s, ctx, (a, b) => a.startsWith(b))), { minArgs: 2, maxArgs: 2 });
registerFunction('ENDSWITH', ([v, s], ctx) => (v === null || v === undefined ? null : stringOp(v, s, ctx, (a, b) => a.endsWith(b))), { minArgs: 2, maxArgs: 2 });
registerFunction('CONTAINS', ([v, s], ctx) => (v === null || v === undefined ? null : stringOp(v, s, ctx, (a, b) => a.includes(b))), { minArgs: 2, maxArgs: 2 });
registerFunction('INDEXOF', ([v, s], ctx) => (v === null || v === undefined ? null : stringOp(v, s, ctx, (a, b) => a.indexOf(b))), { minArgs: 2, maxArgs: 2 });

function stringOp(a, b, ctx, fn) {
    let left = String(a);
    let right = String(b ?? '');
    if (!ctx.caseSensitive) {
        left = left.toLowerCase();
        right = right.toLowerCase();
    }
    return fn(left, right);
}

// ---------------------------------------------------------------------------
// Evaluation
// ---------------------------------------------------------------------------

function toBoolean(value) {
    if (value === null || value === undefined) return null;
    if (typeof value === 'boolean') return value;
    if (typeof value === 'string') {
        const lower = value.trim().toLowerCase();
        if (lower === 'true') return true;
        if (lower === 'false' || lower === '') return false;
    }
    return Boolean(value);
}

function isNumberLike(value) {
    return typeof value === 'number' || typeof value === 'bigint';
}

/** Coerces the operands of a comparison the way ADO.NET does (string <-> number/date/bool). */
function harmonize(a, b) {
    if (typeof a === 'string' && typeof b !== 'string') {
        const [y, x] = harmonize(b, a);
        return [x, y];
    }
    if (typeof b === 'string') {
        if (isNumberLike(a)) {
            const trimmed = b.trim();
            if (trimmed !== '' && !Number.isNaN(Number(trimmed))) {
                return [a, typeof a === 'bigint' && /^-?\d+$/.test(trimmed) ? BigInt(trimmed) : Number(trimmed)];
            }
            return [String(a), b];
        }
        if (a instanceof Date) {
            const date = new Date(b);
            return Number.isNaN(date.getTime()) ? [a.toISOString(), b] : [a, date];
        }
        if (typeof a === 'boolean') {
            const bool = toBoolean(b);
            return [a, bool];
        }
    }
    if (typeof a === 'boolean' && isNumberLike(b)) return [a ? 1 : 0, Number(b)];
    if (typeof b === 'boolean' && isNumberLike(a)) return [Number(a), b ? 1 : 0];
    return [a, b];
}

function compareValues(a, b, ctx) {
    if (a === null || a === undefined || b === null || b === undefined) {
        return null;
    }
    const [x, y] = harmonize(a, b);
    return DataTypes.compare(x, y, { caseSensitive: ctx.caseSensitive === true, locale: ctx.locale });
}

function arithmetic(op, a, b) {
    if (a === null || a === undefined || b === null || b === undefined) {
        return null;
    }
    if (op === '+' && (typeof a === 'string' || typeof b === 'string')) {
        return str(a) + str(b);
    }
    if (typeof a === 'bigint' || typeof b === 'bigint') {
        const bothInt = (v) => typeof v === 'bigint' || (typeof v === 'number' && Number.isInteger(v)) || (typeof v === 'string' && /^-?\d+$/.test(v.trim()));
        if (bothInt(a) && bothInt(b) && op !== '/') {
            const x = BigInt(a);
            const y = BigInt(b);
            switch (op) {
                case '+': return x + y;
                case '-': return x - y;
                case '*': return x * y;
                case '%':
                    if (y === 0n) throw new EvaluateError('Attempted to divide by zero.');
                    return x % y;
                default: break;
            }
        }
    }
    if (a instanceof Date && op === '-' && b instanceof Date) {
        return a.getTime() - b.getTime();
    }
    const x = Number(a);
    const y = Number(b);
    switch (op) {
        case '+': return x + y;
        case '-': return x - y;
        case '*': return x * y;
        case '/': return x / y;
        case '%': return x % y;
        default: throw new EvaluateError(`Unsupported operator '${op}'.`);
    }
}

const likeCache = new Map();
function likeToRegExp(pattern, caseSensitive) {
    const key = `${caseSensitive ? 1 : 0}|${pattern}`;
    let regexp = likeCache.get(key);
    if (regexp) return regexp;
    let source = '';
    for (let i = 0; i < pattern.length; i++) {
        const ch = pattern[i];
        if (ch === '[') {
            const end = pattern.indexOf(']', i + 1);
            if (end === -1) {
                throw new EvaluateError(`Error in Like operator: the string pattern '${pattern}' is invalid.`);
            }
            source += pattern.slice(i + 1, end).replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
            i = end;
        } else if (ch === '*' || ch === '%') {
            source += '[\\s\\S]*';
        } else {
            source += ch.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
        }
    }
    regexp = new RegExp(`^${source}$`, caseSensitive ? 'u' : 'iu');
    if (likeCache.size > 500) likeCache.clear();
    likeCache.set(key, regexp);
    return regexp;
}

function readColumn(ctx, parts) {
    const row = ctx.row;
    const table = ctx.table;
    if (!row) {
        throw new EvaluateError(`Cannot evaluate column reference '${parts.join('.')}' without a row (use an aggregate such as Sum(${parts.join('.')})).`);
    }

    if (!table || typeof row._readValue !== 'function') {
        // Plain-object row: navigate properties.
        let current = row;
        for (const part of parts) {
            if (current === null || current === undefined) return null;
            current = current[part];
        }
        return current === undefined ? null : current;
    }

    for (let take = parts.length; take >= 1; take--) {
        const column = table.columns.find(parts.slice(0, take).join('.'));
        if (column) {
            let value = row._readValue(column, ctx.version, ctx.stack);
            for (let i = take; i < parts.length; i++) {
                if (value === null || value === undefined) return null;
                value = value[parts[i]];
            }
            return value === undefined ? null : value;
        }
    }
    throw new EvaluateError(`Cannot find column [${parts.join('.')}].`);
}

function resolveRelation(table, relationName, kind) {
    if (!table) {
        throw new EvaluateError(`${kind} reference requires a DataTable.`);
    }
    const relations = kind === 'Parent' ? table.parentRelations : table.childRelations;
    if (relationName) {
        const relation = relations.find(rel => rel.relationName.toLowerCase() === String(relationName).toLowerCase());
        if (!relation) {
            throw new EvaluateError(`Cannot find the ${kind.toLowerCase()} relation '${relationName}'.`);
        }
        return relation;
    }
    if (relations.length === 0) {
        throw new EvaluateError(`Cannot find the ${kind.toLowerCase()} relation of table '${table.tableName}'.`);
    }
    if (relations.length > 1) {
        throw new EvaluateError(
            `The table [${table.tableName}] involves more than one relation. You must explicitly mention a relation name in the expression '${kind}.<ColumnName>'.`
        );
    }
    return relations[0];
}

function readRelatedRow(row, column, ctx) {
    if (!row) return null;
    const version = row.rowState === 'DELETED' ? 'original' : 'default';
    return row._readValue(column, version, ctx.stack);
}

function findChildReference(node) {
    if (!node || typeof node !== 'object') return null;
    if (node.type === 'child') return node;
    for (const key of ['left', 'right', 'operand', 'pattern', 'low', 'high', 'arg']) {
        const found = findChildReference(node[key]);
        if (found) return found;
    }
    for (const key of ['args', 'list']) {
        if (Array.isArray(node[key])) {
            for (const item of node[key]) {
                const found = findChildReference(item);
                if (found) return found;
            }
        }
    }
    return null;
}

function evaluateAggregate(node, ctx) {
    const childRef = node.arg === '*' ? null : findChildReference(node.arg);
    let rows;
    let tableForRows = ctx.table;
    let cacheable = false;

    if (childRef) {
        const relation = resolveRelation(ctx.table, childRef.relation, 'Child');
        if (!ctx.row) {
            throw new EvaluateError('Child aggregates require a row context.');
        }
        rows = relation.getChildRows(ctx.row);
        tableForRows = relation.childTable;
    } else if (Array.isArray(ctx.rows)) {
        rows = ctx.rows;
    } else if (ctx.table) {
        cacheable = true;
        const cached = ctx.aggregateCache && ctx.aggregateCache.get(node.id);
        if (cached && cached.version === changeCounter.value) {
            return cached.value;
        }
        rows = ctx.table._currentRows();
    } else {
        throw new EvaluateError('Aggregate functions require a DataTable.');
    }

    let value;
    if (node.arg === '*') {
        value = rows.length;
    } else {
        const values = [];
        for (const row of rows) {
            const childCtx = {
                table: tableForRows,
                row,
                version: 'default',
                rows: null,
                caseSensitive: tableForRows ? tableForRows.caseSensitive : ctx.caseSensitive,
                locale: tableForRows ? tableForRows.locale : ctx.locale,
                stack: ctx.stack,
                childMode: Boolean(childRef),
                aggregateCache: null
            };
            const result = evaluateNode(node.arg, childCtx);
            if (result !== null && result !== undefined) {
                values.push(result);
            }
        }
        value = aggregate(node.fn, values, ctx);
    }

    if (cacheable && ctx.aggregateCache) {
        ctx.aggregateCache.set(node.id, { version: changeCounter.value, value });
    }
    return value;
}

function aggregate(fn, values, ctx) {
    if (fn === 'COUNT') return values.length;
    if (values.length === 0) return null;
    switch (fn) {
        case 'SUM': {
            if (values.every(v => typeof v === 'bigint')) {
                return values.reduce((sum, v) => sum + v, 0n);
            }
            return values.reduce((sum, v) => sum + Number(v), 0);
        }
        case 'AVG':
            return values.reduce((sum, v) => sum + Number(v), 0) / values.length;
        case 'MIN':
            return values.reduce((min, v) => (compareValues(v, min, ctx) < 0 ? v : min), values[0]);
        case 'MAX':
            return values.reduce((max, v) => (compareValues(v, max, ctx) > 0 ? v : max), values[0]);
        case 'VAR':
        case 'STDEV': {
            if (values.length < 2) return null;
            const numbers = values.map(Number);
            const mean = numbers.reduce((s, v) => s + v, 0) / numbers.length;
            const variance = numbers.reduce((s, v) => s + (v - mean) ** 2, 0) / (numbers.length - 1);
            return fn === 'VAR' ? variance : Math.sqrt(variance);
        }
        default:
            throw new EvaluateError(`Unsupported aggregate function ${fn}().`);
    }
}

function evaluateNode(node, ctx) {
    switch (node.type) {
        case 'literal':
            return node.value;
        case 'column':
            return readColumn(ctx, node.parts);
        case 'parent': {
            if (!ctx.row) throw new EvaluateError('Parent reference requires a row.');
            const relation = resolveRelation(ctx.table, node.relation, 'Parent');
            const parentRow = relation.getParentRow(ctx.row, ctx.version);
            if (!parentRow) return null;
            const column = relation.parentTable.columns.find(node.column);
            if (!column) throw new EvaluateError(`Cannot find column [${node.column}] in table '${relation.parentTable.tableName}'.`);
            return readRelatedRow(parentRow, column, ctx);
        }
        case 'child': {
            if (!ctx.childMode) {
                throw new EvaluateError('Cannot interpret token \'Child\': child references can only be used inside an aggregate function.');
            }
            const column = ctx.table.columns.find(node.column);
            if (!column) throw new EvaluateError(`Cannot find column [${node.column}] in table '${ctx.table.tableName}'.`);
            return ctx.row._readValue(column, 'default', ctx.stack);
        }
        case 'not': {
            const value = toBoolean(evaluateNode(node.operand, ctx));
            return value === null ? null : !value;
        }
        case 'negate': {
            const value = evaluateNode(node.operand, ctx);
            if (value === null || value === undefined) return null;
            if (node.op === '+') return typeof value === 'bigint' ? value : Number(value);
            return typeof value === 'bigint' ? -value : -Number(value);
        }
        case 'logical': {
            const left = toBoolean(evaluateNode(node.left, ctx));
            if (node.op === 'AND') {
                if (left === false) return false;
                const right = toBoolean(evaluateNode(node.right, ctx));
                if (right === false) return false;
                return left === null || right === null ? null : true;
            }
            if (left === true) return true;
            const right = toBoolean(evaluateNode(node.right, ctx));
            if (right === true) return true;
            return left === null || right === null ? null : false;
        }
        case 'compare': {
            const result = compareValues(evaluateNode(node.left, ctx), evaluateNode(node.right, ctx), ctx);
            if (result === null) return null;
            switch (node.op) {
                case '=': return result === 0;
                case '<>': return result !== 0;
                case '<': return result < 0;
                case '>': return result > 0;
                case '<=': return result <= 0;
                case '>=': return result >= 0;
                default: return null;
            }
        }
        case 'arith':
            return arithmetic(node.op, evaluateNode(node.left, ctx), evaluateNode(node.right, ctx));
        case 'like': {
            const value = evaluateNode(node.operand, ctx);
            const pattern = evaluateNode(node.pattern, ctx);
            if (value === null || value === undefined || pattern === null || pattern === undefined) return null;
            const matched = likeToRegExp(String(pattern), ctx.caseSensitive === true).test(str(value));
            return node.negate ? !matched : matched;
        }
        case 'in': {
            const value = evaluateNode(node.operand, ctx);
            if (value === null || value === undefined) return null;
            let found = false;
            for (const item of node.list) {
                if (compareValues(value, evaluateNode(item, ctx), ctx) === 0) {
                    found = true;
                    break;
                }
            }
            return node.negate ? !found : found;
        }
        case 'between': {
            const value = evaluateNode(node.operand, ctx);
            const low = compareValues(value, evaluateNode(node.low, ctx), ctx);
            const high = compareValues(value, evaluateNode(node.high, ctx), ctx);
            if (low === null || high === null) return null;
            const inside = low >= 0 && high <= 0;
            return node.negate ? !inside : inside;
        }
        case 'isnull': {
            const value = evaluateNode(node.operand, ctx);
            const isNull = value === null || value === undefined;
            return node.negate ? !isNull : isNull;
        }
        case 'call': {
            const fn = FUNCTIONS.get(node.name);
            if (!fn) throw new EvaluateError(`Undefined function ${node.name}().`);
            if (fn.lazy) {
                return fn.fn(null, ctx, node.args, evaluateNode);
            }
            return fn.fn(node.args.map(arg => evaluateNode(arg, ctx)), ctx);
        }
        case 'aggregate':
            return evaluateAggregate(node, ctx);
        default:
            throw new EvaluateError(`Unknown expression node '${node.type}'.`);
    }
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

const AST_CACHE = new Map();
const AST_CACHE_LIMIT = 1000;

function parse(text) {
    const key = String(text);
    let ast = AST_CACHE.get(key);
    if (!ast) {
        ast = new Parser(key).parse();
        if (AST_CACHE.size >= AST_CACHE_LIMIT) {
            AST_CACHE.delete(AST_CACHE.keys().next().value);
        }
        AST_CACHE.set(key, ast);
    }
    return ast;
}

function collectDependencies(node, deps) {
    if (!node || typeof node !== 'object') return deps;
    switch (node.type) {
        case 'column':
            deps.columns.add(node.parts[0]);
            if (node.parts.length > 1) deps.columns.add(node.parts.join('.'));
            break;
        case 'parent':
            deps.parent.push({ relation: node.relation, column: node.column });
            break;
        case 'child':
            deps.child.push({ relation: node.relation, column: node.column });
            break;
        case 'aggregate':
            deps.aggregate = true;
            break;
        default:
            break;
    }
    for (const key of ['left', 'right', 'operand', 'pattern', 'low', 'high', 'arg']) {
        collectDependencies(node[key], deps);
    }
    if (node.type === 'call' && node.name === 'CONVERT') {
        collectDependencies(node.args[0], deps);
        return deps;
    }
    for (const key of ['args', 'list']) {
        if (Array.isArray(node[key])) node[key].forEach(item => collectDependencies(item, deps));
    }
    return deps;
}

/**
 * A compiled ADO.NET expression.
 *
 * @example
 * const expr = new DataExpression("Price * Quantity");
 * expr.evaluate({ table, row });
 * DataExpression.evaluate("IIF(a > 1, 'big', 'small')", { a: 2 }); // 'big'
 */
class DataExpression {
    constructor(expression) {
        this.expression = String(expression ?? '');
        this._ast = parse(this.expression);
        this._aggregateCache = new Map();
        this._deps = null;
    }

    static compile(expression) {
        return new DataExpression(expression);
    }

    /** Evaluates an expression against an optional plain object (no DataTable needed). */
    static evaluate(expression, values = null, options = {}) {
        return new DataExpression(expression).evaluate({ row: values, ...options });
    }

    /** Registers a custom scalar function usable in every expression. */
    static registerFunction(name, fn, options = {}) {
        registerFunction(name, (args, ctx) => fn(...args, ctx), options);
    }

    static get functions() {
        return [...FUNCTIONS.keys()];
    }

    get dependencies() {
        if (!this._deps) {
            this._deps = collectDependencies(this._ast, { columns: new Set(), parent: [], child: [], aggregate: false });
        }
        return this._deps;
    }

    /** True if the expression reads other tables or table-wide aggregates (affects caching). */
    get isRelational() {
        const deps = this.dependencies;
        return deps.aggregate || deps.parent.length > 0 || deps.child.length > 0;
    }

    referencesColumn(name, caseSensitive = false) {
        const target = caseSensitive ? name : String(name).toLowerCase();
        for (const column of this.dependencies.columns) {
            if ((caseSensitive ? column : column.toLowerCase()) === target) return true;
        }
        return false;
    }

    /** Throws EvaluateError if the expression references unknown columns or relations of `table`. */
    validate(table) {
        const deps = this.dependencies;
        for (const name of deps.columns) {
            if (name.includes('.') && !table.columns.find(name)) continue;
            if (!table.columns.find(name)) {
                throw new EvaluateError(`Cannot find column [${name}].`);
            }
        }
        if (table.dataSet) {
            for (const ref of deps.parent) {
                const relation = resolveRelation(table, ref.relation, 'Parent');
                if (!relation.parentTable.columns.find(ref.column)) throw new EvaluateError(`Cannot find column [${ref.column}].`);
            }
            for (const ref of deps.child) {
                const relation = resolveRelation(table, ref.relation, 'Child');
                if (!relation.childTable.columns.find(ref.column)) throw new EvaluateError(`Cannot find column [${ref.column}].`);
            }
        }
        return this;
    }

    /**
     * @param {object} context
     * @param {DataTable} [context.table]
     * @param {DataRow|object} [context.row]
     * @param {string} [context.version] DataRowVersion used to read column values
     * @param {DataRow[]} [context.rows] Rows used as the scope of non-child aggregates (Compute)
     */
    evaluate(context = {}) {
        const table = context.table || (context.row && context.row._table) || null;
        const ctx = {
            table,
            row: context.row || null,
            version: context.version || 'default',
            rows: context.rows || null,
            caseSensitive: context.caseSensitive ?? (table ? table.caseSensitive : false),
            locale: context.locale ?? (table ? table.locale : undefined),
            stack: context.stack || null,
            childMode: false,
            aggregateCache: context.rows ? null : this._aggregateCache
        };
        const value = evaluateNode(this._ast, ctx);
        return value === undefined ? null : value;
    }

    /** Evaluates the expression as a filter: only `true` passes (null / unknown is false). */
    test(context = {}) {
        return toBoolean(this.evaluate(context)) === true;
    }

    toString() {
        return this.expression;
    }
}

module.exports = {
    DataExpression,
    parse,
    tokenize,
    toBoolean,
    compareValues
};
