'use strict';

/**
 * Minimal synchronous event emitter used by DataTable, DataSet, DataView and the
 * collections. Handlers are invoked in registration order; an exception thrown by a
 * "-ing" handler (rowChanging, columnChanging, rowDeleting...) cancels the operation,
 * exactly like throwing inside a .NET event handler.
 */
class EventEmitter {
    _ensureEvents() {
        if (!this._events) {
            Object.defineProperty(this, '_events', { value: new Map(), writable: true, enumerable: false });
        }
        return this._events;
    }

    on(eventName, handler) {
        if (typeof handler !== 'function') {
            return this;
        }
        const events = this._ensureEvents();
        const name = String(eventName);
        if (!events.has(name)) {
            events.set(name, []);
        }
        events.get(name).push(handler);
        if (typeof this._onListenerAdded === 'function') {
            this._onListenerAdded(name);
        }
        return this;
    }

    addListener(eventName, handler) {
        return this.on(eventName, handler);
    }

    once(eventName, handler) {
        if (typeof handler !== 'function') {
            return this;
        }
        const wrapper = (...args) => {
            this.off(eventName, wrapper);
            return handler.apply(this, args);
        };
        wrapper._original = handler;
        return this.on(eventName, wrapper);
    }

    off(eventName, handler) {
        const events = this._events;
        if (!events) {
            return this;
        }
        const name = String(eventName);
        const list = events.get(name);
        if (!list) {
            return this;
        }
        const index = list.findIndex(item => item === handler || item._original === handler);
        if (index !== -1) {
            list.splice(index, 1);
        }
        if (list.length === 0) {
            events.delete(name);
        }
        if (typeof this._onListenerRemoved === 'function') {
            this._onListenerRemoved(name);
        }
        return this;
    }

    removeListener(eventName, handler) {
        return this.off(eventName, handler);
    }

    removeAllListeners(eventName) {
        if (!this._events) {
            return this;
        }
        if (eventName === undefined) {
            this._events.clear();
        } else {
            this._events.delete(String(eventName));
        }
        return this;
    }

    listenerCount(eventName) {
        const list = this._events && this._events.get(String(eventName));
        return list ? list.length : 0;
    }

    _hasListeners(eventName) {
        return Boolean(this._events && this._events.has(eventName));
    }

    emit(eventName, payload) {
        const list = this._events && this._events.get(String(eventName));
        if (!list || list.length === 0) {
            return false;
        }
        for (const handler of [...list]) {
            handler.call(this, payload);
        }
        return true;
    }
}

module.exports = EventEmitter;
