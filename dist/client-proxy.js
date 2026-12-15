/** Keep native slots and private fields on the original receiver. */
export function boundToTarget(target, prop, original, cache) {
    if (typeof original !== "function" || prop === "constructor")
        return original;
    const descriptor = Reflect.getOwnPropertyDescriptor(target, prop);
    if (descriptor && !descriptor.configurable && "value" in descriptor && !descriptor.writable)
        return original;
    let bound = cache.get(original);
    if (!bound) {
        bound = original.bind(target);
        cache.set(original, bound);
    }
    return bound;
}
export function isSignal(value) {
    const candidate = value;
    return typeof candidate?.aborted === "boolean" &&
        typeof candidate.addEventListener === "function" && typeof candidate.removeEventListener === "function";
}
/** A proxy cannot report a different value for a frozen data property. */
export function canReplaceSignal(options) {
    const proto = Object.getPrototypeOf(options);
    if (proto === null || proto === Object.prototype)
        return true;
    const desc = Object.getOwnPropertyDescriptor(options, "signal");
    return !desc || !!desc.configurable || !!desc.writable;
}
/** Copy ordinary records. Proxy custom options so Map, Headers and private getters still work. */
export function withSignal(options, signal) {
    const proto = Object.getPrototypeOf(options);
    if (proto === null || proto === Object.prototype) {
        const descriptors = Object.getOwnPropertyDescriptors(options);
        descriptors.signal = { value: signal, enumerable: descriptors.signal?.enumerable ?? true,
            writable: true, configurable: true };
        return Object.create(proto, descriptors);
    }
    const bound = new WeakMap();
    const originalSignal = Reflect.get(options, "signal");
    return new Proxy(options, {
        get(target, prop) {
            if (prop === "signal")
                return signal;
            const value = Reflect.get(target, prop);
            // Transport adapters sometimes expose the same signal via a getter.
            // Keep the original receiver for getters that use native/private slots.
            if (originalSignal && value === originalSignal) {
                const desc = Reflect.getOwnPropertyDescriptor(target, prop);
                if (!desc || desc.configurable || desc.get || desc.writable)
                    return signal;
            }
            return boundToTarget(target, prop, value, bound);
        },
        set(target, prop, value) {
            return prop !== "signal" && Reflect.set(target, prop, value);
        },
        getOwnPropertyDescriptor(target, prop) {
            const desc = Reflect.getOwnPropertyDescriptor(target, prop);
            if (prop !== "signal" || !desc)
                return desc;
            return { value: signal, enumerable: desc.enumerable, writable: desc.writable, configurable: desc.configurable };
        },
    });
}
