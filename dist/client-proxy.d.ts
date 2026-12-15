/** Keep native slots and private fields on the original receiver. */
export declare function boundToTarget(target: object, prop: PropertyKey, original: unknown, cache: WeakMap<Function, Function>): unknown;
export declare function isSignal(value: unknown): value is AbortSignal;
/** A proxy cannot report a different value for a frozen data property. */
export declare function canReplaceSignal(options: object): boolean;
/** Copy ordinary records. Proxy custom options so Map, Headers and private getters still work. */
export declare function withSignal<T extends object>(options: T, signal: AbortSignal): T;
