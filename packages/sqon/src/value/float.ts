import { InvalidNumberError } from "../errors.ts";
import { hasSymbol, markSymbol } from "../utils/symbols.ts";
import { Value } from "./value.ts";

const FLOAT = Symbol.for("surrealdb.Float");

/**
 * A SurrealDB float even when its value is integral. Unlike F16 and F32 this does not
 * narrow the input or request a sized number. JSON.stringify retains only the number.
 */
export class Float extends Value {
    static override [Symbol.hasInstance](value: unknown): boolean {
        return hasSymbol(value, FLOAT);
    }

    readonly #value: number;

    constructor(value: number) {
        super();
        if (typeof value !== "number") throw new InvalidNumberError("A float needs a number");
        this.#value = value;
        markSymbol(this, FLOAT);
    }

    get value(): number {
        return this.#value;
    }

    equals(other: unknown): boolean {
        return other instanceof Float && Object.is(this.value, other.value);
    }

    override valueOf(): number {
        return this.value;
    }

    toJSON(): number {
        return this.value;
    }

    toString(): string {
        return Object.is(this.value, -0) ? "-0" : String(this.value);
    }
}

/** JS sets turn -0 into +0, so preserve its sign along with the other integral floats. */
export function readFloat(value: number, visit?: (value: unknown) => unknown): unknown {
    if (!Number.isInteger(value)) return value;
    const decoded = new Float(value);
    return visit ? visit(decoded) : decoded;
}
