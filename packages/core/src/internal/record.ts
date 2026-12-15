export function setField(
  record: Record<PropertyKey, unknown>,
  key: PropertyKey,
  value: unknown,
): void {
  // Assignment to __proto__ on a plain object would invoke the inherited setter.
  if (key === "__proto__") {
    Object.defineProperty(record, key, {
      value,
      enumerable: true,
      writable: true,
      configurable: true,
    });
  } else {
    record[key] = value;
  }
}
