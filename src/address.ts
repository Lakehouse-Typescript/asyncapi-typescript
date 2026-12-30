import { assert, escapePart, resolve, type AsyncApiDocument, type JsonObject } from './document.js'

export interface Parameter {
  readonly name: string
  readonly choices?: readonly string[]
  readonly defaultValue?: string
}
export type Parameters = Readonly<Record<string, string>>
export interface Address {
  readonly template: string | null
  readonly parameters: readonly Parameter[]
  render(values: Parameters, address?: string): { address: string; parameters: Parameters }
  match(value: string): Parameters
}
const expression = /\{([a-zA-Z0-9_-]+)\}/g
function escaped(s: string) {
  return s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
}
function compileMatcher(template: string, captures: string[], parameters: Parameter[]) {
  const parts = template.split(expression)
  const pattern = (capture: (name: string, index: number) => string) =>
    new RegExp(
      '^' + parts.map((v, i) => (i % 2 ? capture(v, (i - 1) / 2) : escaped(v))).join('') + '$',
      'u',
    )
  const plain = pattern(() => '(.+?)')
  if (
    captures.length < 2 ||
    (captures.length === parameters.length && !parameters.some((p) => p.choices))
  ) {
    return (value: string) => plain.exec(value)
  }
  // Let the matcher reconsider a separator when an enum or repeated value rules out that split.
  const constrained = pattern((name, index) => {
    const first = captures.indexOf(name)
    if (first !== index) {
      return '(\\' + (first + 1) + ')'
    }
    const { choices } = parameters.find((p) => p.name === name)!
    if (!choices) {
      return '(.+?)'
    }
    const options = choices.filter(Boolean).sort((a, b) => a.length - b.length)
    return '(' + options.map(escaped).join('|') + ')'
  })
  // The plain captures give the caller the original parameter-specific diagnostics on failures.
  return (value: string) => constrained.exec(value) ?? plain.exec(value)
}
export function compileAddress(doc: AsyncApiDocument, channel: JsonObject, path: string): Address {
  const template = typeof channel.address === 'string' ? channel.address : null
  const fields = (channel.parameters ?? {}) as JsonObject
  const names = (template ?? '').matchAll(expression)
  const captures = Array.from(names, (m) => m[1]!)
  const parameters: Parameter[] = []
  const unique = new Set(captures)
  if (template !== null) {
    assert(
      template.length > 0 && !/[{}?#]/.test(template.replace(expression, '')),
      path + '/address',
      'Invalid channel address',
    )
    assert(!template.includes('}{'), path + '/address', 'Adjacent parameters require a separator')
  }
  for (const key of Object.keys(fields))
    assert(
      unique.has(key),
      path + '/parameters/' + escapePart(key),
      'Parameter is absent from the channel address',
    )
  for (const name of unique) {
    const location = path + '/parameters/' + name
    assert(Object.hasOwn(fields, name), location, 'Declare each channel parameter')
    const item = resolve(doc, fields[name], location, 'parameters')
    const choices = item.enum as string[] | undefined
    const defaultValue = item.default as string | undefined
    if (defaultValue !== undefined)
      assert(
        defaultValue !== '' && (!choices || choices.includes(defaultValue)),
        location,
        'Invalid parameter default',
      )
    parameters.push({
      name,
      ...(choices && { choices }),
      ...(defaultValue !== undefined && { defaultValue }),
    })
  }
  const matcher = compileMatcher(template ?? '', captures, parameters)
  const enums = new Map<string, Set<string>>()
  for (const { name, choices } of parameters) {
    if (choices) {
      enums.set(name, new Set(choices))
    }
  }
  function verify(name: string, v: unknown) {
    const allowed = enums.get(name)
    assert(
      typeof v === 'string' &&
        v.length > 0 &&
        !/[\r\n#?{}]/.test(v) &&
        (!allowed || allowed.has(v)),
      path + '/parameters/' + name,
      'Invalid channel parameter',
    )
    return v
  }
  function match(value: string) {
    assert(
      typeof value === 'string' && value.length > 0 && !/[\r\n]/.test(value),
      path + '/address',
      'Expected a concrete address',
    )
    if (template === null) return {}
    const m = matcher(value)
    assert(m, path + '/address', 'Message arrived on a different channel')
    if (captures.length === 0) {
      return {}
    }
    if (captures.length === 1) {
      const name = captures[0]!
      return { [name]: verify(name, m[1]) }
    }
    const result = new Map<string, string>()
    for (const [i, name] of captures.entries()) {
      const v = verify(name, m[i + 1])
      assert(
        !result.has(name) || result.get(name) === v,
        path + '/address',
        'Repeated channel parameter values differ',
      )
      result.set(name, v)
    }
    return Object.fromEntries(result)
  }
  function render(values: Parameters, address?: string) {
    for (const name of Object.keys(values))
      assert(unique.has(name), path + '/parameters', 'Unknown parameter ' + name)
    if (template === null) {
      assert(address !== undefined, path + '/address', 'Supply the runtime address')
      return { address, parameters: match(address) }
    }
    const supplied = new Map(
      parameters.map((p) => [
        p.name,
        verify(p.name, Object.hasOwn(values, p.name) ? values[p.name] : p.defaultValue),
      ]),
    )
    const rendered = template.replace(expression, (_, key: string) => supplied.get(key)!)
    assert(
      address === undefined || rendered === address,
      path + '/address',
      'Address conflicts with channel parameters',
    )
    const resolved = match(rendered)
    for (const [name, value] of supplied)
      assert(resolved[name] === value, path + '/address', 'Ambiguous channel parameters')
    return { address: rendered, parameters: resolved }
  }
  return { template, parameters, render, match }
}
