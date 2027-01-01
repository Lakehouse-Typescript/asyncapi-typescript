import test from 'node:test'
import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { readFileSync } from 'node:fs'
import { mkdtemp, writeFile, rm } from 'node:fs/promises'
import { join, resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
import { generateClient, parseAsyncApi } from 'asyncapi-typescript'

const yaml = readFileSync('examples/orders.yaml', 'utf8')

function draftClient() {
  const doc = parseAsyncApi(yaml)
  const message = doc.components.messages.OrderCreated
  const draft = (schema) => ({ schemaFormat: 'application/schema+json;version=draft-07', schema })
  const id = { $ref: '#/definitions/id' }
  const child = { $ref: '#/definitions/order~1line' }
  // Both message roots use the same component, but give its id a different type.
  doc.components.schemas.Shared = draft({
    type: 'object',
    required: ['id'],
    properties: { id },
  })
  const shared = { $ref: '#/components/schemas/Shared' }
  message.payload = draft({
    type: 'object',
    required: ['id', 'lines'],
    definitions: {
      id: { type: 'string' },
      'order/line': {
        type: 'object',
        required: ['amount'],
        properties: {
          amount: { type: 'integer' },
          next: child,
        },
      },
    },
    properties: { id, shared, lines: { type: 'array', items: child } },
  })
  message.headers = draft({
    type: 'object',
    required: ['id'],
    definitions: { id: { type: 'integer' } },
    properties: { id, shared },
  })
  return generateClient(doc)
}

test('generated producer and consumer compile in strict mode and expose operation-specific types', async (t) => {
  const dir = await mkdtemp(join(process.cwd(), '.typed-client-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  const document = parseAsyncApi(yaml)
  document.components.schemas.Order.properties.next = { $ref: '#/components/schemas/Order' }
  document.components.schemas.Event.properties.total = {
    $ref: '#/components/schemas/Order/properties/totalCents',
  }
  const generated = generateClient(document)
  assert.equal(generated, generateClient(document))
  await writeFile(join(dir, 'client.mts'), generated)
  await writeFile(
    join(dir, 'tsconfig.json'),
    JSON.stringify({
      compilerOptions: {
        module: 'NodeNext',
        target: 'ES2023',
        strict: true,
        noUnusedLocals: true,
        exactOptionalPropertyTypes: true,
        noUncheckedIndexedAccess: true,
      },
      files: ['use.mts', 'client.mts', 'receive.mts', 'send.mts'],
    }),
  )
  await writeFile(join(dir, 'draft.mts'), draftClient())
  const sendOnly = structuredClone(document)
  delete sendOnly.operations.readOrder
  const receiveOnly = structuredClone(document)
  delete receiveOnly.operations.publishOrder
  await writeFile(join(dir, 'send.mts'), generateClient(sendOnly))
  await writeFile(join(dir, 'receive.mts'), generateClient(receiveOnly))
  await writeFile(
    join(dir, 'use.mts'),
    [
      'import { bind, send, receive, type Sends, publish, consume } from "./client.mjs"',
      'import * as draft from "./draft.mjs"',
      'const params = { parameters: { region: "eu" }, headers: { id: 7, shared: { id: 8 } } } as const',
      'const body = { id: "42", shared: { id: "43" }, lines: [{ amount: 10, next: { amount: 20 } }] }',
      'const packet = draft.send("publishOrder", { ...params, payload: body })',
      'const received = draft.receive("readOrder", packet)',
      'export const id: string = received.payload.id',
      'export const header: number = received.headers.id',
      'export const sharedId: string | undefined = received.payload.shared?.id',
      'export const sharedHeader: number | undefined = received.headers.shared?.id',
      'export const amount: number = received.payload.lines[0]!.next!.amount',
      'if (false) {',
      '// @ts-expect-error the payload definition requires a string',
      'draft.send("publishOrder", { ...params, payload: { ...body, id: 42 } })',
      '// @ts-expect-error the header has its own definition of id',
      'draft.send("publishOrder", { ...params, headers: { id: "7" }, payload: body })',
      '// @ts-expect-error recursive references retain their property types',
      'draft.send("publishOrder", { ...params, payload: { ...body, lines: [{ amount: 10, next: { amount: "20" } }] } })',
      '}',
      'const payload: Sends["publishOrder"]["payload"] = { id: "abc", source: "/x", type: "com.example.order.created", specversion: "1.0", data: {orderId:"9007199254740993",totalCents:17} }',
      'const request = send("publishOrder", { parameters: { region: "us" }, payload })',
      'export const sentId: string = request.payload.data.orderId',
      'export const sentRegion: "eu" | "us" = request.parameters.region',
      'export const sentCents = await publish("publishOrder", { parameters: { region: "us" }, payload }, message => message.payload.data.totalCents.toFixed())',
      'export const result = receive("readOrder", request)',
      'const wire = bind({ encode: m => ({ subject: m.address, data: m.payload }), decode: (r: { topic: string; value: unknown }) => ({ address: r.topic, payload: r.value }) })',
      'const record = wire.send("publishOrder", { parameters: { region: "eu" }, payload })',
      'const inbound = { topic: record.subject, value: record.data }',
      'export const delivered: string = wire.receive("readOrder", inbound).payload.data.orderId',
      'export const sent: number = await wire.publish("publishOrder", { parameters: { region: "us" }, payload }, r => r.subject.length)',
      'await wire.consume("readOrder", [inbound], m => m.payload.data.totalCents.toFixed())',
      'if (false) {',
      '// @ts-expect-error a send operation cannot be consumed',
      'wire.receive("publishOrder", inbound)',
      '// @ts-expect-error the producer and consumer packets have distinct shapes',
      'wire.receive("readOrder", record)',
      '// @ts-expect-error region is constrained by the channel',
      'wire.send("publishOrder", { parameters: { region: "za" }, payload })',
      '}',
      'export const total: number | undefined = result.payload.total',
      'export const order: string = result.payload.data.orderId',
      'export const region: "eu" | "us" = result.parameters.region',
      'export const count: number = await consume("readOrder",[request],msg => msg.payload.data.totalCents)',
      'export const ack: number = await publish("publishOrder",{parameters:{region:"eu"},payload},async()=>1)',
      'if (false) {',
      '// @ts-expect-error send accepts send operation names',
      'send("readOrder", { parameters:{region:"us"},payload })',
      '// @ts-expect-error region is required',
      'send("publishOrder", { payload })',
      '// @ts-expect-error region enum',
      'send("publishOrder", { parameters: { region: "xx" }, payload })',
      '// @ts-expect-error a decimal-string ID retains precision',
      'send("publishOrder", { parameters: { region: "us" }, payload: {...payload,data:{orderId:42,totalCents:2}} })',
      '}',
    ].join('\n'),
  )
  const compiled = spawnSync(process.execPath, [resolve('node_modules/typescript/bin/tsc'), '-p', dir], {
    encoding: 'utf8',
  })
  assert.equal(compiled.status, 0, compiled.stdout + compiled.stderr)
  const run = await import(pathToFileURL(join(dir, 'use.mjs')))
  assert.equal(run.id, '42')
  assert.equal(run.sharedId, '43')
  assert.equal(run.sharedHeader, 8)
  assert.equal(run.header, 7)
  assert.equal(run.amount, 20)
  assert.equal(run.order, '9007199254740993')
  assert.equal(run.sentId, run.order)
  assert.equal(run.sentRegion, run.region)
  assert.equal(run.sentCents, '17')
  assert.equal(run.region, 'us')
  assert.equal(run.ack, 1)
  assert.equal(run.count, 1)
})
test('command line lists operations, generates code and distinguishes usage from message failures', () => {
  const run = (args, input = '', expected = 0) => {
    const p = spawnSync(process.execPath, ['dist/cli.js', ...args], { encoding: 'utf8', input })
    assert.equal(p.status, expected, p.stdout + p.stderr)
    return p.stdout
  }
  const source = 'examples/orders.yaml'
  assert.equal(JSON.parse(run(['validate', '-', '--json'], yaml)).valid, true)
  assert.equal(JSON.parse(run(['validate', '-', '--json'], '{}', 1)).valid, false)
  assert.equal(JSON.parse(run(['list', source, '--json']))[0].action, 'send')
  assert.equal(run(['generate', source]), generateClient(yaml))
  const payload = {
    id: 'a',
    type: 'com.example.order.created',
    specversion: '1.0',
    source: '/checkout',
    data: { orderId: '33', totalCents: 101 },
  }
  const raw = run(
    ['send', source, 'publishOrder', '-'],
    JSON.stringify({ parameters: { region: 'us' }, payload }),
  )
  const delivered = JSON.parse(run(['receive', source, 'readOrder', '-'], raw))
  assert.deepEqual(delivered.payload, payload)
  run(['send', source, 'publishOrder', '-'], '{}', 1)
  run(['validate', source, '--output', 'x'], '', 2)
  run(['receive', '-', 'readOrder', '-'], '', 2)
  run(['send', source, 'publishOrder', '-'], '{', 2)
})
