import test from 'node:test'
import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { readFileSync } from 'node:fs'
import { mkdtemp, writeFile, rm } from 'node:fs/promises'
import { join, resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
import { generateClient, parseAsyncApi } from 'asyncapi-typescript'

const yaml = readFileSync('examples/orders.yaml', 'utf8')

test('generated producer and consumer compile in strict mode and expose operation-specific types', async (t) => {
  const dir = await mkdtemp(join(process.cwd(), '.typed-client-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  const document = parseAsyncApi(yaml)
  document.components.schemas.Order.properties.next = { $ref: '#/components/schemas/Order' }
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
      'const payload: Sends["publishOrder"]["payload"] = { id: "abc", source: "/x", type: "com.example.order.created", specversion: "1.0", data: {orderId:"9007199254740993",totalCents:17} }',
      'const request = send("publishOrder", { parameters: { region: "us" }, payload })',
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
  assert.equal(run.order, '9007199254740993')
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
