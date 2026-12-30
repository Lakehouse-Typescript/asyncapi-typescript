import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { mkdtemp, writeFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'

const dir = await mkdtemp(join(tmpdir(), 'event-package-'))
const npm = process.platform === 'win32' ? 'npm.cmd' : 'npm'
const run = (command, args, cwd = dir) =>
  execFileSync(command, args, { cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'] })
try {
  const [{ filename, files }] = JSON.parse(
    run(npm, ['pack', '--json', '--ignore-scripts', '--pack-destination', dir], process.cwd()),
  )
  for (const name of [
    'dist/index.js',
    'dist/index.d.ts',
    'LICENSE',
    'NOTICE',
    'README.md',
    'GUIDE.md',
    'examples/orders.mjs',
  ])
    assert.ok(
      files.some((f) => f.path === name),
      name,
    )
  await writeFile(join(dir, 'package.json'), '{"private":true,"type":"module"}')
  run(npm, [
    'install',
    '--prefer-offline',
    '--no-audit',
    '--no-fund',
    '--ignore-scripts',
    './' + filename,
  ])
  await writeFile(
    join(dir, 'tsconfig.json'),
    JSON.stringify({
      compilerOptions: {
        target: 'ES2023',
        module: 'NodeNext',
        strict: true,
        noUncheckedIndexedAccess: true,
        exactOptionalPropertyTypes: true,
        types: [],
      },
      include: ['*.mts'],
    }),
  )
  const cli = 'node_modules/asyncapi-typescript/dist/cli.js'
  const contract = 'node_modules/asyncapi-typescript/examples/orders.yaml'
  assert.equal(JSON.parse(run(process.execPath, [cli, 'validate', contract, '--json'])).valid, true)
  run(process.execPath, [cli, 'generate', contract, '-o', 'orders.mts'])
  await writeFile(
    join(dir, 'consumer.mts'),
    [
      "import { send,receive,bind } from './orders.mjs'",
      "const message=send('publishOrder',{parameters:{region:'eu'},payload:{specversion:'1.0',id:'42',type:'com.example.order.created',source:'/shop',data:{orderId:'9007199254740993',totalCents:1234}}})",
      "const received=receive('readOrder',message)",
      "if(received.payload.data.orderId!=='9007199254740993'||received.parameters.region!=='eu')throw Error('Unexpected order')",
      "const transport=bind({encode:m=>m,decode:(wire:typeof message)=>wire})",
      "if(transport.receive('readOrder',message).parameters.region!=='eu')throw Error('Unexpected channel')",
      "console.log('Verified packed CLI and generated TypeScript client')",
    ].join('\n'),
  )
  run(process.execPath, [resolve('node_modules/typescript/bin/tsc'), '-p', dir])
  console.log(run(process.execPath, ['consumer.mjs']).trim())
} finally {
  await rm(dir, { recursive: true, force: true })
}
