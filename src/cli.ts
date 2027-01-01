#!/usr/bin/env node
import { createRequire } from 'node:module'
import { readFileSync, writeFileSync } from 'node:fs'
import { parseArgs } from 'node:util'
import { compileAsyncApi, AsyncApiError, generateClient } from './index.js'

const help = `Usage:
  asyncapi-ts validate DOCUMENT [--json]
  asyncapi-ts list DOCUMENT [--json]
  asyncapi-ts generate DOCUMENT [--output client.ts]
  asyncapi-ts send DOCUMENT OPERATION MESSAGE.json
  asyncapi-ts receive DOCUMENT OPERATION MESSAGE.json

Options:
  -o, --output FILE  Write the generated client to a file
  --json             Print validation results or operations as JSON
  -h, --help         Show this help
  --version          Print the installed version

Example:
  asyncapi-ts list examples/orders.yaml --json

Use - for one input on stdin. Send and receive write validated JSON.
Exit status 0 indicates success, 1 a contract or message error, and 2 a usage or input error.`

function run() {
  if (process.argv.length === 3 && process.argv[2] === '--version') {
    const { version } = createRequire(import.meta.url)('../package.json') as { version: string }
    console.log(version)
    return
  }
  const { values, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      help: { type: 'boolean', short: 'h' },
      json: { type: 'boolean' },
      output: { type: 'string', short: 'o' },
    },
  })
  const [cmd, file, op, message] = positionals
  if (values.help || !cmd) return console.log(help)
  if (
    !file ||
    !['generate', 'validate', 'list', 'send', 'receive'].includes(cmd) ||
    positionals.length !== (cmd === 'send' || cmd === 'receive' ? 4 : 2) ||
    [file, message].filter((s) => s === '-').length > 1 ||
    (values.output !== undefined && cmd !== 'generate') ||
    (values.json && cmd !== 'validate' && cmd !== 'list')
  )
    throw new Error(help)
  const read = (file: string) =>
    new TextDecoder('utf-8', { fatal: true }).decode(readFileSync(file === '-' ? 0 : file))
  const document = read(file)
  try {
    if (cmd === 'generate') {
      const code = generateClient(document)
      if (values.output) writeFileSync(values.output, code)
      else process.stdout.write(code)
      return
    }
    const api = compileAsyncApi(document)
    if (cmd === 'validate')
      return console.log(
        values.json
          ? '{"valid":true,"diagnostics":[]}'
          : 'Valid ' + api.document.asyncapi + ' · ' + api.operations.length + ' operations',
      )
    if (cmd === 'list')
      return console.log(
        values.json
          ? JSON.stringify(api.operations)
          : api.operations
              .map((o) => [o.action, o.id, o.address ?? '(dynamic)', o.messages.join(', ')].join('\t'))
              .join('\n'),
      )
    const input = JSON.parse(read(message!), (key: string, value: unknown) => {
      if (
        typeof value === 'number' &&
        (!Number.isFinite(value) || (Number.isInteger(value) && !Number.isSafeInteger(value)))
      ) {
        throw new AsyncApiError([
          { path: '/message', message: 'Supply an exact decimal string for a wide integer in ' + key },
        ])
      }
      return value
    })
    const result = cmd === 'send' ? api.send(op!, input) : api.receive(op!, input)
    console.log(JSON.stringify(result))
  } catch (error) {
    if (!(error instanceof AsyncApiError)) throw error
    if (values.json) console.log(JSON.stringify({ valid: false, diagnostics: error.diagnostics }))
    else console.error(error.message)
    process.exitCode = 1
  }
}
try {
  run()
} catch (error) {
  console.error(error instanceof Error ? error.message : String(error))
  if (error instanceof Error && 'code' in error && error.code === 'ERR_PARSE_ARGS_UNKNOWN_OPTION') {
    console.error('Run asyncapi-ts --help for usage.')
  }
  process.exitCode = 2
}
