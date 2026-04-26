// Minimal fake MCP server used by the integration test.
// Stateful: `set` stores a value, `get` returns it. Per-instance
// isolation is the whole point of mcp-mux, so the test verifies that
// two instances don't see each other's state.

const readline = require('readline');

let stored = null;

const send = (msg) => process.stdout.write(JSON.stringify(msg) + '\n');

const tools = [
  {
    name: 'set',
    description: 'Store a value in this instance.',
    inputSchema: {
      type: 'object',
      properties: { value: { type: 'string' } },
      required: ['value'],
    },
  },
  {
    name: 'get',
    description: 'Retrieve the value stored in this instance.',
    inputSchema: { type: 'object', properties: {}, required: [] },
  },
];

const resources = [
  { uri: 'fake://stored', name: 'stored', mimeType: 'text/plain' },
];

const prompts = [
  {
    name: 'describe',
    description: 'Describe the stored value.',
    arguments: [],
  },
];

function handle(req) {
  const { id, method, params } = req;
  const ok = (result) => send({ jsonrpc: '2.0', id, result });
  const err = (code, message) => send({ jsonrpc: '2.0', id, error: { code, message } });

  switch (method) {
    case 'initialize':
      return ok({
        protocolVersion: '2024-11-05',
        capabilities: { tools: {}, resources: {}, prompts: {} },
        serverInfo: { name: 'fake', version: '0.0.1' },
      });
    case 'tools/list':
      return ok({ tools });
    case 'tools/call': {
      const { name, arguments: args = {} } = params || {};
      if (name === 'set') {
        stored = args.value;
        return ok({ content: [{ type: 'text', text: `set to ${stored}` }] });
      }
      if (name === 'get') {
        return ok({ content: [{ type: 'text', text: String(stored) }] });
      }
      return err(-32601, `unknown tool ${name}`);
    }
    case 'resources/list':
      return ok({ resources });
    case 'resources/read': {
      const { uri } = params || {};
      if (uri !== 'fake://stored') return err(-32602, `unknown uri ${uri}`);
      return ok({ contents: [{ uri, mimeType: 'text/plain', text: String(stored) }] });
    }
    case 'prompts/list':
      return ok({ prompts });
    case 'prompts/get': {
      const { name } = params || {};
      if (name !== 'describe') return err(-32601, `unknown prompt ${name}`);
      return ok({
        messages: [
          { role: 'user', content: { type: 'text', text: `value is ${stored}` } },
        ],
      });
    }
    case 'ping':
      return ok({});
    default:
      return err(-32601, `unsupported ${method}`);
  }
}

const rl = readline.createInterface({ input: process.stdin });
rl.on('line', (line) => {
  if (!line.trim()) return;
  let msg;
  try { msg = JSON.parse(line); } catch { return; }
  if (msg.method && msg.id != null) handle(msg);
});
