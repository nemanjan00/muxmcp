// Transparent stdio MCP proxy that multiplexes one wrapped MCP server
// into multiple independent instances, addressed by `instance_id`.
//
// Tools:    each upstream tool gets a required `instance_id` parameter.
// Resources: aggregated across instances; URIs are rewritten as
//            mux://<id>/<urlencoded-original>. resources/read demuxes.
// Prompts:   aggregated across instances; names are rewritten as
//            i<id>__<original>. prompts/get demuxes.
// Sampling, subscribe/unsubscribe, logging: not supported in v1.

const { spawn } = require('child_process');
const readline = require('readline');

const argv = process.argv.slice(2);
const sep = argv.indexOf('--');
if (sep === -1 || sep === argv.length - 1) {
  process.stderr.write('Usage: muxmcp -- <server-cmd> [args...]\n');
  process.exit(2);
}
const childCmd = argv[sep + 1];
const childArgs = argv.slice(sep + 2);

const log = (...a) => process.stderr.write('[mux] ' + a.join(' ') + '\n');

log(`wrapping: ${childCmd} ${childArgs.join(' ')}`);
log('ready, waiting for JSON-RPC on stdin');

class Instance {
  constructor(id) {
    this.id = id;
    this.proc = spawn(childCmd, childArgs, { stdio: ['pipe', 'pipe', 'inherit'] });
    this.nextId = 1;
    this.pending = new Map();
    this.buf = '';
    this.dead = false;
    this.capabilities = {};

    this.proc.stdout.on('data', (chunk) => {
      this.buf += chunk.toString('utf8');
      let nl;
      while ((nl = this.buf.indexOf('\n')) !== -1) {
        const line = this.buf.slice(0, nl);
        this.buf = this.buf.slice(nl + 1);
        if (!line.trim()) continue;
        let msg;
        try { msg = JSON.parse(line); } catch { continue; }
        if (msg.id != null && this.pending.has(msg.id)) {
          const { resolve } = this.pending.get(msg.id);
          this.pending.delete(msg.id);
          resolve(msg);
        }
      }
    });

    this.proc.on('exit', (code, sig) => {
      log(`instance ${this.id} exited code=${code} sig=${sig}`);
      this.dead = true;
      for (const { reject } of this.pending.values()) reject(new Error('child exited'));
      this.pending.clear();
    });

    this.proc.on('error', (e) => {
      log(`instance ${this.id} spawn error: ${e.message}`);
      this.dead = true;
      for (const { reject } of this.pending.values()) reject(e);
      this.pending.clear();
    });
  }

  request(method, params) {
    return new Promise((resolve, reject) => {
      if (this.dead) return reject(new Error(`instance ${this.id} is dead`));
      const id = this.nextId++;
      this.pending.set(id, { resolve, reject });
      this.proc.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n');
    });
  }

  notify(method, params) {
    if (this.dead) return;
    this.proc.stdin.write(JSON.stringify({ jsonrpc: '2.0', method, params }) + '\n');
  }

  kill() { try { this.proc.kill(); } catch {} }
}

let nextInstanceId = 0;
const instances = new Map();
let upstreamTools = [];
let upstreamCapabilities = {};
let clientInitParams = null;

async function spawnInstance() {
  const id = nextInstanceId++;
  const inst = new Instance(id);
  instances.set(id, inst);
  const initParams = clientInitParams || {
    protocolVersion: '2024-11-05',
    capabilities: {},
    clientInfo: { name: 'muxmcp', version: '0.1' },
  };
  const initRes = await inst.request('initialize', initParams);
  inst.capabilities = (initRes.result && initRes.result.capabilities) || {};
  inst.serverInfo = (initRes.result && initRes.result.serverInfo) || null;
  inst.notify('notifications/initialized', {});
  return id;
}

function writeClient(msg) {
  process.stdout.write(JSON.stringify(msg) + '\n');
}

// --- tool schema rewrite ---
function withInstanceId(toolDef) {
  const t = JSON.parse(JSON.stringify(toolDef));
  const schema = t.inputSchema && typeof t.inputSchema === 'object'
    ? t.inputSchema
    : { type: 'object', properties: {}, required: [] };
  schema.type = schema.type || 'object';
  schema.properties = schema.properties || {};
  schema.properties.instance_id = {
    type: 'integer',
    description: 'Instance ID returned by spawn_instance.',
  };
  schema.required = Array.from(new Set([...(schema.required || []), 'instance_id']));
  t.inputSchema = schema;
  return t;
}

// --- resource URI codec ---
function encodeResourceUri(instId, originalUri) {
  return `mux://${instId}/${encodeURIComponent(originalUri)}`;
}
function decodeResourceUri(uri) {
  const m = /^mux:\/\/(\d+)\/(.+)$/.exec(uri);
  if (!m) return null;
  try {
    return { instId: parseInt(m[1], 10), originalUri: decodeURIComponent(m[2]) };
  } catch { return null; }
}

// --- prompt name codec ---
function encodePromptName(instId, name) { return `i${instId}__${name}`; }
function decodePromptName(name) {
  const m = /^i(\d+)__(.+)$/.exec(name);
  if (!m) return null;
  return { instId: parseInt(m[1], 10), originalName: m[2] };
}

const muxTools = [
  {
    name: 'spawn_instance',
    description: 'Spawn a new instance of the wrapped MCP server. Returns its instance_id.',
    inputSchema: { type: 'object', properties: {}, required: [] },
  },
  {
    name: 'kill_instance',
    description: 'Terminate a wrapped MCP server instance.',
    inputSchema: {
      type: 'object',
      properties: { instance_id: { type: 'integer' } },
      required: ['instance_id'],
    },
  },
  {
    name: 'list_instances',
    description: 'List currently alive instance IDs.',
    inputSchema: { type: 'object', properties: {}, required: [] },
  },
];

// Aggregate a list-style call across all live instances.
// `mapItem(item, instId)` rewrites each item; failures from individual
// instances are logged and skipped so one bad child can't poison the list.
async function aggregate(method, capabilityKey, listKey, mapItem) {
  const out = [];
  for (const [id, inst] of instances) {
    if (inst.dead) continue;
    if (capabilityKey && !inst.capabilities[capabilityKey]) continue;
    try {
      const res = await inst.request(method, {});
      const items = (res.result && res.result[listKey]) || [];
      for (const it of items) out.push(mapItem(it, id));
    } catch (e) {
      log(`aggregate ${method} on instance ${id} failed: ${e.message}`);
    }
  }
  return out;
}

async function handleRequest(req) {
  const { id, method, params } = req;
  const ok = (result) => writeClient({ jsonrpc: '2.0', id, result });
  const err = (code, message) => writeClient({ jsonrpc: '2.0', id, error: { code, message } });

  try {
    switch (method) {
      case 'initialize': {
        clientInitParams = params;
        const tmplId = await spawnInstance();
        const tmpl = instances.get(tmplId);
        upstreamCapabilities = tmpl.capabilities || {};
        if (upstreamCapabilities.tools) {
          const listed = await tmpl.request('tools/list', {});
          upstreamTools = (listed.result && listed.result.tools) || [];
        }
        // Forward only the capability shapes we actually proxy.
        const caps = { tools: {} };
        if (upstreamCapabilities.resources) caps.resources = {};
        if (upstreamCapabilities.prompts) caps.prompts = {};
        ok({
          protocolVersion: (params && params.protocolVersion) || '2024-11-05',
          capabilities: caps,
          serverInfo: tmpl.serverInfo || { name: 'muxmcp', version: '0.1' },
        });
        return;
      }

      case 'tools/list': {
        ok({ tools: [...muxTools, ...upstreamTools.map(withInstanceId)] });
        return;
      }

      case 'tools/call': {
        const name = params && params.name;
        const args = (params && params.arguments) || {};
        if (name === 'spawn_instance') {
          const nid = await spawnInstance();
          ok({ content: [{ type: 'text', text: JSON.stringify({ instance_id: nid }) }] });
          return;
        }
        if (name === 'kill_instance') {
          const tid = args.instance_id;
          const inst = instances.get(tid);
          if (!inst) return err(-32602, `no such instance ${tid}`);
          inst.kill();
          instances.delete(tid);
          ok({ content: [{ type: 'text', text: `killed ${tid}` }] });
          return;
        }
        if (name === 'list_instances') {
          ok({ content: [{ type: 'text', text: JSON.stringify([...instances.keys()]) }] });
          return;
        }
        const tid = args.instance_id;
        if (tid == null) return err(-32602, 'instance_id required (call spawn_instance first)');
        const inst = instances.get(tid);
        if (!inst) return err(-32602, `no such instance ${tid}`);
        const fwd = { ...args };
        delete fwd.instance_id;
        const res = await inst.request('tools/call', { name, arguments: fwd });
        if (res.error) return writeClient({ jsonrpc: '2.0', id, error: res.error });
        ok(res.result);
        return;
      }

      case 'resources/list': {
        const resources = await aggregate('resources/list', 'resources', 'resources', (r, instId) => ({
          ...r,
          uri: encodeResourceUri(instId, r.uri),
          name: `[${instId}] ${r.name || r.uri}`,
        }));
        ok({ resources });
        return;
      }

      case 'resources/templates/list': {
        const resourceTemplates = await aggregate(
          'resources/templates/list', 'resources', 'resourceTemplates',
          (r, instId) => ({
            ...r,
            uriTemplate: encodeResourceUri(instId, r.uriTemplate),
            name: `[${instId}] ${r.name || r.uriTemplate}`,
          }));
        ok({ resourceTemplates });
        return;
      }

      case 'resources/read': {
        const uri = params && params.uri;
        const dec = decodeResourceUri(uri || '');
        if (!dec) return err(-32602, `resource uri must be mux://<id>/<original>: ${uri}`);
        const inst = instances.get(dec.instId);
        if (!inst) return err(-32602, `no such instance ${dec.instId}`);
        const res = await inst.request('resources/read', { uri: dec.originalUri });
        if (res.error) return writeClient({ jsonrpc: '2.0', id, error: res.error });
        // Rewrite returned content URIs back to mux form.
        const result = res.result || {};
        if (Array.isArray(result.contents)) {
          result.contents = result.contents.map((c) =>
            c && c.uri ? { ...c, uri: encodeResourceUri(dec.instId, c.uri) } : c);
        }
        ok(result);
        return;
      }

      case 'prompts/list': {
        const prompts = await aggregate('prompts/list', 'prompts', 'prompts', (p, instId) => ({
          ...p,
          name: encodePromptName(instId, p.name),
          description: p.description ? `[${instId}] ${p.description}` : `[instance ${instId}]`,
        }));
        ok({ prompts });
        return;
      }

      case 'prompts/get': {
        const name = params && params.name;
        const dec = decodePromptName(name || '');
        if (!dec) return err(-32602, `prompt name must be i<id>__<original>: ${name}`);
        const inst = instances.get(dec.instId);
        if (!inst) return err(-32602, `no such instance ${dec.instId}`);
        const res = await inst.request('prompts/get', {
          name: dec.originalName,
          arguments: (params && params.arguments) || {},
        });
        if (res.error) return writeClient({ jsonrpc: '2.0', id, error: res.error });
        ok(res.result);
        return;
      }

      case 'ping':
        ok({});
        return;

      default:
        err(-32601, `method not supported by mux: ${method}`);
    }
  } catch (e) {
    err(-32603, (e && e.message) || String(e));
  }
}

const rl = readline.createInterface({ input: process.stdin });
rl.on('line', (line) => {
  if (!line.trim()) return;
  let msg;
  try { msg = JSON.parse(line); } catch { return; }
  if (msg.method && msg.id != null) handleRequest(msg);
  // notifications from client are dropped in v1
});

const shutdown = () => {
  for (const i of instances.values()) i.kill();
  process.exit(0);
};
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
