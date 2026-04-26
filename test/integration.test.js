// End-to-end test: spawn mcp-mux wrapping the fake MCP server, drive it
// over stdio, assert per-instance isolation across tools/resources/prompts.

const { spawn } = require('child_process');
const path = require('path');
const assert = require('assert');

const BIN = path.join(__dirname, '..', 'bin', 'mcp-mux.js');
const FAKE = path.join(__dirname, 'fake-server.js');

class Client {
  constructor() {
    this.proc = spawn('node', [BIN, '--', 'node', FAKE], {
      stdio: ['pipe', 'pipe', 'inherit'],
    });
    this.nextId = 1;
    this.pending = new Map();
    this.buf = '';
    this.proc.stdout.on('data', (chunk) => {
      this.buf += chunk.toString('utf8');
      let nl;
      while ((nl = this.buf.indexOf('\n')) !== -1) {
        const line = this.buf.slice(0, nl);
        this.buf = this.buf.slice(nl + 1);
        if (!line.trim()) continue;
        const msg = JSON.parse(line);
        if (msg.id != null && this.pending.has(msg.id)) {
          const { resolve } = this.pending.get(msg.id);
          this.pending.delete(msg.id);
          resolve(msg);
        }
      }
    });
  }

  request(method, params) {
    return new Promise((resolve, reject) => {
      const id = this.nextId++;
      this.pending.set(id, { resolve, reject });
      this.proc.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n');
      setTimeout(() => {
        if (this.pending.has(id)) {
          this.pending.delete(id);
          reject(new Error(`request ${method} timed out`));
        }
      }, 5000);
    });
  }

  close() { this.proc.kill(); }
}

function expect(label, cond, detail) {
  if (!cond) {
    console.error(`FAIL: ${label}`);
    if (detail !== undefined) console.error(detail);
    process.exitCode = 1;
    throw new Error(label);
  } else {
    console.log(`ok   ${label}`);
  }
}

function textOf(toolResult) {
  return toolResult.content.map((c) => c.text).join('');
}

async function main() {
  const c = new Client();
  try {
    // initialize
    const init = await c.request('initialize', {
      protocolVersion: '2024-11-05',
      capabilities: {},
      clientInfo: { name: 'test', version: '0' },
    });
    expect('initialize succeeds', init.result && init.result.serverInfo);
    expect('forwards tools capability', init.result.capabilities.tools);
    expect('forwards resources capability', init.result.capabilities.resources);
    expect('forwards prompts capability', init.result.capabilities.prompts);

    // tools/list
    const tools = (await c.request('tools/list', {})).result.tools;
    const names = tools.map((t) => t.name).sort();
    expect('mux tools exposed', names.includes('spawn_instance') && names.includes('kill_instance') && names.includes('list_instances'));
    expect('upstream tools exposed', names.includes('set') && names.includes('get'));
    const setTool = tools.find((t) => t.name === 'set');
    expect('set tool has injected instance_id', setTool.inputSchema.properties.instance_id);
    expect('set tool requires instance_id', setTool.inputSchema.required.includes('instance_id'));

    // template instance is id=0; spawn another
    const spawn1 = await c.request('tools/call', { name: 'spawn_instance', arguments: {} });
    const id1 = JSON.parse(textOf(spawn1.result)).instance_id;
    expect('spawn returns instance_id', Number.isInteger(id1) && id1 >= 1, id1);

    // calling without instance_id is rejected
    const noId = await c.request('tools/call', { name: 'set', arguments: { value: 'x' } });
    expect('rejects call without instance_id', noId.error && /instance_id required/.test(noId.error.message));

    // set on instance 0, set on instance N, verify isolation
    await c.request('tools/call', { name: 'set', arguments: { instance_id: 0, value: 'alpha' } });
    await c.request('tools/call', { name: 'set', arguments: { instance_id: id1, value: 'beta' } });
    const get0 = await c.request('tools/call', { name: 'get', arguments: { instance_id: 0 } });
    const get1 = await c.request('tools/call', { name: 'get', arguments: { instance_id: id1 } });
    expect('instance 0 stores alpha', textOf(get0.result) === 'alpha', textOf(get0.result));
    expect('instance N stores beta', textOf(get1.result) === 'beta', textOf(get1.result));

    // resources
    const resList = (await c.request('resources/list', {})).result.resources;
    expect('resources aggregated for both instances', resList.length >= 2, resList);
    const muxUri0 = resList.find((r) => r.uri.startsWith('mux://0/')).uri;
    const muxUriN = resList.find((r) => r.uri.startsWith(`mux://${id1}/`)).uri;
    expect('uri encodes instance 0', !!muxUri0);
    expect('uri encodes instance N', !!muxUriN);
    const read0 = (await c.request('resources/read', { uri: muxUri0 })).result;
    const readN = (await c.request('resources/read', { uri: muxUriN })).result;
    expect('read instance 0 returns alpha', read0.contents[0].text === 'alpha');
    expect('read instance N returns beta', readN.contents[0].text === 'beta');
    expect('read rewrites uri back to mux form', read0.contents[0].uri.startsWith('mux://0/'));

    // prompts
    const promList = (await c.request('prompts/list', {})).result.prompts;
    expect('prompts aggregated', promList.length >= 2);
    const prom0 = promList.find((p) => p.name === 'i0__describe');
    const promN = promList.find((p) => p.name === `i${id1}__describe`);
    expect('prompt names encoded for both instances', prom0 && promN);
    const got0 = (await c.request('prompts/get', { name: 'i0__describe', arguments: {} })).result;
    const gotN = (await c.request('prompts/get', { name: `i${id1}__describe`, arguments: {} })).result;
    expect('prompt 0 sees alpha', /alpha/.test(got0.messages[0].content.text));
    expect('prompt N sees beta', /beta/.test(gotN.messages[0].content.text));

    // list_instances
    const lst = JSON.parse(textOf((await c.request('tools/call', { name: 'list_instances', arguments: {} })).result));
    expect('list_instances includes both', lst.includes(0) && lst.includes(id1), lst);

    // kill
    await c.request('tools/call', { name: 'kill_instance', arguments: { instance_id: id1 } });
    const lst2 = JSON.parse(textOf((await c.request('tools/call', { name: 'list_instances', arguments: {} })).result));
    expect('killed instance gone from list', !lst2.includes(id1) && lst2.includes(0), lst2);

    // call after kill is rejected
    const dead = await c.request('tools/call', { name: 'get', arguments: { instance_id: id1 } });
    expect('call to killed instance is rejected', dead.error && /no such instance/.test(dead.error.message));

    console.log('\nall green');
  } finally {
    c.close();
  }
}

main().catch((e) => { console.error(e); process.exit(1); });
