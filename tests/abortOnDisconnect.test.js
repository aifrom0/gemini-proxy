const { describe, it, afterEach } = require('node:test');
const assert = require('node:assert/strict');
const http = require('http');
const { StateStore } = require('../state/store');
const { createServer } = require('../api/server');
const { handleRequest, openStream } = require('../router/fallbackLoop');
const geminiClient = require('../client/geminiClient');

const delay = (ms) => new Promise((r) => setTimeout(r, ms));

const MODELS = [{ name: 'm', priority: 1, limits: { rpm: 100, rpd: 1000, tpm: 1000000 } }];
const KEYS = [{ id: 'key-1', api_key: 'k1', enabled: true }];

describe('non-stream client disconnect -> aborts upstream (Low: giữ reservation tới timeout 60s)', () => {
  const originalFetch = global.fetch;
  afterEach(() => { global.fetch = originalFetch; });

  it('client ngắt giữa chừng -> upstream fetch bị abort, reservation được trả lại, không recordSuccess', async () => {
    const store = new StateStore(null);
    let upstreamAborted = false;
    // Mock fetch treo vô hạn tới khi signal abort — đúng hành vi upstream chậm
    global.fetch = async (url, opts) => new Promise((_, reject) => {
      opts.signal.addEventListener('abort', () => {
        upstreamAborted = true;
        const err = new Error('The operation was aborted');
        err.name = 'AbortError';
        reject(err);
      });
    });

    const app = createServer({ models: MODELS, keys: KEYS, stateStore: store, config: {}, geminiClient });
    const server = app.listen(0);
    await new Promise((r) => server.once('listening', r));
    const port = server.address().port;
    try {
      const data = JSON.stringify({ model: 'auto', messages: [{ role: 'user', content: 'hi' }] });
      await new Promise((resolve) => {
        const req = http.request({
          hostname: '127.0.0.1', port, path: '/v1/chat/completions', method: 'POST',
          headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(data) },
        });
        req.on('error', () => {});
        req.write(data);
        req.end();
        // Ngắt kết nối sau khi request đã đi lên (upstream đang treo)
        setTimeout(() => { req.destroy(); resolve(); }, 100);
      });
      await delay(200); // thời gian để abort lan sang upstream

      assert.equal(upstreamAborted, true, 'upstream fetch PHẢI bị abort khi client ngắt (không giữ tới timeout 60s)');
      const st = store.get('key-1', 'm');
      assert.equal(st.inflight_count, 0, 'reservation phải được trả lại');
      assert.equal(st.daily_count, 0, 'không recordSuccess');
    } finally {
      server.close();
    }
  });

  it('handleRequest ném lỗi 499 (client aborted) — non-429/non-5xx, không fallback, không cooldown', async () => {
    const store = new StateStore(null);
    let calls = 0;
    const aborter = new AbortController();
    const deps = {
      models: MODELS, keys: KEYS, stateStore: store,
      config: { upstream_mode: 'openai_compat', max_fallback_attempts: 6, request_timeout_ms: 5000, default_cooldown_seconds: 30 },
      geminiClient: {
        callOpenAI: async (key, model, body, options) => {
          calls += 1;
          // Mô phỏng client abort đúng lúc upstream đang gọi
          return new Promise((_, reject) => {
            options.signal.addEventListener('abort', () => {
              reject(new geminiClient.GeminiError('Upstream request aborted (client disconnected)', { status: 499 }));
            });
            aborter.abort();
          });
        },
      },
    };

    const e = await handleRequest(
      { model: 'auto', messages: [{ role: 'user', content: 'hi' }] },
      deps,
      { signal: aborter.signal }
    ).catch((x) => x);

    assert.equal(e.status, 499, 'phải là lỗi 499 (client aborted)');
    assert.equal(calls, 1, '499 KHÔNG được fallback sang cặp khác');
    const st = store.get('key-1', 'm');
    assert.equal(st.inflight_count, 0, 'reservation phải được trả lại');
    assert.ok(!(st.cooldown_until > Date.now()), '499 KHÔNG được set cooldown');
    assert.equal(st.daily_count, 0, '499 KHÔNG được tính quota');
  });

  it('callGemini với signal đã aborted sẵn -> ném 499 ngay (không gửi request)', async () => {
    let fetched = false;
    // Mô phỏng đúng hành vi fetch thật: signal đã aborted -> reject AbortError ngay
    global.fetch = async (url, opts) => {
      if (opts.signal.aborted) {
        const err = new Error('The operation was aborted');
        err.name = 'AbortError';
        throw err;
      }
      fetched = true;
      return new Response('{}');
    };
    const aborter = new AbortController();
    aborter.abort();
    const e = await geminiClient.callGemini(
      KEYS[0], { name: 'm' }, {}, { signal: aborter.signal }
    ).catch((x) => x);
    assert.equal(e.status, 499, 'signal aborted sẵn -> 499');
    await delay(10);
    assert.equal(fetched, false, 'không được gửi fetch khi signal đã aborted');
  });
});

describe('stream client disconnect during OPEN phase -> abort upstream, KHÔNG đốt quota (Critical)', () => {
  const originalFetch = global.fetch;
  afterEach(() => { global.fetch = originalFetch; });

  // Mock fetch như repro: gate byte đầu (mô phỏng upstream chậm), reject AbortError
  // NGAY khi signal abort (đúng hành vi undici thật — xem plan Deviations 2, để code
  // đã fix không bị nhầm thành leak inflight tạm thời).
  const makeGatedFetch = (state) => async (url, opts) => {
    opts.signal.addEventListener('abort', () => { state.aborted = true; });
    if (opts.signal.aborted) {
      const e = new Error('The operation was aborted');
      e.name = 'AbortError';
      throw e;
    }
    await new Promise((resolve, reject) => {
      const onAbort = () => {
        const e = new Error('The operation was aborted');
        e.name = 'AbortError';
        reject(e);
      };
      opts.signal.addEventListener('abort', onAbort, { once: true });
      state.gate.then(() => { opts.signal.removeEventListener('abort', onAbort); resolve(); });
    });
    const body = new ReadableStream({
      start(c) { state.ctrl = c; c.enqueue(new TextEncoder().encode(state.firstChunk)); },
      pull() { state.pulls += 1; },
    });
    return new Response(body, { status: 200, headers: { 'Content-Type': 'text/event-stream' } });
  };

  // Kịch bản chung: real createServer + real geminiClient, upstream treo byte đầu,
  // client destroy sau ~150ms (khi stream ĐANG MỞ, proxy chưa gửi byte nào), mở gate
  // SAU khi client đã chết -> không được đốt quota / đọc thêm chunk upstream.
  const runOpenPhaseDisconnect = async ({ config, path, body }) => {
    const store = new StateStore(null);
    const state = { aborted: false, pulls: 0, ctrl: null, firstChunk: 'data: {}\n\n' };
    state.gate = new Promise((r) => { state.openGate = r; });
    global.fetch = makeGatedFetch(state);

    const app = createServer({ models: MODELS, keys: KEYS, stateStore: store, config, geminiClient });
    const server = app.listen(0);
    await new Promise((r) => server.once('listening', r));
    const port = server.address().port;
    try {
      const data = JSON.stringify(body);
      await new Promise((resolve) => {
        const req = http.request({
          hostname: '127.0.0.1', port, path, method: 'POST',
          headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(data) },
        });
        req.on('error', () => {});
        req.write(data); req.end();
        // Ngắt kết nối khi stream đang MỞ (zero bytes từ proxy)
        setTimeout(() => { req.destroy(); resolve(); }, 150);
      });
      await delay(250);
      state.openGate(); // upstream bắt đầu trả lời SAU khi client đã chết hẳn
      await delay(300);

      assert.equal(state.aborted, true, 'upstream fetch PHẢI bị abort khi client ngắt trong open phase');
      assert.equal(state.pulls, 0, 'không được đọc thêm chunk upstream sau khi client chết');
      const st = store.get('key-1', 'm');
      assert.equal(st.inflight_count, 0, 'reservation phải được trả lại');
      assert.equal(st.daily_count, 0, 'không recordSuccess cho client đã chết');
      assert.equal(st.token_timestamps.length, 0, 'không ghi token');
      assert.ok(!(st.cooldown_until > Date.now()), 'client ngắt KHÔNG được set cooldown');
    } finally {
      server.close();
    }
  };

  it('(a) openai_compat: disconnect khi đang mở stream -> abort upstream, trả reservation, không recordSuccess', async () => {
    await runOpenPhaseDisconnect({
      config: { upstream_mode: 'openai_compat', first_byte_timeout_ms: 60000, request_timeout_ms: 60000 },
      path: '/v1/chat/completions',
      body: { model: 'auto', stream: true, messages: [{ role: 'user', content: 'hi' }] },
    });
  });

  it('(b) openStream: signal abort giữa open -> 499, KHÔNG fallback, reservation trả, không cooldown', async () => {
    const store = new StateStore(null);
    let calls = 0;
    const aborter = new AbortController();
    const deps = {
      models: MODELS, keys: KEYS, stateStore: store,
      config: { upstream_mode: 'openai_compat', max_fallback_attempts: 6, request_timeout_ms: 5000, default_cooldown_seconds: 30 },
      geminiClient: {
        callOpenAIStream: async (key, model, body, options) => {
          calls += 1;
          // Mô phỏng client abort đúng lúc upstream đang mở stream
          return new Promise((_, reject) => {
            options.signal.addEventListener('abort', () => {
              reject(new geminiClient.GeminiError('Upstream request aborted (client disconnected)', { status: 499 }));
            });
            aborter.abort();
          });
        },
      },
    };

    const e = await openStream(
      { model: 'auto', stream: true, messages: [{ role: 'user', content: 'hi' }] },
      deps,
      { signal: aborter.signal }
    ).catch((x) => x);

    assert.equal(e.status, 499, 'phải là lỗi 499 (client aborted)');
    assert.equal(calls, 1, '499 KHÔNG được fallback sang cặp khác');
    const st = store.get('key-1', 'm');
    assert.equal(st.inflight_count, 0, 'reservation phải được trả lại');
    assert.ok(!(st.cooldown_until > Date.now()), '499 KHÔNG được set cooldown');
    assert.equal(st.daily_count, 0, '499 KHÔNG được tính quota');
  });

  it('(c) native streamGenerateContent: disconnect khi đang mở stream -> abort upstream, không recordSuccess', async () => {
    await runOpenPhaseDisconnect({
      config: { first_byte_timeout_ms: 60000, request_timeout_ms: 60000 },
      path: '/v1beta/models/m:streamGenerateContent',
      body: { contents: [{ role: 'user', parts: [{ text: 'hi' }] }] },
    });
  });

  it('(d) translate: disconnect khi đang mở stream -> abort upstream, trả reservation, không recordSuccess', async () => {
    await runOpenPhaseDisconnect({
      config: { upstream_mode: 'translate', first_byte_timeout_ms: 60000, request_timeout_ms: 60000 },
      path: '/v1/chat/completions',
      body: { model: 'auto', stream: true, messages: [{ role: 'user', content: 'hi' }] },
    });
  });
});
