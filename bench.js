'use strict';
// Microservices communication benchmark: REST vs gRPC vs Event-driven (Redis Streams)
// 3-run median polish. Global burn-in. Inter-test pauses. Full p50/p95/p99 + Redis in one table.

const http = require('http');
const os = require('os');
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const protobuf = require('protobufjs');
const Redis = require('ioredis');

const PROTO = __dirname + '/order.proto';
const pkg = grpc.loadPackageDefinition(protoLoader.loadSync(PROTO, { keepCase: false, longs: Number }));
const OrderService = pkg.bench.OrderService;

const CONCURRENCY = 100;
const WARMUP = 1000;
const ITER = 5000;
const PASSES = 3;
const REST_PORT = 18080;
const GRPC_PORT = 50051;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const med = (arr) => arr.slice().sort((a, b) => a - b)[1]; // median of 3

// ---------------- structured payload (three shapes) ----------------
const BASE_ITEMS = [
  { sku: 'SKU-001', name: 'Wireless Mouse', qty: 1, unitPriceCents: 2499 },
  { sku: 'SKU-002', name: 'Mechanical Keyboard', qty: 2, unitPriceCents: 8999 },
  { sku: 'SKU-003', name: 'USB-C Hub', qty: 1, unitPriceCents: 4999 },
];
function makeOrder(shape) {
  let items, notes;
  if (shape === 'struct8kb') {
    items = Array.from({ length: 60 }, (_, i) => ({
      sku: `SKU-${100 + i}`, name: `Product ${100 + i}`, qty: (i % 5) + 1, unitPriceCents: 1000 + i * 137,
    }));
    notes = 's'.repeat(8);
  } else if (shape === 'text8kb') {
    items = BASE_ITEMS; notes = 'n'.repeat(7500);
  } else {
    items = BASE_ITEMS; notes = 's'.repeat(8);
  }
  return {
    orderId: 'ord-1042', status: 'CONFIRMED',
    customer: { id: 1042, name: 'Khaled Al-Nashery', email: 'khaled@example.com', tier: 'pro' },
    items,
    shipping: { street: '123 Main St', city: 'Sanaa', postal: '12345', country: 'YE', method: 'express' },
    totalCents: 20497, createdAt: 1733000000000, tags: ['urgent', 'gift'], notes,
  };
}
function toProto(o) {
  return {
    order_id: o.orderId, status: o.status,
    customer: { id: o.customer.id, name: o.customer.name, email: o.customer.email, tier: o.customer.tier },
    items: o.items.map(i => ({ sku: i.sku, name: i.name, qty: i.qty, unit_price_cents: i.unitPriceCents })),
    shipping: { street: o.shipping.street, city: o.shipping.city, postal: o.shipping.postal, country: o.shipping.country, method: o.shipping.method },
    total_cents: o.totalCents, created_at: o.createdAt, tags: o.tags, notes: o.notes,
  };
}

// ---------------- helpers ----------------
function pct(sorted, q) { if (!sorted.length) return 0; return sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))]; }
async function runTasks(count, concurrency, taskFn) {
  const lat = new Array(count);
  let next = 0;
  const t0 = process.hrtime.bigint();
  const workers = Array.from({ length: concurrency }, async () => {
    while (next < count) {
      const i = next++;
      const a = process.hrtime.bigint();
      await taskFn();
      const b = process.hrtime.bigint();
      lat[i] = Number(b - a) / 1e6;
    }
  });
  await Promise.all(workers);
  const totalMs = Number(process.hrtime.bigint() - t0) / 1e6;
  const sorted = lat.slice().sort((x, y) => x - y);
  return { p50: pct(sorted, 0.50), p95: pct(sorted, 0.95), p99: pct(sorted, 0.99), throughput: count / (totalMs / 1000) };
}
async function measureSync(taskFn) {
  const P = [];
  for (let pass = 0; pass < PASSES; pass++) {
    await runTasks(WARMUP, CONCURRENCY, taskFn); // warmup
    await sleep(1500);                            // GC/CPU settle
    P.push(await runTasks(ITER, CONCURRENCY, taskFn)); // timed
    await sleep(1500);
  }
  return { p50: med(P.map(p => p.p50)), p95: med(P.map(p => p.p95)), p99: med(P.map(p => p.p99)), throughput: med(P.map(p => p.throughput)) };
}

// ---------------- REST ----------------
let restServer, restShape = 'small';
function startRest() {
  return new Promise((resolve) => {
    restServer = http.createServer((req, res) => {
      const m = /shape=(\w+)/.exec(req.url);
      const s = (m && (m[1] === 'struct8kb' || m[1] === 'text8kb')) ? m[1] : 'small';
      const body = JSON.stringify(makeOrder(s));
      res.writeHead(200, { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(body) });
      res.end(body);
    });
    restServer.on('connection', (socket) => socket.setNoDelay(true));
    restServer.listen(REST_PORT, '127.0.0.1', () => resolve());
  });
}
function restRequest(shape) {
  const agent = new http.Agent({ keepAlive: true, maxSockets: CONCURRENCY, keepAliveMsecs: 1000 });
  return () => new Promise((resolve, reject) => {
    const req = http.get({ host: '127.0.0.1', port: REST_PORT, path: `/orders/ord-1042?shape=${shape}`, agent }, (res) => {
      res.resume(); res.on('end', resolve);
    });
    req.on('error', reject);
  });
}

// ---------------- gRPC ----------------
let grpcServer, grpcShape = 'small';
function startGrpc() {
  return new Promise((resolve) => {
    grpcServer = new grpc.Server();
    grpcServer.addService(OrderService.service, {
      GetOrder: (_call, cb) => cb(null, toProto(makeOrder(grpcShape))),
    });
    grpcServer.bindAsync(`127.0.0.1:${GRPC_PORT}`, grpc.ServerCredentials.createInsecure(), () => resolve());
  });
}
let grpcClient;
function grpcRequest() {
  return () => new Promise((resolve, reject) => {
    grpcClient.GetOrder({ order_id: 'ord-1042' }, (err) => (err ? reject(err) : resolve()));
  });
}

// ---------------- Event-driven (Redis Streams, concurrent producer) ----------------
const redis = new Redis({ host: '127.0.0.1', port: 6379, maxRetriesPerRequest: 1 });
const STREAM = 'bench:orders';
async function eventProducer(shape) {
  const payload = JSON.stringify(makeOrder(shape));
  return runTasks(ITER, CONCURRENCY, () => redis.xadd(STREAM, '*', 'ts', String(Date.now()), 'order', payload));
}
async function eventConsumer(count) {
  const lat = [];
  let lastId = '0-0';
  while (lat.length < count) {
    const got = await redis.xread('COUNT', 100, 'BLOCK', 100, 'STREAMS', STREAM, lastId);
    if (!got) continue;
    for (const [, entries] of got) {
      for (const [id, fields] of entries) {
        lastId = id;
        const f = {};
        for (let i = 0; i < fields.length; i += 2) f[fields[i]] = fields[i + 1];
        if (f.ts) lat.push(Date.now() - Number(f.ts));
      }
    }
  }
  const sorted = lat.slice().sort((x, y) => x - y);
  return { p50: pct(sorted, 0.5), p95: pct(sorted, 0.95), p99: pct(sorted, 0.99) };
}
async function measureEvent(shape) {
  const prod = [], cons = [];
  for (let pass = 0; pass < PASSES; pass++) {
    await redis.del(STREAM).catch(() => {});
    const consumerDone = eventConsumer(ITER);
    const p = await eventProducer(shape);
    const c = await consumerDone;
    prod.push(p); cons.push(c);
    await sleep(1500);
  }
  return {
    pub: { p50: med(prod.map(p => p.p50)), p95: med(prod.map(p => p.p95)), p99: med(prod.map(p => p.p99)), throughput: med(prod.map(p => p.throughput)) },
    e2e: { p50: med(cons.map(c => c.p50)), p95: med(cons.map(c => c.p95)), p99: med(cons.map(c => c.p99)) },
  };
}

// ---------------- main ----------------
(async () => {
  const cpu = os.cpus()[0].model.trim();
  const cores = os.cpus().length;
  const ramGB = (os.totalmem() / 1024 ** 3).toFixed(1);
  const redisInfo = await redis.info('server');
  const redisAof = await redis.config('GET', 'appendonly');
  const redisVersion = (redisInfo.match(/redis_version:(\S+)/) || [])[1];
  const pkgVers = {};
  for (const p of ['@grpc/grpc-js', '@grpc/proto-loader', 'protobufjs', 'ioredis']) {
    try { pkgVers[p] = require(p + '/package.json').version; } catch { pkgVers[p] = 'n/a'; }
  }

  console.log('=== ENVIRONMENT ===');
  console.log(`CPU: ${cpu} (${cores} cores) | RAM: ${ramGB} GB | Node: ${process.version}`);
  console.log(`Packages: @grpc/grpc-js ${pkgVers['@grpc/grpc-js']}, @grpc/proto-loader ${pkgVers['@grpc/proto-loader']}, protobufjs ${pkgVers['protobufjs']}, ioredis ${pkgVers['ioredis']}`);
  console.log(`Redis: v${redisVersion}, appendonly=${redisAof[1]} (in-memory; RDB snapshot async, no per-message fsync)`);
  console.log(`Concurrency: ${CONCURRENCY} clients | Warmup: ${WARMUP}/pass | Iterations: ${ITER}/pass | Passes: ${PASSES} (median)`);
  console.log(`REST: node:http HTTP/1.1 keep-alive pool (maxSockets=${CONCURRENCY}) + TCP_NODELAY, gzip OFF | gRPC: grpc-js HTTP/2, 1 conn ${CONCURRENCY} streams\n`);

  await startRest();
  await startGrpc();
  grpcClient = new OrderService(`127.0.0.1:${GRPC_PORT}`, grpc.credentials.createInsecure());
  await sleep(400);

  // GLOBAL burn-in so all tests run on a warmed CPU/JIT/connection pool
  await runTasks(2000, CONCURRENCY, restRequest('small'));
  grpcShape = 'small';
  await runTasks(2000, CONCURRENCY, grpcRequest());
  await sleep(2000);

  const root = protobuf.loadSync(PROTO);
  const OrderResponse = root.lookupType('bench.OrderResponse');
  const SHAPES = ['small', 'text8kb', 'struct8kb'];

  // SANITY CHECK: verify REST server actually serves the computed wire size per shape
  console.log('=== SANITY CHECK (REST bytes served vs computed) ===');
  for (const shape of SHAPES) {
    const expected = Buffer.byteLength(JSON.stringify(makeOrder(shape)));
    const actual = await new Promise((resolve) => {
      http.get({ host: '127.0.0.1', port: REST_PORT, path: `/orders/x?shape=${shape}` }, (r) => {
        let n = 0; r.on('data', (d) => n += d.length); r.on('end', () => resolve(n));
      });
    });
    console.log(`  ${shape}: expected ${expected}B, served ${actual}B  ${expected === actual ? 'OK' : 'MISMATCH!'}`);
  }
  console.log('');

  console.log('=== SYNC REQUEST/RESPONSE (median of 3 passes) ===');
  for (const shape of SHAPES) {
    const order = makeOrder(shape);
    const jsonWire = Buffer.byteLength(JSON.stringify(order));
    const protoWire = OrderResponse.encode(OrderResponse.fromObject(toProto(order))).finish().length;

    const rest = await measureSync(restRequest(shape));
    grpcShape = shape;
    const g = await measureSync(grpcRequest());

    console.log(`\n[${shape}] wire: JSON ${jsonWire}B vs protobuf ${protoWire}B (${((1 - protoWire / jsonWire) * 100).toFixed(1)}% smaller)`);
    console.log(`  REST: p50=${rest.p50.toFixed(2)}ms p95=${rest.p95.toFixed(2)}ms p99=${rest.p99.toFixed(2)}ms  thru=${rest.throughput.toFixed(0)} req/s`);
    console.log(`  gRPC: p50=${g.p50.toFixed(2)}ms p95=${g.p95.toFixed(2)}ms p99=${g.p99.toFixed(2)}ms  thru=${g.throughput.toFixed(0)} req/s`);
  }

  console.log('\n=== EVENT-DRIVEN (Redis Streams, concurrent producer, median of 3) ===');
  for (const shape of ['small', 'text8kb']) {
    const ev = await measureEvent(shape);
    console.log(`\n[${shape}]`);
    console.log(`  publish-to-ack:      p50=${ev.pub.p50.toFixed(3)}ms p95=${ev.pub.p95.toFixed(3)}ms p99=${ev.pub.p99.toFixed(3)}ms  thru=${ev.pub.throughput.toFixed(0)} msg/s`);
    console.log(`  end-to-end consumer: p50=${ev.e2e.p50.toFixed(3)}ms p95=${ev.e2e.p95.toFixed(3)}ms p99=${ev.e2e.p99.toFixed(3)}ms`);
  }

  await redis.quit();
  grpcServer.forceShutdown();
  restServer.close();
  process.exit(0);
})().catch((e) => { console.error('BENCH ERROR:', e); process.exit(1); });
