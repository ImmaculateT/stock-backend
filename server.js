'use strict';

const path = require('path');
const crypto = require('crypto');

// ============================================================
// 1. CONFIGURATION
// ============================================================
function loadConfig(env = process.env) {
  const cfg = {
    PORT: Number(env.PORT) || 3000,
    HOST: env.HOST || '0.0.0.0',
    NODE_ENV: env.NODE_ENV || 'development',

    MONGODB_URI: env.MONGODB_URI || '',
    MONGODB_DB: env.MONGODB_DB || 'maricopa',
    INVENTORY_COLLECTION: env.INVENTORY_COLLECTION || 'inventory',
    ORDERS_COLLECTION: env.ORDERS_COLLECTION || 'orders',
    MOVEMENTS_COLLECTION: env.MOVEMENTS_COLLECTION || 'movements',
    MONGO_CONNECT_TIMEOUT_MS: Number(env.MONGO_CONNECT_TIMEOUT_MS) || 10000,

    // Shared access code. When set, every /inventory call must send
    // "Authorization: Bearer <code>". Leave empty to run without a login.
    API_TOKEN: (env.API_TOKEN || '').trim(),
    // Set PROTECT_ORDERS=true only after orders.html also sends the code.
    PROTECT_ORDERS: String(env.PROTECT_ORDERS || '').toLowerCase() === 'true',
    AUTH_FAIL_LIMIT: Number(env.AUTH_FAIL_LIMIT) || 15,
    AUTH_FAIL_WINDOW_MS: Number(env.AUTH_FAIL_WINDOW_MS) || 10 * 60 * 1000,

    PUBLIC_DIR: path.join(__dirname, 'public'),
    BODY_LIMIT: env.BODY_LIMIT || '1mb',
    SHUTDOWN_TIMEOUT_MS: Number(env.SHUTDOWN_TIMEOUT_MS) || 5000,
    RATE_LIMIT_WINDOW_MS: Number(env.RATE_LIMIT_WINDOW_MS) || 60 * 1000,
    RATE_LIMIT_MAX_PROD: Number(env.RATE_LIMIT_MAX_PROD) || 300,
    RATE_LIMIT_MAX_DEV: Number(env.RATE_LIMIT_MAX_DEV) || 1000,
    MAX_BULK_LINES: Number(env.MAX_BULK_LINES) || 200,
    MAX_HISTORY: Number(env.MAX_HISTORY) || 5000,

    // Must match CATS in inventory.html
    VALID_CATEGORIES: Object.freeze([
      'Ready-mix', 'Precast', 'Cement', 'Chemicals', 'Aggregates', 'Steel', 'Other'
    ]),
    VALID_KINDS: Object.freeze(['raw', 'fin']),
    VALID_ORDER_STATUSES: Object.freeze([
      'pending', 'processing', 'shipped', 'delivered', 'cancelled'
    ]),
    VALID_MOVEMENT_TYPES: Object.freeze(['in', 'out']),                       // bulk-movement bodies
    MOVEMENT_KINDS: Object.freeze(['in', 'out', 'production', 'count']),      // stored / filterable

    CORS_ORIGINS: env.CORS_ORIGINS
      ? env.CORS_ORIGINS.split(',').map(s => s.trim()).filter(Boolean)
      : ['*']
  };

  cfg.IS_PROD = cfg.NODE_ENV === 'production';

  if (cfg.PORT <= 0 || cfg.PORT > 65535) throw new Error(`Invalid PORT: ${env.PORT}`);
  if (cfg.SHUTDOWN_TIMEOUT_MS < 1000) throw new Error('SHUTDOWN_TIMEOUT_MS must be >= 1000');
  if (!cfg.MONGODB_URI) {
    throw new Error('MONGODB_URI is required. Set it in your environment variables.');
  }
  if (!/^mongodb(\+srv)?:\/\//.test(cfg.MONGODB_URI)) {
    throw new Error('MONGODB_URI must start with mongodb:// or mongodb+srv://');
  }
  return Object.freeze(cfg);
}

// ============================================================
// 2. LOGGER + METRICS
// ============================================================
function createLogger(isProd) {
  const write = (level, msg, meta = {}) => {
    const entry = { ts: new Date().toISOString(), level, msg, ...meta };
    const line = isProd
      ? JSON.stringify(entry)
      : `[${entry.ts}] ${level.toUpperCase()} ${msg}` +
        (Object.keys(meta).length ? ' ' + JSON.stringify(meta) : '');
    (level === 'error' ? console.error : console.log)(line);
  };
  return {
    info: (m, x) => write('info', m, x),
    warn: (m, x) => write('warn', m, x),
    error: (m, x) => write('error', m, x),
    debug: (m, x) => { if (!isProd) write('debug', m, x); }
  };
}

function createMetrics() {
  const counters = new Map();
  const histograms = new Map();
  return {
    increment(key, by = 1) { counters.set(key, (counters.get(key) || 0) + by); },
    observe(key, value) {
      const h = histograms.get(key) || { count: 0, sum: 0, min: Infinity, max: -Infinity };
      h.count += 1; h.sum += value;
      h.min = Math.min(h.min, value); h.max = Math.max(h.max, value);
      histograms.set(key, h);
    },
    snapshot() {
      return {
        counters: Object.fromEntries(counters),
        histograms: Object.fromEntries([...histograms].map(([k, h]) => [k, {
          count: h.count,
          avg: h.count ? h.sum / h.count : 0,
          min: h.min === Infinity ? 0 : h.min,
          max: h.max === -Infinity ? 0 : h.max
        }]))
      };
    }
  };
}

// ============================================================
// 3. MONGODB CLIENT (driver is loaded only when needed)
// ============================================================
function createMongoClient(config, logger) {
  const { MongoClient } = require('mongodb');
  const client = new MongoClient(config.MONGODB_URI, {
    serverSelectionTimeoutMS: config.MONGO_CONNECT_TIMEOUT_MS,
    maxPoolSize: 20,
    retryWrites: true
  });
  let connecting = null;
  let closed = false;

  async function getClient() {
    if (closed) throw new Error('Mongo client is closed');
    if (!connecting) {
      connecting = client.connect()
        .then(() => { logger.info('MongoDB connected', { db: config.MONGODB_DB }); return client; })
        .catch(err => {
          connecting = null;
          logger.error('MongoDB connection failed', { error: err.message });
          throw err;
        });
    }
    return connecting;
  }

  return {
    async db() { return (await getClient()).db(config.MONGODB_DB); },
    async close() { closed = true; try { await client.close(); } catch (_) { /* ignore */ } }
  };
}

// ============================================================
// 4. REPOSITORIES
// ============================================================
function escapeRegex(str) {
  return String(str).replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

// Driver v5 returns { value, lastErrorObject, ok }, v6+ returns the document itself
function unwrap(result) {
  if (result && typeof result === 'object' && ('lastErrorObject' in result || ('ok' in result && 'value' in result))) {
    return result.value || null;
  }
  return result || null;
}

const round6 = n => Math.round(n * 1e6) / 1e6;

function createMongoRepository(collectionName, mongo, config, logger, label) {
  const coll = async () => (await mongo.db()).collection(collectionName);

  // Index problems are loud but never stop the API from starting
  async function safeIndex(c, spec, options, critical) {
    try {
      await c.createIndex(spec, options);
    } catch (err) {
      if (critical && ![85, 86].includes(err.code) && err.code !== 11000) throw err;
      logger.warn(`Index skipped on ${label}`, { spec: JSON.stringify(spec), error: err.message });
    }
  }

  return {
    async ensure() {
      const c = await coll();
      await safeIndex(c, { id: 1 }, { unique: true }, true);
      await safeIndex(c, { createdAt: -1 }, {});
      if (label === 'inventory') {
        await safeIndex(c, { sku: 1 }, { unique: true });
        await safeIndex(c, { name: 1 }, {});
        await safeIndex(c, { category: 1 }, {});
        await safeIndex(c, { kind: 1 }, {});
      }
      if (label === 'movements') {
        await safeIndex(c, { 'lines.itemId': 1, createdAt: -1 }, {});
        await safeIndex(c, { type: 1, createdAt: -1 }, {});
      }
      if (label === 'orders') {
        await safeIndex(c, { reference: 1 }, {
          unique: true,
          name: 'reference_1',
          partialFilterExpression: { reference: { $type: 'string', $gt: '' } }
        });
        await safeIndex(c, { status: 1 }, {});
        await safeIndex(c, { date: -1 }, {});
        await safeIndex(c, { customer: 1 }, {});
      }
      logger.info(`MongoDB ${label} collection ready`, { collection: collectionName });
    },

    async readAll(limit = 0) {
      let cursor = (await coll()).find({}, { projection: { _id: 0 } }).sort({ createdAt: -1 });
      if (limit > 0) cursor = cursor.limit(limit);
      return cursor.toArray();
    },

    // Movement history with optional filters: { itemId, type, since (ISO), limit }
    async findMovements({ itemId, type, since, limit = 0 } = {}) {
      const q = {};
      if (itemId) q['lines.itemId'] = itemId;
      if (type) q.type = type;
      if (since) q.createdAt = { $gte: since };
      let cursor = (await coll()).find(q, { projection: { _id: 0 } }).sort({ createdAt: -1 });
      if (limit > 0) cursor = cursor.limit(limit);
      return cursor.toArray();
    },

    async findById(id) {
      return (await coll()).findOne({ id }, { projection: { _id: 0 } });
    },

    async findBySku(sku) {
      return (await coll()).findOne(
        { sku: { $regex: '^' + escapeRegex(sku) + '$', $options: 'i' } },
        { projection: { _id: 0 } }
      );
    },

    async create(item) {
      await (await coll()).insertOne({ ...item });   // copy: the driver adds _id to what it inserts
      return item;
    },

    async update(id, patch) {
      return unwrap(await (await coll()).findOneAndUpdate(
        { id }, { $set: patch }, { returnDocument: 'after', projection: { _id: 0 } }
      ));
    },

    // Atomic stock change. With minQty > 0 the change only happens when
    // quantity >= minQty, so stock can never go negative. The result is
    // rounded to 6 decimals so repeated m³/kg moves never drift (0.1 + 0.2).
    async adjust(id, delta, set = {}, minQty = 0) {
      const filter = { id };
      if (minQty > 0) filter.quantity = { $gte: minQty };
      const literals = {};
      for (const [k, v] of Object.entries(set)) literals[k] = { $literal: v };
      const pipeline = [{
        $set: {
          ...literals,
          quantity: { $round: [{ $add: [{ $ifNull: ['$quantity', 0] }, delta] }, 6] }
        }
      }];
      return unwrap(await (await coll()).findOneAndUpdate(
        filter, pipeline, { returnDocument: 'after', projection: { _id: 0 } }
      ));
    },

    // Atomically set the quantity (stock-take). Returns the document as it was BEFORE.
    async setQuantity(id, quantity, set = {}) {
      return unwrap(await (await coll()).findOneAndUpdate(
        { id }, { $set: { ...set, quantity } },
        { returnDocument: 'before', projection: { _id: 0 } }
      ));
    },

    // Update a document only if it is not already marked undone
    async claim(id, patch) {
      return unwrap(await (await coll()).findOneAndUpdate(
        { id, undone: { $ne: true } }, { $set: patch },
        { returnDocument: 'after', projection: { _id: 0 } }
      ));
    },

    async remove(id) {
      return unwrap(await (await coll()).findOneAndDelete({ id }, { projection: { _id: 0 } }));
    },

    async clear() { await (await coll()).deleteMany({}); },
    async count() { return (await coll()).countDocuments(); },
    async ping() { await (await mongo.db()).command({ ping: 1 }); }
  };
}

// In-memory twin of the repository: used for tests and local demos
function createMemoryRepository(label, logger) {
  const items = new Map();
  const newest = () => [...items.values()].sort((a, b) => new Date(b.createdAt || 0) - new Date(a.createdAt || 0));
  return {
    async ensure() { logger.info(`Memory ${label} repository ready`); },
    async readAll(limit = 0) {
      const all = newest();
      return limit > 0 ? all.slice(0, limit) : all;
    },
    async findMovements({ itemId, type, since, limit = 0 } = {}) {
      let all = newest();
      if (itemId) all = all.filter(m => (m.lines || []).some(l => l.itemId === itemId));
      if (type) all = all.filter(m => m.type === type);
      if (since) all = all.filter(m => String(m.createdAt) >= since);
      return limit > 0 ? all.slice(0, limit) : all;
    },
    async findById(id) { return items.get(id) || null; },
    async findBySku(sku) {
      const s = String(sku).toLowerCase();
      return [...items.values()].find(i => String(i.sku || '').toLowerCase() === s) || null;
    },
    async create(item) {
      if (items.has(item.id)) { const e = new Error('duplicate'); e.code = 11000; throw e; }
      items.set(item.id, { ...item });
      return item;
    },
    async update(id, patch) {
      const cur = items.get(id);
      if (!cur) return null;
      const next = { ...cur, ...patch };
      items.set(id, next);
      return next;
    },
    async adjust(id, delta, set = {}, minQty = 0) {
      const cur = items.get(id);
      if (!cur) return null;
      const qty = Number(cur.quantity) || 0;
      if (minQty > 0 && qty < minQty) return null;
      const next = { ...cur, ...set, quantity: round6(qty + delta) };
      items.set(id, next);
      return next;
    },
    async setQuantity(id, quantity, set = {}) {
      const cur = items.get(id);
      if (!cur) return null;
      items.set(id, { ...cur, ...set, quantity });
      return cur;
    },
    async claim(id, patch) {
      const cur = items.get(id);
      if (!cur || cur.undone) return null;
      const next = { ...cur, ...patch };
      items.set(id, next);
      return next;
    },
    async remove(id) {
      const cur = items.get(id);
      if (!cur) return null;
      items.delete(id);
      return cur;
    },
    async clear() { items.clear(); },
    async count() { return items.size; },
    async ping() { /* always healthy */ }
  };
}

// ============================================================
// 5. VALIDATION HELPERS
// ============================================================
const isObject = v => v !== null && typeof v === 'object' && !Array.isArray(v);

function cleanString(value, maxLength = 200) {
  if (typeof value === 'number' && Number.isFinite(value)) value = String(value);   // numeric SKUs
  return typeof value === 'string' ? value.trim().slice(0, maxLength) : '';
}

function toNumber(value, fallback = 0) {
  if (value === null || value === '' || typeof value === 'boolean') return fallback;
  const n = Number(value);
  return Number.isFinite(n) ? n : fallback;
}

const isValidDateString = s => typeof s === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(s);
const makeId = () => crypto.randomUUID();
const nowIso = () => new Date().toISOString();

function makeReference() {
  const d = new Date();
  return 'MAR-' + String(d.getFullYear()).slice(-2) +
    String(d.getMonth() + 1).padStart(2, '0') + String(d.getDate()).padStart(2, '0') +
    '-' + crypto.randomBytes(3).toString('hex').toUpperCase();
}

// Receipt numbers come from the movement id, so two devices can never clash
function makeReceiptNo(movementId) {
  const d = new Date();
  return 'RC-' + String(d.getFullYear()).slice(-2) +
    String(d.getMonth() + 1).padStart(2, '0') + String(d.getDate()).padStart(2, '0') +
    '-' + String(movementId).replace(/-/g, '').slice(0, 5).toUpperCase();
}

// "Who did it": the page sends the operator's name (URL-encoded) in X-Operator
function operatorOf(req) {
  let v = (req.get && req.get('X-Operator')) || '';
  try { v = decodeURIComponent(v); } catch (_) { /* keep raw */ }
  return cleanString(v, 60) || 'Unknown';
}

// Service results: { status, body }. Routers only translate them to HTTP.
const reply = (body, status = 200) => ({ status, body });
const problem = (status, error, details) => ({ status, body: details ? { error, details } : { error } });

// Movement sources that change stock but are not purchases or sales (never valued in reports)
const UNVALUED_SOURCES = ['adjustment', 'edit', 'opening', 'count'];

// ============================================================
// 6. ACCESS CONTROL (shared code)
// ============================================================
function createAuth(config, logger) {
  const expected = Buffer.from(config.API_TOKEN || '');
  const fails = new Map();   // ip -> { n, first }

  const safeEqual = given => {
    const b = Buffer.from(String(given));
    return b.length === expected.length && crypto.timingSafeEqual(b, expected);
  };

  const blocked = ip => {
    const f = fails.get(ip);
    if (!f) return false;
    if (Date.now() - f.first > config.AUTH_FAIL_WINDOW_MS) { fails.delete(ip); return false; }
    return f.n >= config.AUTH_FAIL_LIMIT;
  };

  const noteFail = ip => {
    const f = fails.get(ip);
    if (!f || Date.now() - f.first > config.AUTH_FAIL_WINDOW_MS) fails.set(ip, { n: 1, first: Date.now() });
    else f.n += 1;
    if (fails.size > 5000) fails.clear();
  };

  return {
    enabled: !!config.API_TOKEN,
    middleware(req, res, next) {
      if (!config.API_TOKEN || req.method === 'OPTIONS') return next();
      const ip = req.ip || 'unknown';
      if (blocked(ip)) {
        logger.warn('Too many failed access attempts', { ip });
        return res.status(429).json({ error: 'Too many wrong access codes. Try again in a few minutes.' });
      }
      const m = /^Bearer\s+(.+)$/i.exec(req.get('Authorization') || '');
      if (m && safeEqual(m[1].trim())) return next();
      noteFail(ip);
      return res.status(401).json({
        error: m ? 'Wrong access code' : 'Access code required',
        details: ['Send the shared access code as "Authorization: Bearer <code>"']
      });
    }
  };
}

// ============================================================
// 7. INVENTORY SERVICE
// ============================================================
const ITEM_STRINGS = { name: 150, sku: 80, description: 1000, supplier: 150, location: 150, notes: 1000, unit: 40 };
// field: default
const ITEM_NUMBERS = { quantity: 0, price: 0, cost: 0, threshold: 10, leadTime: 3, reorderQty: 0 };

// recipe: [{ id, per }]  materials needed per 1 unit of a finished product
function parseRecipe(raw, errors) {
  if (raw === null || raw === '') return [];
  if (!Array.isArray(raw)) { errors.push('recipe must be an array'); return []; }
  if (raw.length > 50) { errors.push('recipe cannot have more than 50 materials'); return []; }
  const out = [];
  raw.forEach((r, i) => {
    const id = isObject(r) ? cleanString(r.id, 100) : '';
    const per = isObject(r) ? toNumber(r.per, NaN) : NaN;
    if (!id || !Number.isFinite(per) || per <= 0) { errors.push(`recipe[${i}] needs an id and per > 0`); return; }
    out.push({ id, per: round6(per) });
  });
  return out;
}

// Reads the item fields out of a request body. partial=true (PUT) only
// touches the fields that were actually sent.
function parseItem(body, config, partial) {
  const errors = [];
  const out = {};

  for (const [field, max] of Object.entries(ITEM_STRINGS)) {
    if (body[field] !== undefined) out[field] = cleanString(body[field], max);
  }
  for (const [field, fallback] of Object.entries(ITEM_NUMBERS)) {
    const raw = body[field];
    if (raw === undefined) continue;
    if (raw === null || raw === '') { out[field] = fallback; continue; }
    const n = typeof raw === 'boolean' ? NaN : Number(raw);
    if (!Number.isFinite(n)) { errors.push(`${field} must be a number`); continue; }
    out[field] = round6(Math.max(0, n));
  }
  if (body.category !== undefined) out.category = cleanString(body.category, 80);
  if (body.kind !== undefined) out.kind = cleanString(body.kind, 10).toLowerCase();
  if (body.recipe !== undefined) out.recipe = parseRecipe(body.recipe, errors);

  if ('name' in out && !out.name) errors.push('name cannot be empty');
  if ('sku' in out && !out.sku) errors.push('sku cannot be empty');
  if ('category' in out && !config.VALID_CATEGORIES.includes(out.category)) {
    errors.push(`category must be one of: ${config.VALID_CATEGORIES.join(', ')}`);
  }
  if ('kind' in out && !config.VALID_KINDS.includes(out.kind)) {
    errors.push(`kind must be one of: ${config.VALID_KINDS.join(', ')}`);
  }

  if (!partial) {
    if (!('name' in out)) errors.push('name is required');
    if (!('sku' in out)) errors.push('sku is required');
    if (!('category' in out)) errors.push('category is required');
    out.description = out.description || '';
    out.supplier = out.supplier || '';
    out.location = out.location || '';
    out.notes = out.notes || '';
    out.kind = out.kind || 'raw';
    out.recipe = out.recipe || [];
    for (const [field, fallback] of Object.entries(ITEM_NUMBERS)) {
      if (out[field] === undefined) out[field] = fallback;
    }
  }
  if ('unit' in out || !partial) out.unit = out.unit || 'units';
  return { value: out, errors };
}

// Signed stock change of a movement line (older movements have no stored delta)
const lineDelta = (movement, line) =>
  typeof line.delta === 'number' ? line.delta : (movement.type === 'in' ? line.quantity : -line.quantity);

function createInventoryService({ inventoryRepo, movementsRepo, config, logger }) {
  const skuTaken = async (sku, exceptId) => {
    const hit = await inventoryRepo.findBySku(sku);
    return hit && hit.id !== exceptId ? hit : null;
  };

  // ---- all-or-nothing stock operations ----
  // ops: [{ id, delta, price?, priceBefore?, set? }]
  async function rollback(done) {
    for (const d of [...done].reverse()) {
      const set = { updatedAt: nowIso() };
      if (d.op.price !== undefined) set.price = d.op.priceBefore;
      try { await inventoryRepo.adjust(d.op.id, -d.op.delta, set, 0); }
      catch (err) { logger.error('Rollback step failed', { id: d.op.id, error: err.message }); }
    }
  }

  async function applyOps(ops) {
    const done = [];
    try {
      for (const op of ops) {
        const set = { updatedAt: nowIso(), ...(op.set || {}) };
        if (op.price !== undefined) set.price = op.price;
        const after = await inventoryRepo.adjust(op.id, op.delta, set, op.delta < 0 ? -op.delta : 0);
        if (!after) { await rollback(done); return { ok: false, failedId: op.id }; }
        done.push({ op, after });
      }
      return { ok: true, done };
    } catch (err) {
      await rollback(done);
      throw err;
    }
  }

  const baseLine = (item, delta, extra) => ({
    itemId: item.id, sku: item.sku, name: item.name, unit: item.unit || 'units',
    quantity: Math.abs(round6(delta)), delta: round6(delta),
    unitPrice: null, priceBefore: item.price, priceUpdated: false,
    ...extra
  });

  async function saveMovement(movement, rollbackDone) {
    try { await movementsRepo.create(movement); }
    catch (err) { if (rollbackDone) await rollback(rollbackDone); throw err; }
  }

  // Best-effort audit entry for single-item changes made outside the main flows
  async function logSimple(item, delta, { source, note, operator, type }) {
    try {
      if (!delta) return;
      await movementsRepo.create({
        id: makeId(), type: type || (delta > 0 ? 'in' : 'out'),
        reference: '', party: '', note, source, receiptNo: '', operator: operator || 'Unknown',
        lines: [baseLine(item, delta, {
          before: round6((Number(item.quantity) || 0) - delta), after: round6(Number(item.quantity) || 0)
        })],
        undone: false, createdAt: nowIso()
      });
    } catch (err) {
      logger.warn('Could not record stock change', { id: item && item.id, error: err.message });
    }
  }

  return {
    async list(query) {
      let items = await inventoryRepo.readAll();
      const search = cleanString(query.search, 100).toLowerCase();
      const category = cleanString(query.category, 100);
      const kind = cleanString(query.kind, 10).toLowerCase();
      if (search) {
        items = items.filter(i => ['name', 'sku', 'description', 'supplier']
          .some(f => String(i[f] || '').toLowerCase().includes(search)));
      }
      if (category) items = items.filter(i => i.category === category);
      if (kind) items = items.filter(i => (i.kind || 'raw') === kind);
      return reply(items);   // the page expects a bare array
    },

    async get(id) {
      const item = await inventoryRepo.findById(id);
      return item ? reply(item) : problem(404, 'Inventory item not found');
    },

    async create(body, ctx = {}) {
      if (!isObject(body)) return problem(400, 'Invalid request body', ['Body must be a JSON object']);
      const { value, errors } = parseItem(body, config, false);
      if (errors.length) return problem(400, 'Validation failed', errors);
      if (await skuTaken(value.sku)) {
        return problem(409, `SKU "${value.sku}" already exists`, ['sku must be unique']);
      }
      const item = { id: makeId(), ...value, createdAt: nowIso(), updatedAt: nowIso() };
      try { await inventoryRepo.create(item); }
      catch (err) {
        if (err.code === 11000) return problem(409, `SKU "${value.sku}" already exists`, ['sku must be unique']);
        throw err;
      }
      if (item.quantity > 0) {
        await logSimple(item, item.quantity, { source: 'opening', note: 'Opening stock', operator: ctx.operator, type: 'in' });
      }
      return reply(item, 201);
    },

    async update(id, body, ctx = {}) {
      if (!isObject(body)) return problem(400, 'Invalid request body', ['Body must be a JSON object']);
      const { value, errors } = parseItem(body, config, true);
      if (errors.length) return problem(400, 'Validation failed', errors);

      const existing = await inventoryRepo.findById(id);
      if (!existing) return problem(404, 'Inventory item not found');
      if (value.sku && await skuTaken(value.sku, id)) {
        return problem(409, `SKU "${value.sku}" already exists`, ['sku must be unique']);
      }
      value.updatedAt = nowIso();
      let updated;
      try { updated = await inventoryRepo.update(id, value); }
      catch (err) {
        if (err.code === 11000) return problem(409, `SKU "${value.sku}" already exists`, ['sku must be unique']);
        throw err;
      }
      if (!updated) return problem(404, 'Inventory item not found');
      // The page changes quantities through movements; a direct quantity edit is still logged
      if ('quantity' in value) {
        const diff = round6((Number(updated.quantity) || 0) - (Number(existing.quantity) || 0));
        await logSimple(updated, diff, { source: 'edit', note: 'Quantity edited directly', operator: ctx.operator });
      }
      return reply(updated);
    },

    async remove(id) {
      const deleted = await inventoryRepo.remove(id);
      return deleted ? reply(deleted) : problem(404, 'Inventory item not found');
    },

    // Clearing stock also clears its movement log, so Undo can never point at deleted items
    async clear() {
      await inventoryRepo.clear();
      try { await movementsRepo.clear(); }
      catch (err) { logger.warn('Could not clear movements', { error: err.message }); }
      return reply(undefined, 204);
    },

    // ?limit= ?itemId= ?type=in|out|production|count ?since=ISO-or-YYYY-MM-DD
    async history(query) {
      const limit = Math.min(config.MAX_HISTORY, Math.max(1, toNumber(query.limit, 50)));
      const itemId = cleanString(query.itemId, 100);
      const type = cleanString(query.type, 20);
      if (type && !config.MOVEMENT_KINDS.includes(type)) {
        return problem(400, 'Invalid movement type', [`type must be one of: ${config.MOVEMENT_KINDS.join(', ')}`]);
      }
      let since = '';
      if (query.since) {
        const d = new Date(cleanString(query.since, 40));
        if (Number.isNaN(d.getTime())) return problem(400, 'Invalid since date', ['since must be an ISO date']);
        since = d.toISOString();
      }
      return reply(await movementsRepo.findMovements({ itemId, type, since, limit }));
    },

    // Body: { type:'in'|'out', reference?, party?, note?, source?,
    //         lines:[{ id, quantity, price?, updatePrice? }] }
    async bulkMovement(body, ctx = {}) {
      if (!isObject(body)) return problem(400, 'Invalid request body', ['Body must be a JSON object']);

      const errors = [];
      const type = cleanString(body.type, 10);
      if (!config.VALID_MOVEMENT_TYPES.includes(type)) errors.push("type must be 'in' or 'out'");
      if (!Array.isArray(body.lines) || !body.lines.length) errors.push('lines must be a non-empty array');
      else if (body.lines.length > config.MAX_BULK_LINES) errors.push(`lines cannot exceed ${config.MAX_BULK_LINES}`);
      if (errors.length) return problem(400, 'Validation failed', errors);

      // Merge duplicate items so each item changes only once
      const merged = new Map();
      body.lines.forEach((line, i) => {
        if (!isObject(line)) { errors.push(`lines[${i}] must be an object`); return; }
        const id = cleanString(line.id, 100);
        const quantity = toNumber(line.quantity, NaN);
        if (!id) errors.push(`lines[${i}].id is required`);
        if (!Number.isFinite(quantity) || quantity <= 0) errors.push(`lines[${i}].quantity must be a number > 0`);
        let price;
        if (line.price !== undefined && line.price !== null && line.price !== '') {
          price = toNumber(line.price, NaN);
          if (!Number.isFinite(price) || price < 0) errors.push(`lines[${i}].price must be a number >= 0`);
        }
        if (errors.length) return;
        const entry = merged.get(id) || { id, quantity: 0, updatePrice: false };
        entry.quantity = round6(entry.quantity + quantity);
        if (price !== undefined) entry.unitPrice = price;
        if (line.updatePrice === true) entry.updatePrice = true;
        merged.set(id, entry);
      });
      if (errors.length) return problem(400, 'Validation failed', errors);

      const source = cleanString(body.source, 50) || 'api';
      const party = cleanString(body.party, 150);
      const valued = !UNVALUED_SOURCES.includes(source);

      // Check everything before touching anything
      const missing = [], insufficient = [], ops = [], lines = [];
      for (const entry of merged.values()) {
        const item = await inventoryRepo.findById(entry.id);
        if (!item) { missing.push(`item ${entry.id} not found`); continue; }
        const current = Number(item.quantity) || 0;
        if (type === 'out' && entry.quantity > current) {
          insufficient.push(`${item.name}: need ${entry.quantity}, have ${current}`);
        }
        const setPrice = type === 'in' && entry.updatePrice &&
          entry.unitPrice !== undefined && Number(entry.unitPrice) !== Number(item.price);
        const delta = type === 'in' ? entry.quantity : -entry.quantity;
        const op = { id: item.id, delta, price: setPrice ? entry.unitPrice : undefined, priceBefore: item.price };
        // First time we learn who supplies an item, remember it (never overwrite)
        if (type === 'in' && valued && party && !item.supplier) op.set = { supplier: party };
        ops.push(op);
        lines.push(baseLine(item, delta, {
          unitPrice: entry.unitPrice !== undefined ? entry.unitPrice : null,
          priceUpdated: !!setPrice
        }));
      }
      if (missing.length) return problem(404, 'Some items were not found', missing);
      if (insufficient.length) return problem(409, 'Insufficient stock', insufficient);

      const result = await applyOps(ops);
      if (!result.ok) return problem(409, 'Stock changed while saving. Nothing was updated. Please retry.');

      lines.forEach((line, i) => {
        line.after = round6(Number(result.done[i].after.quantity) || 0);
        line.before = round6(line.after - ops[i].delta);
      });

      const id = makeId();
      const movement = {
        id, type,
        reference: cleanString(body.reference, 100),
        party,
        note: cleanString(body.note, 1000),
        source,
        receiptNo: type === 'out' && valued ? makeReceiptNo(id) : '',
        operator: ctx.operator || 'Unknown',
        lines, undone: false, createdAt: nowIso()
      };
      await saveMovement(movement, result.done);

      return reply({ success: true, movement, items: result.done.map(d => d.after) }, 201);
    },

    // Body: { productId, quantity, note?, reference?, saveRecipe?,
    //         materials:[{ id, per?, used? }] }
    // Materials are deducted and the product added in ONE all-or-nothing step.
    async production(body, ctx = {}) {
      if (!isObject(body)) return problem(400, 'Invalid request body', ['Body must be a JSON object']);

      const errors = [];
      const productId = cleanString(body.productId, 100);
      const quantity = toNumber(body.quantity, NaN);
      if (!productId) errors.push('productId is required');
      if (!Number.isFinite(quantity) || quantity <= 0) errors.push('quantity must be a number > 0');
      if (!Array.isArray(body.materials) || !body.materials.length) errors.push('materials must be a non-empty array');
      else if (body.materials.length > config.MAX_BULK_LINES) errors.push(`materials cannot exceed ${config.MAX_BULK_LINES}`);
      if (errors.length) return problem(400, 'Validation failed', errors);

      const merged = new Map();
      body.materials.forEach((m, i) => {
        if (!isObject(m)) { errors.push(`materials[${i}] must be an object`); return; }
        const id = cleanString(m.id, 100);
        const per = m.per === undefined || m.per === null || m.per === '' ? undefined : toNumber(m.per, NaN);
        const usedRaw = m.used === undefined || m.used === null || m.used === '' ? undefined : toNumber(m.used, NaN);
        if (!id) errors.push(`materials[${i}].id is required`);
        if (id === productId) errors.push(`materials[${i}] cannot be the product itself`);
        if (per !== undefined && (!Number.isFinite(per) || per <= 0)) errors.push(`materials[${i}].per must be > 0`);
        if (usedRaw !== undefined && (!Number.isFinite(usedRaw) || usedRaw <= 0)) errors.push(`materials[${i}].used must be > 0`);
        if (per === undefined && usedRaw === undefined) errors.push(`materials[${i}] needs per or used`);
        if (errors.length) return;
        const expected = per !== undefined ? round6(quantity * per) : usedRaw;
        const used = usedRaw !== undefined ? usedRaw : expected;
        const e = merged.get(id) || { id, expected: 0, used: 0, per: 0, perOk: true };
        e.expected = round6(e.expected + expected);
        e.used = round6(e.used + used);
        if (per !== undefined) e.per = round6(e.per + per); else e.perOk = false;
        merged.set(id, e);
      });
      if (errors.length) return problem(400, 'Validation failed', errors);

      const product = await inventoryRepo.findById(productId);
      if (!product) return problem(404, 'Product not found', [`item ${productId} not found`]);

      const missing = [], insufficient = [], ops = [], lines = [];
      for (const e of merged.values()) {
        const item = await inventoryRepo.findById(e.id);
        if (!item) { missing.push(`material ${e.id} not found`); continue; }
        const current = Number(item.quantity) || 0;
        if (e.used > current) insufficient.push(`${item.name}: need ${e.used}, have ${current}`);
        ops.push({ id: item.id, delta: -e.used, priceBefore: item.price });
        lines.push(baseLine(item, -e.used, {
          role: 'material', unitPrice: Number(item.price) || 0,
          expected: e.expected, waste: round6(e.used - e.expected)
        }));
      }
      if (missing.length) return problem(404, 'Some materials were not found', missing);
      if (insufficient.length) return problem(409, 'Insufficient stock', insufficient);

      // Remember the recipe on the product when every material came with a per-unit amount
      const productOp = { id: product.id, delta: quantity, priceBefore: product.price };
      if (body.saveRecipe === true && [...merged.values()].every(e => e.perOk && e.per > 0)) {
        productOp.set = { recipe: [...merged.values()].map(e => ({ id: e.id, per: e.per })) };
      }
      ops.push(productOp);
      lines.push(baseLine(product, quantity, {
        role: 'product', unitPrice: Number(product.cost) > 0 ? Number(product.cost) : (Number(product.price) || 0)
      }));

      const result = await applyOps(ops);
      if (!result.ok) return problem(409, 'Stock changed while saving. Nothing was updated. Please retry.');

      lines.forEach((line, i) => {
        line.after = round6(Number(result.done[i].after.quantity) || 0);
        line.before = round6(line.after - ops[i].delta);
      });

      const movement = {
        id: makeId(), type: 'production',
        reference: cleanString(body.reference, 100),
        party: '',
        note: cleanString(body.note, 1000),
        source: 'production', receiptNo: '',
        operator: ctx.operator || 'Unknown',
        lines, undone: false, createdAt: nowIso()
      };
      await saveMovement(movement, result.done);

      return reply({ success: true, movement, items: result.done.map(d => d.after) }, 201);
    },

    // Body: { note?, counts:[{ id, counted }] }
    // counted = what was physically counted. The server compares it with the LIVE
    // quantity, so another person's movement during the count is never lost silently.
    async stockTake(body, ctx = {}) {
      if (!isObject(body)) return problem(400, 'Invalid request body', ['Body must be a JSON object']);

      const errors = [];
      if (!Array.isArray(body.counts) || !body.counts.length) errors.push('counts must be a non-empty array');
      else if (body.counts.length > config.MAX_BULK_LINES) errors.push(`counts cannot exceed ${config.MAX_BULK_LINES}`);
      if (errors.length) return problem(400, 'Validation failed', errors);

      const counts = new Map();
      body.counts.forEach((c, i) => {
        const id = isObject(c) ? cleanString(c.id, 100) : '';
        const counted = isObject(c) ? toNumber(c.counted, NaN) : NaN;
        if (!id) errors.push(`counts[${i}].id is required`);
        if (!Number.isFinite(counted) || counted < 0) errors.push(`counts[${i}].counted must be a number >= 0`);
        if (!errors.length) counts.set(id, round6(counted));
      });
      if (errors.length) return problem(400, 'Validation failed', errors);

      const missing = [];
      for (const id of counts.keys()) {
        if (!(await inventoryRepo.findById(id))) missing.push(`item ${id} not found`);
      }
      if (missing.length) return problem(404, 'Some items were not found', missing);

      const done = [];   // { item (as before), counted, delta }
      const undoAll = async () => {
        for (const d of [...done].reverse()) {
          if (!d.delta) continue;
          try { await inventoryRepo.adjust(d.item.id, -d.delta, { updatedAt: nowIso() }, 0); }
          catch (err) { logger.error('Stock-take rollback failed', { id: d.item.id, error: err.message }); }
        }
      };

      try {
        for (const [id, counted] of counts) {
          const before = await inventoryRepo.setQuantity(id, counted, { updatedAt: nowIso() });
          if (!before) { await undoAll(); return problem(404, 'An item was deleted during the count', [`item ${id} not found`]); }
          done.push({ item: before, counted, delta: round6(counted - (Number(before.quantity) || 0)) });
        }
      } catch (err) { await undoAll(); throw err; }

      const changed = done.filter(d => d.delta !== 0);
      let movement = null;
      if (changed.length) {
        movement = {
          id: makeId(), type: 'count',
          reference: '', party: '',
          note: cleanString(body.note, 1000) || 'Stock-take',
          source: 'count', receiptNo: '',
          operator: ctx.operator || 'Unknown',
          lines: changed.map(d => baseLine(d.item, d.delta, {
            before: round6(Number(d.item.quantity) || 0), after: d.counted, counted: d.counted
          })),
          undone: false, createdAt: nowIso()
        };
        try { await movementsRepo.create(movement); }
        catch (err) { await undoAll(); throw err; }
      }

      const items = done.map(d => ({ ...d.item, quantity: d.counted, updatedAt: nowIso() }));
      return reply({ success: true, movement, changed: changed.length, items }, 201);
    },

    async undo(movementId, ctx = {}) {
      const movement = await movementsRepo.findById(movementId);
      if (!movement) return problem(404, 'Movement not found');
      if (movement.undone) return problem(409, 'This movement was already undone');

      const ops = [], problems = [];
      for (const line of movement.lines || []) {
        const item = await inventoryRepo.findById(line.itemId);
        if (!item) { problems.push(`${line.name} no longer exists`); continue; }
        const delta = round6(-lineDelta(movement, line));
        const restorePrice = line.priceUpdated && Number(item.price) === Number(line.unitPrice);
        ops.push({ id: item.id, delta, price: restorePrice ? line.priceBefore : undefined, priceBefore: item.price });
        if (delta < 0 && (Number(item.quantity) || 0) < -delta) {
          problems.push(`${item.name}: only ${Number(item.quantity) || 0} left, cannot remove ${-delta}`);
        }
      }
      if (problems.length) return problem(409, 'Cannot undo this movement', problems);

      // Claim first so a double click can never undo twice
      const claimed = await movementsRepo.claim(movement.id, {
        undone: true, undoneAt: nowIso(), undoneBy: ctx.operator || 'Unknown'
      });
      if (!claimed) return problem(409, 'This movement was already undone');

      const result = await applyOps(ops);
      if (!result.ok) {
        await movementsRepo.update(movement.id, { undone: false, undoneAt: null, undoneBy: null });
        return problem(409, 'Stock changed while undoing. Nothing was changed. Please retry.');
      }
      return reply({ success: true, movement: claimed, items: result.done.map(d => d.after) });
    }
  };
}

// ============================================================
// 8. ORDERS SERVICE (unchanged behaviour)
// ============================================================
function parseOrder(body, config, partial) {
  const errors = [];
  const out = {};

  if (body.customer !== undefined || !partial) {
    out.customer = cleanString(body.customer, 150);
    if (!out.customer) errors.push('customer is required');
  }
  if (body.status !== undefined || !partial) {
    out.status = cleanString(body.status, 50) || 'pending';
    if (!config.VALID_ORDER_STATUSES.includes(out.status)) {
      errors.push(`status must be one of: ${config.VALID_ORDER_STATUSES.join(', ')}`);
    }
  }
  if (body.date !== undefined || !partial) {
    out.date = cleanString(body.date, 10);
    if (!out.date) errors.push('date is required');
    else if (!isValidDateString(out.date)) errors.push('date must be YYYY-MM-DD');
  }
  if (body.items !== undefined || !partial) {
    out.items = cleanString(body.items, 1000);
    if (!out.items) errors.push('items is required');
  }
  if (body.total !== undefined || !partial) {
    if (body.total === undefined || body.total === null || body.total === '') errors.push('total is required');
    else {
      out.total = toNumber(body.total, NaN);
      if (!Number.isFinite(out.total) || out.total < 0) errors.push('total must be a number >= 0');
    }
  }
  if (body.notes !== undefined || !partial) out.notes = cleanString(body.notes, 1000);
  if (body.reference !== undefined || !partial) {
    out.reference = cleanString(body.reference, 100);
    if (!partial && !out.reference) out.reference = makeReference();   // blank on create -> auto
  }
  return { value: out, errors };
}

function createOrdersService({ ordersRepo, config }) {
  const dupRef = () => problem(409, 'An order with this reference already exists', ['reference must be unique']);
  return {
    async list(query) {
      let orders = await ordersRepo.readAll();
      const status = cleanString(query.status, 50);
      const search = cleanString(query.search, 100).toLowerCase();
      if (status) orders = orders.filter(o => o.status === status);
      if (search) {
        orders = orders.filter(o => ['id', 'customer', 'items', 'reference']
          .some(f => String(o[f] || '').toLowerCase().includes(search)));
      }
      return reply(orders);
    },
    async get(id) {
      const order = await ordersRepo.findById(id);
      return order ? reply(order) : problem(404, 'Order not found');
    },
    async create(body) {
      if (!isObject(body)) return problem(400, 'Invalid request body', ['Body must be a JSON object']);
      const { value, errors } = parseOrder(body, config, false);
      if (errors.length) return problem(400, 'Validation failed', errors);
      const order = { id: makeId(), ...value, createdAt: nowIso(), updatedAt: nowIso() };
      try { await ordersRepo.create(order); }
      catch (err) { if (err.code === 11000) return dupRef(); throw err; }
      return reply(order, 201);
    },
    async update(id, body) {
      if (!isObject(body)) return problem(400, 'Invalid request body', ['Body must be a JSON object']);
      const { value, errors } = parseOrder(body, config, true);
      if (errors.length) return problem(400, 'Validation failed', errors);
      value.updatedAt = nowIso();
      try {
        const updated = await ordersRepo.update(id, value);
        return updated ? reply(updated) : problem(404, 'Order not found');
      } catch (err) { if (err.code === 11000) return dupRef(); throw err; }
    },
    async setStatus(id, body) {
      const status = cleanString(body && body.status, 50);
      if (!config.VALID_ORDER_STATUSES.includes(status)) {
        return problem(400, 'Invalid order status', [`status must be one of: ${config.VALID_ORDER_STATUSES.join(', ')}`]);
      }
      const updated = await ordersRepo.update(id, { status, updatedAt: nowIso() });
      return updated ? reply(updated) : problem(404, 'Order not found');
    },
    async remove(id) {
      const deleted = await ordersRepo.remove(id);
      return deleted ? reply(deleted) : problem(404, 'Order not found');
    },
    async clear() { await ordersRepo.clear(); return reply(undefined, 204); }
  };
}

// ============================================================
// 9. ROUTERS (thin: HTTP in, service call, HTTP out)
// ============================================================
function buildRouters(express, inventory, orders) {
  const handle = fn => async (req, res, next) => {
    try {
      const ctx = { operator: operatorOf(req) };
      const r = await fn(req, ctx);
      res.status(r.status);
      if (r.body === undefined) res.end(); else res.json(r.body);
    } catch (err) { next(err); }
  };

  // Order matters: fixed paths must come before '/:id'
  const inv = express.Router();
  inv.get('/movements', handle(r => inventory.history(r.query)));
  inv.post('/movements/:id/undo', handle((r, c) => inventory.undo(r.params.id, c)));
  inv.post('/bulk-movement', handle((r, c) => inventory.bulkMovement(r.body, c)));
  inv.post('/production', handle((r, c) => inventory.production(r.body, c)));
  inv.post('/stock-take', handle((r, c) => inventory.stockTake(r.body, c)));
  inv.get('/', handle(r => inventory.list(r.query)));
  inv.post('/', handle((r, c) => inventory.create(r.body, c)));
  inv.delete('/', handle(() => inventory.clear()));
  inv.get('/:id', handle(r => inventory.get(r.params.id)));
  inv.put('/:id', handle((r, c) => inventory.update(r.params.id, r.body, c)));
  inv.delete('/:id', handle(r => inventory.remove(r.params.id)));

  const ord = express.Router();
  ord.get('/', handle(r => orders.list(r.query)));
  ord.post('/', handle(r => orders.create(r.body)));
  ord.delete('/', handle(() => orders.clear()));
  ord.get('/:id', handle(r => orders.get(r.params.id)));
  ord.put('/:id', handle(r => orders.update(r.params.id, r.body)));
  ord.patch('/:id/status', handle(r => orders.setStatus(r.params.id, r.body)));
  ord.delete('/:id', handle(r => orders.remove(r.params.id)));

  return { inv, ord };
}

// ============================================================
// 10. APPLICATION FACTORY
// ============================================================
// deps.repos lets tests inject in-memory repositories (no MongoDB needed)
function createApp(config, deps = {}) {
  const express = require('express');
  const cors = require('cors');
  const helmet = require('helmet');
  const rateLimit = require('express-rate-limit');
  let compression = null;
  try { compression = require('compression'); } catch { /* optional */ }

  const logger = deps.logger || createLogger(config.IS_PROD);
  const metrics = createMetrics();

  let mongo = null;
  let repos = deps.repos;
  if (!repos) {
    mongo = createMongoClient(config, logger);
    repos = {
      inventory: createMongoRepository(config.INVENTORY_COLLECTION, mongo, config, logger, 'inventory'),
      orders: createMongoRepository(config.ORDERS_COLLECTION, mongo, config, logger, 'orders'),
      movements: createMongoRepository(config.MOVEMENTS_COLLECTION, mongo, config, logger, 'movements')
    };
  }

  // Injected repositories need no connection, so they are ready immediately
  const state = { ready: !!deps.repos };

  const inventory = createInventoryService({
    inventoryRepo: repos.inventory, movementsRepo: repos.movements, config, logger
  });
  const orders = createOrdersService({ ordersRepo: repos.orders, config });
  const { inv, ord } = buildRouters(express, inventory, orders);
  const auth = createAuth(config, logger);

  const app = express();
  app.disable('x-powered-by');
  app.set('trust proxy', 1);

  app.use(helmet({ crossOriginResourcePolicy: { policy: 'cross-origin' } }));
  app.use(cors({
    origin: config.CORS_ORIGINS.includes('*') ? '*' : config.CORS_ORIGINS,
    methods: ['GET', 'POST', 'PUT', 'PATCH', 'DELETE', 'OPTIONS'],
    allowedHeaders: ['Content-Type', 'Accept', 'Authorization', 'X-Operator'],
    maxAge: 86400,
    credentials: !config.CORS_ORIGINS.includes('*')
  }));
  if (compression) app.use(compression());
  app.use(express.json({ limit: config.BODY_LIMIT }));
  app.use(express.urlencoded({ extended: true, limit: config.BODY_LIMIT }));

  // Metrics (route pattern only, so ids never create new keys)
  app.use((req, res, next) => {
    const started = Date.now();
    res.on('finish', () => {
      const duration = Date.now() - started;
      const pattern = req.route ? (req.baseUrl || '') + req.route.path : 'unmatched';
      metrics.increment(`${req.method} ${pattern}`);
      metrics.observe('request_duration_ms', duration);
      logger.debug('Request completed', { method: req.method, path: req.path, status: res.statusCode, duration });
    });
    next();
  });

  // Rate limit: covers /api and the bare paths the page actually calls
  const maxRequests = config.IS_PROD ? config.RATE_LIMIT_MAX_PROD : config.RATE_LIMIT_MAX_DEV;
  app.use(['/api', '/inventory', '/orders'], rateLimit({
    windowMs: config.RATE_LIMIT_WINDOW_MS,
    limit: maxRequests,   // express-rate-limit v7+
    max: maxRequests,     // express-rate-limit v6 and older
    standardHeaders: true,
    legacyHeaders: false,
    skip: req => req.method === 'OPTIONS',
    message: { error: 'Too many requests. Please try again later.' }
  }));

  app.get('/health', async (req, res) => {
    try {
      if (!state.ready) throw new Error('Database is still starting');
      await repos.inventory.ping();
      res.json({ success: true, status: 'healthy', database: 'connected', timestamp: nowIso() });
    } catch (err) {
      logger.error('Health check failed', { error: err.message });
      res.status(503).json({ success: false, status: 'unhealthy', database: 'disconnected' });
    }
  });

  app.get('/api', (req, res) => {
    res.json({
      success: true,
      message: 'Maricopa Inventory and Orders API',
      version: '2.0.0',
      authRequired: auth.enabled,
      endpoints: {
        health: '/health',
        inventory: '/inventory  (?search= ?category= ?kind=raw|fin)',
        orders: '/orders',
        bulkMovement: 'POST /inventory/bulk-movement',
        production: 'POST /inventory/production',
        stockTake: 'POST /inventory/stock-take',
        movements: 'GET /inventory/movements  (?limit= ?itemId= ?type= ?since=)',
        undoMovement: 'POST /inventory/movements/:id/undo',
        metrics: '/api/metrics'
      }
    });
  });
  app.get('/api/metrics', (req, res) => res.json({ success: true, metrics: metrics.snapshot() }));

  // While MongoDB is still connecting (Render cold start) answer clearly instead of crashing
  const requireDb = (req, res, next) => {
    if (state.ready) return next();
    res.set('Retry-After', '5');
    res.status(503).json({ error: 'Server is starting up. Try again in a few seconds.', details: ['database not ready'] });
  };

  // Access code: always on inventory; on orders only when PROTECT_ORDERS=true
  const inventoryPaths = ['/api/inventory', '/inventory'];
  const orderPaths = ['/api/orders', '/orders'];
  app.use(inventoryPaths, auth.middleware);
  if (config.PROTECT_ORDERS) app.use(orderPaths, auth.middleware);
  app.use([...inventoryPaths, ...orderPaths], requireDb);

  // Mounted twice: /api/* and the bare paths the page calls
  app.use('/api/inventory', inv);
  app.use('/api/orders', ord);
  app.use('/inventory', inv);
  app.use('/orders', ord);

  app.use(express.static(config.PUBLIC_DIR));
  app.get('/', (req, res) => {
    res.sendFile(path.join(config.PUBLIC_DIR, 'index.html'), err => {
      if (err) res.status(200).send('Maricopa Inventory and Orders API is running.');
    });
  });

  app.use((req, res) => {
    res.status(404).json({
      error: 'Route not found',
      details: [`${req.method} ${req.originalUrl} does not exist`]
    });
  });

  // Global error handler
  app.use((err, req, res, next) => {
    if (res.headersSent) return next(err);
    if (err.type === 'entity.parse.failed') {
      return res.status(400).json({ error: 'Invalid JSON', details: ['Request body is not valid JSON'] });
    }
    if (err.type === 'entity.too.large') {
      return res.status(413).json({ error: 'Request body too large', details: [`Limit is ${config.BODY_LIMIT}`] });
    }
    const status = err.status || err.statusCode || 500;
    if (status >= 500) {
      logger.error('Unhandled application error', { error: err.message, path: req.originalUrl, method: req.method });
    }
    const hide = config.IS_PROD && status >= 500;
    res.status(status).json({
      error: hide ? 'An unexpected server error occurred' : err.message,
      details: hide ? [] : [err.message]
    });
  });

  async function initialiseDatabase() {
    await repos.inventory.ensure();
    await repos.orders.ensure();
    await repos.movements.ensure();
    state.ready = true;
    logger.info('Database initialisation completed');
  }

  return { app, mongo, logger, metrics, state, auth, initialiseDatabase, services: { inventory, orders } };
}

// ============================================================
// 11. SERVER STARTUP + GRACEFUL SHUTDOWN
// ============================================================
async function startServer() {
  let config;
  try { config = loadConfig(); }
  catch (err) { console.error('Configuration error: ' + err.message); process.exit(1); }

  const { app, mongo, logger, state, auth, initialiseDatabase } = createApp(config);

  if (!auth.enabled) {
    logger.warn('API_TOKEN is not set: the inventory API is open to anyone with the URL. Set API_TOKEN to require an access code.');
  }

  // Listen first so the host (Render) sees the port open right away;
  // the database connects in the background and retries until it works.
  const server = app.listen(config.PORT, config.HOST, () => {
    logger.info('Maricopa API server started', { host: config.HOST, port: config.PORT, environment: config.NODE_ENV });
  });

  let shuttingDown = false;

  (async function connectDatabase() {
    for (let attempt = 1; !shuttingDown && !state.ready; attempt++) {
      try { await initialiseDatabase(); }
      catch (err) {
        const wait = Math.min(30000, 2000 * attempt);
        logger.error('Database initialisation failed, retrying', { attempt, retryInMs: wait, error: err.message });
        await new Promise(r => setTimeout(r, wait));
      }
    }
  })();

  async function shutdown(signal) {
    if (shuttingDown) return;
    shuttingDown = true;
    logger.info(`Received ${signal}. Shutting down gracefully...`);

    const timer = setTimeout(() => {
      logger.error('Shutdown timeout reached. Forcing exit.');
      process.exit(1);
    }, config.SHUTDOWN_TIMEOUT_MS);
    timer.unref();

    server.close(async err => {
      if (err) logger.error('HTTP server shutdown error', { error: err.message });
      try { await mongo.close(); logger.info('MongoDB connection closed'); }
      catch (closeErr) { logger.error('MongoDB shutdown error', { error: closeErr.message }); }
      clearTimeout(timer);
      process.exit(err ? 1 : 0);
    });
  }

  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('unhandledRejection', reason => {
    logger.error('Unhandled promise rejection', { error: reason instanceof Error ? reason.message : String(reason) });
  });
  process.on('uncaughtException', err => {
    logger.error('Uncaught exception', { error: err.message, stack: err.stack });
    shutdown('uncaughtException');
  });
  return server;
}

if (require.main === module) startServer();

module.exports = {
  loadConfig, createApp, startServer,
  createMongoRepository, createMemoryRepository,
  createInventoryService, createOrdersService, createAuth,
  escapeRegex, makeId, makeReference, makeReceiptNo
};
