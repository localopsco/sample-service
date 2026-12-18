const express = require('express')
const mysql = require('mysql2/promise')
const { createClient } = require('redis')

const router = express.Router()
router.use(express.urlencoded({ extended: false }))

let pool
let tableReady
async function db() {
  if (!process.env.MYSQL_URL) throw new Error('MYSQL_URL is not set')
  if (!pool) pool = mysql.createPool(process.env.MYSQL_URL)
  if (!tableReady) {
    tableReady = pool.query(
      'CREATE TABLE IF NOT EXISTS kv (k VARCHAR(255) PRIMARY KEY, v TEXT NOT NULL)'
    ).catch((err) => { tableReady = null; throw err })
  }
  await tableReady
  return pool
}

let redisClient
async function cache() {
  const endpoint = process.env.REDIS_ENDPOINT ||
    (process.env.REDIS_HOST && `${process.env.REDIS_HOST}:${process.env.REDIS_PORT || 6379}`)
  if (!endpoint) throw new Error('REDIS_ENDPOINT / REDIS_HOST is not set')
  if (!redisClient) {
    const client = createClient({ url: `redis://${endpoint}` })
    client.on('error', (err) => console.error('redis:', err.message))
    redisClient = client.connect().catch((err) => { redisClient = null; throw err })
  }
  return redisClient
}

const stores = {
  redis: {
    title: 'Memorystore (Redis)',
    async set(k, v) { await (await cache()).set(k, v) },
    async get(k) { return (await cache()).get(k) },
  },
  mysql: {
    title: 'Cloud SQL (MySQL)',
    async set(k, v) {
      await (await db()).query(
        'INSERT INTO kv (k, v) VALUES (?, ?) ON DUPLICATE KEY UPDATE v = VALUES(v)', [k, v])
    },
    async get(k) {
      const [rows] = await (await db()).query('SELECT v FROM kv WHERE k = ?', [k])
      return rows.length ? rows[0].v : null
    },
  },
}

const esc = (s) => String(s).replace(/[&<>"']/g, (c) =>
  ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c])

function section(name, result) {
  const s = stores[name]
  return `
    <section style="border:1px solid #ccc; border-radius:8px; padding:16px; margin-bottom:20px">
      <h2 style="margin-top:0">${s.title}</h2>
      <form method="post" action="/kv/${name}/set">
        <input name="key" placeholder="key" required>
        <input name="value" placeholder="value" required>
        <button>Write</button>
      </form>
      <form method="get" action="/kv/${name}/get" style="margin-top:8px">
        <input name="key" placeholder="key" required>
        <button>Read</button>
      </form>
      ${result ? `<pre style="background:#f5f5f5; padding:8px">${esc(result)}</pre>` : ''}
    </section>`
}

function page(results = {}) {
  return `<!DOCTYPE html>
    <html><head><title>KV test</title></head>
    <body style="font-family:sans-serif; max-width:640px; margin:40px auto">
      <h1>Dependency KV test</h1>
      ${section('mysql', results.mysql)}
      ${section('redis', results.redis)}
    </body></html>`
}

router.get('/', (req, res) => res.send(page()))

router.post('/:store/set', async (req, res) => {
  const s = stores[req.params.store]
  if (!s) return res.status(404).send('unknown store')
  const { key, value } = req.body
  let result
  try {
    await s.set(key, value)
    result = `wrote ${key} = ${value}`
  } catch (err) {
    result = `error: ${err.message}`
  }
  res.send(page({ [req.params.store]: result }))
})

router.get('/:store/get', async (req, res) => {
  const s = stores[req.params.store]
  if (!s) return res.status(404).send('unknown store')
  const { key } = req.query
  let result
  try {
    const value = await s.get(key)
    result = value === null ? `${key} not found` : `${key} = ${value}`
  } catch (err) {
    result = `error: ${err.message}`
  }
  res.send(page({ [req.params.store]: result }))
})

module.exports = router
