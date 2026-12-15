// pg-boss on Node.js, one action per run, for tests/node_interop.rs:
//
//   node interop.mjs <action> <schema> '<json arguments>'
//
// Prints the action's result as JSON on stdout. Set PGBOSS_TEST_URL to use another database.

import { PgBoss } from 'pg-boss'

const URL = process.env.PGBOSS_TEST_URL ?? 'postgres://postgres:postgres@127.0.0.1:54329/pgboss'
const PATIENCE_MS = 10_000

const [action, schema, json] = process.argv.slice(2)
const args = JSON.parse(json ?? '{}')

async function within (ms, check) {
  const deadline = Date.now() + ms
  while (Date.now() < deadline) {
    const value = await check()
    if (value) return value
    await new Promise(resolve => setTimeout(resolve, 100))
  }
  throw new Error(`${action}: gave up after ${ms} ms`)
}

const actions = {
  // Starting is the action: it installs or migrates the schema.
  start: async () => null,

  createQueue: (boss, { name, options }) => boss.createQueue(name, options),

  send: (boss, { name, data, options }) => boss.send(name, data, options),

  // Works `count` jobs with a pg-boss worker and returns their data.
  work: async (boss, { name, count, output }) => {
    const seen = []
    await boss.work(name, { pollingIntervalSeconds: 0.5 }, async ([job]) => {
      seen.push(job.data)
      return output
    })
    await within(PATIENCE_MS, () => seen.length >= count)
    return seen
  },

  // Fetches one job and fails it, so its retry is left for the other library.
  fetchAndFail: async (boss, { name, error }) => {
    const [job] = await within(PATIENCE_MS, () => boss.fetch(name).then(jobs => jobs.length && jobs))
    await boss.fail(name, job.id, error)
    return job.id
  },

  fetch: async (boss, { name }) => {
    const jobs = await within(PATIENCE_MS, () => boss.fetch(name, { batchSize: 100 }).then(jobs => jobs.length && jobs))
    return jobs.map(job => ({ id: job.id, data: job.data }))
  },

  job: async (boss, { name, id }) => {
    const job = await boss.getJobById(name, id)
    return job && { state: job.state, data: job.data, output: job.output, retryCount: job.retryCount }
  },

  schedule: (boss, { name, cron, data, options }) => boss.schedule(name, cron, data, options),

  schedules: async boss => (await boss.getSchedules()).map(({ name, key, cron, timezone, data }) => ({ name, key, cron, timezone, data })),

  // Runs the timekeeper, which takes a cron pass on start, until the queue holds a job.
  cron: async (boss, { name }) => {
    const sql = `SELECT count(*)::int AS queued FROM ${schema}.job WHERE name = $1`
    await within(PATIENCE_MS, async () => (await boss.getDb().executeSql(sql, [name])).rows[0].queued > 0)
    return null
  }
}

const boss = new PgBoss({ connectionString: URL, schema, supervise: false, schedule: action === 'cron', max: 4 })
boss.on('error', error => {
  console.error(error)
  process.exitCode = 1
})
await boss.start()
try {
  const result = await actions[action](boss, args)
  process.stdout.write(JSON.stringify(result ?? null))
} finally {
  await boss.stop({ graceful: false })
}
