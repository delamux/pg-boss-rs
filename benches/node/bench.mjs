// The operations of benches/queue.rs, against pg-boss on Node.js, with the same database, schema
// and worker settings. Prints the mean time per operation and the throughput.
//
//   cd benches/node && npm install && npm run bench
//
// Set PGBOSS_TEST_URL to use another database. Each run recreates the `bench_node` schema.

import { PgBoss } from 'pg-boss'

const URL = process.env.PGBOSS_TEST_URL ?? 'postgres://postgres:postgres@127.0.0.1:54329/pgboss'
const SCHEMA = 'bench_node'
const QUEUE = 'bench'
const BATCH = 100
const WORK_JOBS = 1000

const payloads = count => Array.from({ length: count }, (_, n) => ({ data: { n } }))

async function measure (label, iterations, elements, run) {
  // A warm-up pass, then the timed ones.
  await run()
  const started = process.hrtime.bigint()
  for (let i = 0; i < iterations; i++) await run()
  const seconds = Number(process.hrtime.bigint() - started) / 1e9
  const perOperation = seconds / iterations
  console.log(`${label.padEnd(22)} ${(perOperation * 1000).toFixed(3).padStart(10)} ms  ${(elements / perOperation).toFixed(0).padStart(8)} elem/s`)
}

const boss = new PgBoss({ connectionString: URL, schema: SCHEMA, supervise: false, schedule: false, max: 20 })
boss.on('error', console.error)
await boss.start()
await boss.getDb().executeSql(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
await boss.stop({ graceful: false })

const fresh = new PgBoss({ connectionString: URL, schema: SCHEMA, supervise: false, schedule: false, max: 20 })
fresh.on('error', console.error)
await fresh.start()
await fresh.createQueue(QUEUE)

await measure('queue/send', 300, 1, () => fresh.send(QUEUE, { n: 1 }))
await measure('queue/insert_100', 100, BATCH, () => fresh.insert(QUEUE, payloads(BATCH)))

await fresh.insert(QUEUE, payloads(400))
await measure('queue/fetch_and_complete', 300, 1, async () => {
  const jobs = await fresh.fetch(QUEUE)
  await fresh.complete(QUEUE, jobs)
})

await measure('worker/work_1000_jobs', 5, WORK_JOBS, async () => {
  await fresh.deleteAllJobs(QUEUE)
  await fresh.insert(QUEUE, payloads(WORK_JOBS))
  const id = await fresh.work(QUEUE, { batchSize: 50, localConcurrency: 4, pollingIntervalSeconds: 0.5 }, async () => {})
  await fresh.drain(QUEUE, { timeoutSeconds: 120 })
  await fresh.offWork(QUEUE, { id })
})

await fresh.stop({ graceful: false })
