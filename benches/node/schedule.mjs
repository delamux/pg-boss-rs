// The expressions of benches/schedule.rs, through pg-boss's own schedule engine on Node.js: the
// next five occurrences of each, the work the cron pass does for every schedule. No database.
//
//   cd benches/node && npm install && npm run bench:schedule

import { CronExpressionParser } from 'cron-parser'
import { rruleWalker } from 'pg-boss/dist/rrule.js'

const ZONE = 'Europe/Madrid'
const FROM = new Date('2026-10-24T12:00:00Z')
const RUNS = 5000

const EXPRESSIONS = [
  ['cron_weekdays_9', '0 9 * * 1-5'],
  ['daily_9', 'FREQ=DAILY;BYHOUR=9;BYMINUTE=0;BYSECOND=0'],
  ['weekdays_9', 'FREQ=WEEKLY;BYDAY=MO,TU,WE,TH,FR;BYHOUR=9;BYMINUTE=0'],
  ['hourly', 'FREQ=HOURLY'],
  ['every_2_hours', 'FREQ=HOURLY;INTERVAL=2'],
  ['every_15_minutes', 'FREQ=MINUTELY;INTERVAL=15'],
  ['every_45_minutes_9_to_10', 'FREQ=MINUTELY;INTERVAL=45;BYHOUR=9,10'],
  ['monthly_31', 'FREQ=MONTHLY;BYMONTHDAY=31'],
  ['dtstart_2020_daily', 'DTSTART:20200101T083000Z\nRRULE:FREQ=DAILY']
]

function nextFive (expression) {
  // The cron path as pg-boss's timekeeper reads it: cron-parser, not strict, stepped with next().
  if (!expression.includes('=')) {
    const cron = CronExpressionParser.parse(expression, { tz: ZONE, strict: false, currentDate: FROM })
    return Array.from({ length: 5 }, () => cron.next().toDate())
  }
  const walk = rruleWalker(expression, ZONE, FROM)
  return Array.from({ length: 5 }, () => walk())
}

for (const [name, expression] of EXPRESSIONS) {
  for (let i = 0; i < 500; i++) nextFive(expression)
  const started = process.hrtime.bigint()
  for (let i = 0; i < RUNS; i++) nextFive(expression)
  const micros = Number(process.hrtime.bigint() - started) / 1000 / RUNS
  console.log(`schedule/${name.padEnd(26)} ${micros.toFixed(1).padStart(8)} µs`)
}
