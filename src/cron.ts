// Five-field cron expressions (minute hour day-of-month month day-of-week), in UTC.
//
//   "*/15 * * * *"    every 15 minutes
//   "0 9 * * 1-5"     09:00 on weekdays
//   "30 2 1 * *"      02:30 on the first of every month
//
// Supports *, numbers, lists (1,15), ranges (1-5), steps (*/10, 0-30/5) and
// names (JAN, MON). As in classic cron, when both day fields are restricted a
// day matches if either does.

const FIELDS = [
  { name: "minute", min: 0, max: 59 },
  { name: "hour", min: 0, max: 23 },
  { name: "day of month", min: 1, max: 31 },
  { name: "month", min: 1, max: 12, names: ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"] },
  { name: "day of week", min: 0, max: 7, names: ["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"] },
] as const;

export interface Cron {
  minutes: Set<number>;
  hours: Set<number>;
  days: Set<number>;
  months: Set<number>;
  weekdays: Set<number>;
  daysRestricted: boolean;
  weekdaysRestricted: boolean;
}

function parseField(text: string, field: (typeof FIELDS)[number]): Set<number> {
  const out = new Set<number>();
  const value = (token: string) => {
    const named = "names" in field ? field.names.indexOf(token.toUpperCase() as never) : -1;
    if (named >= 0) return named + (field.name === "month" ? 1 : 0);
    if (!/^\d+$/.test(token)) throw new SyntaxError(`bad ${field.name}: ${token}`);
    const n = Number(token);
    if (n < field.min || n > field.max) throw new RangeError(`${field.name} ${n} is outside ${field.min}-${field.max}`);
    return n;
  };
  for (const part of text.split(",")) {
    const [range, stepText] = part.split("/");
    const step = stepText === undefined ? 1 : Number(stepText);
    if (!Number.isInteger(step) || step < 1) throw new SyntaxError(`bad step in ${field.name}: ${part}`);
    let [from, to] = [field.min as number, field.max as number];
    if (range !== "*") {
      const bounds = range.split("-");
      if (bounds.length > 2) throw new SyntaxError(`bad range in ${field.name}: ${range}`);
      from = value(bounds[0]);
      to = bounds.length === 2 ? value(bounds[1]) : stepText === undefined ? from : field.max;
      if (to < from) throw new RangeError(`${field.name} range ${range} runs backwards`);
    }
    for (let n = from; n <= to; n += step) out.add(n);
  }
  return out;
}

export function parseCron(expression: string): Cron {
  const parts = expression.trim().split(/\s+/);
  if (parts.length !== 5) throw new SyntaxError("a cron expression has five fields: minute hour day month weekday");
  const [minutes, hours, days, months, weekdays] = parts.map((p, i) => parseField(p, FIELDS[i]));
  if (weekdays.delete(7)) weekdays.add(0); // 7 is Sunday too.
  return { minutes, hours, days, months, weekdays, daysRestricted: parts[2] !== "*", weekdaysRestricted: parts[4] !== "*" };
}

function dayMatches(cron: Cron, date: Date): boolean {
  const dom = cron.days.has(date.getUTCDate());
  const dow = cron.weekdays.has(date.getUTCDay());
  if (cron.daysRestricted && cron.weekdaysRestricted) return dom || dow;
  return dom && dow;
}

// The first matching minute strictly after `after`. Skips whole months, days and
// hours that cannot match, so even rare schedules are found in a few hundred steps.
export function nextRun(cron: Cron, after: Date): Date {
  const t = new Date(after.getTime());
  t.setUTCSeconds(0, 0);
  t.setUTCMinutes(t.getUTCMinutes() + 1);
  const limit = after.getTime() + 5 * 366 * 24 * 3600 * 1000;
  while (t.getTime() <= limit) {
    if (!cron.months.has(t.getUTCMonth() + 1)) {
      t.setUTCMonth(t.getUTCMonth() + 1, 1);
      t.setUTCHours(0, 0);
      continue;
    }
    if (!dayMatches(cron, t)) {
      t.setUTCDate(t.getUTCDate() + 1);
      t.setUTCHours(0, 0);
      continue;
    }
    if (!cron.hours.has(t.getUTCHours())) {
      t.setUTCHours(t.getUTCHours() + 1, 0);
      continue;
    }
    if (!cron.minutes.has(t.getUTCMinutes())) {
      t.setUTCMinutes(t.getUTCMinutes() + 1);
      continue;
    }
    return t;
  }
  // "0 0 30 2 *" (30 February) can never run.
  throw new RangeError("this schedule never runs");
}
