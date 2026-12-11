// In-memory stand-ins for test/exercise.ts and test/sync-db.ts: the owners' contract views and Redis. Enough of each to drive the
// real services against a real database (test/db.ts). Never connects to anything.
type Row = Record<string, any>;

// ---------------------------------------------------------------------------
// The owners' contract views
// ---------------------------------------------------------------------------

/** Inventory's price levels of a book, as it seeds them (v_price_levels): code, and what the price UDF carries. */
export const PRICE_LEVELS: [string, string | null][] = [['INSTITUTIONAL', 'INSTITUTIONAL'], ['CASH_AND_CARRY', 'Cash & Carry'], ['RETAIL', 'Cash & Carry'], ['LULU', 'S'], ['MRP', 'Cash & Carry']];
export const priceLevelRows = (company: string) => PRICE_LEVELS.map(([code, tally_udf], i) => ({ company_id: company, level_id: `lvl-${code}`, code, name: code, kind: code === 'MRP' ? 'MRP' : 'LIST', tally_udf, sort_order: i, active: true }));

/** Enough of each statement OwnerReaderService sends to answer it from rows held per view. */
export class FakeReaders {
  readonly views = new Map<string, Row[]>();
  down = new Set<string>();

  set(view: string, rows: Row[]) {
    this.views.set(view, rows);
  }
  add(view: string, ...rows: Row[]) {
    this.views.set(view, [...(this.views.get(view) ?? []), ...rows]);
  }

  async query(owner: string, sql: string, params: unknown[] = []): Promise<Row[]> {
    if (this.down.has(owner)) throw new Error(`${owner} is down`);
    const view = /FROM\s+(\w+)/.exec(sql)![1];
    // changed_at (0.2.0 piece 12): what a row says, else its at, as an owner's trigger sets it when the row is made
    let rows = (this.views.get(view) ?? []).map((r) => (r.changed_at === undefined && r.at !== undefined ? { ...r, changed_at: r.at } : r));
    const p = (n: string) => params[Number(n) - 1];
    // id IN ((SELECT id … a = ANY($2) …) UNION (SELECT id … b = ANY($3) …)): a row named by any of the ways in (mastersByNames)
    const union = /\w+ IN (\(\(SELECT[\s\S]*?\)\))\s+ORDER BY/.exec(sql);
    if (union) {
      const arms = [...union[1].matchAll(/(\w+) = ANY\(\$(\d)/g)];
      rows = rows.filter((r) => arms.some((m) => (p(m[2]) as unknown[]).includes(r[m[1]])));
      sql = sql.replace(union[0], 'TRUE ORDER BY');
    }
    // A ::uuid cast on a bound id (D2-22b) changes nothing about which rows match; any other cast is a range or a type of its own
    for (const m of sql.matchAll(/(\w+) = \$(\d)(?!::(?!uuid\b))/g)) rows = rows.filter((r) => r[m[1]] === p(m[2]));
    for (const m of sql.matchAll(/(\w+) = ANY\(\$(\d)/g)) rows = rows.filter((r) => (p(m[2]) as unknown[]).includes(r[m[1]]));
    for (const m of sql.matchAll(/(?<!\()\bat >= \$(\d)::timestamptz/g)) rows = rows.filter((r) => r.at && r.at >= new Date(p(m[1]) as string));
    for (const m of sql.matchAll(/\bat < \$(\d)::timestamptz/g)) rows = rows.filter((r) => r.at && r.at < new Date(p(m[1]) as string));
    for (const m of sql.matchAll(/(?<!\()\bchanged_at >= \$(\d)::timestamptz/g)) rows = rows.filter((r) => r.changed_at && r.changed_at >= new Date(p(m[1]) as string));
    for (const m of sql.matchAll(/\bchanged_at < \$(\d)::timestamptz/g)) rows = rows.filter((r) => r.changed_at && r.changed_at < new Date(p(m[1]) as string));
    const changed = /\(changed_at, (\w+)\) > \(\$(\d)::timestamptz, \$(\d)::(?:text|uuid)\)/.exec(sql);
    if (changed) {
      const at = new Date(p(changed[2]) as string);
      const id = p(changed[3]) as string;
      rows = rows.filter((r) => r.changed_at && (r.changed_at > at || (r.changed_at.getTime() === at.getTime() && r[changed[1]] > id)));
      rows.sort((a, b) => a.changed_at - b.changed_at || String(a[changed[1]]).localeCompare(b[changed[1]]));
    }
    // A DATE against a business date (YYYY-MM-DD text, as the pg reader returns dates): compared as text, as PostgreSQL compares dates
    for (const m of sql.matchAll(/invoice_date >= \$(\d)::date/g)) rows = rows.filter((r) => r.invoice_date && r.invoice_date >= (p(m[1]) as string));
    for (const m of sql.matchAll(/invoiced_at >= \$(\d)::timestamptz/g)) rows = rows.filter((r) => r.invoiced_at && r.invoiced_at >= new Date(p(m[1]) as string));
    if (/NOT cancelled/.test(sql)) rows = rows.filter((r) => !r.cancelled);
    const keyset = /\(at, (\w+)\) > \(\$(\d)::timestamptz, \$(\d)::(?:text|uuid)\)/.exec(sql);
    if (keyset) {
      const at = new Date(p(keyset[2]) as string);
      const id = p(keyset[3]) as string;
      rows = rows.filter((r) => r.at && (r.at > at || (r.at.getTime() === at.getTime() && r[keyset[1]] > id)));
      rows.sort((a, b) => a.at - b.at || String(a[keyset[1]]).localeCompare(b[keyset[1]]));
    }
    // The whole key: (company_id, id) > ($1, $2) AND company_id <= $1
    const whole = /\(company_id, (\w+)\) > \(\$(\d), \$(\d)(?:::uuid)?\) AND company_id <= \$\d/.exec(sql);
    if (whole) rows = rows.filter((r) => r.company_id === p(whole[2]) && r[whole[1]] > (p(whole[3]) as string)).sort((a, b) => (a[whole[1]] < b[whole[1]] ? -1 : 1));
    const after = /AND (\w+) > \$(\d) ORDER/.exec(sql);
    if (after) rows = rows.filter((r) => r[after[1]] > (p(after[2]) as string)).sort((a, b) => String(a[after[1]]).localeCompare(b[after[1]]));
    if (/tally_group_pending IS NOT NULL/.test(sql)) rows = rows.filter((r) => r.tally_group_pending);
    if (/doc_type = 'INV'/.test(sql)) rows = rows.filter((r) => r.doc_type === 'INV');
    if (/doc_no IS NOT NULL/.test(sql)) rows = rows.filter((r) => r.doc_no);
    // upper(doc_no) LIKE 'CTL/CN-%': a prefix, as PostgreSQL compares it
    for (const m of sql.matchAll(/upper\(doc_no\) LIKE \$(\d)/g)) rows = rows.filter((r) => String(r.doc_no ?? '').toUpperCase().startsWith(String(p(m[1])).replace(/%$/, '')));
    if (/AND ready/.test(sql)) rows = rows.filter((r) => r.ready);
    const between = /series_no BETWEEN \$(\d) AND \$(\d)/.exec(sql);
    if (between) rows = rows.filter((r) => r.series_no >= (p(between[1]) as number) && r.series_no <= (p(between[2]) as number)).sort((a, b) => a.series_no - b.series_no);
    if (/MIN\(series_no\)/.test(sql)) return [{ n: rows.length ? Math.min(...rows.map((r) => r.series_no)) : null }];
    if (/COUNT\(\*\)/.test(sql)) return [{ n: rows.length }];
    // The order PostgreSQL gives, as the service now leaves ordering to it: plain columns, each ascending or DESC
    const order = /ORDER BY ((?:\w+(?: DESC)?)(?:, \w+(?: DESC)?)*)\s*(?:LIMIT|$)/.exec(sql);
    if (order) {
      const keys = order[1].split(', ').map((k) => ({ col: k.replace(/ DESC$/, ''), dir: k.endsWith(' DESC') ? -1 : 1 }));
      const value = (v: unknown) => (v instanceof Date ? v.getTime() : v);
      rows.sort((a, b) => {
        for (const { col, dir } of keys) {
          const x = value(a[col]);
          const y = value(b[col]);
          if (x === y) continue;
          if (x === null || x === undefined) return dir;
          if (y === null || y === undefined) return -dir;
          return (x < y ? -1 : 1) * dir;
        }
        return 0;
      });
    }
    if (/ORDER BY \(tally_posting IS NOT DISTINCT FROM 'WM_ITEMS'\)/.test(sql)) {
      rows.sort((a, b) => Number(a.tally_posting === 'WM_ITEMS') - Number(b.tally_posting === 'WM_ITEMS') || String(a.code ?? a.name).localeCompare(String(b.code ?? b.name)) || String(a.godown_id).localeCompare(String(b.godown_id)));
    }
    const limit = /LIMIT (\d+)/.exec(sql);
    return limit ? rows.slice(0, Number(limit[1])) : rows;
  }
}

/** Redis: get, set, and the connector's counter. `down` makes every call fail, as an outage does. */
export class FakeRedis {
  readonly store = new Map<string, string>();
  /** Seconds left on a key, where a case sets it; else a whole hour for a key that exists. */
  readonly ttls = new Map<string, number>();
  down = false;
  async get(key: string) {
    if (this.down) throw new Error('ECONNREFUSED');
    return this.store.get(key) ?? null;
  }
  async set(key: string, value: string) {
    if (this.down) throw new Error('ECONNREFUSED');
    this.store.set(key, value);
    return 'OK';
  }
  async incrWithTtl(key: string) {
    if (this.down) throw new Error('ECONNREFUSED');
    const n = Number(this.store.get(key) ?? 0) + 1;
    this.store.set(key, String(n));
    return n;
  }
  async ttl(key: string) {
    if (this.down) throw new Error('ECONNREFUSED');
    return this.ttls.get(key) ?? (this.store.has(key) ? 3600 : -2);
  }
}
