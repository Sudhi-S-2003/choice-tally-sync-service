import { Prisma } from '@prisma/client';
import { spellingByKey, tallyNameKey } from '../domain/mapping';

type Db = Prisma.TransactionClient;

/** The most names of one key read: more than one only where Tally holds two that differ in capitals or spaces. */
const SAME_KEY = 4;

/**
 * How Tally spells these names, by the name asked: Tally ignores case ("GST SALES" is its "GST Sales"), so a name that differs only in
 * capitals is the same master, and so is one with extra spaces, which the ERP's imports tidy (tallyNameKey; two of Tally's names that
 * differ only so find neither). The exact names first, by the list's primary key (companyId, type, name); only what that did not find is
 * looked for by that key, in the key's one company and type (the masters of one kind, read for a person's step or the setup page,
 * never for a voucher: a voucher takes its names from MappingService.known). A name Tally does not hold is not in the answer.
 */
export async function tallySpelling(db: Db, companyId: string, type: string, names: string[]): Promise<Map<string, string>> {
  const asked = [...new Set(names)];
  if (!asked.length) return new Map();
  const exact = await db.tallyMasterName.findMany({ where: { companyId, type, name: { in: asked } }, select: { name: true }, take: asked.length });
  const out = new Map(exact.map((r) => [r.name, r.name]));
  const missing = asked.filter((n) => !out.has(n));
  if (!missing.length) return out;
  const keys = [...new Set(missing.map(tallyNameKey))];
  const rows = await db.$queryRaw<{ name: string }[]>`/* tally-spelling */
    SELECT n.name FROM tally_master_names n
     WHERE n."companyId" = ${companyId} AND n.type = ${type} AND lower(trim(regexp_replace(n.name, '\\s+', ' ', 'g'))) = ANY(${keys}::text[])
     ORDER BY n."seenAt" LIMIT ${keys.length * SAME_KEY}`;
  const held = spellingByKey(rows.map((r) => r.name));
  for (const n of missing) {
    const name = held.get(n.toLowerCase()) ?? held.get(tallyNameKey(n));
    if (name) out.set(n, name);
  }
  return out;
}
