import { Prisma, TallyConnection } from '@prisma/client';

type Db = Prisma.TransactionClient;

/**
 * The name Tally holds now for each of these masters of ours (their ERP references), by the Tally id each is linked by (tally_master_links):
 * a ledger or item renamed in Tally keeps its id, and the read by change number has stored its new name under it (16 Dec 2026, round trip
 * points 9 and 16). Two reads by key: the links by (companyId, mode, ref), the names by (companyId, type, guid). A master never linked, or
 * whose id the list does not hold, is not in the answer. Nothing is renamed on either side: a person takes the name.
 */
export async function namesNowInTally(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode'>, refs: string[]): Promise<Map<string, string>> {
  const asked = [...new Set(refs)];
  if (!asked.length) return new Map();
  const links = await db.tallyMasterLink.findMany({ where: { companyId: conn.companyId, mode: conn.mode, ref: { in: asked } }, select: { ref: true, guid: true }, take: asked.length });
  if (!links.length) return new Map();
  const names = await db.tallyMasterName.findMany({ where: { companyId: conn.companyId, type: { in: ['LEDGER', 'STOCKITEM'] }, guid: { in: links.map((l) => l.guid) } }, select: { guid: true, name: true }, take: links.length });
  const byGuid = new Map(names.map((n) => [n.guid, n.name]));
  return new Map(links.flatMap((l) => (byGuid.has(l.guid) ? [[l.ref, byGuid.get(l.guid)!] as const] : [])));
}
