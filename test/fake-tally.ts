// A small Tally for the suites, as a real one was measured to behave (choice-doc plans/0.1.0/P4-TALLY-SYNC-PLAN.md section 4a): our
// reference is in REMOTEGUID and the REMOTEID attribute is Tally's own id; a Create with a reference it holds alters that voucher;
// a refused duplicate can answer EXCEPTIONS 1 with no line error; every change takes the next change number, a deletion too; an
// alteration keeps the master id. As the local Tally test of 2 and 3 Dec proved (TALLY-DATA-CHECK 6a, 6b): a Cancel is answered ALTERED 1,
// never CANCELLED; an Alter (or a Create over its reference) of a cancelled voucher brings it back; an Alter that leaves the IRN tags or
// the e-way bill out keeps what was there, and empty ones clear it. 0.2.0 step 3-1: a create with no VOUCHERNUMBER takes the type's next
// number unless the type is Manual or None (types, or methods; any other method numbers), and an alteration with none keeps it; a master export
// carries each master's GUID. Not a Tally: enough of one to drive the service's side of the protocol.
import { parseVoucher, parseXml } from '../src/modules/tally/domain/xml';

export interface FakeVoucher {
  masterId: number; alterId: number; remoteId: string | null; xml: string; cancelled: boolean; deleted: boolean; number: string | null; type: string; optional?: boolean; postDated?: boolean;
  /** Kept as a data exception (TALLY-DATA-CHECK test 8): in no collection, so no read shows it. */
  hidden?: boolean;
}

/** `active`: Tally's ISACTIVE, written only when set (0.2.0 step 5-6: the local TallyPrime writes Yes or No on every type). */
export interface FakeType { name: string; parent?: string; method?: string; preventDuplicates?: boolean; active?: boolean }

export class FakeTally {
  vouchers: FakeVoucher[] = [];
  masters: { type: string; name: string; masterId: number; alterId: number; fields: Record<string, string> }[] = [];
  /** What Tally makes of these fields whatever is sent. */
  masterSets: Record<string, string> = {};
  /** What the master export lists (EXPORT_MASTERS). */
  masterList: { type: string; name: string; parent?: string; decimals?: number }[] = [];
  /** Opening balances (debit positive) and opening stock, as Tally held them before the sync start. */
  openingLedgers = new Map<string, number>();
  openingStock = new Map<string, number>();
  company = 'CHOICE TRADE LINKS';
  next = 90001;
  /** Tally's change counters (AltVchId, AltMstId): the first ones heard are where reading starts. */
  alter = 100;
  masterAlter = 10;
  /** Voucher types the types export lists; every type a voucher has is always listed. */
  types: FakeType[] = [];
  /** How Tally numbers a type (lower-case name) not in `types`, without listing it: 'Manual', else Tally gives the number. */
  methods = new Map<string, string>();
  /**
   * 0.2.0 step 5-1: the suffix Tally adds to a number it gives (a voucher type's Suffix, TALLY-DATA-CHECK 6j): 'YEAR' the voucher's own
   * financial year (`/26-27`), else this text as entered (a stale year stays as it is). Null: none, the running number alone.
   */
  suffix: 'YEAR' | string | null = null;
  /** The period open on its screen: a voucher collection holds only its vouchers, whatever is asked for. Null: every date. */
  period: { from: string; to: string } | null = null;
  closed = false;
  loseNext = false;
  /** The next Alter or Cancel lands and its reply is lost. */
  loseNextChange = false;
  locked = false;
  unknownLedger: string | null = null;
  /** The unknown ledger answered as a data exception with its line, as TallyPrime did on 16 Dec 2026 (round trip point 16). */
  unknownAsException = false;
  duplicateNext = false;
  /** A refused duplicate says nothing: EXCEPTIONS 1, no line error (fault F3). Off: the older wording, with a line error. */
  silentRefusals = false;
  /**
   * The next import is answered with a data exception (EXCEPTIONS 1, and the misleading line Tally gave in TALLY-DATA-CHECK test 8).
   * HIDDEN: a voucher is kept as a data exception, in no collection; KEPT: it is kept as usual; NONE: nothing is kept (a master too).
   */
  exceptionNext: 'HIDDEN' | 'KEPT' | 'NONE' | null = null;
  /** Exports leave our reference out, as if RemoteGUID had not been fetched (the wrong shape of fault F19). */
  withoutReferences = false;
  /** What becomes of the IRN and the e-way bill: kept (as sent), dropped (in no answer), empty in the answer, or another IRN. */
  statutory: 'KEPT' | 'DROPPED' | 'EMPTY' | 'OTHER' = 'KEPT';
  /** The voucher of this id has another GUID. */
  otherGuid: number | null = null;
  /** Look-ups by reference do not fetch the IRN and the e-way bill. */
  limited = false;
  /** A read by voucher type (0.2.0 step 5-5) finds nothing, as when the type was renamed in Tally since. */
  byTypeBlind = false;
  /**
   * Whole reads by MasterID (the read-back, several ids, a full window) answered as TallyPrime answers `FETCH *` (measured 4 Dec
   * 2026, TALLY-DATA-CHECK section 6c): the voucher's own fields, its ids and IsCancelled, but no ledger or stock lines, no Amount
   * and no IRN or e-way bill. The connector asked them that way until 4 Dec; it asks every whole read by name now (its BODY list).
   */
  starReads = false;
  /** An alteration is answered as done, and nothing is changed. */
  ignoresAlter = false;
  /** A cancellation is answered as done (ALTERED 1), and the voucher is not cancelled. */
  ignoresCancel = false;
  /** So many exports are answered with an error instead (STATUS 0 and a line error), as Tally answers a bad request. */
  failExports = 0;
  /** An alteration makes a second voucher instead of changing the one it names. */
  altersCreate = false;
  /** Every export and import asked, by kind: what Tally was made to do. */
  readonly asked: string[] = [];
  /** A Create that carried a reference Tally already held: it altered that voucher, so something in between could be lost. */
  overwrites = 0;
  /** Direct-entry Alters and Cancels refused for carrying no fields, and those taken ("Alter Receipt 7"). */
  emptyRefused = 0;
  directSent: string[] = [];
  /** What someone does in Tally after a report, before the next step is made. */
  between: ((step: string) => void) | null = null;
  /** Imports and exports Tally stops on, before (default) or after it has saved the voucher. */
  stopsOn: ((kind: string, xmlOrParams: any) => boolean | 'AFTER') | null = null;

  /** Every result names the company the connector asked (SVCURRENTCOMPANY), whatever Tally answered (0.2.0 3-2). */
  answer(step: string, request: any): any {
    return { ...this.reply(step, request), company: this.company };
  }

  private reply(step: string, request: any): any {
    this.asked.push(request.kind);
    if (this.closed) return { outcome: 'TALLY_DOWN', connectorError: 'Port 9000 refused' };
    const isImport = request.kind === 'IMPORT_VOUCHERS' || request.kind === 'IMPORT_MASTERS';
    const stop = this.stopsOn?.(request.kind, isImport ? request.xml : request.params);
    if (stop === true) return { outcome: 'TALLY_STOPPED', evidence: { processRestarted: true, errorLogGrew: true, errorLine: 'Software Exception c0000005' } };
    const answer = isImport ? this.import(request.xml) : { outcome: 'EXPORTED', exportXml: this.failing() ?? this.export(request, step) };
    if (stop === 'AFTER') return { outcome: 'TALLY_STOPPED', evidence: { processRestarted: true, errorLogGrew: false, errorLine: null } };
    return answer;
  }

  /** A data exception's reply, as Tally gave it in TALLY-DATA-CHECK test 8: no message box, a misleading line. */
  static readonly EXCEPTION = "<RESPONSE><CREATED>0</CREATED><ALTERED>0</ALTERED><ERRORS>0</ERRORS><EXCEPTIONS>1</EXCEPTIONS><LINEERROR>Voucher date is missing for: 'Receipt' voucher</LINEERROR></RESPONSE>";

  /** What Tally sends for a request it could not answer. */
  static readonly ERROR = '<ENVELOPE><HEADER><VERSION>1</VERSION><STATUS>0</STATUS></HEADER><BODY><DATA><LINEERROR>Could not find the report</LINEERROR></DATA></BODY></ENVELOPE>';

  private failing(): string | null {
    if (this.failExports <= 0) return null;
    this.failExports--;
    return FakeTally.ERROR;
  }

  private import(envelope: string): any {
    const msg = parseXml(envelope).children.find((c) => c.tag === 'BODY')!.children.find((c) => c.tag === 'DATA')!.children[0];
    const node = msg.children[0];
    const inner = envelope.slice(envelope.indexOf('<TALLYMESSAGE'), envelope.lastIndexOf('</TALLYMESSAGE>')).replace(/^<TALLYMESSAGE[^>]*>/, '');
    if (node.tag !== 'VOUCHER') {
      if (this.exceptionNext) {
        this.exceptionNext = null;
        return { outcome: 'REPLIED', tallyReply: FakeTally.EXCEPTION };
      }
      // An alteration of a name it does not hold makes a new one, and a create of one it holds alters it
      const held = this.masters.find((m) => m.type === node.tag && m.name.toLowerCase() === node.attrs.NAME.toLowerCase());
      const fields = Object.fromEntries(['PARENT', 'PARTYGSTIN', 'BASEUNITS'].flatMap((t) => { const c = node.children.find((x) => x.tag === t); return c ? [[t, c.text]] : []; }));
      if (!held) {
        this.masters.push({ type: node.tag, name: node.attrs.NAME, masterId: this.next++, alterId: ++this.masterAlter, fields: { ...fields, ...this.masterSets } });
        return { outcome: 'REPLIED', tallyReply: `<RESPONSE><CREATED>1</CREATED><ERRORS>0</ERRORS><LASTMID>${this.next - 1}</LASTMID></RESPONSE>` };
      }
      if (!this.ignoresAlter) {
        Object.assign(held.fields, fields, this.masterSets);
        held.alterId = ++this.masterAlter;
      }
      return { outcome: 'REPLIED', tallyReply: `<RESPONSE><CREATED>0</CREATED><ALTERED>1</ALTERED><ERRORS>0</ERRORS><LASTMID>${held.masterId}</LASTMID></RESPONSE>` };
    }
    const p = parseVoucher(inner);
    const err = (text: string) => ({ outcome: 'REPLIED', tallyReply: `<RESPONSE><CREATED>0</CREATED><ERRORS>1</ERRORS><LINEERROR>${text}</LINEERROR></RESPONSE>` });
    if (this.unknownLedger && this.unknownAsException && p.ledgers.some((l) => l.ledger === this.unknownLedger)) {
      // Kept hidden under its reference, with no number: the corrected create completes it (ALTERED 1; staging, 16 Dec 2026)
      const reference = node.attrs.REMOTEID;
      if (!this.vouchers.some((x) => !x.deleted && x.remoteId === reference)) this.vouchers.push({ masterId: this.next++, alterId: this.alter, remoteId: reference, xml: this.kept(inner), cancelled: false, deleted: false, number: null, type: p.voucherType, hidden: true });
      return { outcome: 'REPLIED', tallyReply: `<RESPONSE><CREATED>0</CREATED><ALTERED>0</ALTERED><ERRORS>0</ERRORS><EXCEPTIONS>1</EXCEPTIONS><LINEERROR>Ledger '${this.unknownLedger}' does not exist!</LINEERROR></RESPONSE>` };
    }
    if (this.unknownLedger && p.ledgers.some((l) => l.ledger === this.unknownLedger)) return err(`Ledger '${this.unknownLedger}' does not exist!`);
    if (this.locked) return err('Voucher date is locked for this period');
    const action = node.attrs.ACTION;
    const reference = node.attrs.REMOTEID;
    const live = this.vouchers.filter((x) => !x.deleted);
    // The direct-entry form (step 4-4 T0, 7 Dec 2026): a voucher with no reference of ours, named by its type, number and date. An Alter
    // or Cancel with no fields is refused and changes nothing ("Cannot process 'empty' object"); with the voucher's fields an Alter alters
    // it and a Cancel cancels it, each answered ALTERED 1. A Delete takes no fields
    const direct = node.attrs.TAGNAME === 'Voucher Number';
    if (direct && action !== 'Delete' && !node.children.length) {
      this.emptyRefused++;
      return { outcome: 'REPLIED', tallyReply: "<RESPONSE><LINEERROR>Cannot process 'empty' object: VOUCHER!</LINEERROR><CREATED>0</CREATED><ALTERED>0</ALTERED><ERRORS>0</ERRORS><EXCEPTIONS>0</EXCEPTIONS></RESPONSE>" };
    }
    const named = direct ? live.find((x) => !x.remoteId && x.type.toLowerCase() === String(node.attrs.VCHTYPE).toLowerCase() && x.number === node.attrs.TAGVALUE && parseVoucher(x.xml).date === FakeTally.attrIso(node.attrs.DATE)) : undefined;
    if (direct && !named) return err('Voucher does not exist');
    if (direct && action === 'Delete') {
      named!.deleted = true;
      named!.alterId = ++this.alter;
      return { outcome: 'REPLIED', tallyReply: '<RESPONSE><CREATED>0</CREATED><ALTERED>0</ALTERED><DELETED>1</DELETED><ERRORS>0</ERRORS></RESPONSE>' };
    }
    if (direct) this.directSent.push(`${action} ${node.attrs.VCHTYPE} ${node.attrs.TAGVALUE}`);
    const held = direct ? named : live.find((x) => !!x.remoteId && x.remoteId === reference);
    if (action === 'Create' && !held) {
      if (this.exceptionNext) {
        const kept = this.exceptionNext;
        this.exceptionNext = null;
        if (kept !== 'NONE') this.vouchers.push({ masterId: this.next++, alterId: ++this.alter, remoteId: reference, xml: this.kept(inner), cancelled: false, deleted: false, number: p.number, type: p.voucherType, hidden: kept === 'HIDDEN' });
        return { outcome: 'REPLIED', tallyReply: FakeTally.EXCEPTION };
      }
      if (this.duplicateNext || (p.number && live.some((x) => x.type === p.voucherType && x.number === p.number))) {
        this.duplicateNext = false;
        if (this.silentRefusals) return { outcome: 'REPLIED', tallyReply: '<RESPONSE><CREATED>0</CREATED><ALTERED>0</ALTERED><ERRORS>0</ERRORS><EXCEPTIONS>1</EXCEPTIONS></RESPONSE>' };
        return err(`Voucher Number '${p.number}' already exists!`);
      }
      const masterId = this.next++;
      // Sent with no number: a type Tally numbers gives the next of its series (step 3 T0, TALLY-DATA-CHECK 6d); a Manual one has none
      const number = p.number ?? this.nextNumber(p.voucherType, p.date);
      const xml = number && !p.number ? FakeTally.numbered(inner, number) : inner;
      this.vouchers.push({ masterId, alterId: ++this.alter, remoteId: reference, xml: this.kept(xml), cancelled: false, deleted: false, number, type: p.voucherType });
      if (this.loseNext) {
        this.loseNext = false;
        return { outcome: 'NO_REPLY', connectorError: 'No answer within 60 seconds' };
      }
      return { outcome: 'REPLIED', tallyReply: `<RESPONSE><CREATED>1</CREATED><ALTERED>0</ALTERED><ERRORS>0</ERRORS><LASTVCHID>${masterId}</LASTVCHID></RESPONSE>` };
    }
    if (action === 'Create') this.overwrites++;
    if (!held) return err('Voucher does not exist');
    if (held.hidden && action === 'Create') {
      held.hidden = false;
      held.number = held.number ?? p.number ?? this.nextNumber(p.voucherType, p.date);
    }
    if (action === 'Alter' && this.altersCreate) {
      const masterId = this.next++;
      this.vouchers.push({ ...held, masterId, alterId: ++this.alter, xml: inner });
      return { outcome: 'REPLIED', tallyReply: `<RESPONSE><CREATED>1</CREATED><ALTERED>0</ALTERED><ERRORS>0</ERRORS><LASTVCHID>${masterId}</LASTVCHID></RESPONSE>` };
    }
    if (!(action === 'Alter' && this.ignoresAlter) && !(action === 'Cancel' && this.ignoresCancel)) {
      if (action === 'Cancel') held.cancelled = true;
      else {
        // Kept as Tally keeps it: a direct entry's own tag names no reference
        const body = direct ? inner.replace(/^<VOUCHER[^>]*>/, `<VOUCHER VCHTYPE="${node.attrs.VCHTYPE}" ACTION="Alter">`) : inner;
        const sent = action === 'Alter' ? this.keepOmitted(held.xml, body) : body;
        // A voucher altered with no number keeps the one it has (step 3 T0)
        held.xml = this.kept(!p.number && held.number ? FakeTally.numbered(sent, held.number) : sent);
        held.cancelled = false;
      }
      held.number = p.number ?? held.number;
      held.alterId = ++this.alter;
    }
    if (this.loseNextChange) {
      this.loseNextChange = false;
      return { outcome: 'NO_REPLY', connectorError: 'No answer within 60 seconds' };
    }
    // A cancellation too is answered ALTERED 1 (TALLY-DATA-CHECK 6a)
    return { outcome: 'REPLIED', tallyReply: `<RESPONSE><CREATED>0</CREATED><ALTERED>1</ALTERED><CANCELLED>0</CANCELLED><ERRORS>0</ERRORS><LASTVCHID>${held.masterId}</LASTVCHID></RESPONSE>` };
  }

  /**
   * Tally's next number of a type it numbers: the series' last running number plus one (a deleted last number is given again), as TallyPrime gives it with no prefix set, and
   * the suffix if one is set (`suffix`, 0.2.0 step 5-1).
   */
  private nextNumber(type: string, date?: string): string | null {
    if (['manual', 'none'].includes(this.methodOf(type).trim().toLowerCase())) return null;
    const used = this.vouchers.filter((v) => !v.deleted && v.type.toLowerCase() === type.toLowerCase()).map((v) => parseInt(v.number ?? '', 10)).filter((n) => Number.isInteger(n));
    const running = String((used.length ? Math.max(...used) : 0) + 1);
    if (!this.suffix) return running;
    if (this.suffix !== 'YEAR') return `${running}${this.suffix}`;
    const y = Number((date ?? '').slice(0, 4));
    const fy = Number((date ?? '').slice(5, 7)) >= 4 ? y : y - 1;
    return `${running}/${String(fy % 100).padStart(2, '0')}-${String((fy + 1) % 100).padStart(2, '0')}`;
  }

  private methodOf(type: string): string {
    return this.types.find((x) => x.name.toLowerCase() === type.toLowerCase())?.method ?? this.methods.get(type.toLowerCase()) ?? 'Automatic (Manual Override)';
  }

  /** A date as Tally writes it in an attribute (2-Dec-2026), as YYYY-MM-DD. */
  private static attrIso(s: string | undefined): string {
    const m = /^(\d{1,2})-([A-Za-z]{3})-(\d{4})$/.exec(s ?? '');
    if (!m) return '';
    const month = ['jan', 'feb', 'mar', 'apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct', 'nov', 'dec'].indexOf(m[2].toLowerCase()) + 1;
    return `${m[3]}-${String(month).padStart(2, '0')}-${m[1].padStart(2, '0')}`;
  }

  private static numbered(xml: string, number: string): string {
    return xml.replace(/<VOUCHERNUMBER>[^<]*<\/VOUCHERNUMBER>/, '').replace(/(<\/VOUCHERTYPENAME>)/, `$1<VOUCHERNUMBER>${number}</VOUCHERNUMBER>`);
  }

  /** What an alteration leaves out of the IRN tags and the e-way bill stays as Tally held it; empty tags clear it (TALLY-DATA-CHECK 6b). */
  private keepOmitted(old: string, inner: string): string {
    const kept = [
      ...(/<IRN>/.test(inner) ? [] : old.match(/<(IRN|IRNACKNO|IRNACKDATE|IRNQRCODE)>[^<]*<\/\1>/g) ?? []),
      ...(/<EWAYBILLDETAILS\.LIST>/.test(inner) ? [] : old.match(/<EWAYBILLDETAILS\.LIST>.*?<\/EWAYBILLDETAILS\.LIST>/gs) ?? []),
    ];
    return kept.length ? inner.replace(/^(\s*<VOUCHER[^>]*>)/, `$1${kept.join('')}`) : inner;
  }

  private static readonly LAW = /<(IRN|IRNACKNO|IRNACKDATE|IRNQRCODE)>[^<]*<\/\1>|<EWAYBILLDETAILS\.LIST>.*?<\/EWAYBILLDETAILS\.LIST>/gs;

  /** A voucher as this Tally keeps it. */
  private kept(xml: string): string {
    if (this.statutory === 'KEPT') return xml;
    if (this.statutory === 'OTHER') return xml.replace(/<IRN>[^<]*<\/IRN>/, '<IRN>IRN-OF-TALLY</IRN>');
    return xml.replace(FakeTally.LAW, '');
  }

  /** The empty elements TallyPrime may show for what it does not hold. */
  private empty(xml: string): string {
    return this.statutory === 'EMPTY' && !xml.includes('<IRN>') ? xml.replace('<VOUCHERTYPENAME>', '<IRN></IRN><IRNACKNO></IRNACKNO><IRNACKDATE></IRNACKDATE><EWAYBILLDETAILS.LIST>   </EWAYBILLDETAILS.LIST><VOUCHERTYPENAME>') : xml;
  }

  private reference(v: FakeVoucher) {
    return this.withoutReferences ? '' : `<REMOTEGUID>${v.remoteId ?? ''}</REMOTEGUID>`;
  }

  private marks(v: FakeVoucher) {
    return `<ISCANCELLED>${v.cancelled ? 'Yes' : 'No'}</ISCANCELLED><ISOPTIONAL>${v.optional ? 'Yes' : 'No'}</ISOPTIONAL><ISPOSTDATED>${v.postDated ? 'Yes' : 'No'}</ISPOSTDATED>`;
  }

  /** A voucher as Tally exports it whole. */
  private static readonly LINES = /<(ALLLEDGERENTRIES|LEDGERENTRIES|ALLINVENTORYENTRIES|INVENTORYENTRIESIN|INVENTORYENTRIESOUT)\.LIST>.*?<\/\1\.LIST>|<AMOUNT>[^<]*<\/AMOUNT>/gs;

  /** A whole voucher as `FETCH *` brings it (starReads): the read-backs, by Tally id or by the party ledger (0.2.0 3-2). */
  private star(xml: string) {
    return xml.replace(FakeTally.LINES, '').replace(FakeTally.LAW, '');
  }

  private wholeAsRead(v: FakeVoucher, readBack: boolean) {
    return this.starReads && readBack ? this.star(this.whole(v)) : this.whole(v);
  }

  /**
   * An Invoice-view voucher as TallyPrime gives it back whole (measured 4 Dec 2026, TALLY-DATA-CHECK section 6c): its
   * LEDGERENTRIES.LIST as entered, and ALLLEDGERENTRIES.LIST with those lines again and the items' ledgers (their accounting
   * allocations, summed per ledger). An Accounting-view voucher has ALLLEDGERENTRIES.LIST alone, as it was sent.
   */
  private static withAllLedgers(xml: string): string {
    const entered = xml.match(/<LEDGERENTRIES\.LIST>.*?<\/LEDGERENTRIES\.LIST>/gs) ?? [];
    if (!entered.length) return xml;
    const byLedger = new Map<string, number>();
    for (const a of xml.match(/<ACCOUNTINGALLOCATIONS\.LIST>.*?<\/ACCOUNTINGALLOCATIONS\.LIST>/gs) ?? []) {
      const name = /<LEDGERNAME>([^<]*)</.exec(a)?.[1] ?? '';
      byLedger.set(name, Math.round(((byLedger.get(name) ?? 0) + Number(/<AMOUNT>([^<]*)</.exec(a)?.[1] ?? 0)) * 100) / 100);
    }
    const again = entered.map((e) => e.replace(/^<LEDGERENTRIES\.LIST>/, '<ALLLEDGERENTRIES.LIST>').replace(/<\/LEDGERENTRIES\.LIST>$/, '</ALLLEDGERENTRIES.LIST>'));
    const items = [...byLedger].map(([n, a]) => `<ALLLEDGERENTRIES.LIST><LEDGERNAME>${n}</LEDGERNAME><ISDEEMEDPOSITIVE>${a < 0 ? 'Yes' : 'No'}</ISDEEMEDPOSITIVE><ISPARTYLEDGER>No</ISPARTYLEDGER><AMOUNT>${a.toFixed(2)}</AMOUNT></ALLLEDGERENTRIES.LIST>`);
    return xml.replace(/<\/VOUCHER>\s*$/, `${[...again, ...items].join('')}</VOUCHER>`);
  }

  /**
   * A Stock Journal as TallyPrime gives it back whole (measured 8 Dec 2026, TALLY-DATA-CHECK section 6j): its in and out lists
   * as sent, and ALLINVENTORYENTRIES.LIST with the same lines again.
   */
  private static withAllInventory(xml: string): string {
    const moves = xml.match(/<INVENTORYENTRIES(IN|OUT)\.LIST>.*?<\/INVENTORYENTRIES\1\.LIST>/gs) ?? [];
    if (!moves.length || xml.includes('<ALLINVENTORYENTRIES.LIST>')) return xml;
    const again = moves.map((m) => m.replace(/INVENTORYENTRIES(IN|OUT)\.LIST>/g, 'ALLINVENTORYENTRIES.LIST>'));
    return xml.replace(/<\/VOUCHER>\s*$/, `${again.join('')}</VOUCHER>`);
  }

  private whole(v: FakeVoucher) {
    const open = this.empty(FakeTally.withAllInventory(FakeTally.withAllLedgers(v.xml))).replace(/\sREMOTEID="[^"]*"/, '').replace(/^<VOUCHER/, `<VOUCHER REMOTEID="tally-own-${v.masterId}"`);
    return open.replace(/^(<VOUCHER[^>]*>)/, `$1<GUID>tally-own-${v.masterId}${this.otherGuid === v.masterId ? '-b' : ''}</GUID>${this.reference(v)}<MASTERID>${v.masterId}</MASTERID><ALTERID>${v.alterId}</ALTERID>${this.marks(v)}`);
  }

  private light(v: FakeVoucher) {
    const p = parseVoucher(v.xml);
    const party = p.ledgers.find((l) => l.party);
    return (
      `<VOUCHER REMOTEID="tally-own-${v.masterId}" VCHTYPE="${p.voucherType}"><DATE>${p.date.replace(/-/g, '')}</DATE><VOUCHERTYPENAME>${p.voucherType}</VOUCHERTYPENAME>${p.number ? `<VOUCHERNUMBER>${p.number}</VOUCHERNUMBER>` : ''}` +
      `${p.party ? `<PARTYLEDGERNAME>${p.party}</PARTYLEDGERNAME>` : ''}<AMOUNT>${(party?.amount ?? p.ledgers[0]?.amount ?? 0).toFixed(2)}</AMOUNT><GUID>tally-own-${v.masterId}</GUID>${this.reference(v)}` +
      `<MASTERID>${v.masterId}</MASTERID><ALTERID>${v.alterId}</ALTERID>${this.marks(v)}</VOUCHER>`
    );
  }

  /** An export as TallyPrime sends it: its header counts each kind of object under the object's own name, and is no data. */
  envelope(body: string, company: string | null = this.company) {
    const counts = '<CMPINFO><COMPANY>1</COMPANY><GROUP>28</GROUP><LEDGER>412</LEDGER><VOUCHERTYPE>24</VOUCHERTYPE><UNIT>3</UNIT><STOCKITEM>7</STOCKITEM><VOUCHER>65</VOUCHER></CMPINFO>';
    const statics = company ? `<STATICVARIABLES><SVCURRENTCOMPANY>${company}</SVCURRENTCOMPANY></STATICVARIABLES>` : '';
    return `<ENVELOPE><HEADER><VERSION>1</VERSION><STATUS>1</STATUS></HEADER><BODY><DESC>${counts}${statics}</DESC><DATA><COLLECTION>${body}</COLLECTION></DATA></BODY></ENVELOPE>`;
  }

  private export(request: any, step = ''): string {
    if (request.kind === 'EXPORT_MASTER_BY_NAME' || request.kind === 'EXPORT_MASTER_BY_GUID') {
      // By GUID (0.2.0 3-2): Tally's own id of the master, whatever its name now; an unknown one answers an empty collection
      const m = request.kind === 'EXPORT_MASTER_BY_GUID'
        ? this.masters.find((x) => x.type === request.params.type && FakeTally.masterGuid(x) === request.params.guid)
        : this.masters.find((x) => x.name.toLowerCase() === String(request.params.name).toLowerCase());
      const xml = (s: string) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;');
      return this.envelope(m ? `<${m.type} NAME="${xml(m.name).replace(/"/g, '&quot;')}">${Object.entries(m.fields).map(([t, v]) => `<${t}>${xml(v)}</${t}>`).join('')}<GUID>${FakeTally.masterGuid(m)}</GUID><MASTERID>${m.masterId}</MASTERID><ALTERID>${m.alterId}</ALTERID></${m.type}>` : '', null);
    }
    const live = this.open();
    const found =
      request.kind === 'EXPORT_VOUCHER_BY_MASTERID' ? live.filter((x) => x.masterId === request.params.masterId)
      : request.kind === 'EXPORT_VOUCHER_BY_NUMBER' ? live.filter((x) => x.type === request.params.voucherType && x.number === request.params.number)
      // By its party's ledger (Tally's index): only the vouchers with a line on that ledger, then by the id or the reference asked. A
      // cancelled voucher has no ledger lines, so it is never there (step 4-4 T0, 7 Dec 2026, TALLY-DATA-CHECK 6i). The id OR the reference,
      // as the connector's template asks ($MasterID = id OR $RemoteGUID = ref): a second voucher with our reference shows too (7-1c)
      // By its voucher type's index (0.2.0 step 5-5): only that type's vouchers, then by the id or the reference asked
      : request.kind === 'EXPORT_VOUCHER_BY_TYPE' ? live.filter((x) => !this.byTypeBlind && x.type.toLowerCase() === String(request.params.voucherType).toLowerCase() && ((request.params.masterId != null && x.masterId === request.params.masterId) || (!!request.params.remoteId && x.remoteId === request.params.remoteId)))
      : request.kind === 'EXPORT_VOUCHER_BY_LEDGER' ? live.filter((x) => !x.cancelled && parseVoucher(x.xml).ledgers.some((l) => l.ledger.toLowerCase() === String(request.params.ledger).toLowerCase()) && ((request.params.masterId != null && x.masterId === request.params.masterId) || (!!request.params.remoteId && x.remoteId === request.params.remoteId)))
      : live.filter((x) => !!x.remoteId && x.remoteId === request.params.remoteId);
    // The known vouchers asked for beside it, in the same collection
    const also = live.filter((x) => ((request.params.witness ?? []) as number[]).includes(x.masterId) && !found.includes(x));
    // FETCH * was the old read-back list only (TALLY-DATA-CHECK 6c): a look-up, by the ledger too since 7-1c, comes as asked by name
    const body = [...found, ...also].map((v) => this.wholeAsRead(v, step === 'READ_BACK' && (request.kind === 'EXPORT_VOUCHER_BY_MASTERID' || request.kind === 'EXPORT_VOUCHER_BY_LEDGER' || request.kind === 'EXPORT_VOUCHER_BY_TYPE'))).join('');
    return this.envelope(this.limited && request.kind === 'EXPORT_VOUCHER_BY_REMOTEID' ? body.replace(FakeTally.LAW, '') : body, null);
  }

  /** A master's light row (Name, GUID, MasterId, AlterId, Parent; a unit's decimals) as TallyPrime writes it: MASTERID with a space before it. */
  private lightMaster(m: { type: string; name: string; masterId: number; alterId: number; fields: Record<string, string> }): string {
    const esc = (s: string) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/"/g, '&quot;');
    const parent = m.type === 'UNIT' ? '' : `<PARENT>${esc(m.fields.PARENT ?? '')}</PARENT>`;
    const decimals = m.type === 'UNIT' ? `<DECIMALPLACES> ${m.fields.DECIMALPLACES ?? '0'}</DECIMALPLACES>` : '';
    return `<${m.type} NAME="${esc(m.name)}" RESERVEDNAME=""><GUID>${FakeTally.masterGuid(m)}</GUID>${parent}<ALTERID> ${m.alterId}</ALTERID><MASTERID> ${m.masterId}</MASTERID>${decimals}<LANGUAGENAME.LIST><NAME.LIST TYPE="String"><NAME>${esc(m.name)}</NAME></NAME.LIST></LANGUAGENAME.LIST></${m.type}>`;
  }

  /** Someone renames a ledger or item directly in Tally: the same id, the next change number. */
  renameMaster(name: string, to: string) {
    const m = this.masters.find((x) => x.name === name)!;
    m.name = to;
    m.alterId = ++this.masterAlter;
  }

  /** What a collection holds: the vouchers of the open period that are not deleted. */
  private open(): FakeVoucher[] {
    return this.vouchers.filter((x) => !x.deleted && !x.hidden && (!this.period || (parseVoucher(x.xml).date >= this.period.from && parseVoucher(x.xml).date <= this.period.to)));
  }

  /** A master's GUID as this Tally gives it. */
  static masterGuid(m: { masterId: number }): string {
    return `tally-master-${m.masterId}`;
  }

  typeNames(): string[] {
    return [...new Set([...this.types.map((t) => t.name), ...this.vouchers.map((v) => v.type), 'Contra', 'Receipt'])];
  }

  /** The vouchers a read request asks for, and whether whole. */
  private listed(kind: string, params: any): { rows: FakeVoucher[]; whole: boolean } {
    const live = this.open();
    const dateOf = (v: FakeVoucher) => parseVoucher(v.xml).date;
    switch (kind) {
      case 'EXPORT_ALTERED_WINDOW':
        return { rows: live.filter((v) => v.alterId > Number(params.after) && v.alterId <= Number(params.upTo)), whole: !!params.full };
      case 'EXPORT_VOUCHERS_BY_MASTERIDS':
        return { rows: live.filter((v) => (params.ids as number[]).includes(v.masterId)), whole: true };
      case 'EXPORT_LIST_BY_TYPE':
        return { rows: live.filter((v) => v.type.toLowerCase() === String(params.voucherType).toLowerCase() && (!params.month || dateOf(v).startsWith(params.month))), whole: false };
      default:
        return { rows: [], whole: false };
    }
  }

  /** What the connector would upload for a read request, as Tally exports it. */
  exportFor(kind: string, params: any, company = this.company): string {
    return this.partsFor(kind, params, Number.MAX_SAFE_INTEGER, company)[0];
  }

  /** The same, cut into parts of at most `rows` vouchers, each with the envelope's head, so each parses alone. */
  partsFor(kind: string, params: any, rows: number, company = this.company): string[] {
    this.asked.push(kind);
    const failed = this.failing();
    if (failed) return [failed];
    if (kind === 'EXPORT_VOUCHER_TYPES') {
      return [this.envelope(
        this.typeNames().map((name) => {
          const t = this.types.find((x) => x.name === name);
          return `<VOUCHERTYPE NAME="${name}"><PARENT>${t?.parent ?? ''}</PARENT>${t?.active === undefined ? '' : `<ISACTIVE>${t.active ? 'Yes' : 'No'}</ISACTIVE>`}<NUMBERINGMETHOD>Default</NUMBERINGMETHOD><VOUCHERNUMBERSERIES.LIST><NAME>Default</NAME><NUMBERINGMETHOD>${this.methodOf(name)}</NUMBERINGMETHOD><PREVENTDUPLICATES>${t?.preventDuplicates === false ? 'No' : 'Yes'}</PREVENTDUPLICATES></VOUCHERNUMBERSERIES.LIST></VOUCHERTYPE>`;
        }).join(''), company)];
    }
    if (kind === 'EXPORT_MASTERS') {
      return [this.envelope(this.masterList.map((m) => `<${m.type} NAME="${m.name}">${m.parent ? `<PARENT>${m.parent}</PARENT>` : ''}${m.decimals != null ? `<DECIMALPLACES> ${m.decimals}</DECIMALPLACES>` : ''}</${m.type}>`).join(''), company)];
    }
    // 0.2.0 step 5-5, in the shapes the local TallyPrime answered on 9 Dec 2026 (TALLY-DATA-CHECK 6k, test/fixtures/t0-5-5): the masters of
    // one type changed in a window of the master counter; a ledger or group by its name; one ledger's opening and closing balance
    if (kind === 'EXPORT_MASTERS_ALTERED') {
      const rows = this.masters.filter((m) => m.type === params.type && m.alterId > Number(params.after) && m.alterId <= Number(params.upTo));
      return [this.envelope(rows.map((m) => this.lightMaster(m)).join(''), company)];
    }
    if (kind === 'EXPORT_MASTER_BY_NAME') {
      const m = this.masters.find((x) => x.type === params.type && x.name.toLowerCase() === String(params.name).toLowerCase());
      return [this.envelope(m ? this.lightMaster(m) : '', company)];
    }
    if (kind === 'EXPORT_LEDGER_BALANCE') {
      const m = this.masters.find((x) => x.type === 'LEDGER' && x.name.toLowerCase() === String(params.name).toLowerCase());
      const key = m?.name ?? [...this.books().ledgers.keys()].find((n) => n.toLowerCase() === String(params.name).toLowerCase());
      if (!key) return [this.envelope('', company)];
      // Tally's XML signs a debit negative; the books here keep a debit positive
      const sign = (n: number) => (n ? (-n).toFixed(2) : '');
      const opening = this.openingLedgers.get(key) ?? 0;
      const closing = this.books().ledgers.get(key) ?? opening;
      const esc = (s: string) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/"/g, '&quot;');
      return [this.envelope(`<LEDGER NAME="${esc(key)}" RESERVEDNAME=""><GUID>${m ? FakeTally.masterGuid(m) : `tally-ledger-${esc(key)}`}</GUID><PARENT>${esc(m?.fields.PARENT ?? 'Sundry Debtors')}</PARENT>${m ? `<MASTERID> ${m.masterId}</MASTERID>` : ''}<OPENINGBALANCE>${sign(opening)}</OPENINGBALANCE><CLOSINGBALANCE>${sign(closing)}</CLOSINGBALANCE><LANGUAGENAME.LIST><NAME.LIST TYPE="String"><NAME>${esc(key)}</NAME></NAME.LIST></LANGUAGENAME.LIST></LEDGER>`, company)];
    }
    const l = this.listed(kind, params);
    const out: string[] = [];
    for (let i = 0; i === 0 || i < l.rows.length; i += rows) out.push(this.envelope(l.rows.slice(i, i + rows).map((v) => (l.whole ? this.wholeAsRead(v, true) : this.light(v))).join(''), company));
    return out;
  }

  /** Closing balances (debit positive) and quantities: the opening plus every live voucher. */
  books() {
    const ledgers = new Map(this.openingLedgers);
    const stock = new Map(this.openingStock);
    for (const v of this.vouchers.filter((x) => !x.deleted && !x.cancelled && !x.optional)) {
      const p = parseVoucher(v.xml);
      for (const l of p.ledgers) ledgers.set(l.ledger, Math.round(((ledgers.get(l.ledger) ?? 0) - l.amount) * 100) / 100);
      for (const s of p.stock) stock.set(s.item, Math.round(((stock.get(s.item) ?? 0) + s.qty) * 1000) / 1000);
    }
    return { ledgers, stock };
  }

  /** A ledger or item Tally holds already. */
  holdMaster(type: string, name: string, fields: Record<string, string> = {}) {
    this.masters.push({ type, name, masterId: this.next++, alterId: ++this.masterAlter, fields });
  }

  /** Someone edits a ledger or item directly in Tally. */
  editMaster(name: string, field: string, value: string) {
    const m = this.masters.find((x) => x.name === name)!;
    m.fields[field] = value;
    m.alterId = ++this.masterAlter;
  }

  /** Someone edits a voucher directly in Tally: every `from` in it becomes `to`. */
  edit(masterId: number, from: string, to: string) {
    const v = this.vouchers.find((x) => x.masterId === masterId)!;
    v.xml = v.xml.split(from).join(to);
    v.alterId = ++this.alter;
    v.number = parseVoucher(v.xml).number ?? v.number;
    return v;
  }

  /** Someone deletes a voucher directly in Tally: the counter moves, and no voucher shows it. */
  delete(masterId: number) {
    this.vouchers.find((x) => x.masterId === masterId)!.deleted = true;
    this.alter++;
  }

  /** Someone cancels a voucher directly in Tally: it stays, with its number and no entries. */
  cancel(masterId: number) {
    const v = this.vouchers.find((x) => x.masterId === masterId)!;
    v.cancelled = true;
    v.alterId = ++this.alter;
  }

  /** An entry made only in Tally: no ERP reference. Ledgers only. */
  direct(type: string, date: string, number: string | null, lines: [string, number, boolean][], marks: { optional?: boolean; postDated?: boolean; remoteId?: string } = {}) {
    const ledgers = lines.map(([n, a, party]) => `<ALLLEDGERENTRIES.LIST><LEDGERNAME>${n}</LEDGERNAME><ISDEEMEDPOSITIVE>${a < 0 ? 'Yes' : 'No'}</ISDEEMEDPOSITIVE><ISPARTYLEDGER>${party ? 'Yes' : 'No'}</ISPARTYLEDGER><AMOUNT>${a.toFixed(2)}</AMOUNT></ALLLEDGERENTRIES.LIST>`).join('');
    const xml = `<VOUCHER VCHTYPE="${type}" ACTION="Create"><DATE>${date.replace(/-/g, '')}</DATE><VOUCHERTYPENAME>${type}</VOUCHERTYPENAME>${number ? `<VOUCHERNUMBER>${number}</VOUCHERNUMBER>` : ''}<NARRATION>Entered in Tally</NARRATION>${ledgers}</VOUCHER>`;
    const v: FakeVoucher = { masterId: this.next++, alterId: ++this.alter, remoteId: marks.remoteId ?? null, xml, cancelled: false, deleted: false, number, type, optional: marks.optional, postDated: marks.postDated };
    this.vouchers.push(v);
    return v;
  }

  /** Someone copies a voucher in Tally ("duplicate voucher"), its reference with it (E24). */
  copy(masterId: number, number: string) {
    const from = this.vouchers.find((x) => x.masterId === masterId)!;
    const xml = from.xml.replace(/<VOUCHERNUMBER>[^<]*<\/VOUCHERNUMBER>/, `<VOUCHERNUMBER>${number}</VOUCHERNUMBER>`);
    const v: FakeVoucher = { ...from, masterId: this.next++, alterId: ++this.alter, xml, number };
    this.vouchers.push(v);
    return v;
  }

  /** A backup is taken; restoring it puts everything back as it was, the counters and the next master id too. */
  backup() {
    return { vouchers: this.vouchers.map((v) => ({ ...v })), next: this.next, alter: this.alter, masterAlter: this.masterAlter, masters: [...this.masters] };
  }

  restore(b: ReturnType<FakeTally['backup']>) {
    this.vouchers = b.vouchers.map((v) => ({ ...v }));
    this.next = b.next;
    this.alter = b.alter;
    this.masterAlter = b.masterAlter;
    this.masters = [...b.masters];
  }

  byNumber(number: string) {
    return this.vouchers.find((x) => !x.deleted && x.number === number)!;
  }

  /** Live vouchers carrying a reference: more than one is a document sent twice. */
  holding(reference: string) {
    return this.vouchers.filter((x) => !x.deleted && x.remoteId === reference);
  }
}
