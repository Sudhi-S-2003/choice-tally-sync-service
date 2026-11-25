// A small Tally for the suites, as a real one was measured to behave (choice-doc plans/0.1.0/P4-TALLY-SYNC-PLAN.md section 4a): our
// reference is in REMOTEGUID and the REMOTEID attribute is Tally's own id; a Create with a reference it holds alters that voucher;
// a refused duplicate can answer EXCEPTIONS 1 with no line error; every change takes the next change number, a deletion too; an
// alteration keeps the master id. Not a Tally: enough of one to drive the service's side of the protocol.
import { parseVoucher, parseXml } from '../src/modules/tally/domain/xml';

export interface FakeVoucher {
  masterId: number; alterId: number; remoteId: string | null; xml: string; cancelled: boolean; deleted: boolean; number: string | null; type: string; optional?: boolean; postDated?: boolean;
}

export interface FakeType { name: string; parent?: string; method?: string; preventDuplicates?: boolean }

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
  /** The period open on its screen: a voucher collection holds only its vouchers, whatever is asked for. Null: every date. */
  period: { from: string; to: string } | null = null;
  closed = false;
  loseNext = false;
  locked = false;
  unknownLedger: string | null = null;
  duplicateNext = false;
  /** A refused duplicate says nothing: EXCEPTIONS 1, no line error (fault F3). Off: the older wording, with a line error. */
  silentRefusals = false;
  /** Exports leave our reference out, as if RemoteGUID had not been fetched (the wrong shape of fault F19). */
  withoutReferences = false;
  /** What becomes of the IRN and the e-way bill: kept (as sent), dropped (in no answer), empty in the answer, or another IRN. */
  statutory: 'KEPT' | 'DROPPED' | 'EMPTY' | 'OTHER' = 'KEPT';
  /** The voucher of this id has another GUID. */
  otherGuid: number | null = null;
  /** Look-ups by reference do not fetch the IRN and the e-way bill. */
  limited = false;
  /** An alteration is answered as done, and nothing is changed. */
  ignoresAlter = false;
  /** So many exports are answered with an error instead (STATUS 0 and a line error), as Tally answers a bad request. */
  failExports = 0;
  /** An alteration makes a second voucher instead of changing the one it names. */
  altersCreate = false;
  /** Every export and import asked, by kind: what Tally was made to do. */
  readonly asked: string[] = [];
  /** A Create that carried a reference Tally already held: it altered that voucher, so something in between could be lost. */
  overwrites = 0;
  /** What someone does in Tally after a report, before the next step is made. */
  between: ((step: string) => void) | null = null;
  /** Imports and exports Tally stops on, before (default) or after it has saved the voucher. */
  stopsOn: ((kind: string, xmlOrParams: any) => boolean | 'AFTER') | null = null;

  answer(_step: string, request: any): any {
    this.asked.push(request.kind);
    if (this.closed) return { outcome: 'TALLY_DOWN', agentError: 'Port 9000 refused' };
    const isImport = request.kind === 'IMPORT_VOUCHERS' || request.kind === 'IMPORT_MASTERS';
    const stop = this.stopsOn?.(request.kind, isImport ? request.xml : request.params);
    if (stop === true) return { outcome: 'TALLY_STOPPED', evidence: { processRestarted: true, errorLogGrew: true, errorLine: 'Software Exception c0000005' } };
    const answer = isImport ? this.import(request.xml) : { outcome: 'EXPORTED', exportXml: this.failing() ?? this.export(request) };
    if (stop === 'AFTER') return { outcome: 'TALLY_STOPPED', evidence: { processRestarted: true, errorLogGrew: false, errorLine: null } };
    return answer;
  }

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
    if (this.unknownLedger && p.ledgers.some((l) => l.ledger === this.unknownLedger)) return err(`Ledger '${this.unknownLedger}' does not exist!`);
    if (this.locked) return err('Voucher date is locked for this period');
    const action = node.attrs.ACTION;
    const reference = node.attrs.REMOTEID;
    const live = this.vouchers.filter((x) => !x.deleted);
    const held = live.find((x) => !!x.remoteId && x.remoteId === reference);
    if (action === 'Create' && !held) {
      if (this.duplicateNext || (p.number && live.some((x) => x.type === p.voucherType && x.number === p.number))) {
        this.duplicateNext = false;
        if (this.silentRefusals) return { outcome: 'REPLIED', tallyReply: '<RESPONSE><CREATED>0</CREATED><ALTERED>0</ALTERED><ERRORS>0</ERRORS><EXCEPTIONS>1</EXCEPTIONS></RESPONSE>' };
        return err(`Voucher Number '${p.number}' already exists!`);
      }
      const masterId = this.next++;
      this.vouchers.push({ masterId, alterId: ++this.alter, remoteId: reference, xml: this.kept(inner), cancelled: false, deleted: false, number: p.number, type: p.voucherType });
      if (this.loseNext) {
        this.loseNext = false;
        return { outcome: 'NO_REPLY', agentError: 'No answer within 60 seconds' };
      }
      return { outcome: 'REPLIED', tallyReply: `<RESPONSE><CREATED>1</CREATED><ALTERED>0</ALTERED><ERRORS>0</ERRORS><LASTVCHID>${masterId}</LASTVCHID></RESPONSE>` };
    }
    if (action === 'Create') this.overwrites++;
    if (!held) return err('Voucher does not exist');
    if (action === 'Alter' && this.altersCreate) {
      const masterId = this.next++;
      this.vouchers.push({ ...held, masterId, alterId: ++this.alter, xml: inner });
      return { outcome: 'REPLIED', tallyReply: `<RESPONSE><CREATED>1</CREATED><ALTERED>0</ALTERED><ERRORS>0</ERRORS><LASTVCHID>${masterId}</LASTVCHID></RESPONSE>` };
    }
    if (!(action === 'Alter' && this.ignoresAlter)) {
      if (action === 'Cancel') held.cancelled = true;
      else held.xml = this.kept(inner);
      held.number = p.number ?? held.number;
      held.alterId = ++this.alter;
    }
    return { outcome: 'REPLIED', tallyReply: `<RESPONSE><CREATED>0</CREATED><ALTERED>${action === 'Cancel' ? 0 : 1}</ALTERED><CANCELLED>${action === 'Cancel' ? 1 : 0}</CANCELLED><ERRORS>0</ERRORS><LASTVCHID>${held.masterId}</LASTVCHID></RESPONSE>` };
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
  private whole(v: FakeVoucher) {
    const open = this.empty(v.xml).replace(/\sREMOTEID="[^"]*"/, '').replace(/^<VOUCHER/, `<VOUCHER REMOTEID="tally-own-${v.masterId}"`);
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

  private export(request: any): string {
    if (request.kind === 'EXPORT_MASTER_BY_NAME') {
      const m = this.masters.find((x) => x.name.toLowerCase() === String(request.params.name).toLowerCase());
      const xml = (s: string) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;');
      return this.envelope(m ? `<${m.type} NAME="${xml(m.name).replace(/"/g, '&quot;')}">${Object.entries(m.fields).map(([t, v]) => `<${t}>${xml(v)}</${t}>`).join('')}<MASTERID>${m.masterId}</MASTERID><ALTERID>${m.alterId}</ALTERID></${m.type}>` : '', null);
    }
    const live = this.open();
    const found =
      request.kind === 'EXPORT_VOUCHER_BY_MASTERID' ? live.filter((x) => x.masterId === request.params.masterId)
      : request.kind === 'EXPORT_VOUCHER_BY_NUMBER' ? live.filter((x) => x.type === request.params.voucherType && x.number === request.params.number)
      : request.kind === 'EXPORT_VOUCHER_BY_LEDGER' ? live.filter((x) => (request.params.masterId ? x.masterId === request.params.masterId : x.remoteId === request.params.remoteId))
      : live.filter((x) => !!x.remoteId && x.remoteId === request.params.remoteId);
    // The known vouchers asked for beside it, in the same collection
    const also = live.filter((x) => ((request.params.witness ?? []) as number[]).includes(x.masterId) && !found.includes(x));
    const body = [...found, ...also].map((v) => this.whole(v)).join('');
    return this.envelope(this.limited && request.kind === 'EXPORT_VOUCHER_BY_REMOTEID' ? body.replace(FakeTally.LAW, '') : body, null);
  }

  /** What a collection holds: the vouchers of the open period that are not deleted. */
  private open(): FakeVoucher[] {
    return this.vouchers.filter((x) => !x.deleted && (!this.period || (parseVoucher(x.xml).date >= this.period.from && parseVoucher(x.xml).date <= this.period.to)));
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

  /** What the agent would upload for a read request, as Tally exports it. */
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
          return `<VOUCHERTYPE NAME="${name}"><PARENT>${t?.parent ?? ''}</PARENT><NUMBERINGMETHOD>Default</NUMBERINGMETHOD><VOUCHERNUMBERSERIES.LIST><NAME>Default</NAME><NUMBERINGMETHOD>${t?.method ?? 'Automatic (Manual Override)'}</NUMBERINGMETHOD><PREVENTDUPLICATES>${t?.preventDuplicates === false ? 'No' : 'Yes'}</PREVENTDUPLICATES></VOUCHERNUMBERSERIES.LIST></VOUCHERTYPE>`;
        }).join(''), company)];
    }
    if (kind === 'EXPORT_MASTERS') {
      return [this.envelope(this.masterList.map((m) => `<${m.type} NAME="${m.name}">${m.parent ? `<PARENT>${m.parent}</PARENT>` : ''}${m.decimals != null ? `<DECIMALPLACES> ${m.decimals}</DECIMALPLACES>` : ''}</${m.type}>`).join(''), company)];
    }
    const l = this.listed(kind, params);
    const out: string[] = [];
    for (let i = 0; i === 0 || i < l.rows.length; i += rows) out.push(this.envelope(l.rows.slice(i, i + rows).map((v) => (l.whole ? this.whole(v) : this.light(v))).join(''), company));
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
