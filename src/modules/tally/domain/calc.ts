// Line and order arithmetic, ported from the demo's lib/calc.ts so the voucher is checked against the same rules that made
// the document. Tally rounds the decimal value, so an exact half paisa goes up (175.80 × 2.5% = 4.395 → 4.40): rounding the
// value to 12 significant digits first matches Tally on every sampled invoice.

export const round2 = (n: number) => Math.round(Number((n * 100).toPrecision(12))) / 100;
export const round3 = (n: number) => Math.round(Number((n * 1000).toPrecision(12))) / 1000;

export const round4 = (n: number) => Math.round(Number((n * 10_000).toPrecision(12))) / 10_000;

/** Equal to the paisa: what the pre-flight check means by "matches". */
export const near = (a: number, b: number) => Math.abs(a - b) < 0.005;

export interface LineAmounts {
  taxableAmount: number;
  cgstAmount: number;
  sgstAmount: number;
  igstAmount: number;
  lineTotal: number;
}

export function lineAmounts(quantity: number, unitPrice: number, gstRate: number, interState = false): LineAmounts {
  const taxableAmount = round2(quantity * unitPrice);
  if (interState) {
    const igstAmount = round2((taxableAmount * gstRate) / 100);
    return { taxableAmount, cgstAmount: 0, sgstAmount: 0, igstAmount, lineTotal: round2(taxableAmount + igstAmount) };
  }
  const cgstAmount = round2((taxableAmount * gstRate) / 200);
  const sgstAmount = round2((taxableAmount * gstRate) / 200);
  return { taxableAmount, cgstAmount, sgstAmount, igstAmount: 0, lineTotal: round2(taxableAmount + cgstAmount + sgstAmount) };
}

export interface OrderTotals {
  subtotal: number;
  cgstAmount: number;
  sgstAmount: number;
  igstAmount: number;
  /** Freight's value, posted to the company's freight ledger; taxed at 18%, SAC 9965 (0.2.0 D2-52). */
  extraCharges: number;
  /** Freight's GST (freightAmounts): inside grandTotal and posted on the CGST, SGST or IGST ledger, never in cgstAmount and the rest */
  freightGst: LineAmounts;
  /** The invoice-level discount, after tax: its own negative line before the round-off. */
  discountAmount: number;
  roundOff: number;
  grandTotal: number;
}

/** Freight's GST rate and SAC (0.2.0 D2-52, the accountant's decision): the same in order-sales, compliance and the web. */
export const FREIGHT_GST_RATE = 18;
export const FREIGHT_SAC = '9965';

/**
 * Freight as its own taxed line (0.2.0 D2-52): 18% whatever the goods' rate, CGST 9% + SGST 9% within the state or IGST 18%
 * across, rounded as a goods line is, so the voucher's tax matches the invoice's to the paisa.
 */
export const freightAmounts = (freight: number, interState: boolean): LineAmounts => lineAmounts(1, round2(freight), FREIGHT_GST_RATE, interState);

/**
 * Sums line amounts and rounds the payable to the nearest rupee (Tally "ROUNDED OFF"). The discount comes after tax. Freight comes
 * with its GST at 18% (freightAmounts), across states when `interState`; a document with no freight is the same either way.
 */
export function orderTotals(lines: LineAmounts[], extraCharges = 0, discountAmount = 0, interState = false): OrderTotals {
  const sum = (f: (l: LineAmounts) => number) => round2(lines.reduce((s, l) => s + f(l), 0));
  const subtotal = sum((l) => l.taxableAmount);
  const cgstAmount = sum((l) => l.cgstAmount);
  const sgstAmount = sum((l) => l.sgstAmount);
  const igstAmount = sum((l) => l.igstAmount);
  const freightGst = freightAmounts(extraCharges, interState);
  const raw = round2(subtotal + cgstAmount + sgstAmount + igstAmount + freightGst.lineTotal - discountAmount);
  const grandTotal = Math.round(raw);
  return {
    subtotal, cgstAmount, sgstAmount, igstAmount, extraCharges: freightGst.taxableAmount, freightGst, discountAmount: round2(discountAmount), roundOff: round2(grandTotal - raw), grandTotal,
  };
}

/**
 * The same totals with the round-off a document was given, not the one to its own nearest rupee: one of several invoices of an order
 * (one per godown), or a credit note against one. The order's total was rounded once and the invoices' whole rupees add up to it, so one
 * of them may be rounded by more than half a rupee, and the note that finishes it takes exactly what is left. Nothing else changes.
 */
export const withRoundOff = (t: OrderTotals, roundOff: number): OrderTotals => ({ ...t, roundOff: round2(roundOff), grandTotal: round2(t.grandTotal - t.roundOff + roundOff) });
