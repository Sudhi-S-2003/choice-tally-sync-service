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
  /** Freight, untaxed, posted to the company's carriage ledger. */
  extraCharges: number;
  /** The invoice-level discount, after tax: its own negative line before the round-off. */
  discountAmount: number;
  roundOff: number;
  grandTotal: number;
}

/** Sums line amounts and rounds the payable to the nearest rupee (Tally "ROUNDED OFF"). The discount comes after tax. */
export function orderTotals(lines: LineAmounts[], extraCharges = 0, discountAmount = 0): OrderTotals {
  const sum = (f: (l: LineAmounts) => number) => round2(lines.reduce((s, l) => s + f(l), 0));
  const subtotal = sum((l) => l.taxableAmount);
  const cgstAmount = sum((l) => l.cgstAmount);
  const sgstAmount = sum((l) => l.sgstAmount);
  const igstAmount = sum((l) => l.igstAmount);
  const raw = round2(subtotal + cgstAmount + sgstAmount + igstAmount + extraCharges - discountAmount);
  const grandTotal = Math.round(raw);
  return {
    subtotal, cgstAmount, sgstAmount, igstAmount, extraCharges: round2(extraCharges), discountAmount: round2(discountAmount), roundOff: round2(grandTotal - raw), grandTotal,
  };
}
