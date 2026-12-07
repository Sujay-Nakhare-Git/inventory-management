# Release Notes

## v4.0.0 - 2026-12-07

### Alteration Billing
- Added Alteration Bill to the sidebar for recording one or more alteration descriptions and prices.
- Alteration bills capture customer name, 10-digit phone number, and payment method, and use the existing bill numbering and printable receipt formats.
- Alteration bills do not change product inventory and do not support product refunds or exchanges.
- Added an Admin Alteration Summary with month-wise and all-time bill counts and income, plus bill history.
- Included alteration income in Dashboard, Daily Summary, Profit & Loss, Sales Summary, and sales CSV exports. Alteration services have no product cost; related business costs can be tracked as expenses.
- Added separate staff permissions for Alteration Bill and Alteration Summary.

### Billing and Item Price Lookup
- Bills History now labels the amount before discounts as **Total before discount**, including itemised discounts in that amount. The Discount column includes itemised and additional bill-level discounts.
- Item Price Lookup now shows historical sold prices and recorded item discounts for the searched SKU and its linked size variants, including exchange replacements.

### Compatibility
- Existing sales, rental, refund, exchange, and inventory workflows remain available.
- Existing bills retain their current records and numbering.

## v3.0.0 - 2026-08-21

### Rentals
- Added a dedicated Rentals tab in Create New Bill.
- Rental bills capture:
  - Customer name and phone number
  - Number of rental days
  - Daily rent amount
  - Refundable deposit amount
- Rental charges are calculated as `Number of Days × Daily Rent`.
- Total payable is calculated as `Rental Charges + Refundable Deposit`.
- Rental bills are available in bill history with rental-specific details and totals.

### Deposit Returns
- Added a one-time Return Deposit action for rental bills.
- Deposit returns are recorded in the refund history with the return timestamp.
- Added a dedicated printable deposit-return receipt showing:
  - Rental date
  - Deposit return date
  - Number of rental days
  - Daily rent and rental charges
  - Deposit paid, deposit returned, and net rental amount

### Compatibility
- Existing Sales billing, inventory deduction, refunds, and exchanges remain unchanged.
- Existing rental records continue to work with a default rental duration of one day.

## v2.0.0 - 2026-07-13

### Security
- Added Admin auto-logout after 20 minutes of inactivity.
- Admin login now requires password plus either:
  - fingerprint verification (WebAuthn-capable browser), or
  - Admin PIN.

### Reporting
- Daily Summary now shows:
  - Profit % (Without Expense)
  - Profit % (Including Expense)
- Profit & Loss now shows:
  - Profit % (Without Expense)
  - Profit % (Including Expense)

### Notes
- Fingerprint verification is browser/device dependent.
- PIN remains available as fallback (Default value set to 1234).

## v1.9.0 - 2026-06-15
- Modularized routing and shared core architecture.
- Refined Bill History vs bill detail access behavior.
