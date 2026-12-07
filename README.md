# Inventory Management System

A modern, lightweight **boutique management web application** built with **Python, Flask, SQLite, Jinja2, HTML, CSS, and JavaScript**. The system centralizes day-to-day boutique operations including inventory management, vendor tracking, sales billing, rental billing, refunds, exchanges, expenses, and business reporting.

## Key Features

* 📦 **Inventory Management** — Add, edit, delete, categorize, and filter products by category, size, vendor, and availability.
* **Item Price Lookup** — Under Admin, enter an item code (SKU) to see cost, selling price, and their difference. View profit-on-cost prices at 40%, 50%, 60%, and further 10% steps below the selling price, followed by the exact selling price. It also lists previous sales and exchange replacements of the item and its linked size variants, with any recorded item discount and the per-piece sold price. Click a bill number to open its details (existing bill access permissions apply). Superadmins can grant staff access through the Item Price Lookup permission in Manage Users.
* 🧾 **Sales & Billing** — Generate bills with discounts, taxes, payment methods, automatic bill numbering, and thermal receipt printing. Product search filters instantly as you type, with case-insensitive partial matches across code, name, category, size, and color. New sales and rental bills require a customer phone number containing exactly 10 digits. Bill History shows the total before discounts, including itemised discounts.
* **Alteration Bill** — Use the sidebar to bill multiple alteration descriptions and prices with a customer name, 10-digit phone number, and payment method. Alterations share sales bill numbering and printable receipts without changing stock. Admin's Alteration Summary shows monthly and all-time income and bill history. Income is included in Dashboard, Daily Summary, Profit & Loss, Sales Summary, and sales CSV exports; alteration services have no product cost and related business costs belong in Expenses. Grant staff the Alteration Bill and/or Alteration Summary permissions in Manage Users. Product refunds/exchanges are not available for alteration bills.
* 👗 **Rental Management** — Create rental bills with rental duration, daily rent, refundable deposits, rental charges, and deposit-return receipts.
* 🔄 **Refunds & Exchanges** — Process returns, refunds, and exchanges while automatically restoring inventory.
* 🏪 **Vendor Management** — Manage vendors and view vendor-wise stock, sales, units sold, and gross profit.
* 💰 **Expense Tracking** — Record and analyze business expenses with date-based filtering.
* 📊 **Business Analytics** — Daily summaries, Profit & Loss reporting, sales analysis, category/size performance, and vendor-level reporting.
* 📱 **WhatsApp Integration** — Optional WhatsApp Cloud API integration for automated customer notifications after billing.
* 🔐 **Admin Security** — Password-protected administration with automatic inactivity locking and additional verification using WebAuthn/fingerprint or an admin PIN.
* 🇮🇳 **IST Support** — All application dates and timestamps are normalized to India Standard Time.

## Technology Stack

* **Backend:** Python, Flask
* **Frontend:** Jinja2, HTML, CSS, Vanilla JavaScript
* **Database:** SQLite
* **Deployment:** PythonAnywhere or any compatible Flask hosting environment

## Project Goal

The project is designed to provide a simple, practical, and centralized solution for managing the complete operational workflow of a small boutique — from **stock management and vendor purchases to sales, rentals, returns, expenses, and profitability analysis**.


## Release Notes

### 4.0.0 — 2026-12-07

- Added Alteration Bill for multiple alteration services with individual prices, customer details, payment method, shared bill numbering, and printable receipts.
- Added the Admin Alteration Summary with month-wise and all-time totals and bill history.
- Added alteration income to Dashboard, Daily Summary, Profit & Loss, Sales Summary, and sales CSV exports; alteration bills do not affect stock or product cost.
- Added separate permissions for creating alteration bills and viewing their summary.
- Added historical item and linked-size sold prices to Item Price Lookup, including exchange replacements.
- Updated Bills History to show Total before discount and include itemised discounts in that amount.

### 3.0.0 — 2026-08-21

- Added a complete Rentals billing workflow:
	- New Rentals tab in Create New Bill.
	- Rental customer name and phone number fields.
	- Number of rental days and daily rent amount.
	- Refundable deposit amount.
	- Rental charges calculated as Number of Days × Daily Rent.
	- Total payable calculated as Rental Charges + Refundable Deposit.
- Rental bill details and thermal receipts now show the rental duration, daily rate, rental charges, deposit, and totals.
- Added one-time rental deposit return:
	- Deposit return is recorded with a timestamp and appears in refund history.
	- A separate printable receipt shows the rental date and deposit return date.
	- The receipt includes the rental calculation and net rental amount after returning the deposit.
- Existing Sales billing and inventory workflows remain unchanged.

### 2.0.0 — 2026-07-13

- Security hardening for Admin access:
	- Admin now auto-locks after 20 minutes of inactivity.
	- Admin unlock now requires password plus one additional verification step:
		- Fingerprint (browser WebAuthn flow when available), or
		- Admin PIN.
- Reporting visibility improvements:
	- Daily Summary now shows Profit % (Without Expense) and Profit % (Including Expense) in top summary cards.
	- Profit & Loss now shows the same two Profit % metrics in top summary cards.

### 1.9.0 — 2026-06-15

- Modularized the application codebase: the single large `app.py` was split into focused modules (`core.py`, `routes_inventory.py`, `routes_sales.py`, `routes_admin.py`, `routes_reports.py`) with `app.py` as a thin entry point. No change to behavior or routes.
- Bill viewing access refined: Bill History (`/bills`) remains Admin-protected, while individual bill detail and thermal print pages are accessible directly after a bill is generated (no password prompt).

### 2026-06-12

- Added Vendor management:
	- New Vendors page under Admin to add, edit, and delete vendors.
	- Vendor dropdown when adding/editing products in Inventory.
	- Vendor Sale & Stock Summary page (per-vendor stock value, units sold, sales, and gross profit).
- Reorganized the Admin page into a clean hub of tab/link cards; each component now lives on its own page:
	- Inventory Overview, Sales Summary, Initial Investments, and Tools & Danger Zone (WhatsApp test + Clean All Data).
- Added Inventory filters for Size and Vendor, plus an "Available stock only" checkbox (quantity > 0).
- Normalized all dates and times to IST (Asia/Kolkata):
	- New `istdatetime` and `istdate` template filters.
	- All record timestamps now written in IST regardless of server timezone (fixes UTC times on PythonAnywhere).
	- Added a one-shot migration script (`tools/migrate_utc_to_ist.py`) to shift existing UTC rows to IST.

### 2026-05-25

- Added G-series bill numbering (`G001`) with legacy fallback support.
- Enabled direct thermal print popup immediately after bill generation.
- Added backend WhatsApp Cloud API integration for auto-notifications on bill creation.
- Added Admin Sales Summary:
	- High selling category
	- High selling size
	- Detailed category x size sold report (descending)
- Updated documentation for new environment variables and billing behavior.

## Quick Deploy Checklist

```
1. git clone git@github.com:Sujay-Nakhare-Git/inventory-management.git
2. cd inventory-management
3. python -m venv venv && source venv/bin/activate
4. pip install -r requirements.txt
5. python app.py
→ Open http://127.0.0.1:5000
```


## Overview

Inventory Management System helps manage day-to-day boutique operations in one place:

- Inventory and category management
- Vendor management with per-vendor sale & stock summary
- Billing and bill history
- Alteration billing, receipts, and month-wise/all-time reporting
- Rental billing with refundable deposits and deposit-return receipts
- Auto bill numbering in `G001` format
- Refund and exchange workflow
- Expense tracking
- Daily Summary (admin-only)
- Profit & Loss reporting (admin-only)
- Sales Summary in Admin (top category/size + detailed descending breakdown)
- All dates and times displayed in IST (Asia/Kolkata)

## Tech Stack

- Backend: Python + Flask
- Frontend: Jinja2 templates, HTML, CSS, vanilla JavaScript
- Database: SQLite (`boutique.db`)

## Project Structure

- `app.py` : Main Flask application (routes, business logic, DB initialization)
- `templates/` : Jinja templates for all pages
- `static/` : CSS, JavaScript, logo assets
- `requirements.txt` : Python dependency list
- `boutique.db` : Local SQLite database file (auto-created)

## Features

### Core Operations

- Add, edit, delete products
- Category-wise organization
- Assign products to vendors
- Filter inventory by category, size, vendor, and available stock
- Generate bills with discount/tax/payment method
- Auto-open thermal print window right after bill generation
- Optional backend WhatsApp notification to billed customer (if phone is present and API is configured)
- View bill history and bill details
- Bills History shows **Total before discount** as the stored bill subtotal plus the sum of itemised discounts. The Discount column includes both itemised and additional bill-level discounts.

### Returns Workflow

- Delete bill/sale with stock restoration
- Process refund and exchange
- Track refunds with history

### Admin Area (Password Protected)

- Admin landing page is a hub of tab/link cards to each tool
- Admin login/unlock
- Vendors page (add/edit/delete vendors)
- Vendor Sale & Stock Summary (per-vendor stock value, units sold, sales, gross profit)
- Inventory Overview (totals + counts by category and size)
- Expenses page (with date filtering)
- Profit & Loss dashboard
- Daily Summary page (with date selection and Today quick action)
- Initial Investments page
- Tools & Danger Zone (WhatsApp test, Clean All Data)
- Sales Summary page with:
	- High selling category
	- High selling size
	- Detailed category x size sold report in descending order
- Alteration Summary page with monthly and all-time income and bill history

## Local Setup

### Prerequisites

- Python 3.10+ recommended
- `pip`

### Installation

1. Open terminal in project folder
2. Install dependencies:

```bash
pip install -r requirements.txt
```

### Run the App

```bash
python app.py
```

Open in browser:

- http://127.0.0.1:5000

## Data & Persistence

- App uses SQLite for persistent storage.
- Database file: `boutique.db`
- Tables are auto-created on first run.

## Deploy for Free (PythonAnywhere)

PythonAnywhere is the easiest free option for this Flask + SQLite app.

1. Create a free account on PythonAnywhere
2. Upload this project folder (zip upload or git clone)
3. Create a virtualenv and install requirements
4. Create a new web app (Flask/manual)
5. Configure WSGI to point to `app.py` application object
6. Reload web app

### Recommended Production Environment Variables

Use a fixed secret key in production (instead of random restart-based key):

- `FLASK_SECRET_KEY`

For backend WhatsApp Cloud API sending:

- `WHATSAPP_CLOUD_API_TOKEN`
- `WHATSAPP_PHONE_NUMBER_ID`
- `WHATSAPP_GRAPH_VERSION` (optional, default: `v22.0`)

For incoming WhatsApp messages and delivery status webhooks:

- `WHATSAPP_WEBHOOK_VERIFY_TOKEN` — a private random value you choose
- `WHATSAPP_APP_SECRET` — the App Secret from Meta App Dashboard → App settings → Basic

Configure the WhatsApp webhook in Meta App Dashboard with:

- Callback URL: `https://YOUR_PUBLIC_DOMAIN/webhooks/whatsapp`
- Verify token: the exact value of `WHATSAPP_WEBHOOK_VERIFY_TOKEN`
- Webhook field subscription: `messages` (includes incoming messages and sent-message statuses)

The callback must use public HTTPS; Meta cannot reach a local `127.0.0.1` URL. Valid webhook events are signature-verified and stored in the `whatsapp_webhook_events` SQLite table. The same settings may instead be added as `webhook_verify_token` and `app_secret` in `instance/whatsapp_config.json`; environment variables are preferred in production.

Example value:

- `a-long-random-secret-string`

Notes for WhatsApp Cloud API:

- Messages are sent from backend when a bill is generated and a valid customer phone is available.
- Destination phone numbers are normalized to Indian format (`91XXXXXXXXXX`).
- Your WhatsApp Business sender must be properly configured in Meta for delivery.

### Billing Counter Notes

- Bill references are stored as `bill_number` and shown in `G001` style for new bills.
- Legacy rows without `bill_number` continue to display using `#<id>` fallback.

## Notes

- Keep `debug` disabled in production environments.
- Backup `boutique.db` regularly if used as primary production storage.

## Utilities

### Bulk Attach Product Images By SKU

Use the helper script to scan a folder of images, detect SKU from file name (and optional OCR), and attach each image to the matching inventory product.
Saved image filenames are SKU-based by default in dashed format when possible (example: `CS-001.jpg`).

Run (filename matching only):

```bash
python tools/bulk_attach_images_local.py --folder "/path/to/images"
```

Run with OCR fallback:

```bash
python tools/bulk_attach_images_local.py --folder "/path/to/images" --ocr tesseract
```

Optional flags:

- `--dry-run` to preview changes without writing DB/files.
- `--overwrite` to replace existing product image mappings.
- `--db` to use a custom SQLite DB path.
- `--images-dir` to use a custom destination image folder.

## License

Private project for Gulmohar by Ankita.
