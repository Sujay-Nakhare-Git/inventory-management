import csv
import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from flask import template_rendered
from werkzeug.datastructures import MultiDict

import core
from app import app


class AlterationTests(unittest.TestCase):
    def setUp(self):
        temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(temp_dir.cleanup)
        database_patch = patch.object(core, "DATABASE", str(Path(temp_dir.name) / "test.db"))
        database_patch.start()
        self.addCleanup(database_patch.stop)
        self.user = {
            "id": 1, "username": "tester", "is_superadmin": False,
            "permissions": set(core.ALL_PERMISSION_KEYS),
        }
        user_patch = patch("core.get_current_user", side_effect=lambda: self.user)
        user_patch.start()
        self.addCleanup(user_patch.stop)
        with app.app_context():
            core.init_db()
            db = core.get_db()
            db.execute(
                "INSERT INTO products (id, name, cost_price, selling_price, quantity) "
                "VALUES (1, 'Test product', 40, 100, 5)"
            )
            db.commit()
        self.client = app.test_client()

    def payload(self):
        return MultiDict([
            ("customer_name", "Test Customer"), ("customer_phone", "0123456789"),
            ("description", "Shorten sleeves"), ("price", "150.50"),
            ("description", "Adjust waist"), ("price", "125"),
            ("payment_method", "UPI"),
        ])

    def create_bill(self):
        response = self.client.post("/alteration-bill", data=self.payload())
        self.assertEqual(response.status_code, 302)
        return int(response.location.rsplit("/", 1)[-1])

    def context(self, path, **query):
        captured = {}

        def capture(sender, template, context, **extra):
            captured.update(context)

        with template_rendered.connected_to(capture, app):
            response = self.client.get(path, query_string=query)
        self.assertEqual(response.status_code, 200, response.get_data(as_text=True))
        return response, captured

    def test_creates_multi_line_bill_and_shared_receipts_without_stock_changes(self):
        bill_id = self.create_bill()
        with app.app_context():
            db = core.get_db()
            bill = db.execute("SELECT * FROM bills WHERE id = ?", (bill_id,)).fetchone()
            self.assertEqual(bill["bill_type"], "alteration")
            self.assertEqual(bill["bill_number"], "G001")
            self.assertEqual(bill["subtotal"], 275.50)
            self.assertEqual(bill["total"], 275.50)
            self.assertEqual(core.parse_bill_payment_breakdown(bill), [{"method": "UPI", "amount": 275.50}])
            self.assertEqual(db.execute("SELECT quantity FROM products").fetchone()[0], 5)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM bill_items").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM alteration_items").fetchone()[0], 2)
            self.assertEqual(db.execute("SELECT phone FROM customers").fetchone()[0], "0123456789")
        for path in (f"/bills/{bill_id}", f"/bills/{bill_id}/thermal"):
            with self.subTest(path=path):
                response = self.client.get(path)
                self.assertEqual(response.status_code, 200)
                html = response.get_data(as_text=True)
                for text in ("Alteration Bill", "Shorten sleeves", "Adjust waist", "275.50", "0123456789"):
                    self.assertIn(text, html)
                self.assertNotIn("For exchange keep the tags on", html)
        history = self.client.get("/bills").get_data(as_text=True)
        self.assertIn("Alteration", history)
        self.assertNotIn(f'/refunds/new/{bill_id}', history)

    def test_invalid_input_does_not_save_or_consume_bill_number(self):
        cases = [
            ("customer_name", ""), ("customer_phone", "123"), ("customer_phone", "１２３４５６７８９０"),
            ("payment_method", "Unknown"), ("description", ""),
            ("price", "0"), ("price", "-1"), ("price", "NaN"),
            ("price", "Infinity"), ("price", "invalid"),
        ]
        for key, value in cases:
            with self.subTest(key=key, value=value):
                payload = self.payload()
                payload.setlist(key, [value])
                if key == "price":
                    payload.setlist("description", ["Shorten sleeves"])
                response = self.client.post("/alteration-bill", data=payload)
                self.assertEqual(response.status_code, 400)
        payload = self.payload()
        payload.poplist("description")
        payload.poplist("price")
        self.assertEqual(self.client.post("/alteration-bill", data=payload).status_code, 400)
        with app.app_context():
            self.assertEqual(core.get_db().execute("SELECT COUNT(*) FROM bills").fetchone()[0], 0)
            self.assertEqual(core.get_db().execute("SELECT COUNT(*) FROM alteration_items").fetchone()[0], 0)
        bill_id = self.create_bill()
        with app.app_context():
            self.assertEqual(core.get_db().execute(
                "SELECT bill_number FROM bills WHERE id = ?", (bill_id,)
            ).fetchone()[0], "G001")

    def test_summary_month_filter_and_all_time_totals(self):
        old_bill_id = self.create_bill()
        new_bill_id = self.create_bill()
        with app.app_context():
            db = core.get_db()
            db.execute("UPDATE bills SET created_at = '2026-11-15 12:00:00' WHERE id = ?", (old_bill_id,))
            db.execute("UPDATE bills SET created_at = '2026-12-07 12:00:00' WHERE id = ?", (new_bill_id,))
            db.commit()
        _, context = self.context("/admin/alteration-summary", month="2026-12")
        self.assertEqual(context["totals"]["bill_count"], 2)
        self.assertEqual(context["totals"]["revenue"], 551)
        self.assertEqual([(r["month"], r["revenue"]) for r in context["monthly"]],
                         [("2026-12", 275.50), ("2026-11", 275.50)])
        self.assertEqual([b["id"] for b in context["bills"]], [new_bill_id])
        _, context = self.context("/admin/alteration-summary")
        self.assertEqual(len(context["bills"]), 2)
        response = self.client.get("/admin/alteration-summary?month=invalid")
        self.assertEqual(response.status_code, 302)

    def test_main_reports_include_income_once_without_product_cost_or_quantity(self):
        self.create_bill()
        with patch("routes_inventory.send_whatsapp_bill_message", return_value={"sent": False}):
            response = self.client.post("/api/billing", json={
                "customer_name": "Test Customer", "customer_phone": "0123456789",
                "items": [{"product_id": 1, "quantity": 1}], "payment_method": "Cash",
            })
        self.assertEqual(response.status_code, 200)
        _, dashboard = self.context("/")
        self.assertEqual(dashboard["today_sales"], 375.50)
        self.assertEqual(dashboard["items_sold"], 1)
        self.assertEqual(dashboard["total_bills"], 2)
        _, daily = self.context("/daily-summary")
        self.assertEqual(daily["sales_total"], 375.50)
        self.assertEqual(daily["cogs_total"], 40)
        self.assertEqual(daily["daily_qty_sold"], 1)
        self.assertEqual(next(row["total"] for row in daily["payment_split"]
                              if row["payment_method"] == "UPI"), 275.50)
        _, pl = self.context("/profit-loss")
        self.assertEqual(pl["revenue"], 375.50)
        self.assertEqual(pl["cogs"], 40)
        _, summary = self.context("/admin/sales-summary")
        self.assertEqual(summary["revenue_totals"]["total"], 375.50)
        self.assertEqual(summary["revenue_totals"]["alterations"], 275.50)
        self.assertEqual(sum(r["sold_qty"] for r in summary["sales_breakdown"]), 1)
        export = self.client.get("/export/sales")
        self.assertEqual(export.status_code, 200)
        rows = list(csv.DictReader(io.StringIO(export.get_data(as_text=True))))
        alteration = next(row for row in rows if row["Bill Type"] == "alteration")
        self.assertEqual(float(alteration["Total (₹)"]), 275.50)
        self.assertIn("Shorten sleeves", alteration["Items"])
        self.assertIn("Adjust waist", alteration["Items"])
        self.assertEqual(sum(float(row["Total (₹)"]) for row in rows), 375.50)

    def test_permissions_for_creation_summary_and_printing(self):
        self.user["permissions"] = {"alteration_billing"}
        bill_id = self.create_bill()
        self.assertEqual(self.client.get(f"/bills/{bill_id}").status_code, 200)
        self.assertEqual(self.client.get(f"/bills/{bill_id}/thermal").status_code, 200)
        with app.app_context():
            db = core.get_db()
            sale_id = db.execute(
                "INSERT INTO bills (bill_number, bill_type) VALUES ('G999', 'sale')"
            ).lastrowid
            db.commit()
        for path in (f"/bills/{sale_id}", f"/bills/{sale_id}/thermal"):
            self.assertTrue(self.client.get(path).location.endswith("/no-access"))
        self.assertEqual(self.client.get("/admin/alteration-summary").status_code, 302)
        self.user["permissions"] = {"alteration_summary"}
        self.assertEqual(self.client.get("/admin/alteration-summary").status_code, 200)
        self.assertEqual(self.client.post("/alteration-bill", data=self.payload()).status_code, 302)
        self.assertIn(b"Open Alteration Summary", self.client.get("/admin").data)
        self.user["permissions"] = {"dashboard"}
        self.assertNotIn(b'href="/alteration-bill"', self.client.get("/").data)
        self.assertEqual(self.client.get("/admin/alteration-summary").status_code, 302)

    def test_deleting_alteration_removes_lines_and_revenue_without_stock_changes(self):
        bill_id = self.create_bill()
        response = self.client.post(f"/bills/delete/{bill_id}")
        self.assertEqual(response.status_code, 302)
        with app.app_context():
            db = core.get_db()
            self.assertEqual(db.execute("SELECT COUNT(*) FROM alteration_items").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT quantity FROM products").fetchone()[0], 5)
        _, context = self.context("/admin/alteration-summary")
        self.assertEqual(context["totals"]["revenue"], 0)

    def test_product_refunds_cannot_be_applied_to_alteration_bill(self):
        bill_id = self.create_bill()
        for response in (
            self.client.get(f"/refunds/new/{bill_id}"),
            self.client.post("/refunds/process", data={"bill_id": bill_id}),
        ):
            self.assertEqual(response.status_code, 302)
            self.assertTrue(response.location.endswith(f"/bills/{bill_id}"))


if __name__ == "__main__":
    unittest.main()
