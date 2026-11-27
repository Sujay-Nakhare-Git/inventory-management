import sqlite3
import unittest
from unittest.mock import patch

from flask import template_rendered

from app import app


class BillsHistoryTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            CREATE TABLE bills (
                id INTEGER PRIMARY KEY, bill_number TEXT, bill_type TEXT,
                customer_name TEXT, customer_phone TEXT, subtotal REAL,
                discount_amount REAL, tax_amount REAL, total REAL,
                payment_method TEXT, created_at TEXT
            );
            CREATE TABLE bill_items (bill_id INTEGER, discount_amount REAL);
        """)
        db_patch = patch("routes_sales.get_db", return_value=self.db)
        user_patch = patch("core.get_current_user", return_value={
            "id": 1, "username": "tester", "is_superadmin": False,
            "permissions": {"bills"},
        })
        db_patch.start()
        user_patch.start()
        self.addCleanup(db_patch.stop)
        self.addCleanup(user_patch.stop)
        self.addCleanup(self.db.close)
        self.client = app.test_client()

    def add_bill(self, subtotal, item_discounts=(), overall_discount=0,
                 tax=0, bill_type="sale", total=None, created_at="2026-11-27 19:00:00"):
        if total is None:
            total = subtotal - overall_discount + tax
        cursor = self.db.execute(
            "INSERT INTO bills (bill_number, bill_type, customer_name, customer_phone, "
            "subtotal, discount_amount, tax_amount, total, payment_method, created_at) "
            "VALUES ('G001', ?, 'Test Customer', '0123456789', ?, ?, ?, ?, 'Cash', ?)",
            (bill_type, subtotal, overall_discount, tax, total, created_at),
        )
        self.db.executemany(
            "INSERT INTO bill_items (bill_id, discount_amount) VALUES (?, ?)",
            [(cursor.lastrowid, discount) for discount in item_discounts],
        )

    def history(self, **query):
        rendered = {}

        def capture(sender, template, context, **extra):
            rendered.update(context)

        with template_rendered.connected_to(capture, app):
            response = self.client.get("/bills", query_string=query)
        self.assertEqual(response.status_code, 200)
        return response.get_data(as_text=True), rendered["bills"]

    def test_total_before_discount_adds_all_item_discounts(self):
        self.add_bill(1079.75, item_discounts=(70, 25.25, 25))
        html, bills = self.history()
        self.assertEqual(bills[0]["gross_subtotal"], 1200)
        self.assertEqual(bills[0]["subtotal"], 1079.75)
        self.assertEqual(bills[0]["total_discount_amount"], 120.25)
        self.assertIn("<th>Total before discount</th>", html)
        self.assertIn("<td>\u20b91200.00</td>", html)
        self.assertIn("<td>\u20b9120.25</td>", html)

    def test_additional_discount_is_not_added_back_twice(self):
        self.add_bill(1100, item_discounts=(75, 25), overall_discount=50, tax=52.50)
        html, bills = self.history()
        self.assertEqual(bills[0]["gross_subtotal"], 1200)
        self.assertEqual(bills[0]["total_discount_amount"], 150)
        self.assertEqual(bills[0]["total"], 1102.50)
        self.assertIn("<td>\u20b91200.00</td>", html)
        self.assertIn("<td>\u20b9150.00</td>", html)
        self.assertIn("<td>+\u20b952.50</td>", html)
        self.assertIn("<strong>\u20b91102.50</strong>", html)

    def test_bills_without_item_discounts_keep_their_subtotal(self):
        for bill_type, discount, total in (
            ("sale", 0, 1200), ("sale", 100, 1100), ("rental", 0, 1700),
        ):
            with self.subTest(bill_type=bill_type, discount=discount):
                self.db.execute("DELETE FROM bills")
                self.add_bill(1200, overall_discount=discount, bill_type=bill_type, total=total)
                html, bills = self.history()
                self.assertEqual(bills[0]["gross_subtotal"], 1200)
                self.assertEqual(bills[0]["total_discount_amount"], discount)
                self.assertEqual(bills[0]["total"], total)
                self.assertIn("<td>\u20b91200.00</td>", html)

    def test_search_and_month_filter_keep_discounts_per_bill(self):
        self.add_bill(1100, item_discounts=(100,))
        self.add_bill(1900, item_discounts=(100,), created_at="2026-10-27 19:00:00")
        html, bills = self.history(search="0123456789", search_type="phone", month="2026-11")
        self.assertEqual(len(bills), 1)
        self.assertEqual(bills[0]["gross_subtotal"], 1200)
        self.assertEqual(bills[0]["total_discount_amount"], 100)
        self.assertIn("<td>\u20b91200.00</td>", html)


if __name__ == "__main__":
    unittest.main()
