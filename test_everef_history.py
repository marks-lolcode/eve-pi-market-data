"""Unit tests for sweep_history_everef.py (pure helpers only; no network). Run: python3 -m unittest test_everef_history"""
import datetime
import io
import unittest

import sweep_history_everef as S

D = datetime.date


def days(start, n):
    return [start + datetime.timedelta(days=i) for i in range(n)]


class Usable(unittest.TestCase):
    def totals(self):
        t = {d: 50000 for d in days(D(2026, 11, 1), 36)}      # 11-01 .. 12-06
        t[D(2026, 12, 7)] = 6719                              # partial
        t[D(2026, 12, 8)] = 0                                 # not published
        return t

    def test_reference_is_the_median_of_positive_days_before_today(self):
        t = self.totals()
        self.assertEqual(S.reference(t, D(2026, 12, 8)), 50000)
        self.assertEqual(S.reference({}, D(2026, 12, 8)), 0)
        self.assertEqual(S.reference({D(2026, 12, 7): 0}, D(2026, 12, 8)), 0)

    def test_partial_and_unpublished_days_are_not_usable(self):
        u = S.usable_days(self.totals(), D(2026, 12, 8))
        self.assertIn(D(2026, 12, 6), u)
        self.assertNotIn(D(2026, 12, 7), u)
        self.assertNotIn(D(2026, 12, 8), u)

    def test_threshold_is_80_percent_of_the_median(self):
        t = self.totals()
        t[D(2026, 12, 5)] = 40000      # exactly 0.80
        t[D(2026, 12, 4)] = 39999
        u = S.usable_days(t, D(2026, 12, 8))
        self.assertIn(D(2026, 12, 5), u)
        self.assertNotIn(D(2026, 12, 4), u)

    def test_today_and_future_are_never_usable(self):
        t = self.totals()
        t[D(2026, 12, 8)] = 50000
        self.assertNotIn(D(2026, 12, 8), S.usable_days(t, D(2026, 12, 8)))

    def test_no_positive_day_gives_nothing(self):
        self.assertEqual(S.usable_days({D(2026, 12, 7): 0}, D(2026, 12, 8)), set())


class Window(unittest.TestCase):
    def test_window_ends_at_the_newest_usable_day_and_reports_holes(self):
        usable = set(days(D(2026, 11, 1), 36)) - {D(2026, 11, 20)}   # 11-01 .. 12-06 minus one hole
        end, window, missing = S.pick_window(usable, 30)
        self.assertEqual(end, D(2026, 12, 6))
        self.assertEqual(len(window), 30)
        self.assertEqual(window[0], D(2026, 12, 6))
        self.assertEqual(window[-1], D(2026, 11, 7))
        self.assertEqual(missing, [D(2026, 11, 20)])

    def test_empty_set_has_no_window(self):
        self.assertEqual(S.pick_window(set()), (None, [], []))


CSV = ("average,date,highest,lowest,order_count,volume,http_last_modified,region_id,type_id\n"
       "5.5,2026-12-05,6,5,10,1000,2026-12-06T11:00:00Z,10000002,34\n"
       "9.0,2026-12-05,9,9,1,50,2026-12-06T11:00:00Z,10000001,34\n"
       "oops,2026-12-05,9,9,1,50,2026-12-06T11:00:00Z,10000002,35\n"
       "100.0,2026-12-05,100,100,2,7,2026-12-06T11:00:00Z,10000002,36\n")


class Parse(unittest.TestCase):
    def test_only_the_region_is_kept_and_bad_numbers_are_counted(self):
        data, total, bad = S.parse_day(io.StringIO(CSV), "10000002")
        self.assertEqual(data, {34: (5.5, 1000), 36: (100.0, 7)})
        self.assertEqual(total, 4)       # every data row of the file, all regions: this is what totals.json counts
        self.assertEqual(bad, 1)


class Header(unittest.TestCase):
    def test_a_renamed_column_refuses_the_day_instead_of_reading_as_no_trades(self):
        bad = CSV.replace("type_id", "typeID")
        with self.assertRaises(ValueError):
            S.parse_day(io.StringIO(bad), "10000002")

    def test_an_empty_file_refuses_the_day(self):
        with self.assertRaises(ValueError):
            S.parse_day(io.StringIO(""), "10000002")


class Aggregate(unittest.TestCase):
    def test_divisor_is_the_days_loaded_so_a_gap_is_not_a_zero_trade_day(self):
        rows = S.aggregate({D(2026, 12, 1): {34: (4.0, 300)}, D(2026, 12, 2): {34: (6.0, 300)}}, 2)
        self.assertEqual(rows[34][1], 300.0)
    def test_volume_is_the_window_total_over_window_days_and_median_is_over_trading_days(self):
        days_data = {
            D(2026, 12, 1): {34: (4.0, 300), 36: (10.0, 30)},
            D(2026, 12, 2): {34: (6.0, 600)},
            D(2026, 12, 3): {34: (5.0, 0)},
        }
        rows = S.aggregate(days_data, 30)
        self.assertEqual(rows[34], [34, 30.0, 5.0])         # 900 / 30; median(4, 6, 5)
        self.assertEqual(rows[36], [36, 1.0, 10.0])          # 30 / 30

    def test_three_decimals(self):
        rows = S.aggregate({D(2026, 12, 1): {34: (1.0, 1)}}, 30)
        self.assertEqual(rows[34][1], 0.033)


class Carry(unittest.TestCase):
    def test_on_book_types_with_no_window_row_keep_the_previous_price_at_volume_zero(self):
        rows = {34: [34, 30.0, 5.0]}
        previous = {35: [35, 12.5, 77.7], 34: [34, 99, 99]}
        added, none = S.carry_forward(rows, previous, [34, 35, 36])
        self.assertEqual(added, {35: [35, 0, 77.7]})
        self.assertEqual(none, [36])                          # on the book, never published: omitted

    def test_nothing_carried_when_every_type_has_a_row(self):
        self.assertEqual(S.carry_forward({1: [1, 1, 1]}, {}, [1]), ({}, []))


if __name__ == "__main__":
    unittest.main()
