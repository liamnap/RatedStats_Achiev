import unittest
from alt_matching import pvp_only, qualifies


class AltMatchingTests(unittest.TestCase):
    def test_mount_rules(self):
        day = 86_400_000
        pvp = {(41000 + i, day + i) for i in range(11)}
        two = {(2141, day), (2142, 2 * day)}
        self.assertFalse(qualifies(pvp))
        self.assertFalse(qualifies(pvp | {(2141, day)}))
        self.assertFalse(qualifies(two | set(sorted(pvp)[:9])))
        self.assertTrue(qualifies(two | set(sorted(pvp)[:10])))
        self.assertTrue(qualifies(two | {(2143, 3 * day)}))
        self.assertFalse(qualifies(two | {(2143, 2 * day + 1000)}))
        self.assertFalse(qualifies(pvp | {(2536, day), (2537, day)}))

    def test_export(self):
        self.assertEqual(pvp_only({"2141": {}, 15833: {}, "41018": {}}), {"41018": {}})


if __name__ == "__main__":
    unittest.main()
