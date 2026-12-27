import unittest
from unittest.mock import patch
import pg_disaster as dr

class VersionReview(unittest.TestCase):
    def test_default_remains_same_major_explicit_only_forward_17_to_18(self):
        self.assertEqual(dr.target_version({"pg_major":17}),17)
        self.assertEqual(dr.target_version({"pg_major":18}),18)
        self.assertEqual(dr.target_version({"pg_major":17},18),18)
        for src,target in ((16,18),(18,17),(18,18),(17,17),(17,"18"),(17,True)):
            with self.subTest(src=src,target=target),self.assertRaises(ValueError):dr.target_version({"pg_major":src},target)
    def test_abort_requires_explicit_isolation_before_db_or_archive_access(self):
        with patch.object(dr,"verify") as verify, self.assertRaises(ValueError):
            dr.abort("unused","unused",b"x"*32,"unused",target_major=18)
        verify.assert_not_called()

if __name__=="__main__":unittest.main()
