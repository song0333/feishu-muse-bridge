import os
import unittest
from unittest import mock

from feishu_bridge.core import share_owner


class ShareOwnerTest(unittest.TestCase):
    def test_grant_full_access_shape(self):
        with mock.patch.dict(os.environ, {"FEISHU_OWNER_OPEN_ID": "ou_owner"}), \
                mock.patch.object(share_owner, "api_request", return_value={}) as req:
            self.assertTrue(share_owner.grant_owner_full_access("t", "tok1", "bitable"))
        args, kwargs = req.call_args
        self.assertEqual(args[1], "/drive/v1/permissions/tok1/members")
        self.assertEqual(kwargs["params"]["type"], "bitable")
        self.assertEqual(kwargs["body"]["perm"], "full_access")
        self.assertEqual(kwargs["body"]["member_type"], "openid")

    def test_grant_no_owner_or_bad_type(self):
        with mock.patch.dict(os.environ, {"FEISHU_OWNER_OPEN_ID": ""}):
            self.assertFalse(share_owner.grant_owner_full_access("t", "x", "docx"))
        with mock.patch.dict(os.environ, {"FEISHU_OWNER_OPEN_ID": "ou_o"}):
            self.assertFalse(share_owner.grant_owner_full_access("t", "x", "bogus"))

    def test_owner_perm_from_items(self):
        data = {"items": [{"member_id": "ou_owner", "perm": "full_access"}]}
        with mock.patch.dict(os.environ, {"FEISHU_OWNER_OPEN_ID": "ou_owner"}), \
                mock.patch.object(share_owner, "api_request", return_value=data):
            self.assertEqual(share_owner.owner_perm("t", "x", "sheet"), "full_access")


if __name__ == "__main__":
    unittest.main()
