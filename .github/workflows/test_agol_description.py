import unittest

from agol_description import set_latest_version


class SetLatestVersionTests(unittest.TestCase):
    def test_changes_only_the_number(self):
        page = (
            "<p><strong>Add-in</strong><br />Text</p><p><strong>Latest version:</strong> v{}"
            " (<a href='https://example.com'>what's new</a>)</p><p>ArcGIS Pro 3.5 or later. v0.9.1 needed 3.7.</p>"
        )
        self.assertEqual(set_latest_version(page.format("0.10.0"), "0.11.0"), page.format("0.11.0"))

    def test_accepts_markup_the_online_editor_may_add(self):
        self.assertEqual(
            set_latest_version("<b>Latest Version:&nbsp;</b><span style='x'>0.10.0</span>", "1.0.0"),
            "<b>Latest Version:&nbsp;</b><span style='x'>v1.0.0</span>",
        )

    def test_leaves_a_page_without_one_clear_version_alone(self):
        for page in (None, "", "<p>No version here</p>", "Latest version: v0.9.0 Latest version: v0.9.1"):
            self.assertIsNone(set_latest_version(page, "0.10.0"))

    def test_rejects_a_malformed_version(self):
        with self.assertRaises(ValueError):
            set_latest_version("Latest version: v0.9.0", "0.10.0-dev")


if __name__ == "__main__":
    unittest.main()
