import importlib.util
import json
import unittest
from pathlib import Path


DASHBOARD = Path(__file__).resolve().parents[1] / "dashboard"
spec = importlib.util.spec_from_file_location("dashboard_render", DASHBOARD / "render.py")
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)

STORAGE = "/subscriptions/test/resourceGroups/example/providers/Microsoft.Storage/storageAccounts/storage1"
LB = "/subscriptions/test/resourceGroups/example/providers/Microsoft.Network/loadBalancers/lb1"


class DashboardTest(unittest.TestCase):
    def test_selectors_cover_all_business_panels(self):
        template = json.loads((DASHBOARD / "dashboard.json").read_text(encoding="utf-8"))
        self.assertIsNone(template["id"])
        self.assertEqual(len(template["panels"]), 15)
        variables = {variable["name"]: variable for variable in template["templating"]["list"]}
        self.assertEqual(set(variables), {"storage_resource", "lb_resource"})
        for variable in variables.values():
            self.assertTrue(variable["multi"])
            self.assertFalse(variable["includeAll"])
            self.assertEqual(variable["refresh"], 1)
            self.assertIn("resource_id)", variable["query"]["query"])
        for panel in template["panels"][:12]:
            expression = panel["targets"][0]["expr"]
            selection = "storage_resource" if panel["title"].startswith("Storage") else "lb_resource"
            self.assertIn(f"resource_id=~`${{{selection}:regex}}`", expression)
            self.assertNotIn(f'resource_id=~"${{{selection}:regex}}"', expression)
            self.assertTrue(panel["targets"][0]["legendFormat"].startswith("{{resource_id}} · "))
            self.assertNotIn("rate(", expression)
        for panel in template["panels"][12:]:
            self.assertNotIn("resource_id=~", panel["targets"][0]["expr"])
        self.assertEqual(template["panels"][8]["fieldConfig"]["defaults"]["unit"], "bytes")

    def test_render_preserves_selectors_and_sets_only_deployment_fields(self):
        model = module.render("dashboard-uid", "prom-uid", STORAGE, LB, 4)
        dashboard = model["dashboard"]
        self.assertTrue(model["overwrite"])
        self.assertIsNone(dashboard["id"])
        self.assertEqual((dashboard["uid"], dashboard["version"]), ("dashboard-uid", 4))
        current = {var["name"]: var["current"]["value"] for var in dashboard["templating"]["list"]}
        self.assertEqual(current, {"storage_resource": STORAGE, "lb_resource": LB})
        self.assertTrue(all(panel["datasource"]["uid"] == "prom-uid" for panel in dashboard["panels"]))
        self.assertTrue(all(var["datasource"]["uid"] == "prom-uid" for var in dashboard["templating"]["list"]))
        self.assertNotIn("storage1", json.dumps(dashboard["panels"]))

    def test_rejects_resource_type_mismatch(self):
        with self.assertRaisesRegex(ValueError, "storage_resource"):
            module.render("dashboard", "prom", LB, STORAGE, 4)


if __name__ == "__main__":
    unittest.main()
