"""Render the dashboard template with deployment-specific Grafana identifiers."""

import argparse
import json
import re
from pathlib import Path


TEMPLATE = Path(__file__).with_name("dashboard.json")


def render(uid, datasource_uid, storage_resource, lb_resource, version):
    if not uid or not datasource_uid or version < 1:
        raise ValueError("A dashboard UID, datasource UID and positive version are required")
    resources = {
        "storage_resource": ("Microsoft.Storage/storageAccounts", storage_resource),
        "lb_resource": ("Microsoft.Network/loadBalancers", lb_resource),
    }
    dashboard = json.loads(TEMPLATE.read_text(encoding="utf-8"))
    dashboard["uid"] = uid
    dashboard["version"] = version
    dashboard["id"] = None
    for variable in dashboard["templating"]["list"]:
        resource_type, resource_id = resources[variable["name"]]
        if not re.fullmatch(
            rf"/subscriptions/[^/]+/resourceGroups/[^/]+/providers/{resource_type}/[^/]+",
            resource_id, re.IGNORECASE,
        ):
            raise ValueError(f"{variable['name']} must be a full {resource_type} ARM ID")
        variable["datasource"]["uid"] = datasource_uid
        variable["current"] = {"text": resource_id.rsplit("/", 1)[-1], "value": resource_id}
    for panel in dashboard["panels"]:
        panel["datasource"]["uid"] = datasource_uid
    return {"dashboard": dashboard, "overwrite": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--uid", required=True)
    parser.add_argument("--datasource-uid", required=True)
    parser.add_argument("--storage-resource", required=True)
    parser.add_argument("--lb-resource", required=True)
    parser.add_argument("--version", required=True, type=int)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    model = render(
        args.uid, args.datasource_uid, args.storage_resource, args.lb_resource,
        args.version,
    )
    args.output.write_text(json.dumps(model, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
