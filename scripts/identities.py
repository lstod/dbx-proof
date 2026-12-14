"""Create the test identities: workspace service principals with OAuth secrets, one CLI profile each.

Secrets go straight into ~/.databrickscfg (mode 600) and are never printed. Re-running keeps existing
profiles and only fills in what's missing. Prints each identity's role and application id.
"""

from __future__ import annotations

import configparser
import json
import os
from pathlib import Path

from databricks.sdk.service import iam, sql as dbsql

from dbx.ws import OWNER, client, warehouse_id

CFG = Path.home() / ".databrickscfg"
ROOT = Path(__file__).resolve().parent.parent

# role -> (display name, profile)
IDENTITIES = {
    "partner": ("dbx-proof-partner", "liam-free-sp"),
    "consultant": ("dbx-proof-consultant", "liam-free-sp-consultant"),
    "nocaller": ("dbx-proof-nocaller", "liam-free-sp-nocaller"),
}


def ensure_sp(display_name: str) -> iam.ServicePrincipal:
    w = client()
    found = list(w.service_principals.list(filter=f'displayName eq "{display_name}"'))
    sp = found[0] if found else w.service_principals.create(display_name=display_name, active=True)
    w.service_principals.patch(
        sp.id,
        operations=[iam.Patch(op=iam.PatchOp.ADD, path="entitlements",
                              value=[{"value": "databricks-sql-access"}, {"value": "workspace-access"}])],
        schemas=[iam.PatchSchema.URN_IETF_PARAMS_SCIM_API_MESSAGES_2_0_PATCH_OP],
    )
    return sp


def ensure_profile(profile: str, sp: iam.ServicePrincipal) -> None:
    cfg = configparser.ConfigParser()
    cfg.read(CFG)
    if cfg.has_section(profile) and cfg[profile].get("client_id") == sp.application_id:
        return
    secret = client().service_principal_secrets_proxy.create(sp.id)
    cfg[profile] = {"host": cfg[OWNER]["host"], "client_id": sp.application_id, "client_secret": secret.secret}
    with open(CFG, "w") as f:
        cfg.write(f)
    os.chmod(CFG, 0o600)


def main() -> None:
    w = client()
    acl = []
    out = {}
    for role, (name, profile) in IDENTITIES.items():
        sp = ensure_sp(name)
        ensure_profile(profile, sp)
        acl.append(dbsql.WarehouseAccessControlRequest(service_principal_name=sp.application_id,
                                                       permission_level=dbsql.WarehousePermissionLevel.CAN_USE))
        out[role] = {"display_name": name, "application_id": sp.application_id, "profile": profile}
    w.warehouses.update_permissions(warehouse_id(), access_control_list=acl)
    (ROOT / "evidence").mkdir(exist_ok=True)
    (ROOT / "evidence" / "identities.json").write_text(json.dumps(out, indent=2) + "\n")
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
