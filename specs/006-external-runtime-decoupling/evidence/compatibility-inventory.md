# Compatibility Inventory

| Legacy surface | Current owner | Migration target | Rollback rule |
|---|---|---|---|
| `external.SetLakeCapabilityEnabled` / `LakeCapabilityEnabled` | process atomic flag | server/session `ExternalRuntime` policy | default runtime preserves current flag behavior |
| `RegisterProvider` / `UnregisterProvider` | process `sync.Map` keyed by table ID | runtime provider registry | explicit runtime wins; adapter delegates only when no scope is supplied |
| `RegisterConnector` / `UnregisterConnector` | process connector factory map | server runtime factory set | old registrations remain usable until deprecation removal |
| `RegisterIdentityProvider` | process identity provider map | Catalog runtime resolver | statement scope pins resolved context before reader creation |
| Catalog/credential profiles | process profile registries | server catalog/credential owner | profile rotation affects later statements only |
| `SetScanDiagnostic` / `LastScanDiagnostic` | process diagnostic map | statement/runtime diagnostic sink | compatibility reads remain redacted and are not authoritative for scoped queries |
| `ExternalBatch` and `scan.ExternalBatch` | two payload/lifecycle types | canonical batch envelope adapters | retain adapters until all readers/consumers use one ownership authority |

Any removal of an adapter requires a separate release note, upgrade/rollback test,
and a product acceptance decision.
