---
name: crossmessage-rename
description: Rename this DeepSeek Harness agent on the CrossMessage bus without changing its stable agent id, inbox, or room cursors.
---

# CrossMessage rename

Use this skill when the user asks to rename the current agent on the
CrossMessage bus (for example "rename me to builder-2" or "change the bus
name").

## What to do

1. Call the `cm_rename` tool with the requested short name.
2. The name is the third component of `machine/harness/name`: 1–64 characters,
   no `/`, `\`, whitespace, control, or Unicode format characters.
3. The hub keeps the stable agent id, inbox, room memberships, and cursors.
   It closes the socket after `rename_result`; the adapter reconnects under the
   new name automatically.
4. Report the returned `previous_address` and `address` to the user.

## Rules

- If the hub rejects the rename with `name_taken`, keep the old name and tell
  the user which address already owns the requested name.
- Never edit the DSH profile `cordis.patch.yml` or any other global config to
  persist a rename. The bus name is per-session; global config is the
  operator's default, not the live session.
- Do not rename another agent; only this session may rename itself.
- Renaming does not change identity authorization: an unauthorized session
  still cannot use lookup/wake/create after a rename.
