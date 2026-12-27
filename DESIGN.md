# Digital twin workbench design

## Direction
An infrastructure exercise sheet made interactive: a compact dark-ink
instrument header, mineral-blue experiment rail, and cool white workspace.
It is code-led and functional rather than a cyberpunk or marketing landing
page. The initial viewport shows the experiment inputs and fleet choices,
followed by an evidence chart and table only after a real run.

## System
- Deep navy header, cool mineral surface, cobalt selection/primary action,
  slate secondary text, and muted success/warning colors. No gradient,
  glass, unrelated imagery or decorative animation.
- One system sans family with a clear compact scale; tabular numbers in
  editable controls and tables, monospace reserved for computed SHA-256.
- Consistent 7–12px control/panel radii, fine borders, solid buttons,
  restrained selected/hover/focus/error states.
- Native accessible number, password, file, checkbox and text controls;
  no stock dropdowns. Connection and run status are always text-labeled.
- The signature interaction is the traffic-condition switch: one real
  chart/table per stress condition, preserving the same workload identity
  and preventing cross-condition claims. Empty state is explicitly not an
  observed chart. The report remains available when edits or a cancelled
  run invalidate its applicability to the current inputs.
- On narrow screens the rail becomes a full-width input block; fleets
  stack and metrics table scrolls independently. Chromium CI checks desktop
  and mobile document overflow and real delivery from the embedded binary.

## Implementation limits
The workbench is embedded in the Go server to avoid third-party runtime
assets. The design uses only original CSS and SVG geometry. The layout is
intentionally dense enough for engineering work, with clear cost, latency
and SLO definitions; no claim of hardware or real billing performance.
