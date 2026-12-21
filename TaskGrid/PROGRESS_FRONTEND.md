# TaskGrid frontend v2 progress

## Completed in this run

- Created the `taskgrid-v2` branch.
- Existing dark team UI retained.
- Human, Compute and Hybrid task form support is present.
- Team-task compute execution controls are present.
- Search, priority filtering, drag/drop board movement and progress display are present.
- Team chat is present.
- Capacity editing and duplicate-member-safe rendering are present.

## Contract gaps

- `docs/team-v2-contract.md` is not present in the repository, so no new frontend routes are being invented.
- The current frontend has no documented team WebSocket contract for presence, editing, viewing or typing.
- System Health, notifications, comments, historical replay, dependency graph, templates and failure controls require backend routes not currently documented or available.

## Next frontend work

- Add keyboard shortcuts and accessible conflict recovery.
- Add richer compute execution details when the backend contract exposes them.
- Split `TeamApp.tsx` into components after the contract is available.

## Validation

Run `npm run build` from `TaskGrid/frontend` after each implementation slice.
