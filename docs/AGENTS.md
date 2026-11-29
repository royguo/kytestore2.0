# Documentation rules

These rules apply throughout `docs/`.

- Put design discussions, alternatives, review findings, investigations and miscellaneous implementation notes in `discussion/`. Keep the context that explains why a decision was made.
- Put publishable documentation in `publish/`. Describe behavior available in the current code, including prerequisites, error semantics and limits where relevant. Review these pages periodically and update them when module behavior changes. Check the implementation and its tests when revising a page.
- Organize published pages by module or feature. Use descriptive filenames such as `sdk.md` and `replica-repair.md`. No sequence number is required. Link a new page from the appropriate index.
- Use 64 MiB of logical capacity per physical Chunk in new sizing analyses. State the replication or EC geometry, allocation overhead and occupancy separately. The reference topology has 16 disks of 8 TiB per node.
- Keep one benchmark document per test direction in `benchmarks/`. Add results under their tested code version and record the run date, environment, workload, verification and artifact links. Place small samples under `benchmarks/samples/<topic>/`. Keep raw run output in the build directory or CI artifacts.
- Track proposed optimizations and unresolved verification work in `todos/`. Link each topic from its index. Maintain its status, dated evidence, decision and next acceptance or reopening criteria on the topic page.
- Daily work logs have been retired. Record a design decision, an implemented contract or a performance result in its corresponding topic.
- Write documentation, headings, tables, diagram labels and code or command comments in English, including historical reports and design discussions. Keep the repository README in English and align its SDK examples with the installed public headers.
- Prefer Mermaid sequence diagrams when documenting interactions between components. Identify the participants, request order and acknowledgement boundary. Show failure or retry branches when they affect the caller. Explain the outcome in text so the contract is also usable in a terminal. Tables remain appropriate for measurements and field definitions.
- Write for readers with a fresh checkout. State design assumptions in the document and link to repository files or public upstream sources. Use configurable paths for examples and identify historical measurements by revision and device class. Follow the [contribution guide](../CONTRIBUTING.md) for publication of logs, archives and Git history.
