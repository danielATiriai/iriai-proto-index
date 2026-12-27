# iriai-proto-index

Before you start, read the [AGENTS.md of iriai-spec](https://github.com/danielATiriai/iriai-spec/blob/main/AGENTS.md). It points to the rules and skills for every kind of work. This file holds only what is special about this repository.

- **`main` is production.** A merge to `main` deploys https://query.iriai.app, so every release needs Daniel's approval. Work goes into `staging`, which runs at https://query.staging.iriai.app.
- **Do not edit `contracts/`, `src/contracts/location.ts` or `src/contracts/sidecar.ts` by hand.** They are copies of a release of [iriai-proto](https://github.com/danielATiriai/iriai-proto). [Development](README.md#development) says how to move to a new one.
- **Records are never repaired.** Invalid ones stay out of the index, and an older revision never replaces a newer one. Read [How it works](README.md#how-it-works) before you change the ingester.
- **Setup and checks** are in [Development](README.md#development). Without `TEST_DATABASE_URL` the database tests do not run, so a pass without it is not a full pass. Use a throwaway PostgreSQL, never a deployed one.

Specs and plans do not go in this repository: see [Specs and plans](README.md#specs-and-plans) in the README.
