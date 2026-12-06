# Offline-First Sync Engine (Node.js + SQLite)

A lightweight offline-first synchronization engine built with Node.js, Express, and `better-sqlite3`. Clients read and write locally while offline, queue mutations in an outbox, detect version conflicts on sync, and resolve clashing edits explicitly.

## How It Works

- **Local Outbox (`outbox` table):** Writes are saved locally first and queued in SQLite so apps keep working when connectivity drops.
- **Idempotent Push (`op_id`):** Every operation uses a unique `op_id` so retries after timeouts or dropped connections do not duplicate writes on the server.
- **Optimistic Concurrency (`base_version`):** Clients send the `base_version` they edited against so the server can catch stale writes when a newer version already exists.
- **Conflict Storage & Resolution (`conflicts` table):** Conflicting changes are stored locally with both local and server versions so they can be resolved with `keep_local` or `keep_server`.

## Project Structure

- `client.js` — exports `createSyncClient({ dbPath, serverUrl })` (`saveNoteOffline`, `sync`, `getNotes`, `listConflicts`, `resolveConflict`, `queueRawOpForTest`, `close`).
- `server.js` — Express + SQLite server exposing push and pull sync endpoints (`http://localhost:4000`).
- `demo.js` — two-device simulation (`device-a.db` and `device-b.db`) demonstrating normal sync, conflict detection, and `keep_local` resolution.
- `package.json` — CommonJS configuration, npm scripts, and dependencies (`better-sqlite3`, `express`).

## Running Locally

Install dependencies:

```bash
npm install
```

Start the sync server in Terminal 1:

```bash
npm start
```

Run the two-device conflict demo in Terminal 2:

```bash
npm run demo
```