const Database = require('better-sqlite3');
const crypto = require('node:crypto');

function createSyncClient({
  dbPath = 'client.db',
  serverUrl = 'http://localhost:4000',
} = {}) {
  const db = new Database(dbPath);
  db.pragma('journal_mode = WAL');

  db.exec(`
    CREATE TABLE IF NOT EXISTS local_notes (
      id TEXT PRIMARY KEY,
      title TEXT NOT NULL,
      body TEXT NOT NULL,
      version INTEGER NOT NULL DEFAULT 0,
      sync_status TEXT NOT NULL DEFAULT 'pending'
    );

    CREATE TABLE IF NOT EXISTS outbox (
      op_id TEXT PRIMARY KEY,
      record_id TEXT NOT NULL,
      type TEXT NOT NULL,
      title TEXT NOT NULL,
      body TEXT NOT NULL,
      base_version INTEGER NOT NULL,
      created_at INTEGER NOT NULL
    );

    CREATE TABLE IF NOT EXISTS conflicts (
      op_id TEXT PRIMARY KEY,
      record_id TEXT NOT NULL,
      local_title TEXT NOT NULL,
      local_body TEXT NOT NULL,
      local_base_version INTEGER NOT NULL,
      server_version INTEGER NOT NULL,
      server_title TEXT NOT NULL,
      server_body TEXT NOT NULL,
      created_at INTEGER NOT NULL
    );
  `);

  function saveNoteOffline(id, title, body) {
    const existing = db.prepare('SELECT version FROM local_notes WHERE id = ?').get(id);
    const baseVersion = existing ? existing.version : 0;
    const opId = crypto.randomUUID();
    const now = Date.now();

    const txn = db.transaction(() => {
      db.prepare(`
        INSERT INTO local_notes (id, title, body, version, sync_status)
        VALUES (?, ?, ?, ?, 'pending')
        ON CONFLICT(id) DO UPDATE SET
          title = excluded.title,
          body = excluded.body,
          sync_status = 'pending'
      `).run(id, title, body, baseVersion);

      db.prepare(`
        INSERT INTO outbox (op_id, record_id, type, title, body, base_version, created_at)
        VALUES (?, ?, 'UPSERT', ?, ?, ?, ?)
      `).run(opId, id, title, body, baseVersion, now);
    });

    txn();
    return { opId, id, baseVersion };
  }

  async function sync() {
    const pendingOps = db.prepare('SELECT * FROM outbox ORDER BY created_at ASC').all();

    if (pendingOps.length > 0) {
      const pushRes = await fetch(`${serverUrl}/sync/push`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ ops: pendingOps }),
      });

      if (!pushRes.ok) {
        throw new Error(`Push failed with HTTP ${pushRes.status}`);
      }

      const { results } = await pushRes.json();

      for (const item of results) {
        if (item.status === 'applied' || item.status === 'duplicate_ignored') {
          db.prepare('DELETE FROM outbox WHERE op_id = ?').run(item.op_id);
        } else if (item.status === 'conflict' && item.server_record) {
          const localOp = pendingOps.find((o) => o.op_id === item.op_id);
          if (localOp) {
            db.prepare(`
              INSERT OR REPLACE INTO conflicts (
                op_id, record_id, local_title, local_body, local_base_version,
                server_version, server_title, server_body, created_at
              )
              VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            `).run(
              item.op_id,
              localOp.record_id,
              localOp.title,
              localOp.body,
              localOp.base_version,
              item.server_record.version,
              item.server_record.title,
              item.server_record.body,
              Date.now()
            );
          }
          db.prepare('DELETE FROM outbox WHERE op_id = ?').run(item.op_id);
        }
      }
    }

    const pullRes = await fetch(`${serverUrl}/sync/pull`);
    if (!pullRes.ok) {
      throw new Error(`Pull failed with HTTP ${pullRes.status}`);
    }

    const { notes } = await pullRes.json();
    const hasPendingOp = db.prepare('SELECT 1 FROM outbox WHERE record_id = ? LIMIT 1');
    const upsertLocal = db.prepare(`
      INSERT INTO local_notes (id, title, body, version, sync_status)
      VALUES (?, ?, ?, ?, 'synced')
      ON CONFLICT(id) DO UPDATE SET
        title = excluded.title,
        body = excluded.body,
        version = excluded.version,
        sync_status = 'synced'
    `);

    const applyPull = db.transaction((serverNotes) => {
      for (const note of serverNotes) {
        if (!hasPendingOp.get(note.id)) {
          upsertLocal.run(note.id, note.title, note.body, note.version);
        }
      }
    });

    applyPull(notes);

    return {
      outboxRemaining: db.prepare('SELECT COUNT(*) AS c FROM outbox').get().c,
      conflictsCount: db.prepare('SELECT COUNT(*) AS c FROM conflicts').get().c,
    };
  }

  function getNotes() {
    return db.prepare('SELECT * FROM local_notes').all();
  }

  function listConflicts() {
    return db.prepare('SELECT * FROM conflicts ORDER BY created_at ASC').all();
  }

  function resolveConflict(opId, choice) {
    const conflict = db.prepare('SELECT * FROM conflicts WHERE op_id = ?').get(opId);
    if (!conflict) return false;

    const txn = db.transaction(() => {
      if (choice === 'keep_server') {
        db.prepare(`
          UPDATE local_notes
          SET title = ?, body = ?, version = ?, sync_status = 'synced'
          WHERE id = ?
        `).run(
          conflict.server_title,
          conflict.server_body,
          conflict.server_version,
          conflict.record_id
        );
      } else if (choice === 'keep_local') {
        db.prepare(`
          UPDATE local_notes
          SET title = ?, body = ?, version = ?, sync_status = 'pending'
          WHERE id = ?
        `).run(
          conflict.local_title,
          conflict.local_body,
          conflict.server_version,
          conflict.record_id
        );

        db.prepare(`
          INSERT INTO outbox (op_id, record_id, type, title, body, base_version, created_at)
          VALUES (?, ?, 'UPSERT', ?, ?, ?, ?)
        `).run(
          crypto.randomUUID(),
          conflict.record_id,
          conflict.local_title,
          conflict.local_body,
          conflict.server_version,
          Date.now()
        );
      } else {
        throw new Error(`Invalid resolution choice: ${choice}`);
      }

      db.prepare('DELETE FROM conflicts WHERE op_id = ?').run(opId);
    });

    txn();
    return true;
  }

  function queueRawOpForTest(op) {
    db.prepare(`
      INSERT INTO outbox (op_id, record_id, type, title, body, base_version, created_at)
      VALUES (?, ?, 'UPSERT', ?, ?, ?, ?)
    `).run(
      op.opId ?? crypto.randomUUID(),
      op.recordId,
      op.title,
      op.body,
      op.baseVersion,
      Date.now()
    );
  }

  function close() {
    db.close();
  }

  return {
    saveNoteOffline,
    sync,
    getNotes,
    listConflicts,
    resolveConflict,
    queueRawOpForTest,
    close,
  };
}

module.exports = { createSyncClient };