const path = require('node:path');
const express = require('express');
const Database = require('better-sqlite3');

const app = express();
const PORT = process.env.PORT || 4000;

app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

const db = new Database('server.db');

db.exec(`
  CREATE TABLE IF NOT EXISTS notes (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    updated_at INTEGER NOT NULL
  );

  CREATE TABLE IF NOT EXISTS applied_ops (
    op_id TEXT PRIMARY KEY,
    applied_at INTEGER NOT NULL
  );
`);

app.post('/sync/push', (req, res) => {
  const { ops = [] } = req.body;
  const results = [];

  const checkOp = db.prepare('SELECT op_id FROM applied_ops WHERE op_id = ?');
  const markOp = db.prepare('INSERT INTO applied_ops (op_id, applied_at) VALUES (?, ?)');
  const getNote = db.prepare('SELECT * FROM notes WHERE id = ?');
  const insertNote = db.prepare(
    'INSERT INTO notes (id, title, body, version, updated_at) VALUES (?, ?, ?, 1, ?)'
  );
  const updateNote = db.prepare(
    'UPDATE notes SET title = ?, body = ?, version = ?, updated_at = ? WHERE id = ?'
  );

  const runBatch = db.transaction((operations) => {
    for (const op of operations) {
      if (checkOp.get(op.op_id)) {
        results.push({ op_id: op.op_id, status: 'duplicate_ignored' });
        continue;
      }

      const existing = getNote.get(op.record_id);
      const now = Date.now();

      if (op.type === 'UPSERT') {
        if (!existing) {
          insertNote.run(op.record_id, op.title, op.body, now);
          markOp.run(op.op_id, now);
          results.push({ op_id: op.op_id, status: 'applied', version: 1 });
        } else if (op.base_version === existing.version) {
          const nextVersion = existing.version + 1;
          updateNote.run(op.title, op.body, nextVersion, now, op.record_id);
          markOp.run(op.op_id, now);
          results.push({ op_id: op.op_id, status: 'applied', version: nextVersion });
        } else {
          results.push({
            op_id: op.op_id,
            status: 'conflict',
            server_record: existing,
          });
        }
      }
    }
  });

  runBatch(ops);
  res.json({ results });
});

app.get('/sync/pull', (req, res) => {
  const notes = db.prepare('SELECT * FROM notes ORDER BY updated_at ASC').all();
  res.json({ notes });
});

app.listen(4000, () => {
  console.log('Sync server running on http://localhost:4000');
});
