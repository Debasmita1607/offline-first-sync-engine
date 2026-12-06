const fs = require('node:fs');
const { createSyncClient } = require('./client');

for (const file of [
  'device-a.db', 'device-a.db-wal', 'device-a.db-shm',
  'device-b.db', 'device-b.db-wal', 'device-b.db-shm',
]) {
  if (fs.existsSync(file)) fs.unlinkSync(file);
}

async function run() {
  const deviceA = createSyncClient({ dbPath: 'device-a.db', serverUrl: 'http://localhost:4000' });
  const deviceB = createSyncClient({ dbPath: 'device-b.db', serverUrl: 'http://localhost:4000' });

  await deviceA.sync();
  await deviceB.sync();

  deviceA.saveNoteOffline('note-1', 'Shop Visit - MG Road', 'Counted 20 boxes on shelf');
  await deviceA.sync();
  console.log('[Device A synced]', deviceA.getNotes());

  deviceB.queueRawOpForTest({
    recordId: 'note-1',
    title: 'Shop Visit - MG Road (Offline Edit)',
    body: 'Updated stock count while offline',
    baseVersion: 0,
  });

  await deviceB.sync();

  const conflicts = deviceB.listConflicts();
  console.log('\n--- CONFLICTS ON DEVICE B ---');
  console.table(conflicts);

  if (conflicts.length > 0) {
    deviceB.resolveConflict(conflicts[0].op_id, 'keep_local');
    await deviceB.sync();
  }

  console.log('\n--- FINAL DEVICE B NOTES ---');
  console.table(deviceB.getNotes());

  deviceA.close();
  deviceB.close();
}

run().catch((err) => {
  console.error(err);
  process.exitCode = 1;
});