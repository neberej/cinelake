import fs from 'node:fs';
import path from 'node:path';
import Database from 'better-sqlite3';

const dbPath = process.env.CINELAKE_DB_PATH || '/data/cinelake.sqlite';
let db;

function statDb() {
  const absolutePath = path.resolve(dbPath);
  const directory = path.dirname(absolutePath);
  const exists = fs.existsSync(absolutePath);
  const directoryExists = fs.existsSync(directory);
  const sizeBytes = exists ? fs.statSync(absolutePath).size : 0;

  return {
    dbPath: absolutePath,
    directory,
    exists,
    directoryExists,
    sizeBytes
  };
}

export function getDb() {
  if (!db) {
    const status = statDb();
    if (!status.exists) {
      throw new Error(`serving database not found at ${status.dbPath}`);
    }

    db = new Database(status.dbPath, { readonly: true, fileMustExist: true });
    db.pragma('query_only = ON');
  }

  return db;
}

export function dbHealth() {
  const status = statDb();

  try {
    const handle = getDb();
    const movieCount = handle.prepare('SELECT COUNT(*) AS count FROM movies').get().count;
    return { ok: true, ...status, movieCount };
  } catch (error) {
    return { ok: false, ...status, error: error.message };
  }
}
