PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS rooms (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'free',
  version INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS staff (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  role TEXT NOT NULL,
  phone TEXT,
  available INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS cases (
  id TEXT PRIMARY KEY,
  roomId TEXT NOT NULL REFERENCES rooms(id) ON DELETE CASCADE,
  patientName TEXT,
  procedure TEXT,
  scheduledStart TEXT,
  scheduledEnd TEXT,
  status TEXT DEFAULT 'scheduled',
  priority TEXT DEFAULT 'elective',
  checklist_preop INTEGER DEFAULT 0,
  checklist_consent INTEGER DEFAULT 0,
  version INTEGER DEFAULT 1,
  holdUntil TEXT
);

CREATE TABLE IF NOT EXISTS assignments (
  caseId TEXT NOT NULL REFERENCES cases(id) ON DELETE CASCADE,
  staffId TEXT NOT NULL REFERENCES staff(id) ON DELETE CASCADE,
  role TEXT,
  PRIMARY KEY(caseId, staffId)
);

CREATE TABLE IF NOT EXISTS events (
  id TEXT PRIMARY KEY,
  ts TEXT NOT NULL,
  msg TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_cases_room ON cases(roomId);
CREATE INDEX IF NOT EXISTS idx_cases_status ON cases(status);
