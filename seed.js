// seed.js — safe DB initializer + demo data seeder
const fs = require('fs');
const path = require('path');
const { open, run } = require('./db');

const DB_FILE = path.join(__dirname, 'data.sqlite3');
const INIT_SQL = path.join(__dirname, 'init.sql');

// CLI: use --force to delete existing DB file
const FORCE = process.argv.includes('--force') || process.argv.includes('-f');

async function execStatements(db, sqlText) {
  // split on semicolon followed by newline (keeps multi-line statements intact)
  const stmts = sqlText
    .split(/;\s*\n/)
    .map(s => s.trim())
    .filter(Boolean);

  for (const s of stmts) {
    // skip comments and no-op
    if (!s || s.startsWith('--')) continue;
    await run(db, s);
  }
}

async function seed() {
  try {
    if (fs.existsSync(DB_FILE)) {
      if (!FORCE) {
        console.error(`DB file already exists at ${DB_FILE}. To overwrite run: node seed.js --force`);
        process.exitCode = 1;
        return;
      }
      console.log('Removing existing DB file:', DB_FILE);
      fs.unlinkSync(DB_FILE);
    }

    if (!fs.existsSync(INIT_SQL)) {
      console.error('init.sql not found at', INIT_SQL);
      process.exitCode = 2;
      return;
    }

    const initSql = fs.readFileSync(INIT_SQL, 'utf8');

    const db = open();

    try {
      // run initialization SQL
      await execStatements(db, initSql);

      // insert demo rooms
      await run(db, `INSERT INTO rooms(id,name,status,version) VALUES(?,?,?,?)`, ['R1','OR 1','free',1]);
      await run(db, `INSERT INTO rooms(id,name,status,version) VALUES(?,?,?,?)`, ['R2','OR 2','free',1]);
      await run(db, `INSERT INTO rooms(id,name,status,version) VALUES(?,?,?,?)`, ['R3','OR 3','free',1]);
      await run(db, `INSERT INTO rooms(id,name,status,version) VALUES(?,?,?,?)`, ['R4','OR 4','blocked',1]);

      // insert demo staff
      await run(db, `INSERT INTO staff(id,name,role,phone,available) VALUES(?,?,?,?,?)`, ['S1','Dr. A Kapoor','surgeon','','1']);
      await run(db, `INSERT INTO staff(id,name,role,phone,available) VALUES(?,?,?,?,?)`, ['S2','Dr. R Mehta','anaesthetist','','1']);
      await run(db, `INSERT INTO staff(id,name,role,phone,available) VALUES(?,?,?,?,?)`, ['S3','Nurse J. Singh','nurse','','1']);
      await run(db, `INSERT INTO staff(id,name,role,phone,available) VALUES(?,?,?,?,?)`, ['S4','Tech P. Das','tech','','1']);

      // scheduled demo case
      const now = new Date();
      const start = new Date(now.getTime() + 10*60000).toISOString();
      const end = new Date(now.getTime() + 70*60000).toISOString();
      const cid = 'C1';
      await run(db, `INSERT INTO cases(id,roomId,patientName,procedure,scheduledStart,scheduledEnd,status,priority,checklist_preop,checklist_consent,version,holdUntil) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`,
        [cid,'R2','Mr. Rao','Appendectomy',start,end,'scheduled','elective',1,1,1,null]);

      await run(db, `INSERT INTO assignments(caseId,staffId,role) VALUES(?,?,?)`, [cid,'S1','surgeon']);
      await run(db, `INSERT INTO assignments(caseId,staffId,role) VALUES(?,?,?)`, [cid,'S2','anaesthetist']);

      // events
      await run(db, `INSERT INTO events(id,ts,msg) VALUES(?,?,?)`, ['E1', new Date().toISOString(), 'Demo data seeded']);

      console.log('Seed complete. DB file:', DB_FILE);
    } finally {
      try { db.close(); } catch (e) { /* ignore */ }
    }
  } catch (err) {
    console.error('Seed failed:', err);
    process.exitCode = 99;
  }
}

seed();
