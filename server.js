// server.js (updated)
// Minimal OR manager backend with Socket.IO
const express = require('express');
const cors = require('cors');
const http = require('http');
const { open, all, get, run } = require('./db');
const { v4: uuidv4 } = require('uuid');
const { Server } = require('socket.io');

const app = express();
app.use(cors());
app.use(express.json());

const PORT = process.env.PORT || 3000;

// create http server and attach socket.io
const httpServer = http.createServer(app);
const io = new Server(httpServer, {
  cors: { origin: '*', methods: ['GET','POST','PATCH','DELETE'] }
});

io.on('connection', (socket) => {
  console.log('socket connected:', socket.id);
  socket.on('disconnect', ()=> console.log('socket disconnected', socket.id));
});

// utility: run DB operations inside serialize to reduce races
function withDb(cb){
  const db = open();
  return new Promise((resolve,reject)=>{
    db.serialize(async ()=>{
      try{
        const r = await cb(db);
        resolve(r);
      }catch(e){
        reject(e);
      }finally{ db.close(); }
    });
  });
}

// helper to emit a refresh event to all clients
function emitRefresh(reason){
  io.emit('state:refresh', { reason, ts: new Date().toISOString() });
}

// --- simple validation helpers ---
function isIsoDateString(s){
  if (typeof s !== 'string') return false;
  const d = new Date(s);
  return !Number.isNaN(d.getTime()) && s === d.toISOString();
}

function safeJson(res, code, payload){
  res.status(code).json(payload);
}

// --- READ endpoints ---

// GET /api/rooms
app.get('/api/rooms', async (req,res) => {
  try{
    const rows = await withDb(db => all(db, 'SELECT * FROM rooms'));
    safeJson(res, 200, rows);
  }catch(e){ safeJson(res, 500, { error: e.message }); }
});

// GET /api/rooms/:id
app.get('/api/rooms/:id', async (req,res) => {
  const id = req.params.id;
  try{
    const row = await withDb(db => get(db, 'SELECT * FROM rooms WHERE id = ?', [id]));
    if (!row) return safeJson(res, 404, { error: 'room not found' });
    safeJson(res, 200, row);
  }catch(e){ safeJson(res, 500, { error: e.message }); }
});

// GET /api/staff
app.get('/api/staff', async (req,res) => {
  try{
    const rows = await withDb(db => all(db, 'SELECT * FROM staff'));
    safeJson(res, 200, rows);
  }catch(e){ safeJson(res, 500, { error: e.message }); }
});

// GET /api/staff/:id
app.get('/api/staff/:id', async (req,res) => {
  const id = req.params.id;
  try{
    const row = await withDb(db => get(db, 'SELECT * FROM staff WHERE id = ?', [id]));
    if (!row) return safeJson(res, 404, { error: 'staff not found' });
    safeJson(res, 200, row);
  }catch(e){ safeJson(res, 500, { error: e.message }); }
});

// GET /api/cases (with assignments)
app.get('/api/cases', async (req,res) => {
  try{
    const rows = await withDb(async db => {
      const cs = await all(db, 'SELECT * FROM cases');
      for(const c of cs){
        const assigns = await all(db, 'SELECT staffId, role FROM assignments WHERE caseId = ?', [c.id]);
        c.assigned = assigns;
      }
      return cs;
    });
    safeJson(res, 200, rows);
  }catch(e){ safeJson(res, 500, { error: e.message }); }
});

// GET /api/events
app.get('/api/events', async (req,res)=>{
  try{
    const rows = await withDb(db => all(db, 'SELECT * FROM events ORDER BY ts DESC LIMIT 200'));
    safeJson(res, 200, rows);
  }catch(e){ safeJson(res, 500, { error: e.message }); }
});

// --- CREATE / WRITE endpoints ---

// POST create booking (with optimistic locking + transaction)
app.post('/api/bookings', async (req,res) => {
  const b = req.body;
  if (!b || !b.roomId || !b.scheduledStart || !b.scheduledEnd) return safeJson(res, 400, { error: 'missing fields' });

  // validate ISO timestamps and start < end
  if (!isIsoDateString(b.scheduledStart) || !isIsoDateString(b.scheduledEnd)) {
    return safeJson(res, 400, { error: 'scheduledStart and scheduledEnd must be ISO timestamps (toISOString())' });
  }
  if (new Date(b.scheduledStart) >= new Date(b.scheduledEnd)) {
    return safeJson(res, 400, { error: 'scheduledStart must be before scheduledEnd' });
  }

  try{
    const result = await withDb(async db => {
      await run(db, 'BEGIN TRANSACTION');
      const room = await get(db, 'SELECT * FROM rooms WHERE id = ?', [b.roomId]);
      if (!room) { await run(db, 'ROLLBACK'); throw new Error('room not found'); }
      if (typeof b.expectedRoomVersion !== 'undefined' && b.expectedRoomVersion !== room.version){ await run(db, 'ROLLBACK'); return { ok:false, err: 'Room version mismatch' }; }
      if (room.status === 'blocked'){ await run(db, 'ROLLBACK'); return { ok:false, err: 'Room is blocked' }; }

      // staff checks
      if (Array.isArray(b.assigned)){
        for(const asg of b.assigned){
          const s = await get(db, 'SELECT * FROM staff WHERE id = ?', [asg.staffId]);
          if (!s) { await run(db, 'ROLLBACK'); return { ok:false, err: `Staff ${asg.staffId} not found` }; }
          if (!s.available) { await run(db, 'ROLLBACK'); return { ok:false, err: `${s.name} unavailable` }; }
          const conflict = await get(db, `SELECT c.* FROM cases c JOIN assignments a ON c.id = a.caseId WHERE a.staffId = ? AND c.status NOT IN ('completed','cancelled') AND ((c.scheduledStart < ? AND c.scheduledEnd > ?) OR (c.scheduledStart < ? AND c.scheduledEnd > ?) OR (c.scheduledStart >= ? AND c.scheduledEnd <= ?)) LIMIT 1`,
            [asg.staffId, b.scheduledEnd, b.scheduledEnd, b.scheduledStart, b.scheduledStart, b.scheduledStart, b.scheduledEnd]);
          if (conflict) { await run(db, 'ROLLBACK'); return { ok:false, err: `${s.name} has conflicting case` }; }
        }
      }

      // room conflicts
      const roomConflict = await get(db, `SELECT * FROM cases WHERE roomId = ? AND status NOT IN ('completed','cancelled') AND ((scheduledStart < ? AND scheduledEnd > ?) OR (scheduledStart < ? AND scheduledEnd > ?) OR (scheduledStart >= ? AND scheduledEnd <= ?)) LIMIT 1`,
        [b.roomId, b.scheduledEnd, b.scheduledEnd, b.scheduledStart, b.scheduledStart, b.scheduledStart, b.scheduledEnd]);
      if (roomConflict){ await run(db, 'ROLLBACK'); return { ok:false, err: 'Room already booked at that time' }; }

      // create case
      const cid = uuidv4();
      const holdUntil = new Date(Date.now() + 5*60*1000).toISOString();
      await run(db, `INSERT INTO cases(id,roomId,patientName,procedure,scheduledStart,scheduledEnd,status,priority,checklist_preop,checklist_consent,version,holdUntil) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`,
        [cid, b.roomId, b.patientName || null, b.procedure || null, b.scheduledStart, b.scheduledEnd, 'scheduled', b.priority || 'elective', 0, 0, 1, holdUntil]);

      if (Array.isArray(b.assigned)){
        for(const asg of b.assigned){
          await run(db, `INSERT INTO assignments(caseId,staffId,role) VALUES(?,?,?)`, [cid, asg.staffId, asg.role || null]);
        }
      }

      await run(db, `UPDATE rooms SET version = version + 1 WHERE id = ?`, [b.roomId]);
      const now = new Date();
      if (new Date(b.scheduledStart) <= new Date(now.getTime() + 10*60000)){
        await run(db, `UPDATE rooms SET status = 'in_use' WHERE id = ?`, [b.roomId]);
      }

      await run(db, `INSERT INTO events(id,ts,msg) VALUES(?,?,?)`, [uuidv4(), new Date().toISOString(), `Booked ${b.roomId} ${b.procedure || ''} ${b.patientName || ''}`]);

      await run(db, 'COMMIT');
      return { ok:true, caseId: cid };
    });

    if (result.ok) {
      // notify all clients to refresh
      emitRefresh('booking_created');
      return safeJson(res, 200, { id: result.caseId });
    }
    else return safeJson(res, 409, { error: result.err });
  }catch(e){ console.error(e); return safeJson(res, 500, { error: e.message }); }
});

// PATCH case status
app.patch('/api/cases/:id', async (req,res) => {
  const id = req.params.id;
  const { status } = req.body;
  if (!status) return safeJson(res, 400, { error: 'status required' });
  try{
    const result = await withDb(async db => {
      await run(db, 'BEGIN TRANSACTION');
      const c = await get(db, 'SELECT * FROM cases WHERE id = ?', [id]);
      if(!c){ await run(db, 'ROLLBACK'); return { ok:false, err:'case not found' }; }
      await run(db, 'UPDATE cases SET status = ?, version = version + 1 WHERE id = ?', [status, id]);
      if (status === 'in_progress'){
        await run(db, `UPDATE rooms SET status='in_use', version = version + 1 WHERE id = ?`, [c.roomId]);
      }
      if (status === 'completed'){
        await run(db, `UPDATE rooms SET status='cleaning', version = version + 1 WHERE id = ?`, [c.roomId]);
      }
      if (status === 'cancelled'){
        await run(db, `UPDATE rooms SET status='free', version = version + 1 WHERE id = ?`, [c.roomId]);
      }
      await run(db, `INSERT INTO events(id,ts,msg) VALUES(?,?,?)`, [uuidv4(), new Date().toISOString(), `Case ${id} status -> ${status}`]);
      await run(db, 'COMMIT');
      return { ok:true };
    });
    if (result.ok) {
      emitRefresh('case_status_changed');
      return safeJson(res, 200, { ok:true });
    } else return safeJson(res, 404, { error: result.err });
  }catch(e){ console.error(e); return safeJson(res, 500, { error: e.message }); }
});

// toggle staff availability
app.patch('/api/staff/:id/avail', async (req,res)=>{
  const id = req.params.id;
  try{
    await withDb(async db => {
      await run(db, 'UPDATE staff SET available = CASE WHEN available=1 THEN 0 ELSE 1 END WHERE id = ?', [id]);
      await run(db, `INSERT INTO events(id,ts,msg) VALUES(?,?,?)`, [uuidv4(), new Date().toISOString(), `Toggled availability for ${id}`]);
    });
    emitRefresh('staff_toggled');
    safeJson(res, 200, { ok:true });
  }catch(e){ safeJson(res, 500, { error: e.message }); }
});

// PATCH room status endpoint (block/unblock/set status)
app.patch('/api/rooms/:id/status', async (req, res) => {
  const roomId = req.params.id;
  const { status } = req.body;
  if (!status) return safeJson(res, 400, { error: 'status is required' });

  // validate allowed statuses (adjust as needed)
  const allowed = ['free','in_use','cleaning','blocked','emergency'];
  if (!allowed.includes(status)) {
    return safeJson(res, 400, { error: `status must be one of: ${allowed.join(', ')}` });
  }

  try {
    const result = await withDb(async db => {
      await run(db, 'BEGIN TRANSACTION');

      const room = await get(db, 'SELECT * FROM rooms WHERE id = ?', [roomId]);
      if (!room) { await run(db, 'ROLLBACK'); return { ok: false, err: 'room not found' }; }

      await run(db, 'UPDATE rooms SET status = ?, version = version + 1 WHERE id = ?', [status, roomId]);
      await run(db, `INSERT INTO events(id,ts,msg) VALUES(?,?,?)`, [uuidv4(), new Date().toISOString(), `Room ${roomId} status -> ${status}`]);

      await run(db, 'COMMIT');
      return { ok: true };
    });

    if (result.ok) {
      emitRefresh('room_status_changed');
      return safeJson(res, 200, { ok: true });
    } else {
      return safeJson(res, 404, { error: result.err });
    }
  } catch (e) {
    console.error('PATCH /api/rooms/:id/status error', e);
    return safeJson(res, 500, { error: e.message });
  }
});

// PATCH room metadata (name, etc)
app.patch('/api/rooms/:id', async (req,res) => {
  const roomId = req.params.id;
  const { name } = req.body;
  if (!name) return safeJson(res, 400, { error: 'name required' });
  try {
    await withDb(async db => {
      const r = await get(db, 'SELECT * FROM rooms WHERE id = ?', [roomId]);
      if (!r) throw new Error('room not found');
      await run(db, 'UPDATE rooms SET name = ?, version = version + 1 WHERE id = ?', [name, roomId]);
      await run(db, `INSERT INTO events(id,ts,msg) VALUES(?,?,?)`, [uuidv4(), new Date().toISOString(), `Room ${roomId} renamed -> ${name}`]);
    });
    emitRefresh('room_updated');
    safeJson(res, 200, { ok:true });
  } catch (e) {
    if (e.message === 'room not found') return safeJson(res, 404, { error: e.message });
    console.error(e);
    safeJson(res, 500, { error: e.message });
  }
});

// POST /api/rooms - create room
app.post('/api/rooms', async (req, res) => {
  const { name, status } = req.body || {};
  if (!name) return safeJson(res, 400, { error: 'name is required' });
  const allowed = ['free','in_use','cleaning','blocked','emergency'];
  const st = allowed.includes(status) ? status : 'free';
  try {
    const result = await withDb(async db => {
      const id = uuidv4();
      await run(db, `INSERT INTO rooms(id,name,status,version) VALUES(?,?,?,?)`, [id, name, st, 1]);
      await run(db, `INSERT INTO events(id,ts,msg) VALUES(?,?,?)`, [uuidv4(), new Date().toISOString(), `Created room ${id} ${name}`]);
      return { id, name, status: st, version: 1 };
    });
    emitRefresh('room_created');
    return safeJson(res, 201, result);
  } catch (e) {
    console.error('POST /api/rooms error', e);
    return safeJson(res, 500, { error: e.message });
  }
});

// DELETE /api/rooms/:id
app.delete('/api/rooms/:id', async (req, res) => {
  const id = req.params.id;
  try {
    const result = await withDb(async db => {
      const active = await get(db, `SELECT 1 FROM cases WHERE roomId = ? AND status NOT IN ('completed','cancelled') LIMIT 1`, [id]);
      if (active) { return { ok:false, err: 'Room has active cases and cannot be deleted' }; }
      const r = await get(db, 'SELECT * FROM rooms WHERE id = ?', [id]);
      if (!r) return { ok:false, err: 'room not found' };
      await run(db, 'DELETE FROM rooms WHERE id = ?', [id]);
      await run(db, `INSERT INTO events(id,ts,msg) VALUES(?,?,?)`, [uuidv4(), new Date().toISOString(), `Deleted room ${id} ${r.name || ''}`]);
      return { ok:true };
    });
    if (!result.ok) return safeJson(res, 409, { error: result.err });
    emitRefresh('room_deleted');
    return safeJson(res, 200, { ok:true });
  } catch (e) {
    console.error('DELETE /api/rooms/:id error', e);
    return safeJson(res, 500, { error: e.message });
  }
});

// POST /api/staff
app.post('/api/staff', async (req,res) => {
  const { name, role, phone, available } = req.body || {};
  if (!name || !role) return safeJson(res, 400, { error: 'name and role are required' });
  try {
    const result = await withDb(async db => {
      const id = uuidv4();
      const avail = (typeof available === 'undefined') ? 1 : (available ? 1 : 0);
      await run(db, `INSERT INTO staff(id,name,role,phone,available) VALUES(?,?,?,?,?)`, [id, name, role, phone || '', avail]);
      await run(db, `INSERT INTO events(id,ts,msg) VALUES(?,?,?)`, [uuidv4(), new Date().toISOString(), `Created staff ${id} ${name}`]);
      return { id, name, role, phone: phone||'', available: !!avail };
    });
    emitRefresh('staff_created');
    return safeJson(res, 201, result);
  } catch (e) {
    console.error('POST /api/staff error', e);
    return safeJson(res, 500, { error: e.message });
  }
});

// DELETE /api/staff/:id
app.delete('/api/staff/:id', async (req,res) => {
  const id = req.params.id;
  try {
    const result = await withDb(async db => {
      const active = await get(db, `SELECT 1 FROM cases c JOIN assignments a ON c.id = a.caseId WHERE a.staffId = ? AND c.status NOT IN ('completed','cancelled') LIMIT 1`, [id]);
      if (active) return { ok:false, err: 'Staff is assigned to active cases and cannot be deleted' };
      const s = await get(db, 'SELECT * FROM staff WHERE id = ?', [id]);
      if (!s) return { ok:false, err: 'staff not found' };
      await run(db, 'DELETE FROM staff WHERE id = ?', [id]);
      await run(db, `INSERT INTO events(id,ts,msg) VALUES(?,?,?)`, [uuidv4(), new Date().toISOString(), `Deleted staff ${id} ${s.name || ''}`]);
      return { ok:true };
    });
    if (!result.ok) return safeJson(res, 409, { error: result.err });
    emitRefresh('staff_deleted');
    return safeJson(res, 200, { ok:true });
  } catch (e) {
    console.error('DELETE /api/staff/:id error', e);
    return safeJson(res, 500, { error: e.message });
  }
});

// --- DEV: seed endpoint (convenience) ---
// WARNING: destructive for dev database. Remove or protect in production.
app.post('/api/seed', async (req,res) => {
  try {
    const count = await withDb(async db => {
      // wipe tables (assignments, cases, events, rooms, staff)
      await run(db, 'DELETE FROM assignments');
      await run(db, 'DELETE FROM cases');
      await run(db, 'DELETE FROM events');
      await run(db, 'DELETE FROM rooms');
      await run(db, 'DELETE FROM staff');

      // insert demo rooms
      const rooms = [
        { id: 'R1', name: 'OR 1', status: 'free' },
        { id: 'R2', name: 'OR 2', status: 'free' },
        { id: 'R3', name: 'OR 3', status: 'free' },
        { id: 'R4', name: 'OR 4', status: 'blocked' },
      ];
      for(const r of rooms){
        await run(db, `INSERT INTO rooms(id,name,status,version) VALUES(?,?,?,?)`, [r.id, r.name, r.status, 1]);
      }

      // insert demo staff
      const staff = [
        { id: 'S1', name:'Dr. A Kapoor', role:'surgeon', phone:'', available:1 },
        { id: 'S2', name:'Dr. R Mehta', role:'anaesthetist', phone:'', available:1 },
        { id: 'S3', name:'Nurse J. Singh', role:'nurse', phone:'', available:1 },
        { id: 'S4', name:'Tech P. Das', role:'tech', phone:'', available:1 },
      ];
      for(const s of staff){
        await run(db, `INSERT INTO staff(id,name,role,phone,available) VALUES(?,?,?,?,?)`, [s.id, s.name, s.role, s.phone, s.available]);
      }

      // insert a demo case
      const cid = 'C1';
      const start = new Date(Date.now() + 10*60000).toISOString();
      const end = new Date(Date.now() + 70*60000).toISOString();
      await run(db, `INSERT INTO cases(id,roomId,patientName,procedure,scheduledStart,scheduledEnd,status,priority,checklist_preop,checklist_consent,version,holdUntil) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`,
        [cid, 'R2', 'Mr. Rao', 'Appendectomy', start, end, 'scheduled', 'elective', 1, 1, 1, null]);
      await run(db, `INSERT INTO assignments(caseId,staffId,role) VALUES(?,?,?)`, [cid, 'S1', 'surgeon']);
      await run(db, `INSERT INTO assignments(caseId,staffId,role) VALUES(?,?,?)`, [cid, 'S2', 'anaesthetist']);

      // add event history
      await run(db, `INSERT INTO events(id,ts,msg) VALUES(?,?,?)`, [uuidv4(), new Date().toISOString(), 'Seeded demo data']);

      return 1;
    });

    emitRefresh('seeded');
    return safeJson(res, 200, { ok:true });
  } catch (e) {
    console.error('seed failed', e);
    return safeJson(res, 500, { error: e.message });
  }
});

// periodic background job to release expired holds
setInterval(async ()=>{
  try{
    const result = await withDb(async db => {
      const now = new Date().toISOString();
      const expired = await all(db, `SELECT * FROM cases WHERE holdUntil IS NOT NULL AND holdUntil < ? AND status = 'scheduled'`, [now]);
      for(const c of expired){
        await run(db, `UPDATE cases SET status='cancelled' WHERE id = ?`, [c.id]);
        await run(db, `UPDATE rooms SET status='free', version = version + 1 WHERE id = ?`, [c.roomId]);
        await run(db, `INSERT INTO events(id,ts,msg) VALUES(?,?,?)`, [uuidv4(), new Date().toISOString(), `Auto-cancelled expired hold ${c.id}`]);
      }
      return expired.length;
    });
    if (result > 0) emitRefresh('holds_released');
  }catch(e){ console.error('background job failed', e); }
}, 30 * 1000); // run every 30s in demo

// graceful shutdown
function shutdown(){
  console.log('Shutting down...');
  try { io.close(); } catch(e){}
  try { httpServer.close(()=> process.exit(0)); } catch(e){ process.exit(0); }
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

httpServer.listen(PORT, ()=> console.log('Server (with socket.io) listening on', PORT));
