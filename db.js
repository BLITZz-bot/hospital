const sqlite3 = require('sqlite3').verbose();
const path = require('path');
const DB_FILE = path.join(__dirname, 'data.sqlite3');

function open() {
  return new sqlite3.Database(DB_FILE);
}

function run(db, sql, params=[]) {
  return new Promise((resolve, reject) => {
    db.run(sql, params, function(err){
      if (err) return reject(err);
      resolve({ lastID: this.lastID, changes: this.changes });
    });
  });
}

function get(db, sql, params=[]) {
  return new Promise((resolve, reject)=>{
    db.get(sql, params, (err,row)=>{
      if(err) return reject(err);
      resolve(row);
    });
  });
}

function all(db, sql, params=[]) {
  return new Promise((resolve, reject)=>{
    db.all(sql, params, (err,rows)=>{
      if(err) return reject(err);
      resolve(rows);
    });
  });
}

module.exports = { open, run, get, all };
