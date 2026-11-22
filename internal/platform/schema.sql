CREATE TABLE IF NOT EXISTS migrations(version INTEGER PRIMARY KEY, applied TEXT DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS instruments (
 id TEXT PRIMARY KEY, provider TEXT NOT NULL, symbol TEXT NOT NULL, origin TEXT NOT NULL,
 first_period TEXT DEFAULT '', last_period TEXT DEFAULT '', eligible INTEGER DEFAULT 0,
 UNIQUE(provider,symbol)
);
CREATE TABLE IF NOT EXISTS data_segments (
 instrument TEXT REFERENCES instruments, interval INTEGER NOT NULL, period TEXT NOT NULL,
 start INTEGER NOT NULL, end INTEGER NOT NULL, object_key TEXT DEFAULT '', source_sha TEXT DEFAULT '',
 stored_sha TEXT DEFAULT '', rows INTEGER DEFAULT 0, state TEXT DEFAULT 'pending', attempts INTEGER DEFAULT 0,
 last_error TEXT DEFAULT '', bytes INTEGER DEFAULT 0, PRIMARY KEY(instrument,interval,period)
);
CREATE INDEX IF NOT EXISTS segment_range ON data_segments(instrument,interval,start,end,state);
CREATE TABLE IF NOT EXISTS data_quality_issues(id INTEGER PRIMARY KEY,instrument TEXT,period TEXT,issue TEXT,severity TEXT,repair TEXT,created TEXT DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS sync_cursors(source TEXT,interval INTEGER,checkpoint INTEGER,PRIMARY KEY(source,interval));
CREATE TABLE IF NOT EXISTS job_runs(id INTEGER PRIMARY KEY,name TEXT,started TEXT DEFAULT CURRENT_TIMESTAMP,finished TEXT,result TEXT,details TEXT);
CREATE TABLE IF NOT EXISTS episodes(id TEXT PRIMARY KEY,instrument TEXT REFERENCES instruments,start INTEGER,end INTEGER);
CREATE TABLE IF NOT EXISTS scenarios (
 id TEXT PRIMARY KEY, instrument TEXT REFERENCES instruments, episode TEXT REFERENCES episodes, style TEXT,
 anchor INTEGER, end INTEGER, initial_interval TEXT, volatility TEXT, regime TEXT, seed TEXT, revision INTEGER,
 state TEXT, reason TEXT, anchor_price INTEGER, history_start INTEGER
);
CREATE INDEX IF NOT EXISTS scenario_filters ON scenarios(state,style,volatility,regime,id);
INSERT OR IGNORE INTO migrations(version) VALUES(1);
