CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, age INTEGER);

INSERT INTO users (id, name, age) VALUES
  (50000,'alice',42),(50001,'bob',27),(50002,'carol',35),(50003,'dmitri',51),
  (50004,'eun-ji',29),(50005,'farah',38),(50006,'gunnar',46),(50007,'hiroshi',33),
  (50008,'isla',24),(50009,'jun',60),(50010,'kamila',31),(50011,'liu',44);

CREATE TABLE events (id INTEGER PRIMARY KEY, user_id INTEGER, kind TEXT, ts TIMESTAMP);

INSERT INTO events (id, user_id, kind, ts) VALUES
  (1,50000,'login','2024-02-03 14:02:11'),(2,50000,'query','2024-02-03 14:05:02'),
  (3,50001,'login','2024-02-04 09:11:44'),(4,50002,'commit','2024-02-15 22:30:09'),
  (5,50000,'rekey','2024-02-28 11:04:51'),(6,50003,'login','2024-03-02 08:00:00'),
  (7,50004,'sync','2024-03-10 16:44:18'),(8,50000,'backup','2024-03-29 12:00:00');

CREATE TABLE ref_table (id INTEGER PRIMARY KEY, val INTEGER);

INSERT INTO ref_table (id, val) VALUES
  (1,42),(2,27),(3,35),(4,51),(5,29),(6,38),(7,46),(8,33),(9,24),(10,60);

CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, data JSONB);

INSERT INTO docs (id, title, data) VALUES
  (1,'btree','{"tags":["db","rust"],"stars":42}'),
  (2,'crypto','{"tags":["aes","hmac"],"stars":51}'),
  (3,'sync','{"tags":["noise","merkle"],"stars":27}'),
  (4,'memory','{"tags":["vector","mcp"],"stars":38}');
