CREATE TABLE guides (
  id INTEGER PRIMARY KEY,
  title TEXT,
  topic TEXT,
  embedding VECTOR(3)
);

INSERT INTO guides VALUES
  (1, 'Recover a vault', 'Backup',
   '[0.1,0.9,0.2]'::VECTOR(3)),
  (2, 'Rank by similarity', 'Search',
   '[0.9,0.3,0.2]'::VECTOR(3)),
  (3, 'Find an exact phrase', 'Search',
   '[0.6,0.4,0.5]'::VECTOR(3));
