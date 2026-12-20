SELECT title,
  embedding <=>
    '[1,0,0]'::VECTOR(3)
    AS distance
FROM guides
ORDER BY distance
LIMIT 2;
