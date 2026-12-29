-- Allow text-only knowledge chunks when the optional embedding service is not configured,
-- so pg_bigm keyword retrieval works out of the box on the default minimal stack.

ALTER TABLE ai_knowledge_chunk
  ALTER COLUMN embedding DROP NOT NULL;

DO $$
DECLARE
  con record;
BEGIN
  FOR con IN
    SELECT c.conname
    FROM pg_constraint c
    JOIN pg_class t ON t.oid = c.conrelid
    WHERE t.relname = 'ai_knowledge_chunk'
      AND c.contype = 'c'
      AND pg_get_constraintdef(c.oid) LIKE '%vector_dims(embedding)%'
  LOOP
    EXECUTE format('ALTER TABLE ai_knowledge_chunk DROP CONSTRAINT %I', con.conname);
  END LOOP;
END
$$;

ALTER TABLE ai_knowledge_chunk
  ADD CONSTRAINT ai_knowledge_chunk_embedding_dims_check
  CHECK (embedding IS NULL OR public.vector_dims(embedding) = dimensions);
