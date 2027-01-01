ALTER TABLE rule_flow_timer
  ADD COLUMN IF NOT EXISTS completed_at bigint NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS effects jsonb NOT NULL DEFAULT '{}';
CREATE INDEX IF NOT EXISTS rule_flow_completed ON rule_flow_timer(completed_at) WHERE completed_at > 0;
CREATE INDEX IF NOT EXISTS rule_flow_pending ON rule_flow_timer(due_at) WHERE completed_at = 0;
DROP INDEX IF EXISTS rule_flow_due;
