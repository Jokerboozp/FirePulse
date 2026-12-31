CREATE TABLE IF NOT EXISTS rule_flow (
 tenant_id text NOT NULL, id text NOT NULL, revision integer NOT NULL, body jsonb NOT NULL,
 PRIMARY KEY (tenant_id,id)
);
CREATE TABLE IF NOT EXISTS rule_flow_timer (
 id text PRIMARY KEY, tenant_id text NOT NULL, flow_id text NOT NULL,
 due_at bigint NOT NULL, attempts integer NOT NULL DEFAULT 0, body jsonb NOT NULL
);
CREATE INDEX IF NOT EXISTS rule_flow_due ON rule_flow_timer(due_at);
CREATE TABLE IF NOT EXISTS rule_flow_trace (
 id bigserial PRIMARY KEY, tenant_id text NOT NULL, flow_id text NOT NULL,
 device_id text NOT NULL, ts bigint NOT NULL, body jsonb NOT NULL
);
CREATE INDEX IF NOT EXISTS rule_flow_history ON rule_flow_trace(tenant_id,flow_id,ts DESC);
CREATE OR REPLACE FUNCTION firepulse_notify_config() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 PERFORM pg_notify('fp_config',COALESCE(NEW.tenant_id,OLD.tenant_id));
 RETURN NULL;
END $$;
DO $$
DECLARE tbl text;
BEGIN
 FOREACH tbl IN ARRAY ARRAY['rule_flow','alarm_rule','protocol_release','iot_product','device_registry','product_protocol_binding'] LOOP
 IF EXISTS (SELECT FROM information_schema.columns WHERE table_schema=current_schema() AND table_name=tbl AND column_name='tenant_id') THEN
 EXECUTE format('CREATE OR REPLACE TRIGGER fp_config_change AFTER INSERT OR UPDATE OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION firepulse_notify_config()',tbl);
 END IF;
 END LOOP;
END $$;
