CREATE TABLE agent_circuit_actions (
  id uuid PRIMARY KEY,
  tenant text NOT NULL,
  idempotency_key text NOT NULL,
  action_type text NOT NULL,
  payload jsonb NOT NULL,
  approval_required boolean NOT NULL,
  approval_token uuid,
  approval_expires_at timestamptz,
  reviewed_by text,
  recovery text NOT NULL CHECK (recovery IN ('manual', 'idempotent')),
  max_attempts integer NOT NULL CHECK (max_attempts > 0),
  lease_ms integer NOT NULL CHECK (lease_ms > 0),
  state text NOT NULL CHECK (state IN (
    'awaiting_approval', 'queued', 'running', 'succeeded', 'rejected',
    'dead_letter', 'needs_reconciliation'
  )),
  attempt integer NOT NULL DEFAULT 0 CHECK (attempt >= 0 AND attempt <= max_attempts),
  available_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  lease_id uuid,
  lease_expires_at timestamptz,
  result jsonb,
  reason text,
  UNIQUE (tenant, idempotency_key),
  CHECK ((state = 'running') = (lease_id IS NOT NULL AND lease_expires_at IS NOT NULL)),
  CHECK ((state = 'awaiting_approval') =
    (approval_token IS NOT NULL AND approval_expires_at IS NOT NULL))
);

CREATE INDEX agent_circuit_actions_by_state ON agent_circuit_actions (tenant, state, id);
CREATE INDEX agent_circuit_ready ON agent_circuit_actions (available_at, id)
  WHERE state = 'queued';
CREATE INDEX agent_circuit_expired ON agent_circuit_actions (lease_expires_at)
  WHERE state = 'running';

CREATE TABLE agent_circuit_events (
  sequence bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  action_id uuid NOT NULL REFERENCES agent_circuit_actions (id),
  occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  previous_state text,
  state text NOT NULL,
  attempt integer NOT NULL,
  actor text,
  reason text
);
CREATE INDEX agent_circuit_action_events ON agent_circuit_events (action_id, sequence);

CREATE FUNCTION agent_circuit_record_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'UPDATE' AND OLD.state = NEW.state THEN
    RETURN NEW;
  END IF;
  INSERT INTO agent_circuit_events (action_id, previous_state, state, attempt, actor, reason)
  VALUES (NEW.id, OLD.state, NEW.state, NEW.attempt,
    CASE WHEN NEW.state IN ('queued', 'rejected') AND OLD.state = 'awaiting_approval'
      THEN NEW.reviewed_by END, NEW.reason);
  RETURN NEW;
END;
$$;

CREATE TRIGGER agent_circuit_record_transition
AFTER INSERT OR UPDATE ON agent_circuit_actions
FOR EACH ROW EXECUTE FUNCTION agent_circuit_record_transition();
