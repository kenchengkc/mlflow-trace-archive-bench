-- Benchmark only. Install before enabling the compact reader.
BEGIN;
ALTER TABLE spans ADD COLUMN usage_summary text;

CREATE FUNCTION span_usage_summary(payload text) RETURNS text
LANGUAGE plpgsql STRICT AS $$
DECLARE
    attrs json;
    tokens json;
    cost json;
BEGIN
    IF payload = '' THEN
        RETURN '';  -- Archived spans are excluded from recomputation.
    END IF;
    attrs := payload::json -> 'attributes';
    tokens := attrs -> 'mlflow.chat.tokenUsage';
    cost := attrs -> 'mlflow.llm.cost';
    IF tokens IS NULL AND cost IS NULL THEN
        RETURN '{}';  -- Keep this node in the parent chain.
    END IF;
    RETURN json_build_object('attributes', json_build_object(
        'mlflow.chat.tokenUsage', tokens, 'mlflow.llm.cost', cost
    ))::text;
EXCEPTION WHEN data_exception THEN
    -- Preserve MLflow's own parser behavior for values PostgreSQL cannot decode.
    RETURN payload;
END;
$$;

CREATE FUNCTION refresh_span_usage() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.usage_summary := span_usage_summary(NEW.content);
    RETURN NEW;
END;
$$;

CREATE TRIGGER refresh_span_usage
BEFORE INSERT OR UPDATE OF content ON spans
FOR EACH ROW EXECUTE FUNCTION refresh_span_usage();
COMMIT;
