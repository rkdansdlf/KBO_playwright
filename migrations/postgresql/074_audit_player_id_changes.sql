-- Record every change of player_id on the game-level stat rows.
--
-- Why: on 2026-12-23 seventeen game_pitching_stats rows became NULL between
-- two measurements, with updated_at unchanged, and no artifact named the
-- process that did it. The state ledger could see the value move but not who
-- moved it. This trigger writes the old and new value, the database user, and
-- the connection's application_name into correction_audit_trail, so the next
-- change is attributable from the database alone.
--
-- It records rather than rejects: setting player_id is a legitimate repair
-- (merges, backfills), and a trigger that blocks it would push the repair to
-- raw SQL elsewhere. The audit trail is the durable evidence.
--
-- The function body is single-quoted on purpose: the migration runner's
-- statement scanner does not understand dollar quoting ($$), so a dollar-quoted
-- body is split at its inner semicolons. tests/migrations/test_player_id_audit_trigger.py
-- asserts the split.

CREATE OR REPLACE FUNCTION log_player_id_change() RETURNS trigger AS '
BEGIN
    IF NEW.player_id IS DISTINCT FROM OLD.player_id THEN
        INSERT INTO correction_audit_trail (
            game_id, entity_type, entity_id, field_name, raw_value, raw_source,
            corrected_value, corrected_source, correction_reason, confidence,
            created_at, updated_at
        ) VALUES (
            NEW.game_id,
            TG_TABLE_NAME,
            NEW.id::text,
            ''player_id'',
            OLD.player_id::text,
            ''trigger'',
            NEW.player_id::text,
            ''trigger'',
            ''player_id changed by '' || current_user || ''/'' || coalesce(current_setting(''application_name'', true), ''unknown''),
            1.0,
            (now() AT TIME ZONE ''UTC''),
            (now() AT TIME ZONE ''UTC'')
        );
    END IF;
    RETURN NEW;
END;
' LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_audit_player_id_change ON game_batting_stats;
CREATE TRIGGER trg_audit_player_id_change
    AFTER UPDATE OF player_id ON game_batting_stats
    FOR EACH ROW EXECUTE FUNCTION log_player_id_change();

DROP TRIGGER IF EXISTS trg_audit_player_id_change ON game_pitching_stats;
CREATE TRIGGER trg_audit_player_id_change
    AFTER UPDATE OF player_id ON game_pitching_stats
    FOR EACH ROW EXECUTE FUNCTION log_player_id_change();
