-- Record every change of player_id on the game-level stat rows (SQLite parity).
--
-- The PostgreSQL counterpart is 074_audit_player_id_changes.sql. The reason is
-- the same: a 2026-12-23 rewrite nulled player ids without a trace, so the next
-- change must be attributable from the database alone. This records instead of
-- rejecting, because setting player_id is a legitimate repair.
--
-- SQLite has no stored procedure, so each table gets its own trigger.

CREATE TRIGGER IF NOT EXISTS trg_audit_player_id_change_batting
AFTER UPDATE OF player_id ON game_batting_stats
FOR EACH ROW
WHEN NEW.player_id IS NOT OLD.player_id
BEGIN
    INSERT INTO correction_audit_trail (
        game_id, entity_type, entity_id, field_name, raw_value, raw_source,
        corrected_value, corrected_source, correction_reason, confidence,
        created_at, updated_at
    ) VALUES (
        NEW.game_id,
        'game_batting_stats',
        CAST(NEW.id AS TEXT),
        'player_id',
        CAST(OLD.player_id AS TEXT),
        'trigger',
        CAST(NEW.player_id AS TEXT),
        'trigger',
        'player_id changed',
        1.0,
        datetime('now'),
        datetime('now')
    );
END;

CREATE TRIGGER IF NOT EXISTS trg_audit_player_id_change_pitching
AFTER UPDATE OF player_id ON game_pitching_stats
FOR EACH ROW
WHEN NEW.player_id IS NOT OLD.player_id
BEGIN
    INSERT INTO correction_audit_trail (
        game_id, entity_type, entity_id, field_name, raw_value, raw_source,
        corrected_value, corrected_source, correction_reason, confidence,
        created_at, updated_at
    ) VALUES (
        NEW.game_id,
        'game_pitching_stats',
        CAST(NEW.id AS TEXT),
        'player_id',
        CAST(OLD.player_id AS TEXT),
        'trigger',
        CAST(NEW.player_id AS TEXT),
        'trigger',
        'player_id changed',
        1.0,
        datetime('now'),
        datetime('now')
    );
END;
