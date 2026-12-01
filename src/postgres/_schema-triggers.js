// Both runtime readiness and the read-only archive verifier attest the trigger
// body against the physical relation's schema, including its firing conditions.
export async function incompatibleTrigger(client, table, expectedTriggers) {
	const triggers = await client.query(`SELECT t.tgname AS name, t.tgenabled AS enabled, t.tgtype AS type, t.tgoldtable AS old_table, t.tgnewtable AS new_table,
		t.tgdeferrable AS deferrable, t.tginitdeferred AS initially_deferred, t.tgqual IS NULL AS unconditional,
		p.proname AS function, p.prosrc AS source, p.proconfig AS config, tn.nspname AS schema, pn.nspname AS function_schema
		FROM pg_trigger t JOIN pg_proc p ON p.oid = t.tgfoid JOIN pg_namespace pn ON pn.oid = p.pronamespace
		JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace tn ON tn.oid = c.relnamespace
		WHERE t.tgrelid = to_regclass($1) AND NOT t.tgisinternal`, [table]);
	for (const expected of expectedTriggers) {
		const actual = triggers.rows.find(entry => entry.name === expected.name);
		const schemaName = actual ? '"' + String(actual.schema).replaceAll('"', '""') + '"' : null;
		if (!actual || !['O', 'A'].includes(actual.enabled) || Number(actual.type) !== expected.type || (actual.old_table ?? null) !== expected.oldTable
			|| actual.deferrable !== Boolean(expected.deferred) || actual.initially_deferred !== Boolean(expected.deferred) || actual.unconditional !== true
			|| (actual.new_table ?? null) !== expected.newTable || actual.function !== expected.function || actual.function_schema !== actual.schema
			|| !(actual.config ?? []).includes(expected.config) || actual.source !== expected.source.replaceAll('@S@', schemaName)) {
			return expected.name;
		}
	}
	return null;
}
