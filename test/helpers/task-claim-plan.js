export function taskClaimPlanErrors(plan, table) {
	const scopeIndex = `idx_${table}_pending_scope`;
	const errors = [];
	let scopeReads = 0;
	const visit = (node) => {
		if (node['Relation Name'] === table && /Scan$/.test(node['Node Type'] ?? '')) {
			const index = node['Node Type'] === 'Bitmap Heap Scan'
				? node.Plans?.find(child => child['Node Type'] === 'Bitmap Index Scan')?.['Index Name']
				: node['Index Name'];
			const candidate = node.Alias === 'p' || /^p_\d+$/.test(node.Alias ?? '');
			if (candidate) {
				if (index === scopeIndex) scopeReads++;
				else errors.push(`unexpected candidate ${node['Node Type']} using ${index ?? 'no index'} on ${table}`);
			}
			const removed = node['Rows Removed by Filter'] ?? 0;
			if (removed > 0) errors.push(`${node['Node Type']} on ${table} had ${removed} rows removed by filter`);
		}
		for (const child of node.Plans ?? []) visit(child);
	};
	visit(plan);
	if (scopeReads === 0) errors.push(`missing ${scopeIndex} read`);
	return errors;
}
