import { useState } from 'react';
import { Play } from 'lucide-react';

const QUICK_STATEMENTS = [
  'SHOW STREAMS;',
  'SHOW TABLES;',
  'SHOW QUERIES;',
  'SHOW TOPICS;',
];

export function KsqlDbTab({
  brokerId,
  onError,
}: {
  brokerId: string;
  onError: (msg: string | null) => void;
}) {
  const [statement, setStatement] = useState('SHOW STREAMS;');
  const [viewMode, setViewMode] = useState<'table' | 'json'>('table');
  const [loading, setLoading] = useState(false);
  const [result, setResult] = useState<{ columns: string[]; rows: unknown[] } | null>(null);

  const runStatement = async (stmt?: string) => {
    const query = (stmt ?? statement).trim();
    if (!query || !window.messagesmith) return;
    if (stmt) setStatement(stmt);
    setLoading(true);
    onError(null);
    const res = await window.messagesmith.kafka.executeKsql(brokerId, query);
    if (res.ok && res.data) {
      setResult(res.data);
    } else {
      onError(res.error ?? 'Erro ao executar consulta ksqlDB');
    }
    setLoading(false);
  };

  return (
    <div className="flex h-full w-full flex-col overflow-hidden bg-panel">
      <div className="border-b border-line p-3 text-xs">
        <div className="mb-2 flex flex-wrap items-center justify-between gap-2">
          <div className="flex flex-wrap gap-1.5">
            {QUICK_STATEMENTS.map((q) => (
              <button
                key={q}
                type="button"
                onClick={() => void runStatement(q)}
                className="rounded border border-line bg-shell px-2 py-1 font-mono text-[11px] text-fg-muted hover:bg-hover hover:text-fg"
              >
                {q}
              </button>
            ))}
          </div>
          <div className="flex items-center gap-2">
            <select
              value={viewMode}
              onChange={(e) => setViewMode(e.target.value as 'table' | 'json')}
              className="rounded border border-line bg-shell px-2 py-1 font-mono text-[11px] text-fg"
            >
              <option value="table">Tabela</option>
              <option value="json">JSON</option>
            </select>
            <button
              type="button"
              onClick={() => void runStatement()}
              disabled={loading}
              className="flex items-center gap-1.5 rounded-lg bg-forge-gradient px-3 py-1.5 font-semibold text-white hover:opacity-95 disabled:opacity-50"
            >
              <Play className="h-3 w-3" /> Executar
            </button>
          </div>
        </div>

        <textarea
          rows={4}
          value={statement}
          onChange={(e) => setStatement(e.target.value)}
          placeholder="SELECT * FROM my_stream EMIT CHANGES LIMIT 10;"
          className="w-full rounded-lg border border-line bg-shell p-2.5 font-mono text-xs text-fg focus:border-brand focus:outline-none"
        />
      </div>

      {result && (
        <div className="min-h-0 flex-1 overflow-y-auto p-3">
          {viewMode === 'json' ? (
            <pre className="max-h-96 overflow-auto font-mono text-[11px] text-fg selectable">
              {JSON.stringify(result.rows, null, 2)}
            </pre>
          ) : (
            <div className="overflow-x-auto">
              <table className="w-full text-left font-mono text-xs">
                <thead className="border-b border-line text-fg-muted">
                  <tr>
                    {result.columns.map((c) => (
                      <th key={c} className="px-2 py-1.5">
                        {c}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody className="divide-y divide-line">
                  {result.rows.map((row, idx) => {
                    const rec = (typeof row === 'object' && row !== null ? row : { result: row }) as Record<
                      string,
                      unknown
                    >;
                    return (
                      <tr key={idx}>
                        {result.columns.map((c) => (
                          <td key={c} className="px-2 py-1.5 text-fg">
                            {typeof rec[c] === 'object' ? JSON.stringify(rec[c]) : String(rec[c] ?? '')}
                          </td>
                        ))}
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          )}
        </div>
      )}
    </div>
  );
}
