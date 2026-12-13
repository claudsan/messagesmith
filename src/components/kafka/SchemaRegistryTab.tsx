import { useEffect, useState } from 'react';
import { RefreshCw, Plus, Trash2 } from 'lucide-react';
import { PayloadViewer } from '@/components/common/PayloadViewer';
import { SplitResizer, useResizablePane } from '@/components/common/SplitResizer';
import type { SchemaSubjectSummary, SchemaVersionDetail } from '@shared/types';

const SCHEMA_TEMPLATES: Record<'AVRO' | 'JSON' | 'PROTOBUF', string> = {
  AVRO: JSON.stringify(
    {
      type: 'record',
      name: 'SampleEvent',
      namespace: 'com.messagesmith',
      fields: [
        { name: 'id', type: 'string' },
        { name: 'createdAt', type: 'long' },
      ],
    },
    null,
    2,
  ),
  JSON: JSON.stringify(
    {
      $schema: 'http://json-schema.org/draft-07/schema#',
      type: 'object',
      properties: {
        id: { type: 'string' },
        amount: { type: 'number' },
      },
      required: ['id'],
    },
    null,
    2,
  ),
  PROTOBUF: `syntax = "proto3";\npackage messagesmith;\n\nmessage SampleEvent {\n  string id = 1;\n  int64 created_at = 2;\n}`,
};

export function SchemaRegistryTab({
  brokerId,
  onError,
}: {
  brokerId: string;
  onError: (msg: string | null) => void;
}) {
  const [loading, setLoading] = useState(false);
  const [schemas, setSchemas] = useState<SchemaSubjectSummary[]>([]);
  const [selected, setSelected] = useState<SchemaVersionDetail | null>(null);
  const { size: leftWidth, updateSize: setLeftWidth, resetSize: resetLeftWidth } = useResizablePane(
    'messagesmith-schema-left-w',
    420,
    240,
    800,
  );

  const [newSubject, setNewSubject] = useState('');
  const [newType, setNewType] = useState<'AVRO' | 'JSON' | 'PROTOBUF'>('AVRO');
  const [newSchemaBody, setNewSchemaBody] = useState(SCHEMA_TEMPLATES.AVRO);

  const load = async () => {
    const api = window.messagesmith;
    if (!api) return;
    setLoading(true);
    onError(null);
    const res = await api.kafka.listSchemas(brokerId);
    if (res.ok && res.data) setSchemas(res.data);
    else onError(res.error ?? 'Erro ao listar Schema Registry');
    setLoading(false);
  };

  useEffect(() => {
    void load();
  }, [brokerId]);

  const handleInspect = async (subject: string) => {
    const res = await window.messagesmith?.kafka.getSchemaVersion(brokerId, subject, 'latest');
    if (res?.ok && res.data) setSelected(res.data);
    else if (res && !res.ok) onError(res.error ?? 'Erro ao inspecionar schema');
  };

  const handleRegister = async () => {
    if (!newSubject.trim() || !window.messagesmith) return;
    onError(null);
    const res = await window.messagesmith.kafka.registerSchema(brokerId, {
      subject: newSubject.trim(),
      schemaType: newType,
      schema: newSchemaBody,
    });
    if (res.ok) {
      setNewSubject('');
      void load();
    } else {
      onError(res.error ?? 'Erro ao registrar schema');
    }
  };

  const handleCompatChange = async (
    subject: string,
    compatibility: SchemaSubjectSummary['compatibility'],
  ) => {
    const res = await window.messagesmith?.kafka.setSchemaCompatibility(brokerId, subject, compatibility);
    if (res?.ok) void load();
    else if (res && !res.ok) onError(res.error ?? 'Erro ao alterar compatibilidade');
  };

  const handleDelete = async (subject: string, permanent: boolean) => {
    const res = await window.messagesmith?.kafka.deleteSchema(brokerId, subject, permanent);
    if (res?.ok) {
      if (selected?.subject === subject) setSelected(null);
      void load();
    } else if (res && !res.ok) {
      onError(res.error ?? 'Erro ao excluir subject');
    }
  };

  return (
    <div className="flex h-full w-full flex-col overflow-hidden bg-panel">
      {/* Registrar novo schema */}
      <div className="border-b border-line p-3 text-xs">
        <div className="mb-2 flex flex-wrap items-center gap-2">
          <input
            type="text"
            value={newSubject}
            onChange={(e) => setNewSubject(e.target.value)}
            placeholder="subject (ex.: orders-value)"
            className="flex-1 rounded-lg border border-line bg-shell px-3 py-1.5 font-mono text-fg"
          />
          <select
            value={newType}
            onChange={(e) => {
              const t = e.target.value as 'AVRO' | 'JSON' | 'PROTOBUF';
              setNewType(t);
              setNewSchemaBody(SCHEMA_TEMPLATES[t]);
            }}
            className="rounded-lg border border-line bg-shell px-3 py-1.5 font-mono text-fg"
          >
            <option value="AVRO">AVRO</option>
            <option value="JSON">JSON Schema</option>
            <option value="PROTOBUF">PROTOBUF3</option>
          </select>
          <button
            type="button"
            onClick={() => void handleRegister()}
            className="flex items-center gap-1 rounded-lg bg-brand px-3 py-1.5 font-semibold text-white hover:bg-brand-hover"
          >
            <Plus className="h-3.5 w-3.5" /> Registrar Schema
          </button>
        </div>
        <textarea
          rows={3}
          value={newSchemaBody}
          onChange={(e) => setNewSchemaBody(e.target.value)}
          className="w-full rounded-lg border border-line bg-shell p-2 font-mono text-[11px] text-fg focus:border-brand focus:outline-none"
        />
      </div>

      {/* Lista e detalhe */}
      <div className="flex min-h-0 flex-1 flex-col overflow-hidden xl:flex-row">
        <div
          style={{ width: `${leftWidth}px` }}
          className="flex min-h-0 w-full shrink-0 flex-col overflow-hidden p-3 xl:h-full xl:w-auto"
        >
          <div className="mb-3 flex items-center justify-between">
            <h3 className="text-xs font-semibold uppercase tracking-wider text-fg-muted">Subjects</h3>
            <button
              type="button"
              onClick={() => void load()}
              className="rounded p-1 text-fg-muted hover:bg-hover hover:text-fg"
            >
              <RefreshCw className={`h-3.5 w-3.5 ${loading ? 'animate-spin' : ''}`} />
            </button>
          </div>
          <div className="min-h-0 flex-1 space-y-2 overflow-y-auto">
            {schemas.map((s) => (
              <div
                key={s.subject}
                onClick={() => void handleInspect(s.subject)}
                className="cursor-pointer rounded-lg border border-line bg-shell p-2.5 text-xs hover:bg-hover"
              >
                <div className="flex items-center justify-between gap-2">
                  <span className="truncate font-mono font-semibold text-fg">{s.subject}</span>
                  <div className="flex items-center gap-1.5">
                    <span className="rounded bg-elevated px-2 py-0.5 font-mono text-[10px] text-info">
                      {s.schemaType} v{s.latestVersion}
                    </span>
                    <button
                      type="button"
                      title="Soft Delete"
                      onClick={(e) => {
                        e.stopPropagation();
                        void handleDelete(s.subject, false);
                      }}
                      className="rounded p-1 text-fg-subtle hover:text-danger"
                    >
                      <Trash2 className="h-3.5 w-3.5" />
                    </button>
                  </div>
                </div>
                <div className="mt-1.5 flex items-center gap-2 text-[11px] text-fg-muted">
                  <span>Compatibilidade:</span>
                  <select
                    value={s.compatibility}
                    onClick={(e) => e.stopPropagation()}
                    onChange={(e) =>
                      void handleCompatChange(
                        s.subject,
                        e.target.value as SchemaSubjectSummary['compatibility'],
                      )
                    }
                    className="rounded border border-line bg-panel px-1.5 py-0.5 font-mono text-[10px] text-fg"
                  >
                    <option value="BACKWARD">BACKWARD</option>
                    <option value="BACKWARD_TRANSITIVE">BACKWARD_TRANSITIVE</option>
                    <option value="FORWARD">FORWARD</option>
                    <option value="FORWARD_TRANSITIVE">FORWARD_TRANSITIVE</option>
                    <option value="FULL">FULL</option>
                    <option value="NONE">NONE</option>
                  </select>
                </div>
              </div>
            ))}
          </div>
        </div>

        <div className="hidden xl:flex">
          <SplitResizer
            direction="vertical"
            currentSize={leftWidth}
            onResize={setLeftWidth}
            onReset={resetLeftWidth}
          />
        </div>

        <div className="flex min-h-0 flex-1 flex-col overflow-y-auto p-3">
          <h3 className="mb-3 text-xs font-semibold uppercase tracking-wider text-fg-muted">
            Definição {selected ? `— ${selected.subject} (v${selected.version}, id #${selected.id})` : ''}
          </h3>
          {selected ? (
            <PayloadViewer value={selected.schema} />
          ) : (
            <p className="text-xs text-fg-muted">Selecione um subject para visualizar a última versão.</p>
          )}
        </div>
      </div>
    </div>
  );
}
